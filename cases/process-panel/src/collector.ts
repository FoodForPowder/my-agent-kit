import { createServer, type ServerResponse } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { HISTORY_PATH, SNAPSHOT_PATH, type Container, type Resources, type Snapshot } from './api.ts';
import { eventTimestamp, openDocker, type DockerEvent } from './docker.ts';
import { openHistory } from './history.ts';

export const PORT = 18765;
export const PANEL_URL = `http://localhost:${PORT}`;
export const CONTROL_HEADER = 'x-process-panel';
export const CONTROL_VERSION = '1';
export const STATUS_PATH = '/api/status';
export const SHUTDOWN_PATH = '/api/shutdown';

interface CollectorOptions {
  port?: number;
  historyPath?: string;
  now?: () => number;
  connect?: (signal: AbortSignal) => ReturnType<typeof openDocker>;
  assets?: Readonly<Record<string, { body: Uint8Array; contentType: string }>>;
}

export async function startCollector({
  port = PORT, historyPath = ':memory:', now = Date.now, connect = openDocker, assets = {},
}: CollectorOptions = {}) {
  const history = openHistory(historyPath, now);
  const lifetime = new AbortController();
  const clients = new Set<ServerResponse>();
  const saved = history.latestSnapshot();
  let snapshot: Snapshot = {
    dockerAvailable: false,
    containerListUpdatedAt: saved?.updatedAt ?? null,
    containers: saved?.containers.map(container => ({ container, resources: null })) ?? [],
  };

  function send(response: ServerResponse) {
    // Drop a stalled connection so it can reconnect to the current snapshot.
    if (response.writableNeedDrain) response.destroy();
    else response.write(`data: ${JSON.stringify(snapshot)}\n\n`);
  }

  function publish(next: Snapshot) {
    snapshot = next;
    for (const client of clients) send(client);
  }

  async function monitor() {
    while (!lifetime.signal.aborted) {
      const connection = new AbortController();
      const signal = AbortSignal.any([lifetime.signal, connection.signal]);
      let resourceTimer: ReturnType<typeof setInterval> | undefined;
      let containers: Container[] = [];
      let measurements = new Map<string, Resources>();
      const checkpoint = history.cursor();
      const lastList = snapshot.containerListUpdatedAt;
      const since = checkpoint ? eventTimestamp(checkpoint.time) : lastList ?? new Date(now()).toISOString();
      try {
        const docker = await connect(signal);
        let measuring = false;
        let refreshing = false;
        let refreshPending = false;
        let firstList = true;

        function publishOnline(containerListUpdatedAt: string | null) {
          publish({ dockerAvailable: true, containerListUpdatedAt, containers: containers.map(container => ({
            container, resources: container.state === 'restarting' ? null : measurements.get(container.id) ?? null,
          })) });
        }

        async function measure() {
          if (measuring || signal.aborted) return;
          measuring = true;
          try {
            let statsFailed = false;
            if (containers.length) {
              try {
                measurements = await docker.stats();
              } catch {
                statsFailed = true;
                measurements = new Map();
              }
              if (!signal.aborted) publishOnline(snapshot.containerListUpdatedAt);
            }
            if (!signal.aborted && (!containers.length || statsFailed)) await docker.checkAvailability();
          } catch {
            connection.abort();
          } finally {
            measuring = false;
          }
        }

        async function refresh() {
          refreshPending = true;
          if (refreshing) return;
          refreshing = true;
          try {
            while (refreshPending && !signal.aborted) {
              refreshPending = false;
              const listStartedAt = BigInt(now()) * 1_000_000n;
              const next = await docker.list();
              if (signal.aborted) return;
              const captured = now();
              if (firstList) {
                history.reconcile(next, listStartedAt, BigInt(captured) * 1_000_000n);
                firstList = false;
              }
              containers = next.map(item => item.container);
              const activeIds = new Set(containers.map(container => container.id));
              for (const id of measurements.keys()) {
                if (!activeIds.has(id)) measurements.delete(id);
              }
              const updatedAt = new Date(captured).toISOString();
              history.saveSnapshot(containers, updatedAt);
              publishOnline(updatedAt);
              if (!resourceTimer) {
                void measure();
                resourceTimer = setInterval(measure, 5_000);
              }
            }
          } catch {
            connection.abort();
          } finally {
            refreshing = false;
          }
        }

        let pending: DockerEvent[] | undefined = [];
        const watch = docker.watch(since, event => {
          if (pending) {
            pending.push(event);
            return;
          }
          history.record(event);
          if (event.type === 'container' || event.type === 'network') void refresh();
        }).finally(() => connection.abort());

        async function establish() {
          const wallTime = BigInt(now()) * 1_000_000n;
          const cutoff = checkpoint && checkpoint.time > wallTime ? checkpoint.time : wallTime;
          // Keep the live stream open while fetching its finite, overlapping replay.
          const replay = lastList || checkpoint
            ? await docker.replay(since, eventTimestamp(cutoff)).catch(() => [])
            : [];
          if (signal.aborted) return;
          const observed = [...replay, ...(pending ?? [])].sort((a, b) => {
            if (a.timeNano < b.timeNano) return -1;
            return a.timeNano > b.timeNano ? 1 : 0;
          });
          pending = undefined;
          const gap = Boolean(lastList || checkpoint)
            && !observed.some(event => event.timeNano === checkpoint?.time && event.key === checkpoint.key);
          if (gap) {
            // Docker's bounded journal no longer proves continuity with this collector.
            const start = checkpoint?.time ?? BigInt(Date.parse(lastList!)) * 1_000_000n;
            const firstAfterGap = observed.find(event => event.timeNano > start);
            history.recordGap(start, firstAfterGap?.timeNano ?? cutoff);
          }
          for (const event of observed) history.record(event, !gap);
          await refresh();
        }

        await Promise.all([watch, establish()]);
      } catch {
        // A missing CLI, engine or event stream is retried in the fixed context.
      } finally {
        connection.abort();
        clearInterval(resourceTimer);
      }
      if (snapshot.dockerAvailable && !lifetime.signal.aborted) {
        publish({ ...snapshot, dockerAvailable: false, containers: snapshot.containers.map(item => ({
          container: item.container, resources: null,
        })) });
      }
      await delay(1_000, undefined, { signal: lifetime.signal }).catch(() => undefined);
    }
  }

  const server = createServer((request, response) => {
    const { host, origin } = request.headers;
    const localAddress = `127.0.0.1:${boundPort}`;
    if (host !== localAddress && host !== `localhost:${boundPort}`) {
      response.writeHead(403).end();
      return;
    }
    response.setHeader('Cache-Control', 'no-store');
    if (request.method === 'GET' && request.url === STATUS_PATH) {
      response.writeHead(204, { [CONTROL_HEADER]: CONTROL_VERSION }).end();
      return;
    }
    if (request.method === 'POST' && request.url === SHUTDOWN_PATH) {
      if (host !== localAddress || origin !== undefined || request.headers[CONTROL_HEADER] !== CONTROL_VERSION) {
        response.writeHead(403).end();
        return;
      }
      response.writeHead(204, { [CONTROL_HEADER]: CONTROL_VERSION }).end(close);
      return;
    }
    if (request.method === 'GET' && request.url === HISTORY_PATH) {
      response.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' }).end(JSON.stringify(history.read()));
      return;
    }
    if (request.method === 'GET' && request.url === SNAPSHOT_PATH) {
      response.writeHead(200, { 'Content-Type': 'text/event-stream; charset=utf-8' });
      clients.add(response);
      response.on('close', () => clients.delete(response));
      send(response);
      return;
    }
    const asset = request.url && Object.hasOwn(assets, request.url) ? assets[request.url] : undefined;
    if (request.method === 'GET' && asset) {
      response.writeHead(200, { 'Content-Type': asset.contentType, 'X-Content-Type-Options': 'nosniff' }).end(asset.body);
    } else {
      response.writeHead(404).end();
    }
  });

  function close() {
    if (lifetime.signal.aborted) return;
    lifetime.abort();
    clearInterval(pruneTimer);
    history.close();
    server.close();
    server.closeAllConnections();
  }

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, '127.0.0.1', () => {
      server.off('error', reject);
      resolve();
    });
  }).catch(error => {
    history.close();
    throw error;
  });
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('Could not bind the local HTTP server');
  const boundPort = address.port;
  const pruneTimer = setInterval(history.prune, 5 * 60_000);
  void monitor();
  return { port: boundPort, close };
}
