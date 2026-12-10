import { createServer, type ServerResponse } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import { SNAPSHOT_PATH, type Container, type Resources, type Snapshot } from './api.ts';
import { openDocker } from './docker.ts';

export const PORT = 18765;
export const PANEL_URL = `http://localhost:${PORT}`;
export const CONTROL_HEADER = 'x-process-panel';
export const CONTROL_VERSION = '1';
export const STATUS_PATH = '/api/status';
export const SHUTDOWN_PATH = '/api/shutdown';

interface CollectorOptions {
  port?: number;
  connect?: (signal: AbortSignal) => ReturnType<typeof openDocker>;
  assets?: Readonly<Record<string, { body: Uint8Array; contentType: string }>>;
}

export async function startCollector({ port = PORT, connect = openDocker, assets = {} }: CollectorOptions = {}) {
  const lifetime = new AbortController();
  const clients = new Set<ServerResponse>();
  let snapshot: Snapshot = { dockerAvailable: false, containerListUpdatedAt: null, containers: [] };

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
      const since = new Date().toISOString();
      try {
        const docker = await connect(signal);
        let measuring = false;
        let refreshing = false;
        let refreshPending = false;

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
              const next = await docker.list();
              if (signal.aborted) return;
              containers = next;
              const activeIds = new Set(containers.map(container => container.id));
              for (const id of measurements.keys()) {
                if (!activeIds.has(id)) measurements.delete(id);
              }
              publishOnline(new Date().toISOString());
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

        await Promise.all([docker.watch(since, refresh), refresh()]);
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
    lifetime.abort();
    server.close();
    server.closeAllConnections();
  }

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(port, '127.0.0.1', () => {
      server.off('error', reject);
      resolve();
    });
  });
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('Could not bind the local HTTP server');
  const boundPort = address.port;
  void monitor();
  return { port: boundPort, close };
}
