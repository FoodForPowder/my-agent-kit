import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer, request, type ServerResponse } from 'node:http';
import { fileURLToPath } from 'node:url';
import { test, type TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { startCollector } from '../src/collector.ts';
import { openDocker } from '../src/docker.ts';
import type { History, Snapshot } from '../src/api.ts';

const id = 'a'.repeat(64);
const removedId = 'b'.repeat(64);
const container = {
  Id: id,
  Name: '/demo-web-1',
  State: { Status: 'running' },
  Config: { Labels: { 'com.docker.compose.project': 'demo' } },
  NetworkSettings: { Ports: {
    '80/tcp': [{ HostIp: '127.0.0.1', HostPort: '8080' }, { HostIp: '::', HostPort: '8080' }],
    '81/tcp': null,
    '82/tcp': [{ HostIp: '::', HostPort: '' }],
    '53/udp': [{ HostIp: '0.0.0.0', HostPort: '5353' }],
  } },
};

type FixtureContainer = Omit<typeof container, 'Config'> & {
  Config: { Labels: Record<string, string> | null };
  State: { StartedAt?: string };
};

async function setup(t: TestContext, initialContainers: FixtureContainer[] = [container], initiallyOnline = true,
  persistence: { historyPath?: string; now?: () => number } = {}) {
  const engine = {
    containers: initialContainers, online: initiallyOnline, removedDuringList: false, availabilityChecks: 0,
    cpu: '2.10%', memory: '85MiB / 4GiB',
    stopRequests: [] as string[],
    stopGate: undefined as Promise<number> | undefined,
  };
  const listeners = new Set<ServerResponse>();
  const events: { time: bigint; line: string }[] = [];

  function eventTime(value: string | null) {
    if (!value) return null;
    const match = /^(\d+)\.(\d{9})$/.exec(value);
    return match ? BigInt(match[1]) * 1_000_000_000n + BigInt(match[2]) : BigInt(Date.parse(value)) * 1_000_000n;
  }

  function queueEvent(type: string, action: string, time: bigint, attributes = {}, actorId = id) {
    const actor = JSON.stringify({ ID: actorId, Attributes: attributes });
    const line = `{"Type":"${type}","Action":"${action}","Actor":${actor},"timeNano":${time}}\n`;
    events.push({ time, line });
    if (events.length > 256) events.shift();
    if (engine.online) {
      for (const listener of listeners) listener.write(line);
    }
  }

  function queueHistory(action: string, time: bigint, attributes = {}) {
    queueEvent('container', action, time, {
      name: 'demo-web-1', 'com.docker.compose.project': 'demo', ...attributes,
    });
  }
  function findContainer(identifier: string) {
    return engine.containers.find(item => item.Id === identifier)
      ?? engine.containers.find(item => item.Name === `/${identifier}`);
  }
  const fixture = createServer(async (request, response) => {
    if (!engine.online) {
      response.writeHead(503).end();
      return;
    }
    const url = new URL(request.url!, 'http://fixture');
    switch (url.pathname) {
      case '/ls': {
        const ids = engine.containers.map(item => item.Id);
        if (engine.removedDuringList) ids.push(removedId);
        response.end(ids.join('\n'));
        break;
      }
      case '/inspect': {
        const requested = url.searchParams.getAll('id');
        const found = requested.map(findContainer);
        const missing = found.indexOf(undefined);
        if (missing !== -1) response.setHeader('x-missing-container', requested[missing]);
        response.end(JSON.stringify(found.filter(Boolean)));
        break;
      }
      case '/stop': {
        const target = url.searchParams.get('id') ?? '';
        engine.stopRequests.push(target);
        const status = await engine.stopGate;
        if (status !== undefined && status !== 200) {
          response.writeHead(status).end();
          break;
        }
        const selected = findContainer(target);
        if (!selected) {
          response.writeHead(404).end();
          break;
        }
        engine.containers = engine.containers.filter(item => item.Id !== selected.Id);
        const endedAt = BigInt(Date.now()) * 1_000_000n;
        const attributes = {
          name: selected.Name.slice(1), ...selected.Config.Labels, exitCode: '0',
        };
        queueEvent('container', 'stop', endedAt, attributes, selected.Id);
        queueEvent('container', 'die', endedAt + 1n, attributes, selected.Id);
        response.end(selected.Id);
        break;
      }
      case '/version': engine.availabilityChecks++; response.end('29.9.3'); break;
      case '/stats':
        response.end(JSON.stringify({ Container: id, CPUPerc: engine.cpu, MemUsage: engine.memory }) + '\n');
        break;
      case '/events': {
        const since = eventTime(url.searchParams.get('since'));
        const until = eventTime(url.searchParams.get('until'));
        response.writeHead(200).flushHeaders();
        for (const event of events) {
          if (since !== null && event.time >= since && (until === null || event.time <= until)) response.write(event.line);
        }
        if (until !== null) response.end();
        else {
          listeners.add(response);
          response.on('close', () => listeners.delete(response));
        }
        break;
      }
      default: response.writeHead(404).end();
    }
  }).listen(0, '127.0.0.1');
  await once(fixture, 'listening');
  t.after(() => { fixture.closeAllConnections(); fixture.close(); });
  const address = fixture.address();
  assert(address && typeof address !== 'string');
  const engineUrl = `http://127.0.0.1:${address.port}`;
  async function startPanel() {
    const panel = await startCollector({
      ...persistence,
      port: 0,
      connect: signal => openDocker(signal, {
        executable: process.execPath,
        args: [fileURLToPath(new URL('./docker-fixture.mjs', import.meta.url))],
        env: { ...process.env, FIXTURE_ENGINE: engineUrl },
      }),
    });
    t.after(panel.close);
    return { url: `http://127.0.0.1:${panel.port}`, close: panel.close };
  }
  return {
    ...await startPanel(),
    startPanel,
    engine,
    async emit(action: string, type = 'container') {
      while (listeners.size === 0) await delay(20, undefined, { signal: t.signal });
      queueEvent(type, action, BigInt(Date.now()) * 1_000_000n);
    },
    queueEvent,
    queueHistory,
    async emitHistory(action: string, time: bigint, attributes = {}) {
      while (listeners.size === 0) await delay(20, undefined, { signal: t.signal });
      queueHistory(action, time, attributes);
    },
    disconnect() {
      engine.online = false;
      for (const listener of listeners) listener.end();
    },
  };
}

async function updates(t: TestContext, url: string) {
  const controller = new AbortController();
  t.after(() => controller.abort());
  const response = await fetch(`${url}/api/containers`, { signal: controller.signal });
  assert.match(response.headers.get('Content-Type') ?? '', /^text\/event-stream/);
  assert(response.body);
  const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
  let pending = '';
  return async (matches: (snapshot: Snapshot) => boolean): Promise<Snapshot> => {
    while (true) {
      const end = pending.indexOf('\n\n');
      if (end === -1) {
        const { done, value } = await reader.read();
        assert(!done, 'The collector closed the event stream');
        pending += value;
        continue;
      }
      const frame = pending.slice(0, end);
      pending = pending.slice(end + 2);
      if (!frame.startsWith('data: ')) continue;
      const snapshot: Snapshot = JSON.parse(frame.slice(6));
      if (matches(snapshot)) return snapshot;
    }
  };
}

test('HTTP sends the initial active container with its project and published ports', { timeout: 10_000 }, async t => {
  const { url } = await setup(t);
  const next = await updates(t, url);
  const snapshot = await next(value => value.dockerAvailable);
  assert.equal(snapshot.containers.length, 1);
  assert.deepEqual(snapshot.containers[0].container, {
    id,
    name: 'demo-web-1',
    project: 'demo',
    state: 'running',
    ports: [
      { address: '127.0.0.1', protocol: 'tcp', hostPort: 8080, containerPort: 80 },
      { address: '::', protocol: 'tcp', hostPort: 8080, containerPort: 80 },
      { address: '0.0.0.0', protocol: 'udp', hostPort: 5353, containerPort: 53 },
    ],
  });
});

test('HTTP sends pause, restart and removal on the same connection', { timeout: 10_000 }, async t => {
  const { url, engine, emit } = await setup(t);
  const next = await updates(t, url);
  await next(value => value.containers[0]?.container.state === 'running');

  engine.containers = [{ ...container, State: { Status: 'paused' } }];
  await emit('pause');
  await next(value => value.containers[0]?.container.state === 'paused');

  engine.containers = [{ ...container, State: { Status: 'restarting' } }];
  await emit('restart');
  await next(value => value.containers[0]?.container.state === 'restarting');

  engine.containers = [];
  await emit('die');
  await next(value => value.dockerAvailable && value.containers.length === 0);
});

test('HTTP distinguishes an unavailable engine, an empty engine and a stale list', { timeout: 10_000 }, async t => {
  const { url, engine, emit, disconnect } = await setup(t, [], false);
  const next = await updates(t, url);
  assert.deepEqual(await next(() => true), {
    dockerAvailable: false, containerListUpdatedAt: null, containers: [], stoppingContainerIds: [],
  });

  engine.online = true;
  await next(value => value.dockerAvailable && value.containers.length === 0);
  engine.containers = [container];
  await emit('start');
  const current = await next(value => value.dockerAvailable && value.containers.length === 1);

  disconnect();
  const stale = await next(value => !value.dockerAvailable);
  assert.equal(stale.containerListUpdatedAt, current.containerListUpdatedAt);
  assert.equal(stale.containers[0]?.container.id, id);
  assert.equal(stale.containers[0]?.resources, null);

  engine.containers = [];
  engine.online = true;
  await next(value => value.dockerAvailable && value.containers.length === 0);
});

test('HTTP keeps the Docker connection when a container disappears during inspection', { timeout: 8_000 }, async t => {
  const { url, engine, emit } = await setup(t);
  const next = await updates(t, url);
  await next(value => value.containers[0]?.container.state === 'running');
  engine.removedDuringList = true;
  engine.containers = [{ ...container, State: { Status: 'paused' } }];
  await emit('destroy');
  const current = await next(value => !value.dockerAvailable || value.containers[0]?.container.state === 'paused');
  assert.equal(current.dockerAvailable, true);
  assert.equal(current.containers.length, 1);
  assert.equal(current.containers[0].container.state, 'paused');
});

test('HTTP refreshes published ports on a Docker network event', { timeout: 8_000 }, async t => {
  const { url, engine, emit } = await setup(t);
  const next = await updates(t, url);
  await next(value => value.containers[0]?.container.ports.some(port => port.hostPort === 8080));
  engine.containers = [{ ...container, NetworkSettings: { Ports: {
    ...container.NetworkSettings.Ports, '80/tcp': [{ HostIp: '127.0.0.1', HostPort: '8081' }],
  } } }];
  await emit('connect', 'network');
  await next(value => value.containers[0]?.container.ports.some(port => port.hostPort === 8081));
});

test('HTTP detects a Docker command failure even if the event stream stays open', { timeout: 9_000 }, async t => {
  const { url, engine } = await setup(t, []);
  const next = await updates(t, url);
  await next(value => value.dockerAvailable);
  while (engine.availabilityChecks === 0) await delay(20, undefined, { signal: t.signal });
  engine.online = false;
  await next(value => !value.dockerAvailable);
});

test('HTTP refreshes CPU and memory on the next five-second sample', { timeout: 12_000 }, async t => {
  const { url, engine } = await setup(t);
  const next = await updates(t, url);
  const initial = await next(value => value.containers[0]?.resources != null);
  assert.deepEqual(initial.containers[0].resources, { cpuPercent: 2.1, memoryMiB: 85 });

  engine.cpu = '0.00%';
  engine.memory = '512KiB / 4GiB';
  const zero = await next(value => value.containers[0]?.resources?.cpuPercent === 0);
  assert.deepEqual(zero.containers[0].resources, { cpuPercent: 0, memoryMiB: 0.5 });

  engine.cpu = '0.00%';
  engine.memory = '0B / 0B';
  const missing = await next(value => value.containers[0]?.resources?.cpuPercent === null);
  assert.deepEqual(missing.containers[0].resources, { cpuPercent: null, memoryMiB: null });
});

async function getHistory(t: TestContext, url: string): Promise<History> {
  const response = await fetch(`${url}/api/history`, { signal: t.signal });
  assert.equal(response.status, 200);
  return response.json();
}

async function waitForHistory(t: TestContext, url: string, matches: (history: History) => boolean) {
  while (true) {
    const history = await getHistory(t, url);
    if (matches(history)) return history;
    await delay(20, undefined, { signal: t.signal });
  }
}

function stopRequest(t: TestContext, url: string, target = id, origin = url) {
  return fetch(`${url}/api/containers/${target}/stop`, {
    method: 'POST', headers: { Origin: origin }, signal: t.signal,
  });
}

test('HTTP stops one Compose container and records its completed run once', { timeout: 10_000 }, async t => {
  const startedAt = new Date(Date.now() - 10_000).toISOString();
  const { url } = await setup(t, [
    { ...container, State: { Status: 'running', StartedAt: startedAt } },
    { ...container, Id: removedId, Name: '/demo-peer-1' },
  ]);
  const next = await updates(t, url);
  await next(value => value.dockerAvailable && value.containers.length === 2);

  assert.equal((await stopRequest(t, url)).status, 204);
  const updated = await next(value => value.dockerAvailable && value.containers.length === 1);
  assert.equal(updated.containers[0].container.id, removedId);
  const { runs } = await waitForHistory(t, url, history => history.runs.length > 0);
  assert.equal(runs.length, 1);
  assert.equal(runs[0].containerId, id);
  assert.equal(runs[0].startedAt, startedAt);
  assert.equal(runs[0].exitCode, 0);
  assert.equal(runs[0].finishedAtEstimated, false);
});

test('HTTP reports a pending stop and rejects a duplicate after Docker reconnects', { timeout: 12_000 }, async t => {
  const panel = await setup(t);
  const next = await updates(t, panel.url);
  await next(value => value.dockerAvailable);
  const stop = Promise.withResolvers<number>();
  panel.engine.stopGate = stop.promise;
  t.after(() => stop.resolve(200));
  const first = stopRequest(t, panel.url).then(response => response.status, () => undefined);
  while (panel.engine.stopRequests.length === 0) await delay(20, undefined, { signal: t.signal });

  const joined = await updates(t, panel.url);
  const pending = await joined(() => true);
  assert.deepEqual(pending.stoppingContainerIds, [id]);
  assert.equal(pending.containers[0].container.id, id);

  assert.equal((await stopRequest(t, panel.url)).status, 409);
  panel.disconnect();
  await next(value => !value.dockerAvailable);
  panel.engine.online = true;
  await next(value => value.dockerAvailable);
  assert.equal((await stopRequest(t, panel.url)).status, 409);
  assert.deepEqual(panel.engine.stopRequests, [id]);

  stop.resolve(200);
  assert.equal(await first, 204);
  await next(value => value.containers.length === 0 && value.stoppingContainerIds.length === 0);
});

test('HTTP leaves a replacement running when its name matches the vanished container ID', { timeout: 10_000 }, async t => {
  const named = { ...container, Name: `/${id}` };
  const panel = await setup(t, [named]);
  const next = await updates(t, panel.url);
  await next(value => value.dockerAvailable && value.containers[0]?.container.id === id);

  panel.engine.containers = [{ ...named, Id: removedId }];
  assert.equal((await stopRequest(t, panel.url)).status, 404);
  const updated = await next(value => value.containers[0]?.container.id === removedId);
  assert.equal(updated.containers[0].container.name, id);
  assert.equal(updated.containers[0].container.state, 'running');
  assert.deepEqual(panel.engine.stopRequests, []);
});

test('HTTP keeps the confirmed list after a failed stop and allows a retry', { timeout: 10_000 }, async t => {
  const panel = await setup(t, [{ ...container, State: { Status: 'restarting' }, Config: { Labels: null } }]);
  const next = await updates(t, panel.url);
  const initial = await next(value => value.dockerAvailable);

  panel.engine.stopGate = Promise.resolve(500);
  assert.equal((await stopRequest(t, panel.url)).status, 502);
  const updated = await next(value =>
    value.containerListUpdatedAt !== initial.containerListUpdatedAt && value.stoppingContainerIds.length === 0);
  assert.equal(updated.dockerAvailable, true);
  assert.deepEqual(updated.containers[0].container, initial.containers[0].container);
  assert.deepEqual((await getHistory(t, panel.url)).runs, []);

  panel.engine.stopGate = undefined;
  assert.equal((await stopRequest(t, panel.url)).status, 204);
  await next(value => value.dockerAvailable && value.containers.length === 0);
});

test('HTTP rejects stops while Docker is unavailable and retains confirmed data', { timeout: 10_000 }, async t => {
  const startedAt = BigInt(Date.now()) * 1_000_000n;
  const panel = await setup(t);
  const next = await updates(t, panel.url);
  await next(value => value.dockerAvailable);

  await panel.emitHistory('start', startedAt + 1n);
  await panel.emitHistory('die', startedAt + 2n, { exitCode: '1' });
  const history = await waitForHistory(t, panel.url, value => value.runs.length > 0);
  panel.disconnect();
  const stale = await next(value => !value.dockerAvailable);
  assert.equal(stale.containers[0].container.id, id);
  assert.equal((await stopRequest(t, panel.url)).status, 503);
  assert.deepEqual((await getHistory(t, panel.url)).runs, history.runs);
  assert.deepEqual(panel.engine.stopRequests, []);
});

test('HTTP only accepts a full ID from the matching local origin and host', { timeout: 10_000 }, async t => {
  const panel = await setup(t);
  const next = await updates(t, panel.url);
  await next(value => value.dockerAvailable);
  const endpoint = `${panel.url}/api/containers/${id}/stop`;

  assert.equal((await stopRequest(t, panel.url, id, 'https://other.invalid')).status, 403);
  const alternativeOrigin = panel.url.replace('127.0.0.1', 'localhost');
  assert.equal((await stopRequest(t, panel.url, id, alternativeOrigin)).status, 403);
  assert.equal((await fetch(endpoint, { method: 'POST', signal: t.signal })).status, 403);
  function stopWithHost(...hosts: string[]) {
    return new Promise<number | undefined>((resolve, reject) => {
      const headers = [...hosts.flatMap(host => ['Host', host]), 'Origin', panel.url];
      const call = request(endpoint, {
        method: 'POST', headers, signal: t.signal,
      }, response => {
        response.resume();
        resolve(response.statusCode);
      });
      call.on('error', reject);
      call.end();
    });
  }
  assert.equal(await stopWithHost('other.invalid'), 403);
  assert.equal(await stopWithHost(new URL(panel.url).host, 'other.invalid'), 403);
  assert.equal((await stopRequest(t, panel.url, id.slice(0, 12))).status, 404);
  assert.equal((await stopRequest(t, panel.url, 'demo-web-1')).status, 404);
  assert.deepEqual(panel.engine.stopRequests, []);
});

test('HTTP history shows a short completed run collected with no HTTP client', { timeout: 10_000 }, async t => {
  const { url, emitHistory } = await setup(t, []);
  const now = BigInt(Date.now()) * 1_000_000n;
  await emitHistory('start', now + 321n);
  await emitHistory('oom', now + 322n);
  await emitHistory('die', now + 323n, { exitCode: '137' });

  const { runs, gaps } = await waitForHistory(t, url, history => history.runs.length > 0);
  assert.deepEqual(runs, [{
    containerId: id, name: 'demo-web-1', project: 'demo',
    startedAt: new Date(Number(now / 1_000_000n)).toISOString(),
    finishedAt: new Date(Number(now / 1_000_000n)).toISOString(),
    finishedAtEstimated: false, exitCode: 137, oomKilled: true,
  }]);
  assert.deepEqual(gaps, []);
});

test('HTTP retains recent history and the last confirmed list after a collector restart', { timeout: 10_000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), 'process-panel-test-'));
  let panel: Awaited<ReturnType<typeof setup>> | undefined;
  let restarted: Awaited<ReturnType<Awaited<ReturnType<typeof setup>>['startPanel']>> | undefined;
  t.after(async () => {
    panel?.close();
    restarted?.close();
    await rm(directory, { recursive: true, force: true });
  });
  const base = Date.now();
  let time = base;
  panel = await setup(t, [{ ...container, Id: removedId }], true, {
    historyPath: join(directory, 'history.sqlite'), now: () => time,
  });
  const next = await updates(t, panel.url);
  await next(value => value.dockerAvailable && value.containers.length === 1);

  const first = BigInt(base) * 1_000_000n;
  await panel.emitHistory('start', first + 1n);
  await panel.emitHistory('die', first + 2n, { exitCode: '42' });
  const recent = first + 86_400_000_000_000n;
  await panel.emitHistory('start', recent + 1n);
  await panel.emitHistory('die', recent + 2n, { exitCode: '17' });
  await waitForHistory(t, panel.url, value => value.runs.length === 2);
  const latest = await next(value => value.dockerAvailable);

  panel.disconnect();
  panel.close();
  time = base + 7 * 86_400_000;
  restarted = await panel.startPanel();
  const nextAfterRestart = await updates(t, restarted.url);
  const stale = await nextAfterRestart(() => true);
  assert.equal(stale.dockerAvailable, false);
  assert.equal(stale.containerListUpdatedAt, latest.containerListUpdatedAt);
  assert.equal(stale.containers[0]?.container.id, removedId);
  assert.equal(stale.containers[0]?.resources, null);
  const history = await getHistory(t, restarted.url);
  assert.deepEqual(history.runs.map(run => run.exitCode), [17, 42]);

  time++;
  assert.deepEqual((await getHistory(t, restarted.url)).runs.map(run => run.exitCode), [17]);
});

test('HTTP recovers missed events and replays the cursor without duplicating a run', { timeout: 10_000 }, async t => {
  const panel = await setup(t, []);
  const next = await updates(t, panel.url);
  await next(value => value.dockerAvailable);

  const first = BigInt(Date.now()) * 1_000_000n;
  await panel.emitHistory('start', first + 1n);
  await panel.emitHistory('die', first + 2n, { exitCode: '21' });
  await waitForHistory(t, panel.url, value => value.runs.length === 1);
  panel.disconnect();
  await next(value => !value.dockerAvailable);

  panel.queueHistory('start', first + 3n);
  panel.queueHistory('die', first + 4n, { exitCode: '22' });
  panel.queueHistory('start', first + 5n);
  panel.engine.containers = [container];
  panel.engine.online = true;
  await next(value => value.dockerAvailable && value.containers.length === 1);

  const history = await getHistory(t, panel.url);
  assert.deepEqual(history.runs.map(run => run.exitCode), [22, 21]);
  assert.deepEqual(history.gaps, []);
});

test('HTTP reports a history gap and an unknown result after Docker loses the cursor', { timeout: 10_000 }, async t => {
  const startedAt = new Date(Date.now() - 20_000).toISOString();
  const panel = await setup(t, [{ ...container, State: { Status: 'running', StartedAt: startedAt } }]);
  const next = await updates(t, panel.url);
  const initial = await next(value => value.dockerAvailable && value.containers.length === 1);
  await panel.emit('rename');
  const current = await next(value => value.containerListUpdatedAt !== initial.containerListUpdatedAt);
  panel.disconnect();
  const stale = await next(value => !value.dockerAvailable);
  assert.equal(stale.containerListUpdatedAt, current.containerListUpdatedAt);

  const firstRetained = BigInt(Date.now()) * 1_000_000n;
  for (let index = 0n; index < 256n; index++) panel.queueEvent('image', 'pull', firstRetained + index);
  panel.engine.containers = [];
  panel.engine.online = true;
  await next(value => value.dockerAvailable && value.containers.length === 0);

  const { gaps, runs } = await getHistory(t, panel.url);
  assert.equal(gaps.length, 1);
  assert(gaps[0].startedAt <= current.containerListUpdatedAt!);
  assert.equal(gaps[0].finishedAt, new Date(Number(firstRetained / 1_000_000n)).toISOString());
  assert.equal(runs.length, 1);
  assert.equal(runs[0].startedAt, startedAt);
  assert.equal(runs[0].finishedAtEstimated, true);
  assert.equal(runs[0].exitCode, null);
  assert.equal(runs[0].oomKilled, false);
});

test('HTTP keeps an inspected run when a later start survives a recovery gap', { timeout: 10_000 }, async t => {
  const startedAt = new Date(Date.now() - 20_000).toISOString();
  const panel = await setup(t, [{ ...container, State: { Status: 'running', StartedAt: startedAt } }]);
  const next = await updates(t, panel.url);
  await next(value => value.dockerAvailable);
  panel.disconnect();
  await next(value => !value.dockerAvailable);

  const firstRetained = BigInt(Date.now()) * 1_000_000n;
  panel.queueHistory('start', firstRetained + 51n);
  panel.queueHistory('die', firstRetained + 52n, { exitCode: '8' });
  panel.engine.containers = [];
  panel.engine.online = true;
  await next(value => value.dockerAvailable && value.containers.length === 0);

  const { runs, gaps } = await getHistory(t, panel.url);
  assert.equal(gaps.length, 1);
  assert.deepEqual(runs.map(run => [run.startedAt, run.exitCode]), [
    [new Date(Number(firstRetained / 1_000_000n)).toISOString(), 8],
    [startedAt, null],
  ]);
});
test('HTTP preserves surviving completion events with an unknown start after a history gap', { timeout: 10_000 }, async t => {
  const startedAt = new Date(Date.now() - 20_000).toISOString();
  const running = { ...container, State: { Status: 'running', StartedAt: startedAt } };
  const unchangedId = 'c'.repeat(64);
  const unchanged = { ...running, Id: unchangedId, Name: '/demo-cache-1' };
  const panel = await setup(t, [running, { ...running, Id: removedId, Name: '/demo-worker-1' }, unchanged]);
  const next = await updates(t, panel.url);
  const initial = await next(value => value.dockerAvailable && value.containers.length === 3);
  await panel.emit('rename');
  await next(value => value.containerListUpdatedAt !== initial.containerListUpdatedAt);
  panel.disconnect();
  await next(value => !value.dockerAvailable);

  const first = BigInt(Date.now()) * 1_000_000n;
  const worker = { name: 'demo-worker-1', 'com.docker.compose.project': 'demo' };
  panel.queueHistory('die', first + 1n, { exitCode: '3' });
  panel.queueHistory('start', first + 2n);
  panel.queueEvent('container', 'die', first + 3n, { ...worker, exitCode: '4' }, removedId);
  panel.queueEvent('container', 'start', first + 4n, worker, removedId);
  for (let index = 5n; index < 257n; index++) panel.queueEvent('image', 'pull', first + index);
  panel.queueHistory('oom', first + 257n);
  panel.queueHistory('die', first + 258n, { exitCode: '137' });
  panel.queueEvent('container', 'die', first + 259n, { ...worker, exitCode: '8' }, removedId);
  panel.queueEvent('container', 'oom', first + 260n, { name: 'demo-cache-1' }, unchangedId);
  panel.engine.containers = [unchanged];
  panel.engine.online = true;
  await next(value => value.dockerAvailable && value.containers.length === 1);

  panel.engine.containers = [];
  const live = BigInt(Date.now()) * 1_000_000n;
  panel.queueEvent('container', 'die', live, { name: 'demo-cache-1', exitCode: '137' }, unchangedId);
  const { runs, gaps } = await waitForHistory(t, panel.url, value => value.runs.some(run => run.containerId === unchangedId));
  assert.equal(gaps.length, 1);
  assert.deepEqual(runs.map(run => [run.containerId, run.startedAt, run.finishedAtEstimated, run.exitCode, run.oomKilled]), [
    [unchangedId, startedAt, false, 137, true],
    [removedId, null, false, 8, false],
    [id, null, false, 137, true],
  ]);
});