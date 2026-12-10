import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer, type ServerResponse } from 'node:http';
import { fileURLToPath } from 'node:url';
import { test, type TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { startCollector } from '../src/collector.ts';
import { openDocker } from '../src/docker.ts';
import type { Snapshot } from '../src/api.ts';

const id = 'a'.repeat(64);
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

async function setup(t: TestContext, initialContainers = [container], initiallyOnline = true) {
  const engine = { containers: initialContainers, online: initiallyOnline, cpu: '2.10%', memory: '85MiB / 4GiB' };
  const listeners = new Set<ServerResponse>();
  const fixture = createServer((request, response) => {
    if (!engine.online) {
      response.writeHead(503).end();
      return;
    }
    switch (request.url) {
      case '/ls': response.end(engine.containers.map(item => `${item.Id}\n`).join('')); break;
      case '/inspect': response.end(JSON.stringify(engine.containers)); break;
      case '/stats':
        response.end(JSON.stringify({ Container: id, CPUPerc: engine.cpu, MemUsage: engine.memory }) + '\n');
        break;
      case '/events':
        response.writeHead(200).flushHeaders();
        listeners.add(response);
        response.on('close', () => listeners.delete(response));
        break;
      default: response.writeHead(404).end();
    }
  }).listen(0, '127.0.0.1');
  await once(fixture, 'listening');
  t.after(() => { fixture.closeAllConnections(); fixture.close(); });
  const address = fixture.address();
  assert(address && typeof address !== 'string');
  const panel = await startCollector({
    port: 0,
    connect: signal => openDocker(signal, {
      executable: process.execPath,
      args: [fileURLToPath(new URL('./docker-fixture.mjs', import.meta.url))],
      env: { ...process.env, FIXTURE_ENGINE: `http://127.0.0.1:${address.port}` },
    }),
  });
  t.after(() => panel.close());
  return {
    url: `http://127.0.0.1:${panel.port}`,
    engine,
    async emit(action: string) {
      while (listeners.size === 0) await delay(20, undefined, { signal: t.signal });
      for (const listener of listeners) listener.write(JSON.stringify({ Action: action, id }) + '\n');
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
  assert.deepEqual(await next(() => true), { dockerAvailable: false, updatedAt: null, containers: [] });

  engine.online = true;
  await next(value => value.dockerAvailable && value.containers.length === 0);
  engine.containers = [container];
  await emit('start');
  const current = await next(value => value.dockerAvailable && value.containers.length === 1);

  disconnect();
  const stale = await next(value => !value.dockerAvailable);
  assert.equal(stale.updatedAt, current.updatedAt);
  assert.equal(stale.containers[0]?.container.id, id);
  assert.equal(stale.containers[0]?.resources, null);

  engine.containers = [];
  engine.online = true;
  await next(value => value.dockerAvailable && value.containers.length === 0);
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

  engine.cpu = '--';
  engine.memory = '--';
  const missing = await next(value => value.containers[0]?.resources?.cpuPercent === null);
  assert.deepEqual(missing.containers[0].resources, { cpuPercent: null, memoryMiB: null });
});
