import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';
import { ACTIVE_STATES, type Container, type ContainerState, type PublishedPort, type Resources } from './api.ts';

const CONTEXT = 'desktop-linux';
const LOCAL_ENDPOINT = 'npipe:////./pipe/dockerDesktopLinuxEngine';
const exec = promisify(execFile);

interface DockerCommand {
  executable: string;
  args: string[];
  env?: NodeJS.ProcessEnv;
}

export interface DockerEvent {
  type: string;
  action: string;
  actorId: string;
  timeNano: bigint;
  key: string;
  attributes: Record<string, string>;
}

export function eventTimestamp(nanos: bigint): string {
  return `${nanos / 1_000_000_000n}.${String(nanos % 1_000_000_000n).padStart(9, '0')}`;
}

function parseEvent(line: string): DockerEvent {
  const { Type, Action, Actor, timeNano } = JSON.parse(line, (key, value, context?: { source: string }) =>
    key === 'timeNano' ? BigInt(context?.source ?? value) : value);
  if (typeof timeNano !== 'bigint') throw new Error('Docker event has no precise timestamp');
  const actorId = Actor?.ID ?? '';
  return { type: Type, action: Action, actorId, timeNano,
    key: JSON.stringify([Type, Action, actorId]), attributes: Actor?.Attributes ?? {} };
}

export interface ObservedContainer {
  container: Container;
  startedAt: bigint | null;
}

function inspectTimestamp(value: string | undefined): bigint | null {
  const match = /^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(?:\.(\d{1,9}))?Z$/.exec(value ?? '');
  if (!match) return null;
  const milliseconds = Date.parse(`${match[1]}Z`);
  if (!Number.isFinite(milliseconds) || milliseconds <= 0) return null;
  return BigInt(milliseconds) * 1_000_000n + BigInt((match[2] ?? '').padEnd(9, '0'));
}

interface Inspection {
  Id: string;
  Name: string;
  State: { Status: string; StartedAt?: string };
  Config: { Labels: Record<string, string> | null };
  NetworkSettings: { Ports: Record<string, { HostIp: string; HostPort: string }[] | null> | null };
}

function isActive(state: string): state is ContainerState {
  return ACTIVE_STATES.some(active => active === state);
}

function publishedPorts(inspection: Inspection): PublishedPort[] {
  return Object.entries(inspection.NetworkSettings.Ports ?? {}).flatMap(([port, bindings]) => {
    const [containerPort, protocol] = port.split('/');
    return (bindings ?? []).filter(binding => binding.HostPort).map(binding => ({
      address: binding.HostIp,
      protocol,
      hostPort: Number(binding.HostPort),
      containerPort: Number(containerPort),
    }));
  });
}

const bytesPerUnit: Readonly<Record<string, number>> = {
  B: 1, kB: 1e3, KB: 1e3, MB: 1e6, GB: 1e9, TB: 1e12, PB: 1e15, EB: 1e18,
  KiB: 2 ** 10, MiB: 2 ** 20, GiB: 2 ** 30, TiB: 2 ** 40, PiB: 2 ** 50, EiB: 2 ** 60,
};

function parseResources(cpu: string, memory: string): Resources {
  // The Linux CLI formats an empty stats object as zero CPU and zero memory limit.
  if (cpu === '0.00%' && memory === '0B / 0B') return { cpuPercent: null, memoryMiB: null };
  const percent = /^(\d+(?:\.\d+)?)%$/.exec(cpu);
  const size = /^(\d+(?:\.\d+)?)([A-Za-z]+)(?:\s*\/|$)/.exec(memory);
  const unit = size && bytesPerUnit[size[2]];
  return {
    cpuPercent: percent ? Number(percent[1]) : null,
    memoryMiB: size && unit ? Number(size[1]) * unit / 2 ** 20 : null,
  };
}

function missingContainers(error: unknown): error is Error & { stdout: string; stderr: string } {
  return error instanceof Error && 'stdout' in error && typeof error.stdout === 'string'
    && 'stderr' in error && typeof error.stderr === 'string'
    && error.stderr.trim().split(/\r?\n/).every(line => /^Error response from daemon: No such container: [0-9a-f]{64}$/.test(line));
}

export async function openDocker(
  signal: AbortSignal,
  command: DockerCommand = { executable: 'docker', args: [] },
) {
  const options = { env: command.env, windowsHide: true };
  async function run(args: string[], timeout = 10_000, commandSignal = signal) {
    const { stdout } = await exec(command.executable, [...command.args, ...args], {
      ...options, signal: commandSignal, timeout, maxBuffer: 8 * 1024 * 1024,
    });
    return stdout;
  }

  const endpoint = (await run(['--context', CONTEXT, 'context', 'inspect', CONTEXT,
    '--format', '{{.Endpoints.docker.Host}}'])).trim();
  if (endpoint !== LOCAL_ENDPOINT) throw new Error(`Docker context ${CONTEXT} must use ${LOCAL_ENDPOINT}`);
  const host = ['--host', endpoint];
  const runLocal = (args: string[], timeout?: number, commandSignal?: AbortSignal) =>
    run([...host, ...args], timeout, commandSignal);

  async function inspect(ids: string[], commandSignal?: AbortSignal): Promise<Inspection[]> {
    const args = ['inspect', '--type', 'container', ...ids];
    const output = await runLocal(args, undefined, commandSignal).catch((error: unknown) => {
      // Docker returns successful inspections even when a listed container disappears.
      if (missingContainers(error)) return error.stdout;
      throw error;
    });
    return JSON.parse(output);
  }

  return {
    async list(): Promise<ObservedContainer[]> {
      const ids = (await runLocal(['container', 'ls', '--all', '--no-trunc', '--format', '{{.ID}}',
        ...ACTIVE_STATES.flatMap(state => ['--filter', `status=${state}`])])).trim();
      const containers: ObservedContainer[] = [];
      const activeIds = ids ? ids.split(/\r?\n/) : [];
      // Keep each inspect command below the Windows command line limit.
      for (let offset = 0; offset < activeIds.length; offset += 100) {
        const inspections = await inspect(activeIds.slice(offset, offset + 100));
        for (const inspection of inspections) {
          const state = inspection.State.Status;
          if (!isActive(state)) continue;
          containers.push({
            startedAt: inspectTimestamp(inspection.State.StartedAt),
            container: {
              id: inspection.Id,
              name: inspection.Name.replace(/^\//, ''),
              project: inspection.Config.Labels?.['com.docker.compose.project'] || null,
              state,
              ports: publishedPorts(inspection),
            },
          });
        }
      }
      return containers;
    },

    async stop(id: string, operationSignal: AbortSignal): Promise<boolean> {
      const [target] = await inspect([id], operationSignal);
      // Docker can resolve a missing ID as a name. Check the inspected identity.
      if (target?.Id !== id || !isActive(target.State.Status)) return false;
      // The stop timeout belongs to Docker and can be longer than the observation timeout.
      await runLocal(['container', 'stop', id], 0, operationSignal);
      return true;
    },

    async stats(): Promise<Map<string, Resources>> {
      const output = (await runLocal(['stats', '--no-stream', '--no-trunc', '--format', 'json'], 4_000)).trim();
      const measurements = new Map<string, Resources>();
      for (const line of output ? output.split(/\r?\n/) : []) {
        const row: { Container: string; CPUPerc: string; MemUsage: string } = JSON.parse(line);
        measurements.set(row.Container, parseResources(row.CPUPerc, row.MemUsage));
      }
      return measurements;
    },

    async checkAvailability(): Promise<void> {
      await runLocal(['version', '--format', '{{.Server.Version}}'], 4_000);
    },

    async replay(since: string, until: string): Promise<DockerEvent[]> {
      const output = (await runLocal(['events', '--since', since, '--until', until, '--format', 'json'])).trim();
      return output ? output.split(/\r?\n/).map(parseEvent) : [];
    },

    async watch(since: string, receive: (event: DockerEvent) => void): Promise<void> {
      const events = spawn(command.executable, [...command.args, ...host, 'events', '--since', since, '--format', 'json'],
      { ...options, signal, stdio: ['ignore', 'pipe', 'ignore'] });
      const lines = createInterface({ input: events.stdout, crlfDelay: Infinity });
      await Promise.all([once(events, 'close'), (async () => {
        for await (const line of lines) {
          if (signal.aborted) break;
          receive(parseEvent(line));
        }
      })()]);
    },
  };
}
