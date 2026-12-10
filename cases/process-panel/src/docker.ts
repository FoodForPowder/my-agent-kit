import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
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

interface Inspection {
  Id: string;
  Name: string;
  State: { Status: string };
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
  const options = { env: command.env, windowsHide: true, signal };
  async function run(args: string[], timeout = 10_000) {
    const { stdout } = await exec(command.executable, [...command.args, ...args], {
      ...options, timeout, maxBuffer: 8 * 1024 * 1024,
    });
    return stdout;
  }

  const endpoint = (await run(['--context', CONTEXT, 'context', 'inspect', CONTEXT,
    '--format', '{{.Endpoints.docker.Host}}'])).trim();
  if (endpoint !== LOCAL_ENDPOINT) throw new Error(`Docker context ${CONTEXT} must use ${LOCAL_ENDPOINT}`);
  const host = ['--host', endpoint];
  const runLocal = (args: string[], timeout?: number) => run([...host, ...args], timeout);

  async function inspect(ids: string[]): Promise<Inspection[]> {
    const output = await runLocal(['inspect', '--type', 'container', ...ids]).catch((error: unknown) => {
      // Docker returns successful inspections even when a listed container disappears.
      if (missingContainers(error)) return error.stdout;
      throw error;
    });
    return JSON.parse(output);
  }

  return {
    async list(): Promise<Container[]> {
      const ids = (await runLocal(['container', 'ls', '--all', '--no-trunc', '--format', '{{.ID}}',
        ...ACTIVE_STATES.flatMap(state => ['--filter', `status=${state}`])])).trim();
      const containers: Container[] = [];
      const activeIds = ids ? ids.split(/\r?\n/) : [];
      // Keep each inspect command below the Windows command line limit.
      for (let offset = 0; offset < activeIds.length; offset += 100) {
        const inspections = await inspect(activeIds.slice(offset, offset + 100));
        for (const inspection of inspections) {
          const state = inspection.State.Status;
          if (!isActive(state)) continue;
          containers.push({
            id: inspection.Id,
            name: inspection.Name.replace(/^\//, ''),
            project: inspection.Config.Labels?.['com.docker.compose.project'] || null,
            state,
            ports: publishedPorts(inspection),
          });
        }
      }
      return containers;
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

    async watch(since: string, refresh: () => void): Promise<void> {
      const events = spawn(command.executable, [...command.args, ...host, 'events', '--since', since,
        '--filter', 'type=container', '--filter', 'type=network', '--format', 'json'],
      { ...options, stdio: ['ignore', 'pipe', 'ignore'] });
      events.stdout.on('data', refresh);
      await once(events, 'close');
    },
  };
}
