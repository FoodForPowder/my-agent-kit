import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { promisify } from 'node:util';
import type { Container, PublishedPort, Resources } from './api.ts';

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
  const percent = /^(\d+(?:\.\d+)?)%$/.exec(cpu);
  const size = /^(\d+(?:\.\d+)?)([A-Za-z]+)(?:\s*\/|$)/.exec(memory);
  const unit = size && bytesPerUnit[size[2]];
  return {
    cpuPercent: percent ? Number(percent[1]) : null,
    memoryMiB: size && unit ? Number(size[1]) * unit / 2 ** 20 : null,
  };
}

export async function openDocker(
  signal: AbortSignal,
  command: DockerCommand = { executable: 'docker', args: [] },
) {
  const baseArgs = [...command.args, '--context', CONTEXT];
  const options = { env: command.env, windowsHide: true, signal };
  async function run(...args: string[]) {
    const { stdout } = await exec(command.executable, [...baseArgs, ...args], {
      ...options, timeout: 10_000, maxBuffer: 8 * 1024 * 1024,
    });
    return stdout;
  }

  const endpoint = await run('context', 'inspect', CONTEXT, '--format', '{{.Endpoints.docker.Host}}');
  if (endpoint.trim() !== LOCAL_ENDPOINT) throw new Error(`Docker context ${CONTEXT} must use ${LOCAL_ENDPOINT}`);

  return {
    async list(): Promise<Container[]> {
      const ids = (await run('container', 'ls', '--all', '--no-trunc', '--format', '{{.ID}}',
        '--filter', 'status=running', '--filter', 'status=paused', '--filter', 'status=restarting')).trim();
      const containers: Container[] = [];
      const activeIds = ids ? ids.split(/\r?\n/) : [];
      // Keep each inspect command below the Windows command line limit.
      for (let offset = 0; offset < activeIds.length; offset += 100) {
        const inspections: Inspection[] = JSON.parse(await run('inspect', '--type', 'container', ...activeIds.slice(offset, offset + 100)));
        for (const inspection of inspections) {
          const state = inspection.State.Status;
          if (state !== 'running' && state !== 'paused' && state !== 'restarting') continue;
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
      const output = (await run('stats', '--no-stream', '--no-trunc', '--format', 'json')).trim();
      const measurements = new Map<string, Resources>();
      for (const line of output ? output.split(/\r?\n/) : []) {
        const row: { Container: string; CPUPerc: string; MemUsage: string } = JSON.parse(line);
        measurements.set(row.Container, parseResources(row.CPUPerc, row.MemUsage));
      }
      return measurements;
    },

    async watch(since: string, refresh: () => void): Promise<void> {
      const events = spawn(command.executable, [...baseArgs, 'events', '--since', since, '--filter',
        'type=container', '--format', 'json'], { ...options, stdio: ['ignore', 'pipe', 'ignore'] });
      events.stdout.on('data', refresh);
      await once(events, 'close');
    },
  };
}
