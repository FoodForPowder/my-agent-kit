export const ACTIVE_STATES = ['running', 'paused', 'restarting'] as const;
export type ContainerState = typeof ACTIVE_STATES[number];

export interface PublishedPort {
  address: string;
  protocol: string;
  hostPort: number;
  containerPort: number;
}

export interface Container {
  id: string;
  name: string;
  project: string | null;
  state: ContainerState;
  ports: PublishedPort[];
}

export interface Resources {
  cpuPercent: number | null;
  memoryMiB: number | null;
}

export interface Snapshot {
  dockerAvailable: boolean;
  containerListUpdatedAt: string | null;
  stoppingContainerIds: string[];
  containers: { container: Container; resources: Resources | null }[];
}

export const SNAPSHOT_PATH = '/api/containers';

export function containerStopPath(id: string): string {
  return `${SNAPSHOT_PATH}/${id}/stop`;
}

const stopPath = new RegExp(`^${containerStopPath('([0-9a-f]{64})')}$`);

export function containerIdFromStopPath(path: string | undefined): string | undefined {
  return path === undefined ? undefined : stopPath.exec(path)?.[1];
}

export interface CompletedRun {
  containerId: string;
  name: string;
  project: string | null;
  startedAt: string | null;
  finishedAt: string;
  finishedAtEstimated: boolean;
  exitCode: number | null;
  oomKilled: boolean;
}

export interface HistoryGap {
  startedAt: string;
  finishedAt: string;
}

export interface History {
  runs: CompletedRun[];
  gaps: HistoryGap[];
}

export const HISTORY_PATH = '/api/history';
