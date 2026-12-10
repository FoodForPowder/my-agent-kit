export type ContainerState = 'running' | 'paused' | 'restarting';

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
  updatedAt: string | null;
  containers: { container: Container; resources: Resources | null }[];
}

export const SNAPSHOT_PATH = '/api/containers';
