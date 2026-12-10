import { SNAPSHOT_PATH, type ContainerState, type PublishedPort, type Snapshot } from './api.ts';

const portSearch = document.querySelector<HTMLInputElement>('#port-search')!;
const status = document.querySelector<HTMLElement>('#status')!;
const scrollArea = document.querySelector<HTMLElement>('#table-area')!;
const table = document.querySelector<HTMLTableElement>('#containers')!;
const numbers = new Intl.NumberFormat('ru-RU', { maximumFractionDigits: 2 });
const dates = new Intl.DateTimeFormat('ru-RU', { dateStyle: 'short', timeStyle: 'medium' });
const states: Record<ContainerState, string> = {
  running: 'Работает', paused: 'На паузе', restarting: 'Перезапускается',
};
let snapshot: Snapshot | undefined;
let collectorConnected = false;

function publishedPort(port: PublishedPort): string {
  const address = port.address.includes(':') ? `[${port.address}]` : port.address;
  return `${address}:${port.hostPort} ${port.protocol.toUpperCase()}, порт контейнера ${port.containerPort}`;
}

function measurement(value: number | null | undefined, unit: string): string {
  return value == null ? 'Нет данных' : `${numbers.format(value)} ${unit}`;
}

function render() {
  const query = portSearch.value.trim();
  const items = snapshot?.containers ?? [];
  const visible = items.filter(({ container }) => !query || container.ports.some(port => String(port.hostPort) === query));
  let message = '';
  if (!collectorConnected) message = 'Связь со сборщиком потеряна';
  else if (!snapshot?.dockerAvailable) message = 'Docker недоступен';
  else if (!items.length) message = 'Нет запущенных контейнеров';
  else if (!visible.length) message = 'Контейнеры с этим портом не найдены';
  if ((!collectorConnected || !snapshot?.dockerAvailable) && snapshot?.containerListUpdatedAt) {
    message += `. Последнее состояние на ${dates.format(new Date(snapshot.containerListUpdatedAt))}.`;
  }
  if (status.textContent !== message) status.textContent = message;
  status.hidden = !message;
  scrollArea.hidden = !visible.length;

  const groups = new Map<string | null, typeof items>();
  for (const item of visible) {
    const project = item.container.project;
    if (!groups.has(project)) groups.set(project, []);
    groups.get(project)!.push(item);
  }

  const bodies: HTMLTableSectionElement[] = [];
  const projects = [...groups.keys()].sort((first, second) => {
    if (first === null) return 1;
    if (second === null) return -1;
    return first.localeCompare(second);
  });
  for (const project of projects) {
    const body = document.createElement('tbody');
    const label = project ?? 'Без проекта';
    body.setAttribute('aria-label', label);
    body.classList.toggle('without-project', project === null);
    const heading = document.createElement('th');
    heading.scope = 'rowgroup';
    heading.colSpan = 5;
    heading.textContent = label;
    body.insertRow().append(heading);

    const group = groups.get(project)!;
    group.sort((first, second) => first.container.name.localeCompare(second.container.name));
    for (const { container, resources } of group) {
      const row = body.insertRow();
      const name = document.createElement('th');
      name.scope = 'row';
      name.textContent = container.name;
      row.append(name);

      const state = document.createElement('span');
      state.className = 'state';
      state.dataset.state = container.state;
      state.textContent = states[container.state];
      row.insertCell().append(state);

      const ports = row.insertCell();
      ports.className = 'ports';
      if (!container.ports.length) ports.textContent = '—';
      for (const port of container.ports) {
        const line = document.createElement('div');
        line.textContent = publishedPort(port);
        ports.append(line);
      }

      row.insertCell().textContent = measurement(collectorConnected ? resources?.cpuPercent : null, '%');
      row.insertCell().textContent = measurement(collectorConnected ? resources?.memoryMiB : null, 'МиБ');
    }
    bodies.push(body);
  }
  table.replaceChildren(table.tHead!, ...bodies);
}

portSearch.addEventListener('input', render);
const events = new EventSource(SNAPSHOT_PATH);
events.onmessage = event => {
  snapshot = JSON.parse(event.data);
  collectorConnected = true;
  render();
};
events.onerror = () => {
  collectorConnected = false;
  render();
};
