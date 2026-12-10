import {
  containerStopPath, HISTORY_PATH, SNAPSHOT_PATH, type Container, type ContainerState, type History,
  type PublishedPort, type Snapshot,
} from './api.ts';

const portSearch = document.querySelector<HTMLInputElement>('#port-search')!;
const status = document.querySelector<HTMLElement>('#status')!;
const stopError = document.querySelector<HTMLElement>('#stop-error')!;
const scrollArea = document.querySelector<HTMLElement>('#table-area')!;
const table = document.querySelector<HTMLTableElement>('#containers')!;
const numbers = new Intl.NumberFormat('ru-RU', { maximumFractionDigits: 2 });
const dates = new Intl.DateTimeFormat('ru-RU', { dateStyle: 'short', timeStyle: 'medium' });
const historyDates = new Intl.DateTimeFormat('ru-RU', {
  year: 'numeric', month: '2-digit', day: '2-digit',
  hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3,
});
const historyPage = window.location.pathname === '/history';
const historyStatus = document.querySelector<HTMLElement>('#history-status')!;
const historyConnection = document.querySelector<HTMLElement>('#history-connection')!;
const historyArea = document.querySelector<HTMLElement>('#history-table-area')!;
const historyRows = document.querySelector<HTMLTableSectionElement>('#history-runs tbody')!;
const gapSection = document.querySelector<HTMLElement>('#history-gaps')!;
const gapList = gapSection.querySelector('ul')!;
const states: Record<ContainerState, string> = {
  running: 'Работает', paused: 'На паузе', restarting: 'Перезапускается',
};
let snapshot: Snapshot | undefined;
let collectorConnected = false;
const requestedStops = new Set<string>();

function isStopping(id: string): boolean {
  return requestedStops.has(id) || snapshot?.stoppingContainerIds.includes(id) === true;
}

function canStop(id: string): boolean {
  return collectorConnected && snapshot?.dockerAvailable === true && !isStopping(id);
}

async function stop(container: Container) {
  const { id, name } = container;
  if (!canStop(id)) return;
  requestedStops.add(id);
  stopError.hidden = true;
  stopError.textContent = '';
  render();
  try {
    const response = await fetch(containerStopPath(id), { method: 'POST' });
    if (!response.ok && response.status !== 409) throw new Error('Stop was not confirmed');
  } catch {
    stopError.hidden = false;
    stopError.textContent = `Не удалось подтвердить остановку контейнера «${name}».`;
  } finally {
    requestedStops.delete(id);
    render();
  }
}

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

  const focusedId = document.activeElement?.getAttribute('data-stop-id');
  let restoreFocus: HTMLButtonElement | undefined;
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
    heading.colSpan = table.tHead!.rows[0].cells.length;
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
      const stopping = isStopping(container.id);
      state.dataset.state = stopping ? 'stopping' : container.state;
      state.textContent = stopping ? 'Останавливается' : states[container.state];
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

      const button = document.createElement('button');
      button.type = 'button';
      button.className = 'stop-button';
      button.dataset.stopId = container.id;
      button.textContent = 'Остановить';
      button.setAttribute('aria-label', `Остановить ${container.name}`);
      button.disabled = !canStop(container.id);
      button.addEventListener('click', () => void stop(container));
      row.insertCell().append(button);
      if (focusedId === container.id && !button.disabled) restoreFocus = button;
    }
    bodies.push(body);
  }
  table.replaceChildren(table.tHead!, ...bodies);
  restoreFocus?.focus({ preventScroll: true });
}

function renderHistory(history: History) {
  historyStatus.textContent = history.runs.length ? '' : 'Нет завершившихся запусков';
  historyStatus.hidden = history.runs.length > 0;
  historyArea.hidden = history.runs.length === 0;
  historyRows.replaceChildren();
  for (const run of history.runs) {
    const row = historyRows.insertRow();
    row.insertCell().textContent = run.project ?? 'Без проекта';

    const name = document.createElement('th');
    name.scope = 'row';
    name.textContent = run.name;
    row.append(name);

    row.insertCell().textContent = run.startedAt ? historyDates.format(new Date(run.startedAt)) : 'Неизвестно';
    const finished = historyDates.format(new Date(run.finishedAt));
    row.insertCell().textContent = run.finishedAtEstimated ? `До ${finished}` : finished;
    const result = run.exitCode === null ? 'Результат неизвестен' : `Код выхода ${run.exitCode}`;
    row.insertCell().textContent = run.oomKilled ? `${result}, нехватка памяти` : result;
  }

  gapSection.hidden = history.gaps.length === 0;
  gapList.replaceChildren();
  for (const gap of history.gaps) {
    const item = document.createElement('li');
    const start = historyDates.format(new Date(gap.startedAt));
    const end = historyDates.format(new Date(gap.finishedAt));
    item.textContent = `С ${start} по ${end}`;
    gapList.append(item);
  }
}

function renderHistoryConnection() {
  let message = '';
  if (!collectorConnected) message = 'Связь со сборщиком потеряна';
  else if (!snapshot?.dockerAvailable) message = 'Docker недоступен';
  if (message && snapshot?.containerListUpdatedAt) {
    message += `. Последнее состояние на ${dates.format(new Date(snapshot.containerListUpdatedAt))}.`;
  }
  historyConnection.hidden = !message;
  if (historyConnection.textContent !== message) historyConnection.textContent = message;
}

let loadingHistory = false;
let historyRefreshPending = false;
async function loadHistory() {
  historyRefreshPending = true;
  if (loadingHistory) return;
  loadingHistory = true;
  while (historyRefreshPending) {
    historyRefreshPending = false;
    try {
      const response = await fetch(HISTORY_PATH);
      if (!response.ok) throw new Error('History request failed');
      renderHistory(await response.json());
    } catch {
      historyStatus.textContent = 'Не удалось обновить историю';
      historyStatus.hidden = false;
    }
  }
  loadingHistory = false;
}

if (historyPage) {
  document.title = 'История — Панель мониторинга проектов';
  document.querySelector('nav [aria-current]')?.removeAttribute('aria-current');
  document.querySelector('nav [href="/history"]')?.setAttribute('aria-current', 'page');
  document.querySelector<HTMLElement>('#container-page')!.hidden = true;
  document.querySelector<HTMLElement>('#history-page')!.hidden = false;
  void loadHistory();
  setInterval(loadHistory, 30_000);
} else {
  portSearch.addEventListener('input', render);
}

const events = new EventSource(SNAPSHOT_PATH);
events.onmessage = event => {
  const previous = snapshot;
  const wasConnected = collectorConnected;
  snapshot = JSON.parse(event.data) as Snapshot;
  collectorConnected = true;
  if (!historyPage) {
    render();
    return;
  }
  renderHistoryConnection();
  if (!wasConnected || snapshot.containerListUpdatedAt !== previous?.containerListUpdatedAt
    || snapshot.dockerAvailable !== previous?.dockerAvailable) void loadHistory();
};
events.onerror = () => {
  collectorConnected = false;
  if (historyPage) renderHistoryConnection();
  else render();
};
