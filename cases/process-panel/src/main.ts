import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdir } from 'node:fs/promises';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { request } from 'node:http';
import { getRawAsset } from 'node:sea';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { CONTROL_HEADER, CONTROL_VERSION, PANEL_URL, PORT, SHUTDOWN_PATH, STATUS_PATH, startCollector } from './collector.ts';

const exec = promisify(execFile);

function control(method: 'GET' | 'POST', path: string): Promise<boolean> {
  return new Promise((resolve, reject) => {
    const call = request({
      host: '127.0.0.1', port: PORT, method, path, headers: { [CONTROL_HEADER]: CONTROL_VERSION },
    }, response => {
      response.resume();
      if (response.statusCode === 204 && response.headers[CONTROL_HEADER] === CONTROL_VERSION) resolve(true);
      else reject(new Error(`Порт ${PORT} занят другим приложением.`));
    });
    call.setTimeout(1_000, () => call.destroy(new Error(`Нет ответа на порту ${PORT}.`)));
    call.on('error', (error: NodeJS.ErrnoException) => {
      if (error.code === 'ECONNREFUSED') resolve(false);
      else reject(error);
    });
    call.end();
  });
}

async function start() {
  if (!await control('GET', STATUS_PATH)) {
    const collector = spawn(process.execPath, ['serve'], { detached: true, stdio: 'ignore', windowsHide: true });
    await once(collector, 'spawn');
    collector.unref();
    const deadline = Date.now() + 5_000;
    while (!await control('GET', STATUS_PATH)) {
      if (Date.now() >= deadline) throw new Error('Сборщик не запустился.');
      await delay(100);
    }
  }
  await exec('rundll32.exe', ['url.dll,FileProtocolHandler', PANEL_URL], { windowsHide: true });
}

function asset(name: string, contentType: string) {
  return { body: new Uint8Array(getRawAsset(name)), contentType };
}

async function main() {
  switch (process.argv[2] ?? 'start') {
    case 'start':
      await start();
      break;
    case 'stop':
      await control('POST', SHUTDOWN_PATH);
      break;
    case 'serve': {
      const appData = process.env.LOCALAPPDATA || join(homedir(), 'AppData', 'Local');
      const dataDirectory = join(appData, 'Process Panel');
      await mkdir(dataDirectory, { recursive: true });
      const page = asset('index.html', 'text/html; charset=utf-8');
      const collector = await startCollector({ historyPath: join(dataDirectory, 'history.sqlite'), assets: {
        '/': page,
        '/history': page,
        '/panel.js': asset('panel.js', 'text/javascript; charset=utf-8'),
        '/panel.css': asset('panel.css', 'text/css; charset=utf-8'),
      } });
      process.once('SIGINT', collector.close);
      process.once('SIGTERM', collector.close);
      break;
    }
    default:
      throw new Error('Команды: process-panel.exe [start | stop]');
  }
}

main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : error);
  process.exitCode = 1;
});
