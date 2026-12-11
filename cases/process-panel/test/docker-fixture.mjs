import { createInterface } from 'node:readline';
import { Readable } from 'node:stream';

const [targetFlag, target, ...args] = process.argv.slice(2);
const usesContext = targetFlag === '--context' && target === 'desktop-linux';
const endpoint = 'npipe:////./pipe/dockerDesktopLinuxEngine';
if (usesContext && args[0] === 'context' && args[1] === 'inspect') {
  console.log(endpoint);
  process.exit(0);
}
if (targetFlag !== '--host' || target !== endpoint) process.exit(1);

const engine = process.env.FIXTURE_ENGINE;
if (args[0] === 'events') {
  const url = new URL(`${engine}/events`);
  for (const name of ['since', 'until']) {
    const index = args.indexOf(`--${name}`);
    if (index >= 0) url.searchParams.set(name, args[index + 1]);
  }
  const response = await fetch(url);
  if (!response.ok) process.exit(1);
  const filters = args.filter((arg, index) => arg.startsWith('type=') && args[index - 1] === '--filter');
  const lines = createInterface({ input: Readable.fromWeb(response.body), crlfDelay: Infinity });
  for await (const line of lines) {
    if (!filters.length || filters.includes(`type=${JSON.parse(line).Type}`)) process.stdout.write(`${line}\n`);
  }
} else {
  const command = args[0] === 'container' ? args[1] : args[0];
  const url = new URL(`${engine}/${command}`);
  if (command === 'stop') {
    if (args[0] !== 'container' || args.length !== 3) process.exit(1);
    url.searchParams.set('id', args[2]);
  }
  if (command === 'inspect') {
    for (const id of args.slice(3)) url.searchParams.append('id', id);
  }
  const response = await fetch(url);
  const missing = response.headers.get('x-missing-container');
  if (missing) {
    process.stdout.write(await response.text());
    console.error(`Error response from daemon: No such container: ${missing}`);
    process.exitCode = 1;
  } else {
    if (!response.ok) process.exit(1);
    process.stdout.write(await response.text());
  }
}
