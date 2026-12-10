const [contextFlag, context, ...args] = process.argv.slice(2);
if (contextFlag !== '--context' || context !== 'desktop-linux') process.exit(1);

const engine = process.env.FIXTURE_ENGINE;
if (args[0] === 'events') {
  const response = await fetch(`${engine}/events`);
  if (!response.ok) process.exit(1);
  for await (const chunk of response.body) process.stdout.write(chunk);
} else if (args[0] === 'context' && args[1] === 'inspect') {
  console.log('npipe:////./pipe/dockerDesktopLinuxEngine');
} else {
  const command = args[0] === 'container' ? args[1] : args[0];
  const response = await fetch(`${engine}/${command}`);
  if (!response.ok) process.exit(1);
  process.stdout.write(await response.text());
}
