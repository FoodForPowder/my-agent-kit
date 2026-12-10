import { execFileSync } from 'node:child_process';
import { mkdir, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { build } from 'esbuild';

if (process.platform !== 'win32') throw new Error('Build the Windows executable on Windows.');

const root = import.meta.dirname;
const output = join(root, 'dist');
const buildDir = join(output, '.build');
const main = join(buildDir, 'main.cjs');
const browser = join(buildDir, 'panel.js');
const config = join(buildDir, 'sea.json');

await mkdir(buildDir, { recursive: true });
await Promise.all([
  build({ entryPoints: [join(root, 'src/main.ts')], bundle: true, platform: 'node',
    target: 'node26', format: 'cjs', outfile: main }),
  build({ entryPoints: [join(root, 'src/panel.ts')], bundle: true, platform: 'browser',
    target: 'es2024', format: 'esm', outfile: browser }),
]);

await writeFile(config, JSON.stringify({
  main,
  output: join(output, 'process-panel.exe'),
  disableExperimentalSEAWarning: true,
  assets: {
    'index.html': join(root, 'src/index.html'),
    'panel.css': join(root, 'src/panel.css'),
    'panel.js': browser,
  },
}));
execFileSync(process.execPath, ['--build-sea', config], { stdio: 'inherit' });

execFileSync('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command', `
  $ErrorActionPreference = 'Stop'
  $shell = New-Object -ComObject WScript.Shell
  $shortcut = $shell.CreateShortcut((Join-Path $env:PROCESS_PANEL_OUTPUT 'Process Panel.lnk'))
  $shortcut.TargetPath = Join-Path $env:PROCESS_PANEL_OUTPUT 'process-panel.exe'
  $shortcut.Arguments = 'start'
  $shortcut.WorkingDirectory = $env:PROCESS_PANEL_OUTPUT
  $shortcut.WindowStyle = 7
  $shortcut.Save()
`], { env: { ...process.env, PROCESS_PANEL_OUTPUT: output }, stdio: 'inherit', windowsHide: true });
