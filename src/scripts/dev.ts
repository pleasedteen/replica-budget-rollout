#!/usr/bin/env node
/**
 * Starts the gateway fixture and prints operator-friendly next steps.
 *
 *   node dist/scripts/dev.js [fixture-name]   # gateway | gateway-faults | gateway-wide
 *
 * The gateway stays in the foreground; Ctrl-C stops it and all its service
 * processes. Its runtime info and control SQLite live in ./.run/gateway.
 */
import * as fs from 'node:fs';
import * as path from 'node:path';
import { spawn } from 'node:child_process';

const root = path.resolve(__dirname, '..', '..');
const arg = process.argv[2] ?? 'gateway';
const fixtureName = arg.includes('.json') || arg.includes('/') ? arg : `${arg}.json`;
const configPath = path.isAbsolute(fixtureName) ? fixtureName : path.join(root, 'fixtures', fixtureName);
const stateDir = path.join(root, '.run', 'gateway');

if (!fs.existsSync(configPath)) {
  console.error(`fixture not found: ${configPath}`);
  console.error('available: gateway.json, gateway-faults.json, gateway-wide.json');
  process.exit(2);
}

// Wipe stale control state so an old release cannot confuse a fresh demo.
if (fs.existsSync(stateDir)) {
  fs.rmSync(stateDir, { recursive: true, force: true });
}
fs.mkdirSync(stateDir, { recursive: true });

const config = JSON.parse(fs.readFileSync(configPath, 'utf8')) as { listenPort: number };
const child = spawn(
  process.execPath,
  [path.join(root, 'dist', 'gateway.js'), '--config', configPath, '--state-dir', stateDir],
  { stdio: 'inherit', env: { ...process.env, NODE_NO_WARNINGS: '1' } },
);

child.on('exit', (code) => process.exit(code ?? 0));
for (const sig of ['SIGINT', 'SIGTERM'] as const) {
  process.on(sig, () => child.kill(sig));
}

const port = process.env.GATEWAY_PORT ?? config.listenPort;
setTimeout(() => {
  if (child.exitCode !== null) return;
  console.log('');
  console.log(`gateway is up on http://127.0.0.1:${port}  (state: .run/gateway)`);
  console.log('');
  console.log('Try:');
  console.log(`  node dist/cli.js status`);
  console.log(`  node dist/cli.js request --group api --count 3`);
  console.log(`  node dist/cli.js start --target v2 --batch 2 --min "api=2,web=2" --max-processes 5`);
  console.log(`  node dist/cli.js status`);
  console.log(`  node dist/cli.js rollback`);
  console.log('');
  console.log('Ctrl-C stops the gateway and every service process it owns.');
}, 1200);
