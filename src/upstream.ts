import { MemberConfig } from './types';

/**
 * Fake service process used by the gateway. It is intentionally kept free of
 * any project imports so that failure fixtures (crash loops, slow starts) live
 * entirely in the child process.
 *
 * Protocol
 *  - argv[2] is the path of a JSON config file written by the gateway.
 *  - Reads config exactly once at boot (version, groups, port).
 *  - Prints `{"event":"ready","pid":..,"version":..}` on stdout once listening.
 *  - If `failBeforeReady` is set, prints `{"event":"failed",...}` and exits 1
 *    instead of listening (fixture for a replica that cannot start).
 *  - GET /health     -> 200 when ready
 *  - POST /shutdown  -> begin draining; stop accepting and exit after drainDelayMs
 *  - SIGTERM/SIGINT  -> same as /shutdown
 *  - GET /           -> {replicaId, memberId, version, groups, pid, boot}
 */

const cfgPath = process.argv[2];
if (!cfgPath) {
  console.error('upstream: missing config path');
  process.exit(2);
}

const fs = require('node:fs') as typeof import('node:fs');
const http = require('node:http') as typeof import('node:http');

let cfg: MemberConfig;
try {
  cfg = JSON.parse(fs.readFileSync(cfgPath, 'utf8')) as MemberConfig;
} catch (err) {
  console.error('upstream: bad config', (err as Error).message);
  process.exit(2);
}

const bootAt = Date.now();

function emit(obj: unknown): void {
  try {
    process.stdout.write(JSON.stringify(obj) + '\n');
  } catch {
    /* ignore broken pipe */
  }
}

if (cfg.failBeforeReady) {
  emit({ event: 'failed', reason: cfg.failReason ?? 'scripted failure', pid: process.pid });
  setTimeout(() => process.exit(1), 10);
} else {
  const startDelay = Math.max(0, cfg.startDelayMs || 0);
  setTimeout(() => {
    const server = http.createServer((req, res) => {
      if (req.url === '/health') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: true, version: cfg.version, state: 'ready' }));
        return;
      }
      if (req.url === '/shutdown' && req.method === 'POST') {
        res.writeHead(202, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: true, draining: true }));
        beginDrain();
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(
        JSON.stringify({
          replicaId: cfg.replicaId,
          memberId: cfg.memberId,
          serviceName: cfg.serviceName,
          version: cfg.version,
          groups: cfg.groups,
          pid: process.pid,
          boot: bootAt,
        }),
      );
    });

    server.on('error', (err) => {
      emit({ event: 'failed', reason: `listen error: ${err.message}`, pid: process.pid });
      process.exit(1);
    });

    server.listen(cfg.listenPort!, '127.0.0.1', () => {
      emit({ event: 'ready', pid: process.pid, version: cfg.version, memberId: cfg.memberId });
    });

    let draining = false;
    function beginDrain(): void {
      if (draining) return;
      draining = true;
      emit({ event: 'draining', pid: process.pid });
      server.close(() => process.exit(0));
      // In-flight requests are allowed to finish; force-exit once drained.
      const delay = Math.max(0, cfg.drainDelayMs || 0);
      if (delay > 0) setTimeout(() => process.exit(0), delay);
      else setTimeout(() => process.exit(0), 50);
      // Stop accepting new connections right away.
      server.closeIdleConnections?.();
    }

    process.on('SIGTERM', beginDrain);
    process.on('SIGINT', beginDrain);

    // If nobody ever drains us (e.g. gateway killed), linger until parent death.
    const parent = process.ppid;
    setInterval(() => {
      try {
        process.kill(parent, 0);
      } catch {
        process.exit(0);
      }
    }, 500).unref();
  }, startDelay);
}
