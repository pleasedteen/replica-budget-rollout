#!/usr/bin/env node
/**
 * Operator CLI. Every invocation is a short-lived process that talks to the
 * gateway over HTTP and to the shared SQLite state file. The process that
 * *drives* a release (start/resume/retry/rollback) holds a renewal lease so a
 * second operator cannot double-drive, and a replacement can take over after
 * the lease expires (or immediately with `takeover --force`).
 */
import * as fs from 'node:fs';
import * as path from 'node:path';
import { Engine } from './engine';
import { GatewayClient } from './gateway-client';
import { Store } from './store';
import { EventRow, ReleaseRow } from './types';
import { flagBool, flagNumber, flagString, formatError, parseArgs, parseGroupMins, randomId, sleep } from './util';

interface Ctx {
  store: Store;
  gw: GatewayClient;
  engine: Engine;
  stateDir: string;
}

function loadRuntime(stateDir: string): { port: number; pid: number; bootId: string } {
  const file = path.join(stateDir, 'gateway.runtime.json');
  if (!fs.existsSync(file)) throw new Error(`gateway runtime file not found: ${file} (is the gateway running?)`);
  return JSON.parse(fs.readFileSync(file, 'utf8'));
}

function openCtx(flags: Record<string, string | true>, opts: { quiet?: boolean } = {}): Ctx {
  const stateDir = path.resolve(flagString(flags, 'state-dir') ?? process.env.GATEWAY_STATE_DIR ?? './.run/gateway');
  const runtime = loadRuntime(stateDir);
  const store = new Store(path.join(stateDir, 'control.sqlite'));
  const gw = new GatewayClient(`http://127.0.0.1:${runtime.port}`);
  const engine = new Engine(store, gw, { quiet: opts.quiet ?? false });
  return { store, gw, engine, stateDir };
}

const LEASE_TTL_MS = 4000;

async function withLease(
  ctx: Ctx,
  fn: () => Promise<void>,
  opts: { waitMs?: number; force?: boolean } = {},
): Promise<void> {
  const owner = randomId('ctl');
  const deadline = Date.now() + (opts.waitMs ?? 0);
  let acquired = ctx.store.acquireLease(owner, LEASE_TTL_MS);
  while (!acquired && !opts.force && Date.now() < deadline) {
    await sleep(100);
    acquired = ctx.store.acquireLease(owner, LEASE_TTL_MS);
  }
  if (!acquired && opts.force) {
    // Steal the lease: the previous control is presumed dead (SIGKILL, machine
    // glitch). Its drive loop stops renewing and any in-flight HTTP call is
    // harmless because the new driver reconciles from the gateway snapshot.
    ctx.store.forceLease(owner, LEASE_TTL_MS);
    acquired = true;
    console.error(paint(C.yellow, 'took over the control lease by force'));
  }
  if (!acquired) {
    const current = ctx.store.leaseOwner();
    const live = current.expiresAt > Date.now();
    throw new Error(
      `another control process is driving this release (owner ${current.owner}, lease ${live ? 'active' : 'stale'}). ` +
        `If it died, retry in a moment or run "release takeover --force".`,
    );
  }
  let lost = false;
  const timer = setInterval(() => {
    try {
      if (!ctx.store.renewLease(owner, LEASE_TTL_MS)) {
        lost = true;
        ctx.engine.abort();
      }
    } catch {
      /* transient sqlite error: try again on the next tick */
    }
  }, 1000);
  timer.unref();
  const lostCheck = setInterval(() => {
    if (lost) {
      console.error(paint(C.red, 'control lease was taken over by another process; stopping this run.'));
    }
  }, 50);
  lostCheck.unref();
  try {
    await fn();
  } finally {
    clearInterval(timer);
    clearInterval(lostCheck);
    try {
      if (!lost) ctx.store.releaseLease(owner);
    } catch {
      /* ignore */
    }
  }
}

// ------------------------------------------------------------------- printing helpers

const C = {
  reset: '\x1b[0m',
  dim: '\x1b[2m',
  bold: '\x1b[1m',
  red: '\x1b[31m',
  green: '\x1b[32m',
  yellow: '\x1b[33m',
  blue: '\x1b[34m',
  cyan: '\x1b[36m',
};
const noColor = !process.stdout.isTTY || process.env.NO_COLOR === '1';
function paint(code: string, text: string): string {
  return noColor ? text : `${code}${text}${C.reset}`;
}

/** Pad the plain text, then colour it, so ANSI escapes do not break alignment. */
function padPaint(text: string, width: number): string {
  const plain = text.replace(/\x1b\[[0-9;]*m/g, '');
  return text + ' '.repeat(Math.max(0, width - plain.length));
}

function statusColor(status: string): string {
  switch (status) {
    case 'completed':
    case 'switched':
    case 'restored':
    case 'ready':
      return paint(C.green, status);
    case 'failed':
    case 'restore_failed':
      return paint(C.red, status);
    case 'paused':
    case 'pending':
    case 'starting':
    case 'draining':
      return paint(C.yellow, status);
    case 'rolled_back':
      return paint(C.cyan, status);
    default:
      return status;
  }
}

function printRelease(rel: ReleaseRow): void {
  const status = statusColor(rel.status);
  console.log(
    `${paint(C.bold, `release #${rel.seq}`)}  status=${status}  phase=${rel.phase}  target=${paint(C.bold, rel.targetVersion)}  ` +
      `batch=${rel.batchSize}  limit=${rel.maxProcesses}  maxAttempts=${rel.maxAttempts}`,
  );
  console.log(
    `${paint(C.dim, `created ${rel.createdAt}  updated ${rel.updatedAt}${rel.finishedAt ? `  finished ${rel.finishedAt}` : ''}`)}`,
  );
  if (rel.pauseReason) console.log(`${paint(C.yellow, 'pause reason:')} ${rel.pauseReason}`);
  if (rel.blocker && rel.blocker !== rel.pauseReason) console.log(`${paint(C.red, 'blocker:')} ${rel.blocker}`);
  if (rel.pendingLimit) {
    console.log(
      `${paint(C.yellow, 'pending limit change:')} -> ${rel.pendingLimit.value} (awaiting gateway confirmation; run takeover)`,
    );
  }
  const mins = Object.entries(rel.groupMins)
    .map(([g, m]) => `${g}>=${m}`)
    .join(', ');
  console.log(`group minimums: ${mins || '(none)'}`);
}

async function printStatus(ctx: Ctx, seq?: number, opts: { watch?: boolean } = {}): Promise<void> {
  const st = ctx.engine.status(seq);
  if (!st) {
    console.log('no releases yet');
    return;
  }
  const snap = await ctx.gw.snapshot();
  printRelease(st.release);
  const summary = st.summary as any;
  console.log(
    `${paint(C.dim, `progress: ${summary.switched}/${summary.total} replicas on target, ${summary.failed} failed, ` +
      `${summary.pending} pending, current batch ${summary.currentBatch ?? '-'} of ${summary.batches}`)}`,
  );
  console.log('');
  console.log(
    [
      'replica'.padEnd(10),
      'batch'.padEnd(6),
      'pre-release'.padEnd(13),
      'serving-now'.padEnd(13),
      'release'.padEnd(14),
      'rollback'.padEnd(14),
      'attempts'.padEnd(9),
      'note',
    ].join(''),
  );
  for (const r of st.replicas as any[]) {
    const live = snap.replicas.find((x) => x.replicaId === r.replicaId);
    const servingNow = (live?.activeVersion ?? '(none)') + (live?.serving ? '' : ' !');
    const attempts =
      r.release === 'failed' || r.rollback === 'restore_failed' ? Math.max(r.attempts, r.rollbackAttempts) : r.attempts;
    console.log(
      [
        String(r.replicaId).padEnd(10),
        String(r.batch).padEnd(6),
        String(r.preReleaseVersion || '(none)').padEnd(13),
        servingNow.padEnd(13),
        padPaint(statusColor(String(r.release)), 14),
        padPaint(statusColor(String(r.rollback)), 14),
        String(attempts).padEnd(9),
        r.lastError ? paint(C.dim, `${r.lastErrorPhase ? '(' + r.lastErrorPhase + ') ' : ''}${r.lastError}`) : '',
      ].join(''),
    );
  }
  console.log('');
  console.log(paint(C.bold, 'groups (live):'));
  for (const [group, g] of Object.entries(snap.groups)) {
    const min = st.release.groupMins[group] ?? 0;
    const ok = g.count >= min ? paint(C.green, 'OK') : paint(C.red, 'BELOW MIN');
    console.log(
      `  ${group.padEnd(8)} serving=${g.count} min=${min} ${ok}  replicas=${g.replicaIds.join(',') || '-'}  versions=${g.versions.join(',') || '-'}`,
    );
  }
  const audit = await ctx.gw.audit().catch(() => null);
  if (audit) {
    const viol = audit.violations?.length ?? 0;
    const sampled = audit.samples ?? 0;
    console.log(
      `\n${paint(C.bold, 'live audit:')} samples=${sampled} maxSimultaneousProcesses=${audit.maxProcesses} ` +
        `group-min-violations=${viol === 0 ? paint(C.green, '0') : paint(C.red, String(viol))}`,
    );
    if (viol > 0) {
      for (const v of audit.violations.slice(0, 5)) {
        console.log(paint(C.red, `  ! ${v.ts} group ${v.group}: ${v.count} < min ${v.min} (${v.reason})`));
      }
    }
  }
  if (!opts.watch) console.log(`\n${paint(C.dim, `processes: ${snap.processCount} live (starting/ready/draining), limit ${snap.effectiveMaxProcesses}, hard max ${snap.hardMaxProcesses}`)}`);
}

function printReleases(rows: ReleaseRow[]): void {
  if (rows.length === 0) {
    console.log('no releases yet');
    return;
  }
  console.log(['seq'.padEnd(6), 'status'.padEnd(13), 'phase'.padEnd(10), 'target'.padEnd(10), 'batch'.padEnd(7), 'created'].join(''));
  for (const r of rows) {
    console.log(
      [
        String(r.seq).padEnd(6),
        statusColor(r.status).padEnd(13),
        r.phase.padEnd(10),
        r.targetVersion.padEnd(10),
        String(r.batchSize).padEnd(7),
        r.createdAt,
      ].join(''),
    );
  }
}

function printEvents(events: EventRow[], all = false): void {
  for (const e of events) {
    const scopes = [
      e.releaseSeq !== null ? `R#${e.releaseSeq}` : '',
      e.replicaId ? `replica=${e.replicaId}` : '',
      e.memberId ? `member=${e.memberId}` : '',
    ]
      .filter(Boolean)
      .join(' ');
    const color =
      /fail|error|violation|blocked|incomplete/.test(e.kind) ? C.red : /paused|retry|takeover/.test(e.kind) ? C.yellow : C.dim;
    console.log(`${paint(C.dim, e.ts)} ${paint(color, e.kind.padEnd(28))} ${scopes.padEnd(48)} ${e.message}`);
    if (all && e.details) console.log(paint(C.dim, `    details: ${JSON.stringify(e.details)}`));
  }
}

function usage(): void {
  console.log(`local gateway release control

Usage: node dist/cli.js <command> [options]

Commands:
  status [--release N] [--watch] [--json]     release + live gateway snapshot, group mins, audit
  releases                                    list releases
  events [--release N] [--limit N] [--all]    control event log (most recent last)
  events --gateway [--kind K]                 gateway-side log ring (LIFO-free, survives control restarts)
  logs [--kind K] [--limit N]                 alias for events --gateway
  plans                                       show the next batch plan for the active release
  start --target V --batch N --min "api=2,web=2" --max-processes N [--max-attempts N]
  pause   [--release N]
  resume  [--release N] [--max-processes N]
  retry   [--release N]                       reset failed replicas and continue the same round
  rollback [--release N]                      per-replica return to pre-release versions
  takeover [--force]                          reconcile a restarted control with the gateway
  ps [--json]                                 live member processes with version/state/limit accounting
  request --group G [--count N] [--json]      send traffic and show which replica/version served
  watch [--release N] [--interval-ms N]       poll status until the release is terminal

Global: --state-dir DIR (default $GATEWAY_STATE_DIR or ./.run/gateway)
`);
}

async function cmdWatch(ctx: Ctx, flags: Record<string, string | true>): Promise<void> {
  const interval = flagNumber(flags, 'interval-ms') ?? 500;
  const seq = flagNumber(flags, 'release');
  for (;;) {
    const st = ctx.engine.status(seq);
    if (!st) {
      console.log('no releases yet');
      return;
    }
    process.stdout.write('\x1b[2J\x1b[H');
    await printStatus(ctx, seq);
    if (st.release.status === 'completed' || st.release.status === 'rolled_back') return;
    await sleep(interval);
  }
}

async function main(): Promise<void> {
  const argv = process.argv.slice(2);
  const { positional, flags } = parseArgs(argv);
  const cmd = positional[0] ?? 'help';
  if (cmd === 'help' || cmd === '--help' || cmd === '-h') {
    usage();
    return;
  }
  const quiet = flagBool(flags, 'json');
  const ctx = openCtx(flags, { quiet });
  try {
    switch (cmd) {
      case 'status': {
        const seq = flagNumber(flags, 'release');
        if (flagBool(flags, 'json')) {
          const st = ctx.engine.status(seq);
          if (!st) throw new Error('no releases yet');
          const snap = await ctx.gw.snapshot();
          const audit = await ctx.gw.audit();
          console.log(JSON.stringify({ ...st, gateway: snap, audit }, null, 2));
          return;
        }
        if (flagBool(flags, 'watch')) return cmdWatch(ctx, flags);
        await printStatus(ctx, seq);
        return;
      }
      case 'watch':
        return cmdWatch(ctx, flags);
      case 'logs': {
        const limit = flagNumber(flags, 'limit') ?? 200;
        const logs = await ctx.gw.logs({ kind: flagString(flags, 'kind'), limit });
        for (const l of logs.logs) {
          const color = /fail|error|violation|blocked|limit/.test(l.kind) ? C.red : C.dim;
          console.log(`${paint(C.dim, l.ts)} ${paint(color, l.kind.padEnd(28))} ${l.message}`);
        }
        return;
      }
      case 'releases':
        printReleases(ctx.store.listReleases());
        return;
      case 'events': {
        const seq = flagNumber(flags, 'release');
        const limit = flagNumber(flags, 'limit') ?? 40;
        if (flagBool(flags, 'gateway')) {
          const logs = await ctx.gw.logs({
            kind: flagString(flags, 'kind'),
            limit: limit === 40 ? 100 : limit,
          });
          for (const l of logs.logs) {
            const color = /fail|error|violation|blocked|limit/.test(l.kind) ? C.red : C.dim;
            console.log(
              `${paint(C.dim, l.ts)} ${paint(color, l.kind.padEnd(28))} ${l.message}${flagBool(flags, 'all') && l.details ? ' ' + JSON.stringify(l.details) : ''}`,
            );
          }
          return;
        }
        const events = ctx.store.listEvents({ releaseSeq: seq ?? null, limit });
        printEvents(events, flagBool(flags, 'all'));
        return;
      }
      case 'plans': {
        const st = ctx.engine.status(flagNumber(flags, 'release'));
        if (!st) throw new Error('no releases yet');
        const batches = new Map<number, string[]>();
        for (const r of st.replicas as any[]) {
          if (!batches.has(r.batch)) batches.set(r.batch, []);
          batches.get(r.batch)!.push(r.replicaId);
        }
        printRelease(st.release);
        console.log('');
        for (const b of [...batches.keys()].sort((a, b) => a - b)) {
          const reps = batches.get(b)!;
          const states = (st.replicas as any[]).filter((r) => r.batch === b);
          const allSwitched = states.every((r) => r.release === 'switched');
          const marker = allSwitched ? paint(C.green, 'done') : paint(C.yellow, 'pending');
          console.log(`batch ${b}: ${reps.join(', ')}  [${marker}]`);
        }
        return;
      }
      case 'start': {
        const target = flagString(flags, 'target');
        const batch = flagNumber(flags, 'batch');
        const minRaw = flagString(flags, 'min') ?? '';
        const maxProcesses = flagNumber(flags, 'max-processes');
        const maxAttempts = flagNumber(flags, 'max-attempts');
        if (!target) throw new Error('--target is required');
        if (batch === undefined) throw new Error('--batch is required');
        if (maxProcesses === undefined) throw new Error('--max-processes is required');
        const mins = parseGroupMins(minRaw);
        await withLease(ctx, async () => {
          await ctx.engine.start({ targetVersion: target, batchSize: batch, groupMins: mins, maxProcesses, maxAttempts });
        });
        const st = ctx.engine.status();
        if (st) {
          await printStatus(ctx);
          if (st.release.status === 'paused') process.exitCode = 3;
        }
        return;
      }
      case 'pause': {
        // Pause needs no drive lease: it only records intent. The process that
        // is currently driving notices at its next safe point and stops.
        const rel = await ctx.engine.pause(flagNumber(flags, 'release'));
        printRelease(rel);
        console.log(paint(C.yellow, 'paused; in-flight swaps will finish, then no new swaps start.'));
        return;
      }
      case 'resume': {
        try {
          await withLease(ctx, async () => {
            const seq = await ctx.engine.resume(flagNumber(flags, 'release'), {
              maxProcesses: flagNumber(flags, 'max-processes'),
            });
            await printStatus(ctx, seq);
          }, { waitMs: 10_000 });
        } catch (err) {
          // Show the untouched release (old limit, still paused) next to the
          // readable reason, then fail with a non-zero exit code.
          const seq = flagNumber(flags, 'release');
          if (ctx.engine.status(seq)?.release.status === 'paused') await printStatus(ctx, seq);
          throw err;
        }
        return;
      }
      case 'retry': {
        await withLease(ctx, async () => {
          const seq = await ctx.engine.retry(flagNumber(flags, 'release'));
          await printStatus(ctx, seq);
        }, { waitMs: 10_000 });
        return;
      }
      case 'rollback': {
        await withLease(ctx, async () => {
          // Freeze the running driver first (if any), then wait for its lease.
          const seq0 = flagNumber(flags, 'release');
          ctx.engine.freeze(seq0);
          const seq = await ctx.engine.rollback(seq0);
          await printStatus(ctx, seq);
        }, { waitMs: 15_000 });
        return;
      }
      case 'takeover': {
        const force = flagBool(flags, 'force');
        await withLease(ctx, async () => {
          const res = await ctx.engine.takeover();
          const st = ctx.engine.status(res.seq ?? undefined);
          if (st) await printStatus(ctx, res.seq ?? undefined);
          if (res.seq !== null) {
            console.log(`\ntakeover: release #${res.seq} is ${statusColor(res.status)}${res.done ? '' : ' (still active)'}`);
          } else {
            console.log('nothing to take over');
          }
        }, { force, waitMs: force ? 0 : 4_500 });
        return;
      }
      case 'ps': {
        const ps = await ctx.gw.ps();
        if (flagBool(flags, 'json')) {
          console.log(JSON.stringify(ps, null, 2));
          return;
        }
        console.log(
          `processes: ${ps.processCount} live of limit ${ps.effectiveMaxProcesses} (hard max ${ps.hardMaxProcesses})`,
        );
        console.log(
          ['pid'.padEnd(8), 'member'.padEnd(24), 'version'.padEnd(10), 'state'.padEnd(11), 'counts'.padEnd(8), 'origin'].join(''),
        );
        for (const p of ps.processes) {
          console.log(
            [
              String(p.pid ?? '-').padEnd(8),
              String(p.memberId).padEnd(24),
              String(p.version).padEnd(10),
              statusColor(p.state).padEnd(11),
              String(p.countsTowardLimit).padEnd(8),
              p.origin,
            ].join(''),
          );
        }
        return;
      }
      case 'request': {
        const group = flagString(flags, 'group');
        if (!group) throw new Error('--group is required');
        const count = flagNumber(flags, 'count') ?? 1;
        const results = [];
        for (let i = 0; i < count; i++) {
          results.push(await ctx.gw.request(group));
        }
        if (flagBool(flags, 'json')) {
          console.log(JSON.stringify(count === 1 ? results[0] : results, null, 2));
          return;
        }
        for (const r of results) {
          if (r.ok && r.servedBy) {
            console.log(
              `group=${r.group} replica=${r.servedBy.replicaId} version=${paint(C.bold, r.servedBy.version)} member=${r.servedBy.memberId} pid=${r.servedBy.pid} upstreamMs=${r.upstreamMs}`,
            );
          } else {
            console.log(paint(C.red, `group=${r.group} error: ${r.error}`));
          }
        }
        return;
      }
      default:
        usage();
        process.exitCode = 2;
    }
  } finally {
    ctx.store.close();
  }
}

main().catch((err) => {
  console.error(paint(C.red, `error: ${formatError(err)}`));
  process.exit(1);
});
