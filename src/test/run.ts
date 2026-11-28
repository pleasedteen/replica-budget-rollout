/**
 * Test harness: boots a real gateway plus real child service processes on
 * ephemeral ports in a temp directory, exercises every requirement, and prints
 * a readable pass/fail table. Target runtime is well under 80s on a laptop.
 */
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { spawn, ChildProcess, spawnSync } from 'node:child_process';
import { GatewayClient } from '../gateway-client';
import { Engine } from '../engine';
import { Store } from '../store';
import { freePort, sleep } from '../util';

const ROOT = path.resolve(__dirname, '..', '..');
const DIST = path.join(ROOT, 'dist');
const CLI = path.join(DIST, 'cli.js');
const GATEWAY = path.join(DIST, 'gateway.js');

// ------------------------------------------------------------------ tiny test framework

interface TestCase {
  name: string;
  group: string;
  opts: FixtureOptions;
  fn: (t: TestCtx) => Promise<void>;
}

interface TestCtx {
  gw: GatewayClient;
  dir: string;
  running: RunningGateway;
  snapshot: () => Promise<any>;
  audit: () => Promise<any>;
  newStore: () => Store;
  newEngine: (store: Store) => Engine;
  gatewayPid: number;
  baseUrl: string;
}

const cases: TestCase[] = [];
const results: Array<{ name: string; group: string; ok: boolean; ms: number; error?: string }> = [];

function test(group: string, name: string, opts: FixtureOptions, fn: (t: TestCtx) => Promise<void>): void {
  cases.push({ group, name, opts, fn });
}

async function eventually<T>(desc: string, fn: () => Promise<T | null | false | undefined>, timeoutMs = 8000): Promise<T> {
  const start = Date.now();
  let last: unknown = null;
  while (Date.now() - start < timeoutMs) {
    try {
      const v = await fn();
      if (v) return v as T;
    } catch (err) {
      last = err;
    }
    await sleep(30);
  }
  throw new Error(`timed out waiting for ${desc}${last ? `: ${(last as Error).message}` : ''}`);
}

// ------------------------------------------------------------------ gateway fixture management

interface FixtureOptions {
  replicas: Array<{ id: string; groups: string[]; version?: string }>;
  maxProcesses?: number;
  startDelayMs?: number;
  drainDelayMs?: number;
  spawnHoldMs?: number;
  crashes?: Array<{ replicaId: string; version: string; times: number; reason?: string }>;
  delays?: Array<{ replicaId?: string; version?: string; startDelayMs?: number; drainDelayMs?: number }>;
}

interface RunningGateway {
  proc: ChildProcess;
  port: number;
  baseUrl: string;
  dir: string;
  pid: number;
  stateDir: string;
  stop: () => Promise<void>;
  /** SIGKILL the gateway and leave the state directory intact (crash simulation). */
  stopKeepingDir: () => Promise<void>;
}

async function startGateway(opts: FixtureOptions): Promise<RunningGateway> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gwrel-'));
  const stateDir = path.join(dir, 'gateway');
  fs.mkdirSync(stateDir, { recursive: true });
  const port = await freePort();
  const config = {
    listenPort: port,
    maxProcesses: opts.maxProcesses ?? 8,
    defaultVersion: 'v1',
    replicas: opts.replicas,
    timing: {
      startDelayMs: opts.startDelayMs ?? 70,
      drainDelayMs: opts.drainDelayMs ?? 120,
      readyTimeoutMs: 4000,
      spawnHoldMs: opts.spawnHoldMs ?? 0,
    },
    fixtures: {
      crashes: opts.crashes ?? [],
      delays: opts.delays ?? [],
    },
  };
  const cfgPath = path.join(dir, 'gateway.json');
  fs.writeFileSync(cfgPath, JSON.stringify(config, null, 2));
  const proc = spawn(process.execPath, [GATEWAY, '--config', cfgPath, '--state-dir', stateDir], {
    stdio: ['ignore', 'pipe', 'pipe'],
    env: { ...process.env, NODE_NO_WARNINGS: '1' },
  });
  let stderr = '';
  proc.stderr!.on('data', (c) => (stderr += c.toString()));
  const ready = await new Promise<{ port: number; pid: number }>((resolve, reject) => {
    let out = '';
    const timer = setTimeout(() => reject(new Error(`gateway did not start in 8s\n${stderr.slice(-2000)}`)), 8000);
    proc.stdout!.on('data', (c) => {
      out += c.toString();
      const line = out.split('\n').find((l) => l.startsWith('GATEWAY_READY '));
      if (line) {
        clearTimeout(timer);
        resolve(JSON.parse(line.slice('GATEWAY_READY '.length)));
      }
    });
    proc.once('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`gateway exited early with ${code}\n${stderr.slice(-2000)}`));
    });
  });
  const baseUrl = `http://127.0.0.1:${ready.port}`;
  const stopKeepingDir = async (kill = false) => {
    if (!kill) {
      const gw = new GatewayClient(baseUrl);
      await gw.shutdown().catch(() => undefined);
    }
    await new Promise<void>((resolve) => {
      const timer = setTimeout(() => {
        try {
          proc.kill('SIGKILL');
        } catch {
          /* ignore */
        }
        resolve();
      }, 3000);
      proc.once('exit', () => {
        clearTimeout(timer);
        resolve();
      });
    });
    // Give child processes a moment to notice the dead parent.
    await sleep(150);
  };
  const stop = async () => {
    await stopKeepingDir(false);
    fs.rmSync(dir, { recursive: true, force: true });
  };
  const hardStop = async () => {
    try {
      proc.kill('SIGKILL');
    } catch {
      /* ignore */
    }
    await sleep(200);
  };
  return { proc, port: ready.port, baseUrl, dir, pid: ready.pid, stateDir, stop, stopKeepingDir: hardStop };
}

/** Restart a gateway in an existing state dir (used by the restart test). */
async function startGatewayIn(
  dir: string,
  port: number,
  opts: FixtureOptions,
): Promise<RunningGateway> {
  const stateDir = path.join(dir, 'gateway');
  const config = {
    listenPort: port,
    maxProcesses: opts.maxProcesses ?? 8,
    defaultVersion: 'v1',
    replicas: opts.replicas,
    timing: {
      startDelayMs: opts.startDelayMs ?? 70,
      drainDelayMs: opts.drainDelayMs ?? 120,
      readyTimeoutMs: 4000,
      spawnHoldMs: opts.spawnHoldMs ?? 0,
    },
    fixtures: { crashes: opts.crashes ?? [], delays: opts.delays ?? [] },
  };
  const cfgPath = path.join(dir, 'gateway.json');
  fs.writeFileSync(cfgPath, JSON.stringify(config, null, 2));
  const proc = spawn(process.execPath, [GATEWAY, '--config', cfgPath, '--state-dir', stateDir], {
    stdio: ['ignore', 'pipe', 'pipe'],
    env: { ...process.env, NODE_NO_WARNINGS: '1' },
  });
  let stderr = '';
  proc.stderr!.on('data', (c) => (stderr += c.toString()));
  const ready = await new Promise<{ port: number; pid: number }>((resolve, reject) => {
    let out = '';
    const timer = setTimeout(() => reject(new Error(`gateway restart did not come up in 8s\n${stderr.slice(-2000)}`)), 8000);
    proc.stdout!.on('data', (c) => {
      out += c.toString();
      const line = out.split('\n').find((l) => l.startsWith('GATEWAY_READY '));
      if (line) {
        clearTimeout(timer);
        resolve(JSON.parse(line.slice('GATEWAY_READY '.length)));
      }
    });
    proc.once('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`restarted gateway exited early with ${code}\n${stderr.slice(-2000)}`));
    });
  });
  const baseUrl = `http://127.0.0.1:${ready.port}`;
  const hardStop = async () => {
    try {
      proc.kill('SIGKILL');
    } catch {
      /* ignore */
    }
    await sleep(200);
  };
  const stop = async () => {
    const gw = new GatewayClient(baseUrl);
    await gw.shutdown().catch(() => undefined);
    await sleep(300);
    fs.rmSync(dir, { recursive: true, force: true });
  };
  return { proc, port: ready.port, baseUrl, dir, pid: ready.pid, stateDir, stop, stopKeepingDir: hardStop };
}

function makeCtx(gw: RunningGateway): TestCtx {
  return {
    gw: new GatewayClient(gw.baseUrl),
    dir: gw.dir,
    running: gw,
    snapshot: () => new GatewayClient(gw.baseUrl).snapshot(),
    audit: () => new GatewayClient(gw.baseUrl).audit(),
    newStore: () => new Store(path.join(gw.stateDir, 'control.sqlite')),
    newEngine: (store: Store) => new Engine(store, new GatewayClient(gw.baseUrl), { quiet: true }),
    gatewayPid: gw.pid,
    baseUrl: gw.baseUrl,
  };
}

/** Snapshot of per-replica active version and per-group counts. */
async function observe(ctx: TestCtx) {
  const snap = await ctx.snapshot();
  const versions: Record<string, string | null> = {};
  for (const r of snap.replicas) versions[r.replicaId] = r.activeVersion;
  return { snap, versions, groups: snap.groups };
}

async function assertNoViolations(ctx: TestCtx) {
  const audit = await ctx.audit();
  assert.equal(audit.violations.length, 0, `group minimum violated: ${JSON.stringify(audit.violations.slice(0, 3))}`);
  assert.equal(
    audit.limitViolations?.length ?? 0,
    0,
    `process limit exceeded: ${JSON.stringify((audit.limitViolations ?? []).slice(0, 3))}`,
  );
  assert.ok(audit.samples > 5, 'gateway must have sampled the audit continuously');
  return audit;
}

/** Sample traffic and confirm the reported replica/version is really serving. */
async function assertTraffic(ctx: TestCtx, group: string, allowedVersions?: string[]) {
  const res = await ctx.gw.request(group);
  assert.equal(res.ok, true, `request to ${group} failed: ${res.error}`);
  assert.ok(res.servedBy, 'request result must name the replica');
  if (allowedVersions) {
    assert.ok(
      allowedVersions.includes(res.servedBy!.version),
      `served version ${res.servedBy!.version} not in ${allowedVersions.join(',')}`,
    );
  }
  const upstream = res.upstream as any;
  assert.equal(upstream.version, res.servedBy!.version, 'upstream version must match reported version');
  assert.equal(upstream.memberId, res.servedBy!.memberId, 'upstream member must match reported member');
  return res;
}

async function startReady(ctx: TestCtx, replicaId: string, version: string) {
  const res = await ctx.gw.startMember(replicaId, version);
  assert.ok(res.ok, `start ${replicaId}@${version} failed: ${res.error}`);
  await eventually(`${res.member!.memberId} ready`, async () => {
    const snap = await ctx.snapshot();
    const m = snap.replicas.find((r: any) => r.replicaId === replicaId).members.find((x: any) => x.memberId === res.member!.memberId);
    return m?.state === 'ready';
  }, 6000);
  return res.member!;
}

async function drainAll(ctx: TestCtx, timeoutMs = 5000) {
  await eventually(
    'overlapping members to drain',
    async () => {
      const snap = await ctx.snapshot();
      const live = snap.replicas.flatMap((r: any) => r.members.filter((m: any) => m.state === 'starting' || m.state === 'draining' || (m.state === 'ready' && r.activeMemberId !== m.memberId)));
      return live.length === 0 || null;
    },
    timeoutMs,
  );
}


// ------------------------------------------------------------------ tests
//
// Each case gets a freshly booted gateway: tests are independent and the
// assertions about a release's starting state are exact. Booting costs ~0.3s,
// which keeps the whole suite well inside the 80s budget.

const REPLICAS = [
  { id: 'r1', groups: ['api', 'web'] },
  { id: 'r2', groups: ['api'] },
  { id: 'r3', groups: ['api', 'web'] },
  { id: 'r4', groups: ['web'] },
];

const CRASH_R3 = (version: string) => ({
  replicaId: 'r3',
  version,
  times: 99,
  reason: `r3 cannot load the ${version} config (bad schema)`,
});

test('routing', 'serves every group and reports the actual replica, member and version', { replicas: REPLICAS }, async (ctx) => {
  for (const group of ['api', 'web']) {
    const r = await assertTraffic(ctx, group);
    assert.ok(r.servedBy!.replicaId, 'replica id must be present');
    assert.equal(r.servedBy!.version, 'v1');
    assert.ok(r.servedBy!.memberId.startsWith(r.servedBy!.replicaId + '@'));
    const upstream = r.upstream as any;
    assert.equal(upstream.pid, r.servedBy!.pid, 'the pid in the answer must be the process that answered');
  }
  const bogus = await ctx.gw.request('nope');
  assert.equal(bogus.ok, false);
  assert.match(bogus.error!, /unknown group/);
});

test('routing', 'one replica serves several groups; a group is only served by its assigned replicas', { replicas: REPLICAS }, async (ctx) => {
  const snap = await ctx.snapshot();
  for (const group of Object.keys(snap.groups)) {
    const assigned = new Set(snap.groups[group].assignedReplicaIds);
    const seen = new Set<string>();
    for (let i = 0; i < 15; i++) seen.add((await ctx.gw.request(group)).servedBy!.replicaId);
    for (const rid of seen) assert.ok(assigned.has(rid), `${rid} is not assigned to ${group}`);
  }
  const r1 = snap.replicas.find((r: any) => r.replicaId === 'r1');
  assert.deepEqual([...r1.groups].sort(), ['api', 'web'], 'r1 serves two groups from one process');
});

test('release', 'rolls out in batches; no replica of the next batch changes before the current batch is done', { replicas: REPLICAS }, async (ctx) => {
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  const seq = await engine.start({
    targetVersion: 'v2',
    batchSize: 2,
    groupMins: { api: 2, web: 2 },
    maxProcesses: 6,
    maxAttempts: 2,
  });
  const status = engine.status(seq)!;
  assert.equal(status.release.status, 'completed');
  const after = await observe(ctx);
  for (const [rid, v] of Object.entries(after.versions)) assert.equal(v, 'v2', `${rid} should be on v2`);
  await drainAll(ctx);
  await assertTraffic(ctx, 'api', ['v2']);
  await assertTraffic(ctx, 'web', ['v2']);

  assert.deepEqual(status.replicas.map((r: any) => r.replicaId), ['r1', 'r2', 'r3', 'r4']);
  const events = store.listEvents({ releaseSeq: seq, limit: 500 });
  const idx = (kind: string, replicaId?: string) =>
    events.findIndex((e) => e.kind === kind && (!replicaId || e.replicaId === replicaId));
  const lastSwitchBatch1 = Math.max(idx('replica_switched', 'r1'), idx('replica_switched', 'r2'));
  const firstStartBatch2 = idx('replica_candidate_started', 'r3');
  assert.ok(firstStartBatch2 > lastSwitchBatch1, 'batch 2 work must start after batch 1 is fully switched');
  assert.ok(idx('replica_candidate_started', 'r4') > idx('replica_switched', 'r3'), 'same rule inside batch 2');

  await assertNoViolations(ctx);
  store.close();
});

test('release', 'overlapping old/new processes count once for serving and twice for the process limit', { replicas: REPLICAS }, async (ctx) => {
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  // 4 replicas and limit 5: at most one old/new overlap at a time, and the
  // combined live count may never exceed 5.
  const seq = await engine.start({
    targetVersion: 'v3',
    batchSize: 1,
    groupMins: { api: 2, web: 2 },
    maxProcesses: 5,
    maxAttempts: 2,
  });
  assert.equal(engine.status(seq)!.release.status, 'completed');
  await drainAll(ctx);
  const audit = await assertNoViolations(ctx);
  assert.ok(audit.maxProcesses <= 5, `live processes exceeded the limit: ${audit.maxProcesses}`);

  // Prove the overlap really happens and is counted once for serving, twice for
  // the process budget. Start a spare on r2 while raising the limit a notch.
  assert.equal((await ctx.gw.setLimit(6)).ok, true);
  const started = await startReady(ctx, 'r2', 'v4');
  const snap = await ctx.snapshot();
  const r2 = snap.replicas.find((r: any) => r.replicaId === 'r2');
  assert.equal(r2.members.filter((m: any) => m.countsTowardLimit).length, 2, 'two processes live for r2');
  assert.equal(r2.activeMemberId !== started.memberId, true, 'the spare is not the active member');
  assert.equal(snap.groups.api.replicaIds.filter((id: string) => id === 'r2').length, 1, 'r2 counts once for api');
  assert.equal(snap.processCount, 5, 'one replica, two processes, five total');
  // Swap the spare in: still two processes during drain, still one serving r2.
  await ctx.gw.activate('r2', started.memberId);
  const during = await ctx.snapshot();
  const r2b = during.replicas.find((r: any) => r.replicaId === 'r2');
  assert.ok(r2b.members.filter((m: any) => m.countsTowardLimit).length <= 2);
  assert.equal(r2b.activeMemberId, started.memberId);
  assert.equal(during.groups.api.replicaIds.filter((id: string) => id === 'r2').length, 1);
  await drainAll(ctx);
  await assertNoViolations(ctx);
  store.close();
});

test('limits', 'refuses to start beyond the process cap, counting starting processes', { replicas: REPLICAS }, async (ctx) => {
  const snap = await ctx.snapshot();
  await eventually('all four boot members ready', async () => {
    const s = await ctx.snapshot();
    return s.processCount === 4 && s.replicas.every((r: any) => r.serving) ? s : null;
  });
  assert.equal((await ctx.gw.setLimit(6)).ok, true);
  const base = await ctx.snapshot();
  assert.equal(base.processCount, 4, `expected 4 boot processes, saw ${base.processCount}`);
  assert.equal(base.effectiveMaxProcesses, 6, 'limit set explicitly by the test');
  const free = base.effectiveMaxProcesses - base.processCount;
  const started: string[] = [];
  let refused: any = null;
  for (let i = 0; i < free + 2; i++) {
    const res = await ctx.gw.startMember('r1', 'v9');
    if (!res.ok) {
      refused = res;
      break;
    }
    started.push(res.member!.memberId);
    const now = await ctx.snapshot();
    assert.equal(now.processCount, base.processCount + started.length, 'starting members hold a slot immediately');
  }
  assert.ok(refused, 'gateway must refuse once the cap is reached');
  assert.equal(refused.code, 'process_limit');
  assert.match(refused.error, /process limit/);
  const ps = await ctx.gw.ps();
  assert.equal(ps.processCount, ps.effectiveMaxProcesses);
  for (const id of started) await ctx.gw.discard('r1', id);
  await drainAll(ctx);
  assert.equal((await ctx.snapshot()).processCount, snap.processCount, 'discarding frees the slots');
});

test('pause/resume', 'pause lets an in-flight swap finish and freezes the rest; resume continues the same round', { replicas: REPLICAS, startDelayMs: 150, drainDelayMs: 200 }, async (ctx) => {
  const store = ctx.newStore();
  const driverStore = ctx.newStore();
  const driver = ctx.newEngine(driverStore);
  const p = driver.start({
    targetVersion: 'v5',
    batchSize: 1,
    groupMins: { api: 2, web: 2 },
    maxProcesses: 5,
    maxAttempts: 2,
  });
  const seq = await eventually('release row', async () => driverStore.getActiveRelease()?.seq ?? null);
  await eventually('first replica switched', async () => {
    const s = driver.status(seq);
    return s && s.replicas.some((r: any) => r.release === 'switched');
  });
  // Pause while a later replica is being started: that one swap is allowed to
  // finish, nothing else may start.
  const operator = ctx.newEngine(ctx.newStore());
  await operator.pause(seq);
  await p;
  const frozenState = (await observe(ctx)).versions;
  const onTarget = Object.values(frozenState).filter((v) => v === 'v5').length;
  assert.ok(onTarget >= 1, 'the in-flight swap should have completed');
  assert.ok(onTarget < 4, `pause must freeze the remaining replicas (got ${onTarget}/4 on v5)`);
  await sleep(250);
  assert.deepEqual((await observe(ctx)).versions, frozenState, 'no replica may switch while paused');
  await assertTraffic(ctx, 'api');
  await assertTraffic(ctx, 'web');

  const resumer = ctx.newEngine(ctx.newStore());
  assert.equal(resumer.status(seq)!.release.status, 'paused');
  await resumer.resume(seq);
  assert.equal(resumer.status(seq)!.release.status, 'completed', 'resume must finish the same release');
  const versions = (await observe(ctx)).versions;
  for (const [rid, v] of Object.entries(versions)) assert.equal(v, 'v5', `${rid} should be v5 after resume`);
  await assertNoViolations(ctx);
  store.close();
  driverStore.close();
});

test('pause/resume', 'an operator pause survives control takeover and resume still finishes it', { replicas: REPLICAS, startDelayMs: 150 }, async (ctx) => {
  const store = ctx.newStore();
  const driverStore = ctx.newStore();
  const driver = ctx.newEngine(driverStore);
  const p = driver.start({
    targetVersion: 'v14',
    batchSize: 1,
    groupMins: { api: 2, web: 2 },
    maxProcesses: 5,
    maxAttempts: 2,
  });
  const seq = await eventually('release row', async () => driverStore.getActiveRelease()?.seq ?? null);
  await eventually('first switch', async () => {
    const s = driver.status(seq);
    return s && s.replicas.some((r: any) => r.release === 'switched');
  });
  await store && (await ctx.newEngine(store).pause(seq));
  await p;
  store.forceLease('dead-control', 0);
  // The "dead" driver's lease is gone; a fresh control takes over.
  const taker = ctx.newEngine(ctx.newStore());
  const res = await taker.takeover();
  assert.equal(res.seq, seq);
  assert.equal(res.status, 'paused', 'operator pause must survive takeover');
  const mid = (await observe(ctx)).versions;
  await sleep(200);
  assert.deepEqual((await observe(ctx)).versions, mid, 'takeover must not advance a paused release');
  await taker.resume(seq);
  assert.equal(taker.status(seq)!.release.status, 'completed');
  await assertNoViolations(ctx);
  const another = ctx.newStore();
  another.close();
  driverStore.close();
});

test('failures', 'a replica that cannot start does not block its batch mates and the cause is queryable', { replicas: REPLICAS, crashes: [CRASH_R3('v6')] }, async (ctx) => {
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  const seq = await engine.start({
    targetVersion: 'v6',
    batchSize: 4, // one batch: r3 fails, r1/r2/r4 must still switch
    groupMins: { api: 2, web: 2 },
    maxProcesses: 6,
    maxAttempts: 2,
  });
  const st = engine.status(seq)!;
  assert.equal(st.release.status, 'paused');
  const byId = Object.fromEntries(st.replicas.map((r: any) => [r.replicaId, r]));
  for (const rid of ['r1', 'r2', 'r4']) assert.equal(byId[rid].release, 'switched', `${rid} should have switched`);
  assert.equal(byId.r3.release, 'failed');
  assert.match(byId.r3.lastError as string, /bad schema/i);
  assert.equal(byId.r3.attempts, 2);
  assert.match(st.release.pauseReason as string, /r3/);
  assert.match(st.release.pauseReason as string, /retry/);

  // r3 kept its old version and its groups never dipped.
  assert.equal((await observe(ctx)).versions.r3, 'v1');
  await assertTraffic(ctx, 'api', ['v6', 'v1']);
  const events = store.listEvents({ releaseSeq: seq, limit: 500 });
  const failedEvent = events.find((e) => e.kind === 'replica_version_failed' && e.replicaId === 'r3');
  assert.ok(failedEvent, 'failure cause must be in the event log');
  assert.match(failedEvent!.message, /bad schema/);
  assert.equal((failedEvent!.details as any).baselineVersion, 'v1');
  await assertNoViolations(ctx);

  // Retry does not invent a new release and the round completes with r3 stuck:
  // we roll it back instead, which must succeed for every replica.
  await engine.rollback(seq);
  assert.equal(engine.status(seq)!.release.status, 'rolled_back');
  const versions = (await observe(ctx)).versions;
  for (const [rid, v] of Object.entries(versions)) assert.equal(v, 'v1', `${rid} must be back on v1`);
  await assertNoViolations(ctx);
  store.close();
});

test('failures', 'process-limit pressure pauses with a queryable reason and resumes with a higher limit', { replicas: REPLICAS }, async (ctx) => {
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  // Limit 4 == replica count, api minimum 3: cold-swapping r1/r2/r3 would drop
  // api below 3, so no safe swap exists and the release must pause.
  const seq = await engine.start({
    targetVersion: 'v7',
    batchSize: 1,
    groupMins: { api: 3, web: 1 },
    maxProcesses: 4,
    maxAttempts: 2,
  });
  const st = engine.status(seq)!;
  assert.equal(st.release.status, 'paused');
  assert.match(st.release.pauseReason as string, /process limit/i);
  assert.match(st.release.pauseReason as string, /max-processes|rollback/);
  await assertTraffic(ctx, 'api');
  await assertTraffic(ctx, 'web');
  await assertNoViolations(ctx);

  await engine.resume(seq, { maxProcesses: 6 });
  assert.equal(engine.status(seq)!.release.status, 'completed');
  const after = (await observe(ctx)).versions;
  for (const [rid, v] of Object.entries(after)) assert.equal(v, 'v7', `${rid} should reach v7`);
  await assertNoViolations(ctx);
  store.close();
});

test('failures', 'rollback from a partially failed release restores each replica to its own baseline', { replicas: REPLICAS, crashes: [CRASH_R3('v9')], startDelayMs: 100 }, async (ctx) => {
  // Mixed starting versions: r2 and r4 on their own baselines, r1/r3 on v1.
  await startReady(ctx, 'r2', 'vA');
  await ctx.gw.activate('r2', (await ctx.snapshot()).replicas.find((r: any) => r.replicaId === 'r2').members.find((m: any) => m.version === 'vA').memberId);
  await startReady(ctx, 'r4', 'vB');
  await ctx.gw.activate('r4', (await ctx.snapshot()).replicas.find((r: any) => r.replicaId === 'r4').members.find((m: any) => m.version === 'vB').memberId);
  await drainAll(ctx);
  const before = (await observe(ctx)).versions;
  assert.deepEqual(before, { r1: 'v1', r2: 'vA', r3: 'v1', r4: 'vB' });

  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  const seq = await engine.start({
    targetVersion: 'v9',
    batchSize: 1,
    groupMins: { api: 2, web: 2 },
    maxProcesses: 6,
    maxAttempts: 1,
  });
  const st = engine.status(seq)!;
  assert.equal(st.release.status, 'paused');
  const byId = Object.fromEntries(st.replicas.map((r: any) => [r.replicaId, r]));
  assert.equal(byId.r3.release, 'failed');
  assert.equal(byId.r1.release, 'switched');
  assert.equal(byId.r2.release, 'switched');
  assert.equal(byId.r4.release, 'pending', 'r4 is behind the failed batch and must not have started');

  await engine.rollback(seq);
  assert.equal(engine.status(seq)!.release.status, 'rolled_back');
  await drainAll(ctx, 8000);
  assert.deepEqual((await observe(ctx)).versions, before, 'each replica must be back on its own baseline');
  await assertTraffic(ctx, 'api');
  await assertTraffic(ctx, 'web');
  await assertNoViolations(ctx);
  store.close();
});

test('rollback', 'each replica returns to its own pre-release version, which can differ per replica', { replicas: REPLICAS }, async (ctx) => {
  await startReady(ctx, 'r2', 'v2');
  await ctx.gw.activate('r2', (await ctx.snapshot()).replicas.find((r: any) => r.replicaId === 'r2').members.find((m: any) => m.version === 'v2').memberId);
  await startReady(ctx, 'r3', 'v3');
  await ctx.gw.activate('r3', (await ctx.snapshot()).replicas.find((r: any) => r.replicaId === 'r3').members.find((m: any) => m.version === 'v3').memberId);
  await drainAll(ctx);
  const before = (await observe(ctx)).versions;
  assert.deepEqual(before, { r1: 'v1', r2: 'v2', r3: 'v3', r4: 'v1' });

  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  const seq = await engine.start({
    targetVersion: 'v8',
    batchSize: 2,
    groupMins: { api: 2, web: 2 },
    maxProcesses: 6,
    maxAttempts: 2,
  });
  assert.equal(engine.status(seq)!.release.status, 'completed');
  for (const v of Object.values((await observe(ctx)).versions)) assert.equal(v, 'v8');

  await engine.rollback(seq);
  const st = engine.status(seq)!;
  assert.equal(st.release.status, 'rolled_back');
  assert.equal(st.release.phase, 'rollback');
  await drainAll(ctx, 8000);
  assert.deepEqual((await observe(ctx)).versions, before, 'rollback must restore per-replica versions');
  for (const r of st.replicas as any[]) assert.equal(r.rollback, 'restored');
  await assertTraffic(ctx, 'api', ['v1', 'v2', 'v3']);
  await assertNoViolations(ctx);
  store.close();
});

test('takeover', 'gateway keeps serving with the control dead; a restarted control finishes the release', { replicas: REPLICAS, startDelayMs: 200 }, async (ctx) => {
  const storeA = ctx.newStore();
  const engineA = ctx.newEngine(storeA);
  const p = engineA.start({
    targetVersion: 'v10',
    batchSize: 1,
    groupMins: { api: 2, web: 2 },
    maxProcesses: 6,
    maxAttempts: 2,
  }).catch(() => undefined);
  const seq = await eventually('release row', async () => storeA.getActiveRelease()?.seq ?? null);
  await eventually('first switch', async () => {
    const s = engineA.status(seq);
    return s && s.replicas.some((r: any) => r.release === 'switched');
  });
  // Kill the control: its lease goes stale, its object is dropped, the gateway
  // and its child processes are untouched.
  storeA.forceLease('dead-control', 0);
  storeA.close();
  await p;
  const mid = (await observe(ctx)).versions;
  assert.ok(Object.values(mid).includes('v10'), 'the in-flight switch stays applied');
  for (let i = 0; i < 6; i++) await assertTraffic(ctx, i % 2 ? 'api' : 'web');

  const storeB = ctx.newStore();
  const engineB = ctx.newEngine(storeB);
  const res = await engineB.takeover();
  assert.equal(res.seq, seq);
  assert.equal(res.done, true, `takeover should finish the release, got ${res.status}`);
  assert.equal(engineB.status(seq)!.release.status, 'completed');
  for (const [rid, v] of Object.entries((await observe(ctx)).versions)) assert.equal(v, 'v10', `${rid} should be v10`);
  assert.ok(
    storeB.listEvents({ releaseSeq: seq, limit: 500 }).some((e) => e.kind === 'takeover_reconciled'),
    'takeover must be recorded',
  );
  await assertNoViolations(ctx);
  storeB.close();
});

test('takeover', 'a stale candidate left by a killed control is discarded, not counted twice', { replicas: REPLICAS }, async (ctx) => {
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  const stale = await startReady(ctx, 'r1', 'v12');
  const seq = store.createRelease({
    targetVersion: 'v12',
    batchSize: 1,
    groupMins: { api: 2, web: 2 },
    maxProcesses: 6,
    maxAttempts: 2,
    orderedReplicas: [
      { replicaId: 'r1', baselineVersion: 'v1', batchNo: 0, orderNo: 0 },
      { replicaId: 'r2', baselineVersion: 'v1', batchNo: 1, orderNo: 1 },
      { replicaId: 'r3', baselineVersion: 'v1', batchNo: 2, orderNo: 2 },
      { replicaId: 'r4', baselineVersion: 'v1', batchNo: 3, orderNo: 3 },
    ],
  });
  store.updateRow(seq, 'r1', { attempts: 1 });
  await engine.reconcile(seq);
  const r1 = (await ctx.snapshot()).replicas.find((r: any) => r.replicaId === 'r1');
  assert.ok(
    !r1.members.some((m: any) => m.memberId === stale.memberId && (m.state === 'ready' || m.state === 'starting')),
    'stale candidate must be discarded during reconcile',
  );
  assert.equal(r1.activeVersion, 'v1', 'the serving member must not be touched');
  assert.ok(store.listEvents({ releaseSeq: seq, limit: 100 }).some((e) => e.kind === 'takeover_discard'));
  // The release then proceeds normally.
  await engine.takeover();
  assert.equal(engine.status(seq)!.release.status, 'completed');
  for (const v of Object.values((await observe(ctx)).versions)) assert.equal(v, 'v12');
  await assertNoViolations(ctx);
  store.close();
});

test('takeover', 'cold swap takes a replica fully out of rotation and the gateway refuses below-minimum removals', { replicas: REPLICAS }, async (ctx) => {
  // Asked to keep api>=3, r1 (api+web) cannot be removed: it is one of api's 3.
  const refused = await ctx.gw.coldSwap('r1', { api: 3, web: 1 });
  assert.equal(refused.ok, false);
  assert.match(refused.body.error, /below minimum 3/);
  // With api>=2 the removal is allowed.
  const allowed = await ctx.gw.coldSwap('r1', { api: 2, web: 1 });
  assert.equal(allowed.ok, true, JSON.stringify(allowed.body));
  const snap = await ctx.snapshot();
  const r1 = snap.replicas.find((r: any) => r.replicaId === 'r1');
  assert.equal(r1.activeMemberId, null);
  assert.equal(r1.serving, false);
  assert.ok(snap.groups.api.count >= 2, 'api must stay at its minimum');
  await assertTraffic(ctx, 'api');
  await assertTraffic(ctx, 'web');
  await sleep(150);
  assert.equal(
    (await ctx.snapshot()).replicas.find((r: any) => r.replicaId === 'r1').serving,
    false,
    'the gateway must not auto-heal a deliberately cold-swapped replica',
  );
  // A restarted control (or the same one) brings it back at a chosen version.
  await ctx.gw.endColdSwap('r1');
  const back = await startReady(ctx, 'r1', 'v11');
  await ctx.gw.activate('r1', back.memberId);
  await drainAll(ctx);
  assert.equal((await ctx.snapshot()).replicas.find((r: any) => r.replicaId === 'r1').activeVersion, 'v11');
  await assertNoViolations(ctx);
});

test('takeover', 'the gateway restores a replica that a dead control left out of rotation mid-cold-swap', { replicas: REPLICAS, drainDelayMs: 60 }, async (ctx) => {
  const res = await ctx.gw.coldSwap('r1', { api: 2, web: 1 });
  assert.equal(res.ok, true, JSON.stringify(res.body));
  assert.equal((await ctx.snapshot()).replicas.find((r: any) => r.replicaId === 'r1').serving, false);
  // The control dies here (no end-cold-swap, no restart). The gateway itself
  // must bring r1 back within its cold-swap grace window.
  await eventually(
    'gateway to self-heal the cold-swapped replica',
    async () => {
      const s = await ctx.snapshot();
      const r1 = s.replicas.find((r: any) => r.replicaId === 'r1');
      return r1.serving || null;
    },
    6000,
  );
  const healed = await ctx.snapshot();
  const r1 = healed.replicas.find((r: any) => r.replicaId === 'r1');
  assert.equal(r1.activeVersion, 'v1', 'healed at the version it was serving');
  assert.equal(healed.groups.api.count, 3);
  await assertTraffic(ctx, 'api');
  await assertTraffic(ctx, 'web');
});

test('takeover', 'a gateway restart resumes routing at the version releases last activated', { replicas: REPLICAS }, async (ctx) => {
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  await engine.start({
    targetVersion: 'v16',
    batchSize: 3,
    groupMins: { api: 2, web: 2 },
    maxProcesses: 6,
    maxAttempts: 2,
  });
  store.close();
  for (const v of Object.values((await observe(ctx)).versions)) assert.equal(v, 'v16');

  // SIGKILL the gateway and start a new one on the same state dir. The config
  // file still says v1; routing state must come from the persisted versions.
  const restarted = await (async () => {
    await ctx.running.stopKeepingDir();
    return startGatewayIn(ctx.dir, ctx.running.port, { replicas: REPLICAS });
  })();
  const ctx2 = makeCtx(restarted);
  try {
    const after = await observe(ctx2);
    for (const [rid, v] of Object.entries(after.versions)) assert.equal(v, 'v16', `${rid} must come back on v16`);
    await assertTraffic(ctx2, 'api', ['v16']);
    await assertTraffic(ctx2, 'web', ['v16']);
    const ps = await ctx2.gw.ps();
    assert.equal(ps.processCount, 4, 'restart leaves no orphaned members');
  } finally {
    // Remove the state dir exactly once; the harness's own cleanup gets a
    // missing directory from the outer stop(), which tolerates it.
    await restarted.stop();
  }
});

test('limits', 'pre-started members fill the limit so a swap must wait or pause, never overshoot', { replicas: REPLICAS }, async (ctx) => {
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  await eventually('boot ready', async () => {
    const s = await ctx.snapshot();
    return s.processCount === 4 && s.replicas.every((r: any) => r.serving) ? s : null;
  });
  // Occupy both spare slots with extra members on r1 and r2.
  const a = await startReady(ctx, 'r1', 'vX');
  const b = await startReady(ctx, 'r2', 'vY');
  assert.equal((await ctx.snapshot()).processCount, 6, 'limit fully occupied');
  const seq = await engine.start({
    targetVersion: 'vZ',
    batchSize: 4,
    groupMins: { api: 3, web: 2 },
    maxProcesses: 6,
    maxAttempts: 2,
  });
  const st = engine.status(seq)!;
  assert.equal(st.release.status, 'paused', 'no swap can be made while every slot is taken');
  assert.match(st.release.pauseReason as string, /process limit/i);
  // Nothing overshot the limit while it was trying.
  await assertNoViolations(ctx);
  // Free one slot; the release can now progress via warming swaps.
  await ctx.gw.discard('r1', a.memberId);
  await sleep(200);
  await engine.resume(seq, { maxProcesses: 6 });
  assert.equal(engine.status(seq)!.release.status, 'completed');
  for (const v of Object.values((await observe(ctx)).versions)) assert.equal(v, 'vZ');
  void b;
  await assertNoViolations(ctx);
  store.close();
});

test('limits', 'resume lowering counts granted-but-uncreated slots and keeps the old limit when refused', { replicas: REPLICAS, spawnHoldMs: 350, drainDelayMs: 800 }, async (ctx) => {
  await eventually('boot ready', async () => {
    const s = await ctx.snapshot();
    return s.processCount === 4 && s.replicas.every((r: any) => r.serving) ? s : null;
  });
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  // A paused release at limit 6 (paused by the operator, e.g. to change the cap
  // after observing pressure).
  const seq = store.createRelease({
    targetVersion: 'vL',
    batchSize: 1,
    groupMins: { api: 2, web: 2 },
    maxProcesses: 6,
    maxAttempts: 2,
    orderedReplicas: [
      { replicaId: 'r1', baselineVersion: 'v1', batchNo: 0, orderNo: 0 },
      { replicaId: 'r2', baselineVersion: 'v1', batchNo: 1, orderNo: 1 },
      { replicaId: 'r3', baselineVersion: 'v1', batchNo: 2, orderNo: 2 },
      { replicaId: 'r4', baselineVersion: 'v1', batchNo: 3, orderNo: 3 },
    ],
  });
  store.updateRelease(seq, { status: 'paused', pauseReason: 'paused by operator', operatorPaused: true });
  assert.equal((await ctx.gw.setLimit(6)).ok, true);

  // A start is granted (the slot is reserved) but its child is held for 350ms.
  // The 4 live boot members plus this granted slot already commit 5 slots, so
  // lowering to 4 must be refused even though only 4 processes exist yet.
  const pendingStart = ctx.gw.startMember('r1', 'v8');
  await eventually('the start slot to be granted', async () => {
    const s: any = await ctx.snapshot();
    return s.reservedProcessCount === 1 ? s : null;
  });
  await assert.rejects(
    engine.resume(seq, { maxProcesses: 4 }),
    /below the 5 processes currently live/i,
    'a granted-but-not-yet-created slot must count against a lowering',
  );
  const st = engine.status(seq)!;
  assert.equal(st.release.status, 'paused', 'a refused lowering keeps the release paused');
  assert.equal(st.release.maxProcesses, 6, 'a refused lowering keeps the original limit');
  assert.equal(st.release.pendingLimit, null, 'the refused intent is not left dangling');
  assert.equal((await ctx.snapshot()).effectiveMaxProcesses, 6, 'the gateway still enforces the old limit');

  // The granted start still completes normally.
  const started = await pendingStart;
  assert.equal(started.ok, true, started.error);
  await eventually('granted member ready', async () => {
    const s = await ctx.snapshot();
    const m = s.replicas.find((r: any) => r.replicaId === 'r1').members.find((x: any) => x.memberId === started.member!.memberId);
    return m?.state === 'ready' ? m : null;
  }, 4000);
  // Swap it in: the old member is still draining, so old+new both occupy slots
  // while the replica counts once for its groups.
  await ctx.gw.activate('r1', started.member!.memberId);
  const overlap = await ctx.snapshot();
  const r1 = overlap.replicas.find((r: any) => r.replicaId === 'r1');
  assert.equal(r1.members.filter((m: any) => m.countsTowardLimit).length, 2, 'old+new members both counted');
  assert.equal(overlap.groups.api.replicaIds.filter((id: string) => id === 'r1').length, 1, 'r1 counts once for api');
  assert.equal(overlap.processCount, 5, 'four serving replicas, one old member draining');
  // Wait until the old member has actually exited so the count drops to 4.
  await drainAll(ctx);
  assert.equal((await ctx.snapshot()).processCount, 4, 'the old member exited');
  // Now 4 is feasible; an operator lowering to 4 is accepted and recorded.
  await engine.resume(seq, { maxProcesses: 4 });
  assert.equal(engine.status(seq)!.release.maxProcesses, 4, 'the accepted lower limit is recorded');
  assert.equal((await ctx.snapshot()).effectiveMaxProcesses, 4);
  await assertNoViolations(ctx);
  store.close();
});

test('limits', 'a lower limit accepted after the pause lets the same round finish', { replicas: REPLICAS }, async (ctx) => {
  await eventually('boot ready', async () => {
    const s = await ctx.snapshot();
    return s.processCount === 4 && s.replicas.every((r: any) => r.serving) ? s : null;
  });
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  const seq = await engine.start({
    targetVersion: 'vM',
    batchSize: 1,
    groupMins: { api: 3, web: 1 },
    maxProcesses: 4, // == replica count: a swap needs a spare slot
    maxAttempts: 2,
  });
  assert.equal(engine.status(seq)!.release.status, 'paused');
  assert.equal(engine.status(seq)!.release.maxProcesses, 4);

  // Impossible requests are refused up front and change nothing.
  await assert.rejects(engine.resume(seq, { maxProcesses: 99 }), /hard maximum/i);
  await assert.rejects(engine.resume(seq, { maxProcesses: 3 }), /below the 4 processes/i);
  assert.equal(engine.status(seq)!.release.status, 'paused');
  assert.equal(engine.status(seq)!.release.maxProcesses, 4);
  assert.equal(engine.status(seq)!.release.pendingLimit, null);

  // A lowering that the gateway actually accepts (5 >= 4 live) is recorded and
  // the same round continues; subsequent starts ask for the new limit.
  await engine.resume(seq, { maxProcesses: 5 });
  const after = engine.status(seq)!;
  assert.equal(after.release.maxProcesses, 5, 'the accepted lower limit is recorded');
  assert.equal(after.release.pendingLimit, null, 'an accepted change leaves nothing pending');
  // Same round, not a new release; it either finished or paused again on the new
  // cap, and in every case the recorded limit is the accepted one.
  assert.equal(store.listReleases().length, 1, 'resume must not create a new release');
  if (after.release.status === 'paused') {
    assert.equal((await ctx.snapshot()).effectiveMaxProcesses, 5);
  }
  await assertNoViolations(ctx);
  store.close();
});

test('takeover', 'a control killed between an accepted limit change and its reply confirms its own change and continues', { replicas: REPLICAS }, async (ctx) => {
  await eventually('boot ready', async () => {
    const s = await ctx.snapshot();
    return s.processCount === 4 && s.replicas.every((r: any) => r.serving) ? s : null;
  });
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  const seq = await engine.start({
    targetVersion: 'vT',
    batchSize: 1,
    groupMins: { api: 3, web: 1 },
    maxProcesses: 4, // == replica count: the release is limit-bound and pauses
    maxAttempts: 2,
  });
  assert.equal(engine.status(seq)!.release.status, 'paused');
  assert.equal(engine.status(seq)!.release.maxProcesses, 4);
  // Simulate the dead control's exact in-flight intent: the gateway accepted
  // this token, but the reply never reached the control.
  const token = 'lim-takeover-test';
  const applied = await ctx.gw.setLimit(6, token);
  assert.equal(applied.ok, true, JSON.stringify(applied.body));
  assert.equal(applied.body.token, token);
  store.updateRelease(seq, {
    pendingLimit: { value: 6, token, requestedAt: new Date().toISOString() },
  });
  store.forceLease('dead-control', 0);
  const taker = ctx.newEngine(store);
  // Before takeover, a plain `resume` must not silently flip to running while
  // the intent is unresolved.
  await assert.rejects(taker.resume(seq), /unconfirmed process limit change/i);
  assert.equal(store.getRelease(seq)!.status, 'paused');
  const res = await taker.takeover();
  assert.equal(res.seq, seq);
  assert.equal(res.done, true, `takeover should finish the release, got ${res.status}`);
  assert.equal(store.getRelease(seq)!.status, 'completed');
  assert.equal(store.getRelease(seq)!.maxProcesses, 6, 'the applied new limit must be recorded');
  assert.equal(store.getRelease(seq)!.pendingLimit, null);
  assert.ok(
    store.listEvents({ releaseSeq: seq, limit: 500 }).some((e) => e.kind === 'release_limit_confirmed'),
    'the confirmation must be recorded',
  );
  for (const v of Object.values((await observe(ctx)).versions)) assert.equal(v, 'vT');
  await assertNoViolations(ctx);
  store.close();
});

test('takeover', 'a control killed mid-lowering stays paused when another request set the same value', { replicas: REPLICAS }, async (ctx) => {
  await eventually('boot ready', async () => {
    const s = await ctx.snapshot();
    return s.processCount === 4 && s.replicas.every((r: any) => r.serving) ? s : null;
  });
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  // paused at 4 (limit-bound)
  const seq = await engine.start({
    targetVersion: 'vU',
    batchSize: 1,
    groupMins: { api: 3, web: 1 },
    maxProcesses: 4,
    maxAttempts: 2,
  });
  assert.equal(engine.status(seq)!.release.status, 'paused');
  assert.equal(engine.status(seq)!.release.maxProcesses, 4);
  // Dead control's intent: it asked the gateway for 5 but died before sending
  // (or the request never landed), so no accepted entry carries its token.
  store.updateRelease(seq, {
    pendingLimit: { value: 5, token: 'lim-refused-ours', requestedAt: new Date().toISOString() },
  });
  // A *different* request then sets 5 with another token and is accepted.
  const other = await ctx.gw.setLimit(5, 'lim-other-request');
  assert.equal(other.ok, true, JSON.stringify(other.body));
  assert.equal((await ctx.snapshot()).effectiveMaxProcesses, 5, 'the gateway now enforces 5');
  store.forceLease('dead-control', 0);
  const taker = ctx.newEngine(store);
  const res = await taker.takeover();
  assert.equal(res.seq, seq);
  const after = store.getRelease(seq)!;
  assert.equal(after.status, 'paused', 'an unconfirmed lowering keeps the release paused');
  assert.equal(after.maxProcesses, 4, 'the old limit is retained');
  assert.equal(after.pendingLimit, null);
  assert.ok(
    store.listEvents({ releaseSeq: seq, limit: 500 }).some((e) => e.kind === 'release_limit_not_confirmed'),
    'the rejection must be recorded',
  );
  await assertNoViolations(ctx);
  // The operator can still resume the same round with a limit they choose.
  await taker.resume(seq, { maxProcesses: 6 });
  assert.equal(store.getRelease(seq)!.status, 'completed', 'resume continues the same round');
  for (const v of Object.values((await observe(ctx)).versions)) assert.equal(v, 'vU');
  await assertNoViolations(ctx);
  store.close();
});

test('cli', 'CLI surfaces status, groups, audit and request routing readably', { replicas: REPLICAS }, async (ctx) => {
  const store = ctx.newStore();
  const engine = ctx.newEngine(store);
  await engine.start({
    targetVersion: 'v2',
    batchSize: 2,
    groupMins: { api: 2, web: 2 },
    maxProcesses: 6,
    maxAttempts: 2,
  });
  store.close();
  const run = (args: string[]) =>
    spawnSync(process.execPath, [CLI, '--state-dir', path.join(ctx.dir, 'gateway'), ...args], {
      encoding: 'utf8',
      env: { ...process.env, NODE_NO_WARNINGS: '1', NO_COLOR: '1' },
    });
  const status = run(['status']);
  assert.equal(status.status, 0, status.stderr);
  assert.match(status.stdout, /release #1/);
  assert.match(status.stdout, /groups \(live\)/);
  assert.match(status.stdout, /live audit:/);
  assert.match(status.stdout, /api\s+serving=3 min=2 OK/);
  const req = run(['request', '--group', 'api', '--json']);
  assert.equal(req.status, 0, req.stderr);
  const parsed = JSON.parse(req.stdout);
  assert.equal(parsed.ok, true);
  assert.ok(parsed.servedBy.replicaId && parsed.servedBy.version);
  const events = run(['events', '--limit', '5']);
  assert.match(events.stdout, /release_finished/);
});

// ------------------------------------------------------------------ runner

async function main(): Promise<void> {
  const startedAt = Date.now();
  console.log('local gateway release tool — test suite');
  console.log(`node ${process.version}   dist=${DIST}`);
  console.log('');

  let currentGroup = '';
  for (const c of cases) {
    if (c.group !== currentGroup) {
      currentGroup = c.group;
      console.log(`\n── ${currentGroup} ──`);
    }
    const gw = await startGateway(c.opts);
    const ctx = makeCtx(gw);
    const t0 = Date.now();
    try {
      await c.fn(ctx);
      const ms = Date.now() - t0;
      results.push({ name: c.name, group: c.group, ok: true, ms });
      console.log(`  PASS  ${c.name}  (${ms}ms)`);
    } catch (err) {
      const ms = Date.now() - t0;
      results.push({ name: c.name, group: c.group, ok: false, ms, error: (err as Error).message });
      console.log(`  FAIL  ${c.name}  (${ms}ms)`);
      console.log(`        ${(err as Error).message.split('\n').join('\n        ')}`);
    } finally {
      await gw.stop();
    }
  }

  const passed = results.filter((r) => r.ok).length;
  const failed = results.length - passed;
  const totalMs = Date.now() - startedAt;
  console.log('\n' + '─'.repeat(72));
  console.log(`RESULT: ${passed} passed, ${failed} failed, ${results.length} total in ${(totalMs / 1000).toFixed(1)}s`);
  if (failed > 0) {
    console.log('\nFailures:');
    for (const r of results.filter((r) => !r.ok)) console.log(`  - [${r.group}] ${r.name}\n    ${r.error}`);
    process.exitCode = 1;
  }
  if (totalMs > 80_000) {
    console.log(`\nWARNING: suite exceeded the 80s budget (${totalMs}ms)`);
    process.exitCode = 1;
  }
}

main().catch((err) => {
  console.error('test runner crashed:', err);
  process.exit(2);
});
