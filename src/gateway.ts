/**
 * The gateway is the data plane. It:
 *  - starts one service process (member) per replica at boot, reading config once,
 *  - routes group traffic to serving replicas and reports which replica/version served,
 *  - performs primitive member lifecycle operations for the control plane
 *    (start candidate / activate / discard),
 *  - enforces the machine process ceiling, counting starting, ready and draining
 *    processes,
 *  - keeps serving when the control process dies, and
 *  - continuously audits per-group servable replica counts against the operator's
 *    per-release minimums.
 */
import * as http from 'node:http';
import * as path from 'node:path';
import * as fs from 'node:fs';
import { spawn, ChildProcess } from 'node:child_process';
import {
  GatewayConfig,
  GatewaySnapshot,
  MemberConfig,
  MemberSnapshot,
  MemberState,
  ReplicaSnapshot,
  GroupSnapshot,
  StartMemberResult,
  RequestResult,
} from './types';
import { freePort, httpJson, nowIso, randomId, flagString, parseArgs, sleep } from './util';

interface Member {
  memberId: string;
  replicaId: string;
  serviceName: string;
  groups: string[];
  version: string;
  origin: 'boot' | 'control' | 'auto';
  state: MemberState;
  pid: number | null;
  port: number;
  configPath: string;
  config: MemberConfig;
  child: ChildProcess | null;
  startedAt: string;
  readyAt: string | null;
  exitedAt: string | null;
  exitReason: string | null;
  stderrTail: string;
  everReady: boolean;
  closing: 'drain' | 'discard' | null;
  closeTimer: NodeJS.Timeout | null;
}

interface Replica {
  id: string;
  serviceName: string;
  groups: string[];
  desiredVersion: string;
  activeMemberId: string | null;
  members: Map<string, Member>;
  healing: boolean;
  /** Replica has been taken out of rotation for a cold swap and must come back. */
  coldSwapping: boolean;
  /** When set, the gateway itself restores the replica if no member appears. */
  coldSwapHealAt: number | null;
}

interface AuditState {
  mins: Record<string, number> | null;
  expectSetAt: string | null;
  minObserved: Record<string, number>;
  violations: Array<{
    ts: string;
    group: string;
    count: number;
    min: number;
    reason: string;
    activeVersions: Record<string, string>;
  }>;
  maxProcesses: number;
  limitViolations: Array<{ ts: string; processCount: number; limit: number }>;
  samples: number;
}

interface ConfigDefaults {
  startDelayMs: number;
  drainDelayMs: number;
  readyTimeoutMs: number;
  /** How long a cold-swapped replica may stay out of rotation before the
   *  gateway heals it itself (the control normally finishes in milliseconds;
   *  this only matters if the control dies mid-cold-swap). */
  coldSwapGraceMs: number;
  /** Fault-injection: hold a granted process slot before the child is created,
   *  widening the window in which "granted but not yet created" is observable. */
  spawnHoldMs: number;
}

export class Gateway {
  readonly bootId = randomId('boot');
  private stateDir: string;
  private defaults: ConfigDefaults;
  private replicas = new Map<string, Replica>();
  private members = new Map<string, Member>();
  private groups = new Map<string, Set<string>>();
  private reserved = 0;
  private memberSeq = 0;
  private effectiveMaxProcesses: number;
  private hardMaxProcesses: number;
  private server: http.Server | null = null;
  private shuttingDown = false;
  private rr = new Map<string, number>();
  private crashRemaining: Map<string, number> = new Map();
  private crashReasons: Map<string, string> = new Map();
  private delayFixtures: NonNullable<NonNullable<GatewayConfig['fixtures']>['delays']> = [];
  private auditState: AuditState = {
    mins: null,
    expectSetAt: null,
    minObserved: {},
    violations: [],
    limitViolations: [],
    maxProcesses: 0,
    samples: 0,
  };
  private ensureTimers = new Map<string, NodeJS.Timeout>();
  private auditTimer: NodeJS.Timeout | null = null;
  private logSink: (kind: string, message: string, details?: unknown) => void;
  private desiredStatePath = '';
  private desiredSaveTimer: NodeJS.Timeout | null = null;
  private logRing: Array<{ id: number; ts: string; kind: string; message: string; details?: unknown }> = [];
  private logRingSeq = 0;
  private logRingCap = 2000;
  /** Last accepted process-limit changes, newest last, each with the token the
   *  requesting control supplied (if any) and its boot id. Lets a restarted
   *  control confirm that *its* request was the one applied, even when another
   *  request set the same value, and survives a gateway restart within the same
   *  state directory. */
  private limitHistory: Array<{ bootId: string; value: number; token: string | null; ts: string }> = [];
  private limitHistoryCap = 50;
  private limitHistoryPath = '';

  constructor(config: GatewayConfig, logSink?: (kind: string, message: string, details?: unknown) => void) {
    this.stateDir = config.stateDir;
    this.hardMaxProcesses = config.maxProcesses;
    this.effectiveMaxProcesses = config.maxProcesses;
    this.defaults = {
      startDelayMs: config.timing?.startDelayMs ?? 60,
      drainDelayMs: config.timing?.drainDelayMs ?? 80,
      readyTimeoutMs: config.timing?.readyTimeoutMs ?? 5000,
      coldSwapGraceMs: config.timing?.coldSwapGraceMs ?? 1500,
      spawnHoldMs: config.timing?.spawnHoldMs ?? 0,
    };
    this.logSink = logSink ?? (() => {});
    this.delayFixtures = config.fixtures?.delays ?? [];
    for (const c of config.fixtures?.crashes ?? []) {
      const key = `${c.replicaId}@${c.version}`;
      this.crashRemaining.set(key, Math.max(0, c.times));
      if (c.reason) this.crashReasons.set(key, c.reason);
    }
    if (config.replicas.length === 0) throw new Error('gateway config has no replicas');
    let totalGroups = 0;
    for (const r of config.replicas) {
      if (this.replicas.has(r.id)) throw new Error(`duplicate replica id ${r.id}`);
      if (!r.groups || r.groups.length === 0) throw new Error(`replica ${r.id} has no groups`);
      const rep: Replica = {
        id: r.id,
        serviceName: r.serviceName ?? r.id,
        groups: [...r.groups],
        desiredVersion: r.version ?? config.defaultVersion,
        activeMemberId: null,
        members: new Map(),
        healing: false,
        coldSwapping: false,
        coldSwapHealAt: null,
      };
      this.replicas.set(r.id, rep);
      for (const g of r.groups) {
        if (!this.groups.has(g)) this.groups.set(g, new Set());
        this.groups.get(g)!.add(r.id);
        totalGroups++;
      }
    }
    if (config.replicas.length > this.hardMaxProcesses) {
      throw new Error(
        `maxProcesses ${this.hardMaxProcesses} is below the number of replicas ${config.replicas.length}`,
      );
    }
    fs.mkdirSync(path.join(this.stateDir, 'members'), { recursive: true });
    // Route at the version this replica last served, if the gateway has run
    // before. The config file only supplies a replica's *initial* version; after
    // that, releases own the version and it must survive a gateway restart.
    this.desiredStatePath = path.join(this.stateDir, 'desired-versions.json');
    this.limitHistoryPath = path.join(this.stateDir, 'limit-history.json');
    try {
      if (fs.existsSync(this.limitHistoryPath)) {
        const loaded = JSON.parse(fs.readFileSync(this.limitHistoryPath, 'utf8'));
        if (Array.isArray(loaded)) {
          this.limitHistory = loaded
            .filter((e: any) => typeof e?.value === 'number')
            .map((e: any) => ({
              bootId: String(e.bootId ?? ''),
              value: Number(e.value),
              token: typeof e.token === 'string' ? e.token : null,
              ts: String(e.ts ?? ''),
            }))
            .slice(-this.limitHistoryCap);
        }
      }
    } catch (err) {
      this.log('limit_history_load_failed', `could not read ${this.limitHistoryPath}: ${(err as Error).message}`);
    }
    try {
      if (fs.existsSync(this.desiredStatePath)) {
        const saved = JSON.parse(fs.readFileSync(this.desiredStatePath, 'utf8')) as Record<string, string>;
        for (const rep of this.replicas.values()) {
          if (typeof saved[rep.id] === 'string' && saved[rep.id]) rep.desiredVersion = saved[rep.id];
        }
        this.log('routing_state_loaded', `loaded persisted desired versions for ${Object.keys(saved).length} replica(s)`, saved);
      }
    } catch (err) {
      this.log('routing_state_load_failed', `could not read ${this.desiredStatePath}: ${(err as Error).message}`);
    }
  }

  /** Spawn the boot member of every replica and wait until each is ready or failed. */
  async boot(): Promise<void> {
    const jobs: Promise<unknown>[] = [];
    for (const rep of this.replicas.values()) {
      jobs.push(this.spawnMember(rep, rep.desiredVersion, 'boot').catch(() => null));
    }
    await Promise.all(jobs);
    await Promise.all(
      [...this.members.values()].map((m) =>
        this.waitForSettled(m.memberId, this.defaults.readyTimeoutMs + 500).catch(() => null),
      ),
    );
    for (const rep of this.replicas.values()) {
      const ready = [...rep.members.values()].find((m) => m.state === 'ready');
      if (ready) {
        await this.activate(rep, ready);
      } else {
        const failed = [...rep.members.values()].find((m) => m.state === 'failed');
        this.log('boot_replica_failed', `replica ${rep.id} has no servable member`, {
          replicaId: rep.id,
          reason: failed?.exitReason ?? 'unknown',
        });
      }
    }
    this.audit('boot');
  }

  async listen(port: number): Promise<number> {
    const server = http.createServer((req, res) => {
      this.handle(req, res).catch((err) => {
        this.sendJson(res, 500, { error: (err as Error).message });
      });
    });
    this.server = server;
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(port, '127.0.0.1', () => resolve());
    });
    this.auditTimer = setInterval(() => this.audit('sample'), 10);
    this.auditTimer.unref();
    const addr = server.address();
    const actual = typeof addr === 'object' && addr ? addr.port : port;
    fs.writeFileSync(
      path.join(this.stateDir, 'gateway.runtime.json'),
      JSON.stringify({ pid: process.pid, port: actual, bootId: this.bootId, startedAt: nowIso() }, null, 2),
    );
    return actual;
  }

  /** Debounced write of the routing state so a gateway restart keeps versions. */
  private persistDesiredVersions(): void {
    if (!this.desiredStatePath) return;
    if (this.desiredSaveTimer) return;
    this.desiredSaveTimer = setTimeout(() => {
      this.desiredSaveTimer = null;
      try {
        const state: Record<string, string> = {};
        for (const rep of this.replicas.values()) state[rep.id] = rep.desiredVersion;
        const tmp = this.desiredStatePath + '.tmp';
        fs.writeFileSync(tmp, JSON.stringify(state, null, 2));
        fs.renameSync(tmp, this.desiredStatePath);
      } catch (err) {
        this.log('routing_state_save_failed', `could not persist desired versions: ${(err as Error).message}`);
      }
    }, 20);
    this.desiredSaveTimer.unref();
  }

  private log(kind: string, message: string, details?: unknown): void {
    this.logRingSeq++;
    this.logRing.push({ id: this.logRingSeq, ts: nowIso(), kind, message, details });
    if (this.logRing.length > this.logRingCap) this.logRing.splice(0, this.logRing.length - this.logRingCap);
    this.logSink(kind, message, details);
  }

  /** Gateway-side event history (survives control restarts, lost on gateway restart). */
  recentLogs(opts: { sinceId?: number; kind?: string; limit?: number } = {}): unknown {
    const limit = Math.min(Math.max(opts.limit ?? 200, 1), 2000);
    let rows = this.logRing;
    if (opts.sinceId !== undefined) rows = rows.filter((r) => r.id > opts.sinceId!);
    if (opts.kind) rows = rows.filter((r) => r.kind === opts.kind);
    return { total: this.logRingSeq, logs: rows.slice(-limit) };
  }

  private recordLimitChange(value: number, token: string | null): void {
    this.limitHistory.push({ bootId: this.bootId, value, token, ts: nowIso() });
    if (this.limitHistory.length > this.limitHistoryCap) {
      this.limitHistory.splice(0, this.limitHistory.length - this.limitHistoryCap);
    }
    try {
      const tmp = this.limitHistoryPath + '.tmp';
      fs.writeFileSync(tmp, JSON.stringify(this.limitHistory, null, 2));
      fs.renameSync(tmp, this.limitHistoryPath);
    } catch (err) {
      this.log('limit_history_save_failed', `could not persist accepted limit changes: ${(err as Error).message}`);
    }
  }

  // ---------------------------------------------------------------- process limit

  private liveProcessCount(): number {
    let n = 0;
    for (const m of this.members.values()) {
      if (m.state === 'starting' || m.state === 'ready' || m.state === 'draining') n++;
    }
    return n;
  }

  private countedProcessCount(): number {
    return this.liveProcessCount() + this.reserved;
  }

  // ---------------------------------------------------------------- spawning

  private delayFor(replicaId: string, version: string): { startDelayMs: number; drainDelayMs: number } {
    let start = this.defaults.startDelayMs;
    let drain = this.defaults.drainDelayMs;
    for (const d of this.delayFixtures) {
      const replicaMatch = d.replicaId === undefined || d.replicaId === replicaId;
      const versionMatch = d.version === undefined || d.version === version;
      if (replicaMatch && versionMatch) {
        if (d.startDelayMs !== undefined) start = d.startDelayMs;
        if (d.drainDelayMs !== undefined) drain = d.drainDelayMs;
      }
    }
    return { startDelayMs: start, drainDelayMs: drain };
  }

  private activeMember(rep: Replica): Member | null {
    if (!rep.activeMemberId) return null;
    return rep.members.get(rep.activeMemberId) ?? null;
  }

  private servingMember(rep: Replica): Member | null {
    const m = this.activeMember(rep);
    return m && m.state === 'ready' ? m : null;
  }

  async spawnMember(
    rep: Replica,
    version: string,
    origin: 'boot' | 'control' | 'auto',
  ): Promise<StartMemberResult> {
    if (this.shuttingDown) {
      return { ok: false, code: 'stopped', error: 'gateway shutting down', processCount: this.liveProcessCount(), maxProcesses: this.effectiveMaxProcesses };
    }
    if (this.countedProcessCount() + 1 > this.effectiveMaxProcesses) {
      const result: StartMemberResult = {
        ok: false,
        code: 'process_limit',
        error: `process limit reached: ${this.countedProcessCount()} live/reserved of ${this.effectiveMaxProcesses}`,
        processCount: this.countedProcessCount(),
        maxProcesses: this.effectiveMaxProcesses,
      };
      this.log('process_limit', result.error!, { replicaId: rep.id, version });
      return result;
    }
    this.reserved++;
    try {
      // Fault-injection window: the slot is granted and counted, but the child
      // process does not exist yet. A concurrent limit lowering must still see
      // this slot as taken.
      if (this.defaults.spawnHoldMs > 0) await sleep(this.defaults.spawnHoldMs);
      const port = await freePort();
      const memberId = `${rep.id}@${version}#${++this.memberSeq}`;
      const delays = this.delayFor(rep.id, version);
      const crashKey = `${rep.id}@${version}`;
      const remainingCrashes = this.crashRemaining.get(crashKey) ?? 0;
      const failBeforeReady = remainingCrashes > 0;
      if (failBeforeReady) {
        this.crashRemaining.set(crashKey, remainingCrashes - 1);
        // Re-register the key so fixtures remain visible with the decremented count.
        if ((this.crashRemaining.get(crashKey) ?? 0) === 0) this.crashRemaining.set(crashKey, 0);
      }
      const config: MemberConfig = {
        memberId,
        replicaId: rep.id,
        serviceName: rep.serviceName,
        groups: rep.groups,
        version,
        listenPort: port,
        startDelayMs: delays.startDelayMs,
        drainDelayMs: delays.drainDelayMs,
        failBeforeReady,
        failReason: failBeforeReady
          ? this.crashReasons.get(crashKey) ?? `scripted start failure for ${crashKey}`
          : null,
      };
      const configPath = path.join(this.stateDir, 'members', `${memberId.replace(/[^a-zA-Z0-9_.-]/g, '_')}.json`);
      fs.writeFileSync(configPath, JSON.stringify(config, null, 2));
      const upstreamPath = path.join(__dirname, 'upstream.js');
      const child = spawn(process.execPath, [upstreamPath, configPath], {
        stdio: ['ignore', 'pipe', 'pipe'],
        env: { ...process.env, NODE_NO_WARNINGS: '1' },
      });
      const member: Member = {
        memberId,
        replicaId: rep.id,
        serviceName: rep.serviceName,
        groups: [...rep.groups],
        version,
        origin,
        state: 'starting',
        pid: child.pid ?? null,
        port,
        configPath,
        config,
        child,
        startedAt: nowIso(),
        readyAt: null,
        exitedAt: null,
        exitReason: null,
        stderrTail: '',
        everReady: false,
        closing: null,
        closeTimer: null,
      };
      this.members.set(memberId, member);
      rep.members.set(memberId, member);
      this.wireChild(rep, member);
      this.audit(`member_start ${memberId}`);
      this.log('member_spawned', `spawned ${memberId} (pid ${child.pid}) version ${version}`, {
        replicaId: rep.id,
        memberId,
        version,
        origin,
        pid: child.pid,
        port,
      });
      return {
        ok: true,
        member: this.memberSnapshot(member),
        processCount: this.liveProcessCount(),
        maxProcesses: this.effectiveMaxProcesses,
      };
    } catch (err) {
      return {
        ok: false,
        code: 'spawn_error',
        error: (err as Error).message,
        processCount: this.liveProcessCount(),
        maxProcesses: this.effectiveMaxProcesses,
      };
    } finally {
      this.reserved--;
    }
  }

  private wireChild(rep: Replica, member: Member): void {
    const child = member.child!;
    let buf = '';
    child.stdout?.setEncoding('utf8');
    child.stdout?.on('data', (chunk: string) => {
      buf += chunk;
      let idx: number;
      while ((idx = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, idx).trim();
        buf = buf.slice(idx + 1);
        if (!line) continue;
        let evt: any;
        try {
          evt = JSON.parse(line);
        } catch {
          continue;
        }
        if (evt.event === 'ready' && member.state === 'starting') {
          member.state = 'ready';
          member.readyAt = nowIso();
          member.everReady = true;
          this.audit(`member_ready ${member.memberId}`);
          this.log('member_ready', `${member.memberId} ready on port ${member.port}`, {
            replicaId: rep.id,
            memberId: member.memberId,
            version: member.version,
            pid: member.pid,
            port: member.port,
          });
          if (member.origin === 'auto' && !this.servingMember(rep)) {
            void this.activate(rep, member).catch((err) => {
              this.log('auto_activate_failed', `auto activation failed for ${rep.id}: ${(err as Error).message}`, {
                replicaId: rep.id,
              });
            });
          }
        } else if (evt.event === 'failed') {
          member.exitReason = `start failure: ${evt.reason ?? 'unknown'}`;
          this.log('member_start_failed', `${member.memberId} failed to become ready: ${evt.reason}`, {
            replicaId: rep.id,
            memberId: member.memberId,
            version: member.version,
          });
        } else if (evt.event === 'draining') {
          if (member.state === 'ready' || member.state === 'starting') {
            member.state = 'draining';
            this.audit(`member_draining ${member.memberId}`);
          }
        }
      }
    });
    child.stderr?.setEncoding('utf8');
    child.stderr?.on('data', (chunk: string) => {
      member.stderrTail = (member.stderrTail + chunk).slice(-800);
    });
    const readyTimer = setTimeout(() => {
      if (member.state === 'starting') {
        member.exitReason = `ready timeout after ${this.defaults.readyTimeoutMs}ms`;
        this.log('member_ready_timeout', `${member.memberId} did not become ready in time`, {
          replicaId: rep.id,
          memberId: member.memberId,
        });
        this.killChild(member, 'SIGKILL');
      }
    }, this.defaults.readyTimeoutMs + 250);
    readyTimer.unref();
    member.closeTimer = readyTimer; // reused for ready timeout until close begins
    child.once('exit', (code, signal) => {
      clearTimeout(member.closeTimer!);
      member.closeTimer = null;
      const wasActive = rep.activeMemberId === member.memberId;
      member.pid = null;
      if (member.state === 'exited' || member.state === 'failed') {
        if (wasActive && member.state === 'failed') this.scheduleEnsureServing(rep);
        return;
      }
      const reason = member.closing
        ? member.closing === 'drain'
          ? 'drained'
          : 'discarded'
        : member.exitReason ??
          (code !== null && code !== 0 ? `exited with code ${code}` : `exited (signal ${signal ?? 'unknown'})`);
      if (member.closing) {
        member.state = 'exited';
        member.exitReason = reason;
        member.exitedAt = nowIso();
        this.log('member_exited', `${member.memberId} ${reason}`, {
          replicaId: rep.id,
          memberId: member.memberId,
          version: member.version,
        });
      } else {
        member.state = 'failed';
        member.exitedAt = nowIso();
        member.exitReason = member.exitReason ?? reason;
        if (member.stderrTail.trim()) {
          member.exitReason += ` | stderr: ${member.stderrTail.trim().slice(-400)}`;
        }
        this.log('member_failed', `${member.memberId} failed: ${member.exitReason}`, {
          replicaId: rep.id,
          memberId: member.memberId,
          version: member.version,
          code,
          signal,
        });
        if (wasActive && member.everReady) this.scheduleEnsureServing(rep);
      }
      this.audit(`member_exit ${member.memberId}`);
    });
    child.once('error', (err) => {
      member.exitReason = `spawn error: ${err.message}`;
      this.log('member_spawn_error', `${member.memberId}: ${err.message}`, {
        replicaId: rep.id,
        memberId: member.memberId,
      });
    });
  }

  private killChild(member: Member, signal: NodeJS.Signals): void {
    try {
      member.child?.kill(signal);
    } catch {
      /* ignore */
    }
  }

  async waitForSettled(memberId: string, timeoutMs: number): Promise<Member> {
    const start = Date.now();
    while (Date.now() - start < timeoutMs) {
      const m = this.members.get(memberId);
      if (!m) throw new Error(`unknown member ${memberId}`);
      if (m.state === 'ready' || m.state === 'failed' || m.state === 'exited') return m;
      await new Promise((r) => setTimeout(r, 20));
    }
    throw new Error(`member ${memberId} still ${this.members.get(memberId)?.state} after ${timeoutMs}ms`);
  }

  // ---------------------------------------------------------------- lifecycle ops

  async activate(rep: Replica, member: Member): Promise<MemberSnapshot> {
    if (this.shuttingDown) throw new Error('gateway shutting down');
    if (member.replicaId !== rep.id) throw new Error(`member ${member.memberId} does not belong to replica ${rep.id}`);
    if (member.state !== 'ready') throw new Error(`member ${member.memberId} is ${member.state}, cannot activate`);
    const previous = this.activeMember(rep);
    rep.activeMemberId = member.memberId;
    rep.desiredVersion = member.version;
    rep.coldSwapping = false;
    rep.coldSwapHealAt = null;
    this.audit(`activate ${member.memberId}`);
    this.log('member_activated', `${member.memberId} (${member.version}) now serves replica ${rep.id}`, {
      replicaId: rep.id,
      memberId: member.memberId,
      version: member.version,
      previousMemberId: previous?.memberId ?? null,
      previousVersion: previous?.version ?? null,
    });
    if (previous && previous.memberId !== member.memberId && previous.state !== 'exited') {
      this.beginDrain(previous, 'drain');
    }
    this.persistDesiredVersions();
    this.audit(`activate_done ${member.memberId}`);
    return this.memberSnapshot(member);
  }

  private beginDrain(member: Member, mode: 'drain' | 'discard'): void {
    if (member.state === 'exited' || member.state === 'failed') return;
    member.closing = mode;
    const wasStarting = member.state === 'starting';
    member.state = 'draining';
    this.audit(`${mode} ${member.memberId}`);
    this.log(mode === 'drain' ? 'member_draining' : 'member_discarded', `${member.memberId} ${mode}`, {
      replicaId: member.replicaId,
      memberId: member.memberId,
      version: member.version,
    });
    if (wasStarting) {
      this.killChild(member, 'SIGKILL');
    } else {
      httpJson(`http://127.0.0.1:${member.port}/shutdown`, { method: 'POST', timeoutMs: 800 }).catch(() => {
        this.killChild(member, 'SIGTERM');
      });
      const delay = Math.max(0, member.config.drainDelayMs) + 3000;
      const timer = setTimeout(() => {
        if (member.state === 'draining') this.killChild(member, 'SIGKILL');
      }, delay);
      timer.unref();
    }
    // Ensure state change is observed even if we killed a starting process.
    if (!member.closeTimer) {
      const timer = setTimeout(() => {
        if (member.state === 'draining') this.killChild(member, 'SIGKILL');
      }, 5000);
      timer.unref();
      member.closeTimer = timer;
    }
    this.audit(`${mode}_begun ${member.memberId}`);
  }

  async discard(rep: Replica, memberId: string): Promise<MemberSnapshot> {
    const member = rep.members.get(memberId);
    if (!member) throw new Error(`unknown member ${memberId} for replica ${rep.id}`);
    if (rep.activeMemberId === memberId) throw new Error(`cannot discard active member ${memberId}`);
    if (member.state === 'exited' || member.state === 'failed') return this.memberSnapshot(member);
    await this.beginDrain(member, 'discard');
    const start = Date.now();
    while (Date.now() - start < 2000 && (member.state as MemberState) !== 'exited' && (member.state as MemberState) !== 'failed') {
      await new Promise((r) => setTimeout(r, 20));
    }
    return this.memberSnapshot(member);
  }

  /**
   * Cold swap, used only when every process slot is taken. We stop routing to
   * this replica (it must still leave its groups at/above the minimum, which
   * the control plane has already checked and the gateway re-checks), let it
   * exit, then the caller starts the replacement under the freed slot. While
   * the replica is out of rotation the gateway will NOT auto-heal it; if the
   * control dies mid-cold-swap, its replacement start or a restarted control
   * brings it back at the target version, and the group audit records the dip.
   */
  async beginColdSwap(rep: Replica, expectedMins: Record<string, number>): Promise<{ ok: boolean; error?: string; member?: MemberSnapshot }> {
    if (this.shuttingDown) return { ok: false, error: 'gateway shutting down' };
    const active = this.activeMember(rep);
    if (!active) return { ok: false, error: 'replica has no active member' };
    // Re-check capacity after removing this replica from its groups.
    for (const group of rep.groups) {
      const min = expectedMins[group] ?? 0;
      const total = this.groups.get(group)?.size ?? 0;
      const servingIds = [...(this.groups.get(group) ?? [])].filter((rid) => {
        if (rid === rep.id) return false;
        const r = this.replicas.get(rid);
        return r ? !!this.servingMember(r) : false;
      });
      if (servingIds.length < min) {
        return {
          ok: false,
          error:
            `cannot take ${rep.id} out of group ${group}: would leave ${servingIds.length} serving, below minimum ${min}`,
        };
      }
      if (servingIds.length === 0 && total > 0) {
        return { ok: false, error: `cannot take the last serving replica ${rep.id} out of group ${group}` };
      }
    }
    rep.coldSwapping = true;
    rep.coldSwapHealAt = Date.now() + this.defaults.coldSwapGraceMs;
    rep.activeMemberId = null;
    this.audit(`cold_swap_begin ${rep.id}`);
    this.log('cold_swap_begin', `replica ${rep.id} taken out of rotation for a cold swap`, {
      replicaId: rep.id,
      memberId: active.memberId,
      version: active.version,
      groups: rep.groups,
    });
    this.beginDrain(active, 'drain');
    // Wait for the slot to actually free so the caller can start immediately.
    const start = Date.now();
    while (Date.now() - start < 5000) {
      if (this.liveProcessCount() < this.effectiveMaxProcesses) break;
      await new Promise((r) => setTimeout(r, 15));
    }
    this.audit(`cold_swap_drained ${rep.id}`);
    this.scheduleColdSwapWatchdog(rep);
    return { ok: true, member: this.memberSnapshot(active) };
  }

  /** Mark a cold-swapped replica as back in rotation; caller activates a member next. */
  endColdSwap(rep: Replica): void {
    rep.coldSwapping = false;
    rep.coldSwapHealAt = null;
    // If the control that owned the cold swap is gone and nobody came back,
    // heal the replica ourselves after a grace period. The grace keeps a live
    // control's immediate startMember() from racing with us.
    const anyLive = [...rep.members.values()].some(
      (m) => m.state === 'starting' || m.state === 'ready' || m.state === 'draining',
    );
    if (!anyLive) this.scheduleEnsureServing(rep, 1000);
  }

  /**
   * If a replica was left out of rotation by a cold swap and no member has
   * appeared by the grace deadline, the control that requested it is presumed
   * gone: restore the replica at its desired version so traffic capacity is
   * never permanently lost. A live control finishes well before this.
   */
  private scheduleColdSwapWatchdog(rep: Replica): void {
    const check = () => {
      if (!rep.coldSwapping || this.shuttingDown) return;
      if (this.servingMember(rep)) {
        rep.coldSwapping = false;
        rep.coldSwapHealAt = null;
        return;
      }
      const live = [...rep.members.values()].some(
        (m) => m.state === 'starting' || m.state === 'ready',
      );
      if (live) {
        // Someone is already bringing it back; give that time.
        const t = setTimeout(check, 250);
        t.unref();
        return;
      }
      if (rep.coldSwapHealAt && Date.now() < rep.coldSwapHealAt) {
        const t = setTimeout(check, Math.max(20, (rep.coldSwapHealAt ?? 0) - Date.now()));
        t.unref();
        return;
      }
      this.log('cold_swap_heal', `replica ${rep.id} still out of rotation after cold swap; restoring it at ${rep.desiredVersion}`, {
        replicaId: rep.id,
        version: rep.desiredVersion,
      });
      rep.coldSwapping = false;
      rep.coldSwapHealAt = null;
      void this.ensureServing(rep.id);
    };
    const t = setTimeout(check, this.defaults.coldSwapGraceMs + 50);
    t.unref();
  }

  private scheduleEnsureServing(rep: Replica, delayMs = 50): void {
    if (this.shuttingDown) return;
    if (this.ensureTimers.has(rep.id)) return;
    // While a cold swap is in progress the control owns the replica's return;
    // the cold-swap watchdog handles the case where the control disappears.
    if (rep.coldSwapping && delayMs < 1000) return;
    const timer = setTimeout(() => {
      this.ensureTimers.delete(rep.id);
      void this.ensureServing(rep.id);
    }, delayMs);
    timer.unref();
    this.ensureTimers.set(rep.id, timer);
  }

  /**
   * A replica lost its active member unexpectedly. Pick any ready member, else
   * wait for a starting one, else spawn the desired version so traffic resumes.
   * This runs even if the control process is dead.
   */
  private async ensureServing(replicaId: string): Promise<void> {
    const rep = this.replicas.get(replicaId);
    if (!rep || this.shuttingDown || rep.coldSwapping) return;
    if (this.servingMember(rep)) return;
    const alive = [...rep.members.values()].filter(
      (m) => m.state === 'starting' || m.state === 'ready' || m.state === 'draining',
    );
    const ready = alive.find((m) => m.state === 'ready');
    if (ready) {
      this.log('heal_activate', `activating ready member ${ready.memberId} to restore replica ${rep.id}`, {
        replicaId: rep.id,
        memberId: ready.memberId,
        version: ready.version,
      });
      try {
        await this.activate(rep, ready);
      } catch (err) {
        this.log('heal_failed', `could not activate ${ready.memberId}: ${(err as Error).message}`, {
          replicaId: rep.id,
        });
      }
      return;
    }
    if (alive.some((m) => m.state === 'starting')) {
      // Somebody (control or auto) is already bringing a member up; check again later.
      this.scheduleEnsureServing(rep);
      return;
    }
    if (this.countedProcessCount() + 1 > this.effectiveMaxProcesses) {
      this.log('heal_blocked', `cannot restart replica ${rep.id}: process limit`, { replicaId: rep.id });
      this.scheduleEnsureServing(rep, 250);
      return;
    }
    this.log('heal_spawn', `restarting replica ${rep.id} at version ${rep.desiredVersion}`, {
      replicaId: rep.id,
      version: rep.desiredVersion,
    });
    const res = await this.spawnMember(rep, rep.desiredVersion, 'auto');
    if (!res.ok) {
      this.log('heal_spawn_failed', `restart of ${rep.id} failed: ${res.error}`, { replicaId: rep.id });
      if (res.code !== 'stopped') this.scheduleEnsureServing(rep, 1500);
    }
  }

  // ---------------------------------------------------------------- audit

  audit(reason: string): void {
    try {
      this.auditInner(reason);
    } catch (err) {
      this.log('audit_error', `audit failed: ${(err as Error).message}`, { reason });
    }
  }

  private auditInner(reason: string): void {
    const snapGroups = this.buildGroups();
    const live = this.liveProcessCount();
    this.auditState.samples++;
    if (live > this.auditState.maxProcesses) this.auditState.maxProcesses = live;
    if (live > this.effectiveMaxProcesses) {
      const last = this.auditState.limitViolations[this.auditState.limitViolations.length - 1];
      if (!last || last.processCount !== live || last.limit !== this.effectiveMaxProcesses) {
        this.auditState.limitViolations.push({ ts: nowIso(), processCount: live, limit: this.effectiveMaxProcesses });
        this.log('process_limit_violation', `${live} live processes exceed limit ${this.effectiveMaxProcesses}`, {
          processCount: live,
          limit: this.effectiveMaxProcesses,
          reason,
        });
      }
    }
    if (!this.auditState.mins) return;
    for (const [group, min] of Object.entries(this.auditState.mins)) {
      const g = snapGroups[group];
      const count = g?.count ?? 0;
      const prev = this.auditState.minObserved[group];
      if (prev === undefined || count < prev) this.auditState.minObserved[group] = count;
      if (count < min) {
        const last = this.auditState.violations[this.auditState.violations.length - 1];
        const activeVersions: Record<string, string> = {};
        for (const rid of g?.replicaIds ?? []) {
          const rep = this.replicas.get(rid);
          const m = rep ? this.servingMember(rep) : null;
          if (m) activeVersions[rid] = m.version;
        }
        // Record one entry per *distinct* violation state so the log stays
        // readable, but never drop a state change (the test asserts zero).
        const key = `${group}|${count}|${min}|${JSON.stringify(activeVersions)}`;
        if (!last || (last as any).key !== key) {
          this.auditState.violations.push({ ts: nowIso(), group, count, min, reason, activeVersions, key } as any);
          this.log('group_min_violation', `group ${group} has ${count} serving replicas, min is ${min}`, {
            group,
            count,
            min,
            reason,
          });
        }
      }
    }
  }

  setExpectedMins(mins: Record<string, number>, reset = false): void {
    // Idempotent by default: the control re-asserts the same minimums every
    // tick, which must not wipe the audit history collected so far. `reset` is
    // set once when a new release starts.
    const same =
      !reset &&
      this.auditState.mins &&
      JSON.stringify(this.auditState.mins) === JSON.stringify(mins) &&
      this.auditState.expectSetAt !== null;
    if (same) return;
    this.auditState = {
      mins: { ...mins },
      expectSetAt: nowIso(),
      minObserved: {},
      violations: [],
      limitViolations: this.auditState.limitViolations,
      maxProcesses: this.auditState.maxProcesses,
      samples: this.auditState.samples,
    };
    for (const g of Object.keys(mins)) this.auditState.minObserved[g] = this.buildGroups()[g]?.count ?? 0;
    this.audit('expect_mins');
  }

  clearExpectedMins(): void {
    this.auditState.mins = null;
    this.auditState.expectSetAt = null;
  }

  // ---------------------------------------------------------------- snapshots

  private buildGroups(): Record<string, GroupSnapshot> {
    const out: Record<string, GroupSnapshot> = {};
    for (const [group, replicaIds] of this.groups) {
      const serving: string[] = [];
      const versions: string[] = [];
      for (const rid of [...replicaIds].sort()) {
        const rep = this.replicas.get(rid)!;
        const m = this.servingMember(rep);
        if (m && m.groups.includes(group)) {
          serving.push(rid);
          if (!versions.includes(m.version)) versions.push(m.version);
        }
      }
      out[group] = {
        group,
        replicaIds: serving,
        count: serving.length,
        versions,
        assignedReplicaIds: [...replicaIds].sort(),
      };
    }
    return out;
  }

  private memberSnapshot(m: Member): MemberSnapshot {
    return {
      memberId: m.memberId,
      replicaId: m.replicaId,
      serviceName: m.serviceName,
      version: m.version,
      origin: m.origin,
      state: m.state,
      pid: m.pid,
      port: m.port,
      configPath: m.configPath,
      config: m.config,
      startedAt: m.startedAt,
      readyAt: m.readyAt,
      exitedAt: m.exitedAt,
      exitReason: m.exitReason,
      ageMs: Date.now() - Date.parse(m.startedAt),
      countsTowardLimit: m.state === 'starting' || m.state === 'ready' || m.state === 'draining',
    };
  }

  private replicaSnapshot(rep: Replica): ReplicaSnapshot {
    const active = this.activeMember(rep);
    const serving = this.servingMember(rep);
    return {
      replicaId: rep.id,
      coldSwapping: rep.coldSwapping,
      serviceName: rep.serviceName,
      groups: [...rep.groups],
      activeMemberId: active?.memberId ?? null,
      activeVersion: active?.version ?? null,
      activeState: active?.state ?? null,
      serving: !!serving,
      members: [...rep.members.values()]
        .sort((a, b) => Date.parse(a.startedAt) - Date.parse(b.startedAt))
        .map((m) => this.memberSnapshot(m)),
    };
  }

  snapshot(): GatewaySnapshot {
    const replicas = [...this.replicas.values()].map((r) => this.replicaSnapshot(r)).sort((a, b) => a.replicaId.localeCompare(b.replicaId));
    const servingVersions = [...new Set(replicas.filter((r) => r.serving && r.activeVersion).map((r) => r.activeVersion!))].sort();
    const fixtures = [...this.crashRemaining.entries()].map(([key, remaining]) => {
      const [replicaId, version] = key.split('@');
      return { replicaId, version, remaining };
    });
    return {
      bootId: this.bootId,
      now: nowIso(),
      pid: process.pid,
      processCount: this.liveProcessCount(),
      reservedProcessCount: this.reserved,
      effectiveMaxProcesses: this.effectiveMaxProcesses,
      hardMaxProcesses: this.hardMaxProcesses,
      limitHistory: [...this.limitHistory],
      replicas,
      groups: this.buildGroups(),
      servingVersions,
      fixtures: { crashesRemaining: fixtures },
    };
  }

  auditSnapshot() {
    return { ...this.auditState, processCount: this.liveProcessCount(), now: nowIso() };
  }

  // ---------------------------------------------------------------- traffic

  private pickServing(group: string): { rep: Replica; member: Member } | null {
    const ids = this.groups.get(group);
    if (!ids) return null;
    const candidates: Array<{ rep: Replica; member: Member }> = [];
    for (const rid of [...ids].sort()) {
      const rep = this.replicas.get(rid)!;
      const m = this.servingMember(rep);
      if (m && m.groups.includes(group)) candidates.push({ rep, member: m });
    }
    if (candidates.length === 0) return null;
    const idx = (this.rr.get(group) ?? 0) % candidates.length;
    this.rr.set(group, idx + 1);
    return candidates[idx];
  }

  async routeRequest(group: string): Promise<RequestResult> {
    const requestId = randomId('req');
    const started = Date.now();
    if (!this.groups.has(group)) {
      return {
        ok: false,
        requestId,
        group,
        servedBy: null,
        upstreamMs: 0,
        gatewayBootId: this.bootId,
        error: `unknown group "${group}"`,
      };
    }
    const ids = [...this.groups.get(group)!].sort();
    const tried = new Set<string>();
    let lastError = 'no servable replica';
    for (let attempt = 0; attempt < Math.max(1, ids.length); attempt++) {
      const pick = this.pickServing(group);
      if (!pick) break;
      if (tried.has(pick.member.memberId)) {
        // All remaining candidates are the same member; stop to avoid loops.
        if (tried.size >= ids.length) break;
      }
      tried.add(pick.member.memberId);
      const t0 = Date.now();
      try {
        const res = await httpJson(`http://127.0.0.1:${pick.member.port}/`, { timeoutMs: 3000 });
        if (res.status !== 200) throw new Error(`upstream status ${res.status}`);
        const upstream = res.body as any;
        if (upstream?.version !== pick.member.version) {
          throw new Error(
            `upstream reported version ${upstream?.version} but gateway expected ${pick.member.version}`,
          );
        }
        return {
          ok: true,
          requestId,
          group,
          servedBy: {
            replicaId: pick.rep.id,
            serviceName: pick.rep.serviceName,
            memberId: pick.member.memberId,
            version: pick.member.version,
            pid: pick.member.pid ?? -1,
          },
          upstreamMs: Date.now() - t0,
          gatewayBootId: this.bootId,
          upstream,
        };
      } catch (err) {
        lastError = (err as Error).message;
        this.log('route_error', `request for group ${group} failed on ${pick.member.memberId}: ${lastError}`, {
          group,
          replicaId: pick.rep.id,
          memberId: pick.member.memberId,
        });
      }
    }
    return {
      ok: false,
      requestId,
      group,
      servedBy: null,
      upstreamMs: Date.now() - started,
      gatewayBootId: this.bootId,
      error: `no servable replica for group ${group}: ${lastError}`,
    };
  }

  // ---------------------------------------------------------------- HTTP API

  private async readBody(req: http.IncomingMessage): Promise<any> {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    if (chunks.length === 0) return {};
    const text = Buffer.concat(chunks).toString('utf8');
    try {
      return JSON.parse(text);
    } catch {
      throw new Error('request body must be JSON');
    }
  }

  private sendJson(res: http.ServerResponse, status: number, body: unknown): void {
    const text = JSON.stringify(body, null, 2);
    res.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'content-length': Buffer.byteLength(text) });
    res.end(text);
  }

  private async handle(req: http.IncomingMessage, res: http.ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://localhost');
    const p = url.pathname;
    const method = req.method ?? 'GET';
    try {
      if (method === 'GET' && (p === '/healthz' || p === '/health')) {
        const snap = this.snapshot();
        this.sendJson(res, 200, { ok: true, bootId: this.bootId, pid: process.pid, replicas: snap.replicas.length, serving: snap.replicas.filter((r) => r.serving).length });
        return;
      }
      if (method === 'GET' && p === '/snapshot') {
        this.sendJson(res, 200, this.snapshot());
        return;
      }
      if (method === 'GET' && p === '/audit') {
        this.sendJson(res, 200, this.auditSnapshot());
        return;
      }
      if (method === 'GET' && p === '/logs') {
        const sinceId = url.searchParams.get('since');
        const kind = url.searchParams.get('kind') ?? undefined;
        const limit = url.searchParams.get('limit');
        this.sendJson(
          res,
          200,
          this.recentLogs({
            sinceId: sinceId === null ? undefined : Number(sinceId),
            kind,
            limit: limit === null ? undefined : Number(limit),
          }),
        );
        return;
      }
      if (method === 'POST' && p === '/audit/expect') {
        const body = await this.readBody(req);
        if (!body || typeof body.mins !== 'object' || body.mins === null) throw new Error('body must be {mins:{group:number}}');
        const mins: Record<string, number> = {};
        for (const [g, v] of Object.entries(body.mins as Record<string, unknown>)) {
          if (!this.groups.has(g)) throw new Error(`unknown group ${g}`);
          if (typeof v !== 'number' || !Number.isInteger(v) || v < 0) throw new Error(`bad minimum for ${g}`);
          mins[g] = v;
        }
        this.setExpectedMins(mins, body.reset === true);
        this.sendJson(res, 200, this.auditSnapshot());
        return;
      }
      if (method === 'POST' && p === '/audit/clear') {
        this.clearExpectedMins();
        this.sendJson(res, 200, this.auditSnapshot());
        return;
      }
      if (method === 'POST' && p === '/limit') {
        const body = await this.readBody(req);
        const value = Number(body.value);
        if (body.token !== undefined && (typeof body.token !== 'string' || !body.token)) {
          throw new Error('token must be a non-empty string when supplied');
        }
        const token = typeof body.token === 'string' ? body.token : null;
        // "Live" here includes slots already granted but not yet spawned: a
        // lowering must not race with an accepted start request that is about
        // to create a process.
        const live = this.liveProcessCount();
        const counted = this.countedProcessCount();
        if (!Number.isInteger(value) || value < 1) throw new Error('limit must be a positive integer');
        if (value > this.hardMaxProcesses) {
          this.sendJson(res, 409, {
            error: `limit ${value} exceeds gateway hard maximum ${this.hardMaxProcesses}`,
            code: 'above_hard_max',
            processCount: counted,
            hardMaxProcesses: this.hardMaxProcesses,
          });
          return;
        }
        if (value < counted) {
          this.sendJson(res, 409, {
            error:
              `limit ${value} is below the ${counted} live/starting processes ` +
              `(starting/ready/draining plus granted-but-not-yet-created)`,
            code: 'below_live',
            processCount: counted,
            hardMaxProcesses: this.hardMaxProcesses,
          });
          return;
        }
        this.effectiveMaxProcesses = value;
        this.recordLimitChange(value, token);
        this.log('limit_changed', `process limit set to ${value}`, {
          limit: value,
          processCount: live,
          token,
        });
        this.sendJson(res, 200, { ok: true, limit: value, processCount: live, hardMaxProcesses: this.hardMaxProcesses, token });
        return;
      }
      if (method === 'GET' && p === '/ps') {
        const snap = this.snapshot();
        const rows = snap.replicas.flatMap((r) =>
          r.members.map((m) => ({
            pid: m.pid,
            memberId: m.memberId,
            replicaId: m.replicaId,
            version: m.version,
            state: m.state,
            origin: m.origin,
            countsTowardLimit: m.countsTowardLimit,
            port: m.port,
            ageMs: m.ageMs,
          })),
        );
        this.sendJson(res, 200, {
          processCount: snap.processCount,
          effectiveMaxProcesses: snap.effectiveMaxProcesses,
          hardMaxProcesses: snap.hardMaxProcesses,
          processes: rows,
        });
        return;
      }
      const replicaMatch = p.match(/^\/replicas\/([^/]+)\/(start|activate|discard|drain|cold-swap|end-cold-swap)$/);
      if (replicaMatch) {
        const replicaId = decodeURIComponent(replicaMatch[1]);
        const action = replicaMatch[2];
        const rep = this.replicas.get(replicaId);
        if (!rep) {
          this.sendJson(res, 404, { ok: false, error: `unknown replica ${replicaId}` });
          return;
        }
        if (method !== 'POST') {
          this.sendJson(res, 405, { error: 'POST required' });
          return;
        }
        const body = await this.readBody(req);
        if (action === 'start') {
          const version = typeof body.version === 'string' ? body.version : rep.desiredVersion;
          if (!version) throw new Error('version required');
          const result = await this.spawnMember(rep, version, 'control');
          this.sendJson(res, result.ok ? 200 : result.code === 'process_limit' ? 409 : 500, result);
          return;
        }
        if (action === 'cold-swap') {
          const mins = (body.mins && typeof body.mins === 'object' ? body.mins : {}) as Record<string, number>;
          const result = await this.beginColdSwap(rep, mins);
          this.sendJson(res, result.ok ? 200 : 409, { ...result, processCount: this.liveProcessCount() });
          return;
        }
        if (action === 'end-cold-swap') {
          this.endColdSwap(rep);
          this.sendJson(res, 200, { ok: true });
          return;
        }
        const memberId = typeof body.memberId === 'string' ? body.memberId : '';
        if (!memberId) throw new Error('memberId required');
        if (action === 'activate') {
          const member = rep.members.get(memberId);
          if (!member) {
            this.sendJson(res, 404, { ok: false, error: `unknown member ${memberId}` });
            return;
          }
          const snap = await this.activate(rep, member);
          this.sendJson(res, 200, { ok: true, member: snap, processCount: this.liveProcessCount() });
          return;
        }
        if (action === 'discard') {
          const snap = await this.discard(rep, memberId);
          this.sendJson(res, 200, { ok: true, member: snap, processCount: this.liveProcessCount() });
          return;
        }
        if (action === 'drain') {
          const member = rep.members.get(memberId);
          if (!member) {
            this.sendJson(res, 404, { ok: false, error: `unknown member ${memberId}` });
            return;
          }
          if (rep.activeMemberId === memberId) throw new Error('cannot drain the active member');
          this.beginDrain(member, 'drain');
          this.sendJson(res, 200, { ok: true, member: this.memberSnapshot(member), processCount: this.liveProcessCount() });
          return;
        }
      }
      if (p === '/request' || p === '/route') {
        const group = url.searchParams.get('group') ?? undefined;
        let body: any = {};
        if (method === 'POST') body = await this.readBody(req);
        const targetGroup = group ?? body.group;
        if (typeof targetGroup !== 'string' || !targetGroup) throw new Error('group is required');
        if (p === '/route') {
          const pick = this.pickServing(targetGroup);
          if (!pick) {
            this.sendJson(res, 503, {
              ok: false,
              group: targetGroup,
              error: `no servable replica for group ${targetGroup}`,
              gatewayBootId: this.bootId,
            });
            return;
          }
          this.sendJson(res, 200, {
            ok: true,
            group: targetGroup,
            replicaId: pick.rep.id,
            serviceName: pick.rep.serviceName,
            memberId: pick.member.memberId,
            version: pick.member.version,
            bootId: this.bootId,
          });
          return;
        }
        const result = await this.routeRequest(targetGroup);
        this.sendJson(res, result.ok ? 200 : 503, result);
        return;
      }
      if (method === 'POST' && p === '/shutdown') {
        this.sendJson(res, 200, { ok: true, shuttingDown: true });
        await this.shutdown();
        return;
      }
      this.sendJson(res, 404, { error: `no route for ${method} ${p}` });
    } catch (err) {
      this.sendJson(res, 400, { ok: false, error: (err as Error).message });
    }
  }

  async shutdown(): Promise<void> {
    if (this.shuttingDown) return;
    this.shuttingDown = true;
    if (this.auditTimer) clearInterval(this.auditTimer);
    this.auditTimer = null;
    for (const timer of this.ensureTimers.values()) clearTimeout(timer);
    this.ensureTimers.clear();
    if (this.server) {
      const server = this.server;
      this.server = null;
      await new Promise<void>((resolve) => {
        server.close(() => resolve());
        // Tests and the CLI use keep-alive fetch sockets; do not let an idle
        // connection hold shutdown open.
        server.closeIdleConnections?.();
        setTimeout(() => server.closeAllConnections?.(), 150).unref();
      });
    }
    const alive = [...this.members.values()].filter(
      (m) => m.state === 'starting' || m.state === 'ready' || m.state === 'draining',
    );
    for (const m of alive) {
      if (m.state === 'ready') {
        httpJson(`http://127.0.0.1:${m.port}/shutdown`, { method: 'POST', timeoutMs: 300 }).catch(() => {});
      }
      this.killChild(m, 'SIGTERM');
    }
    await new Promise((r) => setTimeout(r, 250));
    for (const m of alive) {
      if (m.state === 'starting' || m.state === 'ready' || m.state === 'draining') this.killChild(m, 'SIGKILL');
    }
  }
}

// ------------------------------------------------------------------ CLI entry

async function main(): Promise<void> {
  const { flags } = parseArgs(process.argv.slice(2));
  const configPath = flagString(flags, 'config');
  if (!configPath) {
    console.error('usage: gateway --config <gateway.json> [--state-dir dir] [--port n]');
    process.exit(2);
  }
  const config = JSON.parse(fs.readFileSync(configPath, 'utf8')) as GatewayConfig;
  const stateDir = flagString(flags, 'state-dir') ?? path.resolve(process.env.GATEWAY_STATE_DIR ?? './.run/gateway');
  config.stateDir = stateDir;
  fs.mkdirSync(stateDir, { recursive: true });
  const gateway = new Gateway(config, (kind, message, details) => {
    process.stderr.write(`[gw] ${nowIso()} ${kind} ${message}${details ? ' ' + JSON.stringify(details) : ''}\n`);
  });
  await gateway.boot();
  const portOverride = flagString(flags, 'port');
  const port = portOverride ? Number(portOverride) : config.listenPort;
  const actual = await gateway.listen(port);
  process.stdout.write(`GATEWAY_READY ${JSON.stringify({ port: actual, pid: process.pid, bootId: gateway.bootId })}\n`);
  const stop = async () => {
    await gateway.shutdown();
    process.exit(0);
  };
  process.on('SIGTERM', () => void stop());
  process.on('SIGINT', () => void stop());
}

if (require.main === module) {
  main().catch((err) => {
    console.error(`gateway failed: ${(err as Error).stack ?? err}`);
    process.exit(1);
  });
}
