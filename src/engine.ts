/**
 * Control-plane engine.
 *
 * The engine drives one release at a time through the gateway's primitive
 * member operations. It is deliberately a *pull* loop (`tick`) so that the same
 * logic is used by:
 *   - a live `release start` invocation,
 *   - `resume` / `retry` / `rollback`,
 *   - a restarted control process taking over an interrupted release.
 *
 * Invariants (verified by the gateway's live audit, see Gateway.audit):
 *  I1. For every group, the number of replicas whose *active* member is ready
 *      and assigned to that group is >= the operator's minimum, at every moment
 *      of release, takeover and rollback.
 *  I2. Traffic only moves after the candidate member is ready. The old member
 *      keeps serving (and keeps the group count intact) until the atomic switch.
 *  I3. Two live members of one replica count as one servable replica and two
 *      process slots. Process slots include starting, ready and draining members.
 *  I4. A replica is swapped in at most one active member at a time; a start
 *      failure never demotes the active member, so capacity is never lost.
 *  I5. Batch N+1 members are untouched until every member of batch <= N is
 *      `switched`. A member that cannot start after maxAttempts is marked
 *      `failed` and pauses the release at the batch gate (operator can retry or
 *      roll back); other members of that batch may still complete.
 */
import { GatewayClient } from './gateway-client';
import { Store } from './store';
import {
  GatewaySnapshot,
  GroupMins,
  PendingLimitChange,
  ProgressRow,
  ReleaseRow,
  ReleaseStartInput,
  ReleaseStatus,
} from './types';
import { nowIso, randomId } from './util';

const POLL_MS = 25;
const ATTEMPT_BACKOFF_MS = 120;
const READY_TIMEOUT_MS = 30_000;

export interface StartOptions extends ReleaseStartInput {
  maxAttempts?: number;
}

export interface TickOutcome {
  done: boolean;
  paused: string | null;
}

export class Engine {
  private driving = false;
  private readonly leaseCheck: (() => boolean) | null;
  /** Set when this process lost the control lease; the drive loop stops. */
  private aborted = false;
  private abortWaiters: Array<() => void> = [];
  /** In-memory backoff so a failing replica does not starve its batch mates. */
  private retryAfter = new Map<string, number>();

  constructor(
    readonly store: Store,
    readonly gateway: GatewayClient,
    readonly opts: {
      maxAttempts?: number;
      quiet?: boolean;
      /** Returns false once this process no longer owns the control lease. */
      leaseCheck?: () => boolean;
    } = {},
  ) {
    this.leaseCheck = opts.leaseCheck ?? null;
  }

  private event(
    kind: string,
    message: string,
    fields: {
      releaseSeq?: number | null;
      replicaId?: string | null;
      memberId?: string | null;
      details?: unknown;
    } = {},
  ): void {
    this.store.addEvent({
      source: 'control',
      kind,
      message,
      releaseSeq: fields.releaseSeq ?? null,
      replicaId: fields.replicaId ?? null,
      memberId: fields.memberId ?? null,
      details: fields.details,
    });
    if (!this.opts.quiet) {
      process.stderr.write(
        `[ctl] ${nowIso()} ${kind} ${message}${fields.details ? ' ' + JSON.stringify(fields.details) : ''}\n`,
      );
    }
  }

  async health(): Promise<void> {
    await this.gateway.health();
  }

  /** Stop driving: another control process has taken over. */
  abort(): void {
    this.aborted = true;
    for (const w of this.abortWaiters.splice(0)) w();
  }

  private async park(ms: number): Promise<void> {
    if (this.aborted) return;
    await new Promise<void>((resolve) => {
      const timer = setTimeout(done, ms);
      const self = this;
      function done() {
        clearTimeout(timer);
        const idx = self.abortWaiters.indexOf(done);
        if (idx >= 0) self.abortWaiters.splice(idx, 1);
        resolve();
      }
      this.abortWaiters.push(done);
    });
  }

  // ------------------------------------------------------------------ start

  async start(opts: StartOptions): Promise<number> {
    const active = this.store.getActiveRelease();
    if (active) {
      throw new Error(
        `release #${active.seq} is still ${active.status}; finish it, retry/roll back, or run takeover first`,
      );
    }
    if (!Number.isInteger(opts.batchSize) || opts.batchSize < 1) throw new Error('--batch must be >= 1');
    if (!Number.isInteger(opts.maxProcesses) || opts.maxProcesses < 1) throw new Error('--max-processes must be >= 1');
    if (!opts.targetVersion) throw new Error('--target is required');

    const snap = await this.gateway.snapshot();
    if (snap.replicas.length === 0) throw new Error('gateway has no replicas');

    const unknown = Object.keys(opts.groupMins).filter((g) => !snap.groups[g]);
    if (unknown.length) throw new Error(`unknown group(s): ${unknown.join(', ')}`);

    const groupMins: GroupMins = {};
    for (const [group, g] of Object.entries(snap.groups)) {
      const min = opts.groupMins[group] ?? 0;
      if (min > g.assignedReplicaIds.length) {
        throw new Error(
          `minimum for group "${group}" is ${min} but only ${g.assignedReplicaIds.length} replicas are assigned to it`,
        );
      }
      if (g.count < min) {
        throw new Error(
          `group "${group}" currently has ${g.count} serving replica(s), below its minimum ${min}; repair the gateway before releasing`,
        );
      }
      groupMins[group] = min;
    }
    if (opts.maxProcesses > snap.hardMaxProcesses) {
      throw new Error(`--max-processes ${opts.maxProcesses} exceeds the gateway hard maximum ${snap.hardMaxProcesses}`);
    }
    if (opts.maxProcesses < snap.processCount + snap.reservedProcessCount) {
      const committed = snap.processCount + snap.reservedProcessCount;
      throw new Error(
        `--max-processes ${opts.maxProcesses} is below the ${committed} processes currently live ` +
          `(starting/ready/draining, plus slots granted but not yet created)`,
      );
    }
    const limitRes = await this.gateway.setLimit(opts.maxProcesses);
    if (!limitRes.ok) throw new Error(`gateway rejected process limit: ${JSON.stringify(limitRes.body)}`);
    await this.gateway.expectMins(groupMins, true);

    const ordered = [...snap.replicas].sort((a, b) => a.replicaId.localeCompare(b.replicaId));
    const orderedReplicas = ordered.map((r, idx) => ({
      replicaId: r.replicaId,
      baselineVersion: r.activeVersion ?? '',
      batchNo: Math.floor(idx / opts.batchSize),
      orderNo: idx,
    }));
    const seq = this.store.createRelease({
      targetVersion: opts.targetVersion,
      batchSize: opts.batchSize,
      groupMins,
      maxProcesses: opts.maxProcesses,
      maxAttempts: opts.maxAttempts ?? this.opts.maxAttempts ?? 2,
      orderedReplicas,
    });
    this.event('release_started', `release #${seq} started: target ${opts.targetVersion}, batch size ${opts.batchSize}`, {
      releaseSeq: seq,
      details: {
        targetVersion: opts.targetVersion,
        batchSize: opts.batchSize,
        groupMins,
        maxProcesses: opts.maxProcesses,
        baselines: orderedReplicas,
      },
    });
    await this.drive(seq);
    return seq;
  }

  // ------------------------------------------------------------------ takeover

  /**
   * Bring a restarted control up to date with the live gateway and continue.
   * Returns the state of the latest release without blocking forever.
   */
  async takeover(): Promise<{ seq: number | null; status: string; done: boolean }> {
    const latest = this.store.getLatestRelease();
    const active = this.store.getActiveRelease();
    if (!active) {
      return { seq: latest?.seq ?? null, status: latest?.status ?? 'none', done: true };
    }
    await this.reconcile(active.seq);
    const after = this.store.getRelease(active.seq)!;
    // A limit change may have been in flight when the previous control died.
    // Confirm that *our* request was accepted before doing anything with the
    // new value; unconfirmed changes keep the old limit and the pause.
    const snap = await this.gateway.snapshot();
    const limitState = await this.resolvePendingLimit(after, snap);
    // Continue running releases, and transiency-paused ones (e.g. a process
    // limit block) — but not releases the operator explicitly paused, nor a
    // release whose limit change could not be confirmed.
    if (limitState === 'rejected') {
      this.event('takeover_held', `release #${active.seq} stays paused: process limit change was not confirmed`, {
        releaseSeq: active.seq,
      });
    } else if (after.status === 'running' || (after.status === 'paused' && !after.operatorPaused)) {
      if (after.status === 'paused') {
        this.store.updateRelease(active.seq, { status: 'running', pauseReason: null, blocker: null });
        this.event('takeover_resume', `release #${active.seq} was transiently paused; resuming after takeover`, {
          releaseSeq: active.seq,
        });
      }
      await this.drive(active.seq);
    }
    const final = this.store.getRelease(active.seq)!;
    return {
      seq: final.seq,
      status: final.status,
      done: final.status === 'completed' || final.status === 'rolled_back',
    };
  }

  /**
   * Reconcile persisted intent with the live gateway after a control restart:
   *  - discard candidate members started by the dead control but never activated;
   *  - rows whose write was lost after the atomic switch are marked switched;
   *  - rollback rows whose switch back happened are marked restored.
   * Never touches an active member, so capacity is preserved (I1).
   */
  async reconcile(seq: number): Promise<void> {
    const rel = this.store.getRelease(seq);
    if (!rel) throw new Error(`unknown release ${seq}`);
    const snap = await this.gateway.snapshot();
    const rows = this.store.getRows(seq);
    let discarded = 0;
    for (const row of rows) {
      const rep = snap.replicas.find((r) => r.replicaId === row.replicaId);
      if (!rep) continue;
      for (const m of rep.members) {
        if (rep.activeMemberId === m.memberId) continue;
        if (m.origin !== 'control') continue;
        if (m.state === 'ready' || m.state === 'starting') {
          await this.gateway.discard(rep.replicaId, m.memberId).catch(() => undefined);
          discarded++;
          this.event('takeover_discard', `discarded unactivated candidate ${m.memberId} after control restart`, {
            releaseSeq: seq,
            replicaId: rep.replicaId,
            memberId: m.memberId,
            details: { version: m.version, state: m.state },
          });
        }
      }
      const activeVersion = rep.activeVersion ?? '';
      if (row.releaseState === 'pending' && activeVersion === rel.targetVersion && rel.targetVersion !== row.baselineVersion) {
        this.store.updateRow(seq, row.replicaId, {
          releaseState: 'switched',
          switchedAt: nowIso(),
          memberId: rep.activeMemberId,
        });
        this.event('takeover_switched', `${row.replicaId} was already serving ${rel.targetVersion}; recorded switch`, {
          releaseSeq: seq,
          replicaId: row.replicaId,
          memberId: rep.activeMemberId,
        });
      }
      if (rel.phase === 'rollback' && row.rollbackState === 'pending' && activeVersion === row.baselineVersion) {
        this.store.updateRow(seq, row.replicaId, {
          rollbackState: 'restored',
          restoredAt: nowIso(),
          memberId: rep.activeMemberId,
        });
        this.event('takeover_restored', `${row.replicaId} was already back on ${row.baselineVersion || 'no baseline'}; recorded restore`, {
          releaseSeq: seq,
          replicaId: row.replicaId,
          memberId: rep.activeMemberId,
        });
      }
    }
    this.event('takeover_reconciled', `release #${seq} reconciled with gateway (${discarded} candidate(s) discarded)`, {
      releaseSeq: seq,
      details: { discarded, phase: rel.phase, status: rel.status },
    });
  }

  // ------------------------------------------------------------------ drive loop

  private async drive(seq: number): Promise<void> {
    if (this.driving) return;
    this.driving = true;
    try {
      for (;;) {
        if (this.aborted || (this.leaseCheck && !this.leaseCheck())) {
          this.aborted = true;
          this.event('control_aborted', 'drive loop stopped: another control process took over', { releaseSeq: seq });
          return;
        }
        const rel = this.store.getRelease(seq);
        if (!rel || rel.status !== 'running') return;
        let out: TickOutcome;
        try {
          out = await this.tick(seq);
        } catch (err) {
          // A gateway hiccup must not kill the driver; record it and retry.
          this.event('tick_error', `tick failed: ${(err as Error).message}`, { releaseSeq: seq });
          out = { done: false, paused: null };
        }
        if (out.done || out.paused) return;
        await this.park(POLL_MS);
      }
    } finally {
      this.driving = false;
    }
  }

  /**
   * Advance at most one atomic step (one replica swap, or one terminal
   * transition). Safe to call repeatedly; safe to call from a fresh process
   * after takeover.
   */
  async tick(seq: number): Promise<TickOutcome> {
    const rel = this.store.getRelease(seq);
    if (!rel) throw new Error(`unknown release ${seq}`);
    if (rel.status === 'completed' || rel.status === 'rolled_back') return { done: true, paused: null };
    if (rel.status === 'paused') return { done: false, paused: rel.pauseReason ?? 'paused' };

    const snap = await this.gateway.snapshot();
    // A process-limit change must be confirmed by the gateway before any tick
    // uses the new value. While it is unconfirmed, the release stays paused
    // (takeover resolves it; an operator can `resume` without a limit change).
    if (rel.pendingLimit) {
      return this.pauseWith(
        seq,
        `process limit change to ${rel.pendingLimit.value} is awaiting confirmation; run "takeover" to reconcile it`,
        true,
      );
    }
    // The limit is a property of the release; re-assert it only when the
    // gateway is not already enforcing the right value (it is idempotent, but
    // this saves a round-trip per tick).
    if (snap.effectiveMaxProcesses !== rel.maxProcesses) {
      const limit = await this.gateway.setLimit(rel.maxProcesses);
      if (!limit.ok) {
        return this.pauseWith(
          seq,
          `gateway refused process limit ${rel.maxProcesses}: ${limit.body?.error ?? 'unknown'}`,
        );
      }
    }
    await this.gateway.expectMins(rel.groupMins);

    const violation = this.checkGroupMins(rel, snap);
    if (violation) return this.pauseWith(seq, violation);

    return rel.phase === 'release'
      ? this.tickRelease(rel, this.store.getRows(seq), snap)
      : this.tickRollback(rel, this.store.getRows(seq), snap);
  }

  private pauseWith(seq: number, message: string, transient = false): TickOutcome {
    this.store.updateRelease(seq, {
      status: 'paused',
      pauseReason: message,
      blocker: message,
      ...(transient ? { operatorPaused: false } : {}),
    });
    this.event(transient ? 'release_blocked' : 'release_paused', message, { releaseSeq: seq });
    return { done: false, paused: message };
  }

  private checkGroupMins(rel: ReleaseRow, snap: GatewaySnapshot): string | null {
    for (const [group, min] of Object.entries(rel.groupMins)) {
      const g = snap.groups[group];
      if (!g) continue;
      if (g.count < min) {
        return `group ${group} has ${g.count} serving replica(s), below minimum ${min} (serving: ${g.replicaIds.join(', ') || 'none'})`;
      }
    }
    return null;
  }

  // ------------------------------------------------------------------ release phase

  private async tickRelease(rel: ReleaseRow, rows: ProgressRow[], snap: GatewaySnapshot): Promise<TickOutcome> {
    // Record switches whose write was lost (e.g. control died right after activate).
    for (const row of rows) {
      if (row.releaseState !== 'pending') continue;
      const rep = snap.replicas.find((r) => r.replicaId === row.replicaId);
      if (rep && rep.activeVersion === rel.targetVersion) {
        this.store.updateRow(rel.seq, row.replicaId, {
          releaseState: 'switched',
          switchedAt: nowIso(),
          memberId: rep.activeMemberId,
        });
      }
    }
    rows = this.store.getRows(rel.seq);

    const pending = rows.filter((r) => r.releaseState === 'pending');
    const failed = rows.filter((r) => r.releaseState === 'failed');
    if (pending.length === 0) {
      if (failed.length === 0) {
        await this.finishRelease(rel, 'completed');
        return { done: true, paused: null };
      }
      const detail = failed
        .map((r) => `${r.replicaId} (batch ${r.batchNo + 1}, ${r.attempts} attempt(s): ${r.lastError ?? 'unknown'})`)
        .join('; ');
      return this.pauseWith(
        rel.seq,
        `release blocked: ${failed.length} replica(s) could not reach ${rel.targetVersion}: ${detail}. ` +
          `Their batch mates finished. Run "release retry" to reset attempts or "release rollback".`,
      );
    }

    const currentBatch = Math.min(...pending.map((r) => r.batchNo));
    const blockers = rows.filter((r) => r.batchNo < currentBatch && r.releaseState !== 'switched');
    if (blockers.length) {
      const detail = blockers
        .map((r) => `${r.replicaId} (batch ${r.batchNo + 1}): ${r.lastError ?? r.releaseState}`)
        .join('; ');
      return this.pauseWith(
        rel.seq,
        `batch ${currentBatch + 1} gated: earlier batch incomplete -> ${detail}. Run "release retry" or "release rollback".`,
      );
    }

    // One atomic swap per tick. Among the current batch's pending replicas we
    // prefer the one with the fewest attempts (backoff-safe), then batch order,
    // so a replica whose start keeps failing does not starve its batch mates.
    const now = Date.now();
    const inBatch = pending.filter((r) => r.batchNo === currentBatch);
    const cooled = inBatch.filter((r) => (this.retryAfter.get(r.replicaId) ?? 0) <= now);
    const row = (cooled.length ? cooled : inBatch).sort(
      (a, b) => a.attempts - b.attempts || a.orderNo - b.orderNo,
    )[0];
    if (!row) return { done: false, paused: null };
    if (!cooled.length) {
      await this.park(15);
      return { done: false, paused: null };
    }

    const rep = snap.replicas.find((r) => r.replicaId === row.replicaId);
    if (!rep) return this.pauseWith(rel.seq, `replica ${row.replicaId} is missing from the gateway`);

    // Already on target: no-op.
    if (rep.activeVersion === rel.targetVersion) {
      this.store.updateRow(rel.seq, row.replicaId, {
        releaseState: 'switched',
        memberId: rep.activeMemberId,
        switchedAt: nowIso(),
      });
      this.event('replica_switched', `${row.replicaId} already serving ${rel.targetVersion}`, {
        releaseSeq: rel.seq,
        replicaId: row.replicaId,
        memberId: rep.activeMemberId,
      });
      return { done: false, paused: null };
    }

    if (row.attempts >= rel.maxAttempts) {
      this.markVersionFailed(rel, row, row.lastError ?? 'exhausted attempts');
      return { done: false, paused: null };
    }

    const swap = await this.swapReplica(rel, row, rep, snap, rel.targetVersion, 'release');
    if (swap.kind === 'blocked') {
      return this.pauseWith(rel.seq, swap.reason, true);
    }
    if (swap.kind === 'wait') return { done: false, paused: null };
    if (swap.kind === 'abort') return { done: false, paused: 'paused by operator' };
    if (swap.kind === 'failed') {
      const fresh = this.store.getRows(rel.seq).find((r) => r.replicaId === row.replicaId)!;
      this.event(
        'replica_start_failed',
        `${row.replicaId} attempt ${fresh.attempts}/${rel.maxAttempts} -> ${rel.targetVersion} failed: ${swap.reason}`,
        { releaseSeq: rel.seq, replicaId: row.replicaId, details: { attempts: fresh.attempts, maxAttempts: rel.maxAttempts } },
      );
      this.retryAfter.set(row.replicaId, Date.now() + ATTEMPT_BACKOFF_MS);
      if (fresh.attempts >= rel.maxAttempts) {
        this.markVersionFailed(rel, fresh, swap.reason);
      }
      return { done: false, paused: null };
    }
    // switched
    this.retryAfter.delete(row.replicaId);
    this.store.updateRow(rel.seq, row.replicaId, {
      releaseState: 'switched',
      memberId: swap.memberId,
      switchedAt: nowIso(),
      lastError: null,
      lastErrorPhase: null,
    });
    this.event('replica_switched', `${row.replicaId} now serving ${rel.targetVersion} via ${swap.memberId}`, {
      releaseSeq: rel.seq,
      replicaId: row.replicaId,
      memberId: swap.memberId,
    });
    return { done: false, paused: null };
  }

  /**
   * Move one replica to `version`: start a candidate, wait for readiness,
   * atomically activate, let the old member drain. Never demotes the active
   * member before the candidate is ready.
   */
  private async swapReplica(
    rel: ReleaseRow,
    row: ProgressRow,
    rep: GatewaySnapshot['replicas'][number],
    snap: GatewaySnapshot,
    version: string,
    phase: 'release' | 'rollback',
  ): Promise<
    | { kind: 'switched'; memberId: string }
    | { kind: 'failed'; reason: string }
    | { kind: 'blocked'; reason: string }
    | { kind: 'wait' }
    | { kind: 'abort' }
  > {
    let candidate = row.memberId ? rep.members.find((m) => m.memberId === row.memberId) : undefined;
    if (candidate && candidate.version !== version) candidate = undefined;
    if (candidate && (candidate.state === 'failed' || candidate.state === 'exited')) candidate = undefined;
    if (!candidate) {
      candidate = rep.members.find(
        (m) =>
          m.version === version &&
          (m.state === 'ready' || m.state === 'starting') &&
          m.memberId !== rep.activeMemberId,
      );
    }

    const priorAttempts = phase === 'release' ? row.attempts : row.rollbackAttempts;
    if (!candidate) {
      const start = await this.gateway.startMember(rep.replicaId, version);
      if (!start.ok) {
        if (start.code === 'process_limit') {
          // Any starting or draining member anywhere will free a slot soon.
          const busy = snap.replicas.some((r) =>
            r.members.some((m) => m.state === 'starting' || m.state === 'draining'),
          );
          if (busy) return { kind: 'wait' };
          // No spare slot: fall back to a cold swap for this replica, which is
          // safe only if its groups stay at/above their minimum without it. The
          // gateway re-verifies the minimum before taking it out of rotation.
          if (rep.serving && !rep.coldSwapping && (rep.activeVersion ?? '') !== version) {
            const cold = await this.gateway.coldSwap(rep.replicaId, rel.groupMins);
            if (cold.ok) {
              this.event(
                'replica_cold_swap',
                `${rep.replicaId} taken out of rotation (no spare process slot); starting ${version} cold`,
                { releaseSeq: rel.seq, replicaId: rep.replicaId, details: { version, processCount: cold.body?.processCount } },
              );
              const restarted = await this.gateway.startMember(rep.replicaId, version);
              if (restarted.ok && restarted.member) {
                const attempts2 = priorAttempts + 1;
                this.store.updateRow(rel.seq, row.replicaId, {
                  ...(phase === 'release' ? { attempts: attempts2 } : { rollbackAttempts: attempts2 }),
                  memberId: restarted.member.memberId,
                  lastError: null,
                  lastErrorPhase: null,
                });
                candidate = restarted.member;
                const ready2 = await this.waitReady(rep.replicaId, candidate.memberId);
                if (!ready2.ok) {
                  await this.recoverColdSwap(rel, row, rep);
                  this.store.updateRow(rel.seq, row.replicaId, {
                    ...(phase === 'release' ? { attempts: attempts2 } : { rollbackAttempts: attempts2 }),
                    memberId: null,
                    lastError: ready2.reason,
                    lastErrorPhase: phase,
                  });
                  this.event('replica_cold_swap_failed', `${rep.replicaId}: cold start of ${version} failed: ${ready2.reason}`, {
                    releaseSeq: rel.seq,
                    replicaId: rep.replicaId,
                  });
                  return { kind: 'failed', reason: ready2.reason };
                }
                try {
                  await this.gateway.activate(rep.replicaId, candidate.memberId);
                  return { kind: 'switched', memberId: candidate.memberId };
                } catch (err) {
                  return { kind: 'failed', reason: `activation failed: ${(err as Error).message}` };
                }
              }
              // Cold start refused: put the replica back the way it was.
              await this.recoverColdSwap(rel, row, rep);
              return { kind: 'failed', reason: restarted.error ?? 'cold start failed' };
            }
            return {
              kind: 'blocked',
              reason:
                `process limit ${start.maxProcesses} reached (${start.processCount} live) and ${rep.replicaId} ` +
                `cannot be swapped cold: ${cold.body?.error ?? 'insufficient group capacity'}. ` +
                `Raise the limit with "release resume --max-processes N" or run "release rollback".`,
            };
          }
          return {
            kind: 'blocked',
            reason:
              `process limit ${start.maxProcesses} reached with ${start.processCount} live processes and no slot ` +
              `about to free. Swapping a replica needs one spare slot for the short overlap of old and new ` +
              `processes. Raise the limit with "release resume --max-processes N" (the gateway hard max applies) ` +
              `or run "release rollback".`,
          };
        }
        const attempts = priorAttempts + 1;
        this.store.updateRow(rel.seq, row.replicaId, {
          ...(phase === 'release' ? { attempts } : { rollbackAttempts: attempts }),
          memberId: null,
          lastError: start.error ?? 'start failed',
          lastErrorPhase: phase,
        });
        return { kind: 'failed', reason: start.error ?? 'start failed' };
      }
      candidate = start.member!;
      this.store.updateRow(rel.seq, row.replicaId, {
        ...(phase === 'release' ? { attempts: priorAttempts + 1 } : { rollbackAttempts: priorAttempts + 1 }),
        memberId: candidate.memberId,
        lastError: null,
        lastErrorPhase: null,
      });
      this.event(
        phase === 'release' ? 'replica_candidate_started' : 'replica_restore_candidate_started',
        `started ${candidate.memberId} -> ${version} (${start.processCount}/${start.maxProcesses} processes)`,
        { releaseSeq: rel.seq, replicaId: row.replicaId, memberId: candidate.memberId },
      );
    }

    if (candidate.state !== 'ready') {
      const ready = await this.waitReady(rep.replicaId, candidate.memberId);
      if (!ready.ok) {
        const attempts = priorAttempts + 1;
        this.store.updateRow(rel.seq, row.replicaId, {
          ...(phase === 'release' ? { attempts } : { rollbackAttempts: attempts }),
          memberId: null,
          lastError: ready.reason,
          lastErrorPhase: phase,
        });
        return { kind: 'failed', reason: ready.reason };
      }
    }

    // A swap that has already started is allowed to finish even if a pause was
    // requested while the candidate was starting; the drive loop checks for the
    // pause at the next boundary (before starting a *new* swap). The gateway
    // still re-verifies the group minimum on every activation-triggered audit.
    try {
      await this.gateway.activate(rep.replicaId, candidate.memberId);
      return { kind: 'switched', memberId: candidate.memberId };
    } catch (err) {
      this.store.updateRow(rel.seq, row.replicaId, {
        lastError: `activation failed: ${(err as Error).message}`,
        lastErrorPhase: phase,
      });
      return { kind: 'failed', reason: `activation failed: ${(err as Error).message}` };
    }
  }

  /**
   * A cold-swapped replica is out of rotation and has no member. Bring it back
   * on its previous version so its groups do not stay below the minimum.
   */
  private async recoverColdSwap(
    rel: ReleaseRow,
    row: ProgressRow,
    rep: GatewaySnapshot['replicas'][number],
  ): Promise<void> {
    await this.gateway.endColdSwap(rep.replicaId).catch(() => undefined);
    const version = rep.activeVersion ?? row.baselineVersion;
    if (!version) return;
    const back = await this.gateway.startMember(rep.replicaId, version);
    if (back.ok && back.member) {
      await this.waitReady(rep.replicaId, back.member.memberId).catch(() => undefined);
      await this.gateway.activate(rep.replicaId, back.member.memberId).catch(() => undefined);
      this.event('replica_cold_swap_recovered', `${rep.replicaId} restored to ${version} after failed cold swap`, {
        releaseSeq: rel.seq,
        replicaId: rep.replicaId,
        memberId: back.member.memberId,
      });
    } else {
      this.event('replica_cold_swap_recover_failed', `${rep.replicaId} could not be restarted after failed cold swap: ${back.error}`, {
        releaseSeq: rel.seq,
        replicaId: rep.replicaId,
      });
    }
  }

  private async waitReady(replicaId: string, memberId: string): Promise<{ ok: boolean; reason: string }> {
    const deadline = Date.now() + READY_TIMEOUT_MS;
    while (Date.now() < deadline) {
      const snap = await this.gateway.snapshot();
      const rep = snap.replicas.find((r) => r.replicaId === replicaId);
      const m = rep?.members.find((x) => x.memberId === memberId);
      if (!m) return { ok: false, reason: 'member disappeared' };
      if (m.state === 'ready') return { ok: true, reason: '' };
      if (m.state === 'failed' || m.state === 'exited') return { ok: false, reason: m.exitReason ?? `member ${m.state}` };
      if (this.aborted) return { ok: false, reason: 'control aborted (lease taken over)' };
      await this.park(20);
    }
    return { ok: false, reason: 'member did not become ready in time' };
  }

  private markVersionFailed(rel: ReleaseRow, row: ProgressRow, reason: string): void {
    const fresh = this.store.getRows(rel.seq).find((r) => r.replicaId === row.replicaId)!;
    if (fresh.releaseState === 'failed') return;
    this.store.updateRow(rel.seq, row.replicaId, {
      releaseState: 'failed',
      lastError: reason,
      lastErrorPhase: 'release',
    });
    this.event(
      'replica_version_failed',
      `${row.replicaId} could not reach ${rel.targetVersion} after ${fresh.attempts} attempt(s); it keeps serving ${fresh.baselineVersion || 'nothing'}: ${reason}`,
      {
        releaseSeq: rel.seq,
        replicaId: row.replicaId,
        details: {
          attempts: fresh.attempts,
          maxAttempts: rel.maxAttempts,
          reason,
          baselineVersion: fresh.baselineVersion,
        },
      },
    );
  }

  private async finishRelease(rel: ReleaseRow, status: ReleaseStatus): Promise<void> {
    this.store.updateRelease(rel.seq, { status, finishedAt: nowIso(), pauseReason: null, blocker: null });
    await this.gateway.clearExpectedMins().catch(() => undefined);
    const rows = this.store.getRows(rel.seq);
    const failed = rows.filter((r) => r.releaseState === 'failed');
    this.event(
      'release_finished',
      `release #${rel.seq} ${status}` +
        (failed.length ? `; ${failed.length} replica(s) left on their old version: ${failed.map((r) => r.replicaId).join(', ')}` : ''),
      {
        releaseSeq: rel.seq,
        details: {
          status,
          failed: failed.map((r) => ({ replicaId: r.replicaId, reason: r.lastError, version: r.baselineVersion })),
        },
      },
    );
  }

  // ------------------------------------------------------------------ rollback phase

  private async tickRollback(rel: ReleaseRow, rows: ProgressRow[], snap: GatewaySnapshot): Promise<TickOutcome> {
    for (const row of rows) {
      if (row.rollbackState !== 'pending') continue;
      const rep = snap.replicas.find((r) => r.replicaId === row.replicaId);
      if (rep && (rep.activeVersion ?? '') === row.baselineVersion) {
        this.store.updateRow(rel.seq, row.replicaId, {
          rollbackState: 'restored',
          restoredAt: nowIso(),
          memberId: rep.activeMemberId,
        });
      }
    }
    rows = this.store.getRows(rel.seq);

    const pending = rows.filter((r) => r.rollbackState === 'pending');
    if (pending.length === 0) {
      const failed = rows.filter((r) => r.rollbackState === 'restore_failed');
      if (failed.length === 0) {
        await this.finishRelease(rel, 'rolled_back');
        return { done: true, paused: null };
      }
      const detail = failed.map((r) => `${r.replicaId}: ${r.lastError ?? 'unknown'}`).join('; ');
      return this.pauseWith(
        rel.seq,
        `rollback incomplete; ${failed.length} replica(s) could not be restored to their pre-release version: ${detail}. Run "release retry" to try again.`,
      );
    }

    // Undo the newest batch first, preserving the pre-release versions exactly.
    const currentBatch = Math.max(...pending.map((r) => r.batchNo));
    const row = pending
      .filter((r) => r.batchNo === currentBatch)
      .sort((a, b) => b.orderNo - a.orderNo)[0];

    const rep = snap.replicas.find((r) => r.replicaId === row.replicaId);
    if (!rep) return this.pauseWith(rel.seq, `replica ${row.replicaId} is missing from the gateway`);

    if ((rep.activeVersion ?? '') === row.baselineVersion) {
      this.store.updateRow(rel.seq, row.replicaId, {
        rollbackState: 'restored',
        restoredAt: nowIso(),
        memberId: rep.activeMemberId,
      });
      this.event('replica_restored', `${row.replicaId} already on pre-release version ${row.baselineVersion || 'none'}`, {
        releaseSeq: rel.seq,
        replicaId: row.replicaId,
        memberId: rep.activeMemberId,
      });
      return { done: false, paused: null };
    }

    if (row.rollbackAttempts >= rel.maxAttempts) {
      this.store.updateRow(rel.seq, row.replicaId, {
        rollbackState: 'restore_failed',
        lastError: row.lastError ?? 'exhausted restore attempts',
        lastErrorPhase: 'rollback',
      });
      this.event('replica_restore_failed', `${row.replicaId} could not be restored to ${row.baselineVersion}`, {
        releaseSeq: rel.seq,
        replicaId: row.replicaId,
        details: { attempts: row.rollbackAttempts, reason: row.lastError },
      });
      return { done: false, paused: null };
    }

    if (!row.baselineVersion) {
      // The replica was not serving before the release; there is no version to
      // go back to. Leave it on its current version and report it.
      this.store.updateRow(rel.seq, row.replicaId, {
        rollbackState: 'restored',
        restoredAt: nowIso(),
        lastError: 'no pre-release version (replica was not serving when the release started)',
      });
      this.event('replica_restored', `${row.replicaId} had no pre-release version; left on ${rep.activeVersion ?? 'none'}`, {
        releaseSeq: rel.seq,
        replicaId: row.replicaId,
      });
      return { done: false, paused: null };
    }

    const swap = await this.swapReplica(rel, row, rep, snap, row.baselineVersion, 'rollback');
    if (swap.kind === 'blocked') return this.pauseWith(rel.seq, swap.reason, true);
    if (swap.kind === 'wait') return { done: false, paused: null };
    if (swap.kind === 'abort') return { done: false, paused: 'paused by operator' };
    if (swap.kind === 'failed') {
      const fresh = this.store.getRows(rel.seq).find((r) => r.replicaId === row.replicaId)!;
      this.event(
        'replica_restore_failed',
        `${row.replicaId} restore attempt ${fresh.rollbackAttempts}/${rel.maxAttempts} -> ${row.baselineVersion} failed: ${swap.reason}`,
        { releaseSeq: rel.seq, replicaId: row.replicaId },
      );
      this.retryAfter.set(row.replicaId, Date.now() + ATTEMPT_BACKOFF_MS);
      if (fresh.rollbackAttempts >= rel.maxAttempts) {
        this.store.updateRow(rel.seq, row.replicaId, {
          rollbackState: 'restore_failed',
          lastError: swap.reason,
          lastErrorPhase: 'rollback',
        });
      }
      return { done: false, paused: null };
    }
    this.retryAfter.delete(row.replicaId);
    this.store.updateRow(rel.seq, row.replicaId, {
      rollbackState: 'restored',
      memberId: swap.memberId,
      restoredAt: nowIso(),
      lastError: null,
      lastErrorPhase: null,
    });
    this.event('replica_restored', `${row.replicaId} restored to ${row.baselineVersion} via ${swap.memberId}`, {
      releaseSeq: rel.seq,
      replicaId: row.replicaId,
      memberId: swap.memberId,
    });
    return { done: false, paused: null };
  }

  // ------------------------------------------------------------------ operator actions

  async pause(seq?: number): Promise<ReleaseRow> {
    const rel = seq ? this.store.getRelease(seq) : this.store.getActiveRelease();
    if (!rel) throw new Error('no active release to pause');
    if (rel.status !== 'running' && rel.status !== 'paused') {
      throw new Error(`release #${rel.seq} is ${rel.status}, cannot pause`);
    }
    const msg = 'paused by operator';
    this.store.updateRelease(rel.seq, { status: 'paused', operatorPaused: true, pauseReason: msg, blocker: null });
    this.event('release_paused', msg, { releaseSeq: rel.seq });
    return this.store.getRelease(rel.seq)!;
  }

  async resume(seq?: number, opts: { maxProcesses?: number } = {}): Promise<number> {
    const rel = seq ? this.store.getRelease(seq) : this.store.getLatestRelease();
    if (!rel) throw new Error('no release to resume');
    if (rel.status !== 'paused') throw new Error(`release #${rel.seq} is ${rel.status}, not paused`);
    if (rel.pendingLimit) {
      throw new Error(
        `release #${rel.seq} has an unconfirmed process limit change to ${rel.pendingLimit.value}; ` +
          `run "takeover" to reconcile it with the gateway before resuming`,
      );
    }
    if (opts.maxProcesses !== undefined) {
      if (!Number.isInteger(opts.maxProcesses) || opts.maxProcesses < 1) throw new Error('--max-processes must be >= 1');
      // Reject an impossible request up front so the paused release is left
      // exactly as it was (old limit, old pause reason).
      const snap = await this.gateway.snapshot();
      if (opts.maxProcesses > snap.hardMaxProcesses) {
        throw new Error(
          `--max-processes ${opts.maxProcesses} exceeds the gateway hard maximum ${snap.hardMaxProcesses}; ` +
            `release #${rel.seq} keeps its limit ${rel.maxProcesses} and stays paused`,
        );
      }
      if (opts.maxProcesses < snap.processCount + snap.reservedProcessCount) {
        const committed = snap.processCount + snap.reservedProcessCount;
        throw new Error(
          `--max-processes ${opts.maxProcesses} is below the ${committed} processes currently live ` +
            `(starting/ready/draining, plus slots granted but not yet created); ` +
            `release #${rel.seq} keeps its limit ${rel.maxProcesses} and stays paused`,
        );
      }
      // Ask the gateway first. The release keeps its old limit and stays
      // paused unless the gateway explicitly accepts this exact request.
      await this.requestLimitChange(rel, opts.maxProcesses);
    }
    this.store.updateRelease(rel.seq, {
      status: 'running',
      operatorPaused: false,
      pauseReason: null,
      blocker: null,
    });
    this.event('release_resumed', `release #${rel.seq} resumed`, { releaseSeq: rel.seq });
    await this.drive(rel.seq);
    return rel.seq;
  }

  /**
   * Request a process-limit change for a release. The intent (value + random
   * token) is persisted as `pendingLimit` *before* the gateway is called. If the
   * control dies between the gateway accepting and the reply arriving, the
   * successor resolves the intent against the gateway's accepted-change history
   * (see `resolvePendingLimit`). If the gateway refuses, the release keeps its
   * previous limit and stays paused with a readable reason.
   */
  private async requestLimitChange(rel: ReleaseRow, value: number): Promise<void> {
    const pending: PendingLimitChange = { value, token: randomId('lim'), requestedAt: nowIso() };
    this.store.updateRelease(rel.seq, { pendingLimit: pending });
    let res: { ok: boolean; status: number; body: any };
    try {
      res = await this.gateway.setLimit(value, pending.token);
    } catch (err) {
      const msg = `could not confirm process limit ${value} with the gateway: ${(err as Error).message}`;
      // The request may or may not have been applied; leave the intent in place
      // so a takeover can resolve it rather than guessing.
      this.store.updateRelease(rel.seq, {
        status: 'paused',
        pauseReason: msg,
        blocker: msg,
        operatorPaused: false,
      });
      this.event('release_limit_rejected', msg, { releaseSeq: rel.seq, details: { maxProcesses: value } });
      throw new Error(msg);
    }
    if (res.ok && res.body?.token === pending.token) {
      this.store.updateRelease(rel.seq, { maxProcesses: value, pendingLimit: null });
      this.event('release_limit_changed', `release #${rel.seq} process limit -> ${value}`, {
        releaseSeq: rel.seq,
        details: { maxProcesses: value, confirmedBy: 'gateway' },
      });
      return;
    }
    const reason = res.body?.error ?? 'gateway did not confirm the change';
    this.store.updateRelease(rel.seq, {
      maxProcesses: rel.maxProcesses,
      pendingLimit: null,
      status: 'paused',
      pauseReason: reason,
      blocker: reason,
      operatorPaused: false,
    });
    this.event('release_limit_rejected', `release #${rel.seq} keeps its process limit ${rel.maxProcesses}: ${reason}`, {
      releaseSeq: rel.seq,
      details: { requested: value, kept: rel.maxProcesses, gateway: res.body },
    });
    throw new Error(`release #${rel.seq} keeps its process limit ${rel.maxProcesses}; gateway refused ${value}: ${reason}`);
  }

  /**
   * Resolve a `pendingLimit` intent left by a dead control.
   *  - Accepted: the gateway's accepted-change history holds an entry carrying
   *    this request's token. Adopt the new limit and keep the same round. A
   *    different request that merely set the same value carries a different
   *    token and does not confirm ours.
   *  - Not accepted: keep the previous limit and leave the release paused.
   */
  async resolvePendingLimit(rel: ReleaseRow, snap: GatewaySnapshot): Promise<'accepted' | 'rejected' | 'none'> {
    const pending = rel.pendingLimit;
    if (!pending) return 'none';
    const accepted = snap.limitHistory.some((h) => h.token !== null && h.token === pending.token);
    const applied = snap.effectiveMaxProcesses === pending.value;
    if (accepted) {
      this.store.updateRelease(rel.seq, { maxProcesses: pending.value, pendingLimit: null });
      this.event(
        'release_limit_confirmed',
        `confirmed process limit ${pending.value} for release #${rel.seq} after control restart`,
        { releaseSeq: rel.seq, details: { maxProcesses: pending.value, token: pending.token, applied } },
      );
      return 'accepted';
    }
    // The gateway never accepted our request. Do not let a coincidentally equal
    // effective limit (set by someone else) stand in for it.
    this.store.updateRelease(rel.seq, {
      pendingLimit: null,
      pauseReason: `process limit change to ${pending.value} was not confirmed by the gateway; kept ${rel.maxProcesses} and paused`,
      blocker: `unconfirmed process limit change to ${pending.value}`,
      operatorPaused: false,
    });
    this.event(
      'release_limit_not_confirmed',
      `process limit change to ${pending.value} was not accepted; release #${rel.seq} keeps ${rel.maxProcesses}`,
      { releaseSeq: rel.seq, details: { requested: pending.value, kept: rel.maxProcesses, applied } },
    );
    return 'rejected';
  }

  /** Reset failed replicas' attempts so the next tick retries them. */
  async retry(seq?: number): Promise<number> {
    const rel = seq ? this.store.getRelease(seq) : this.store.getLatestRelease();
    if (!rel) throw new Error('no release to retry');
    if (rel.status === 'completed' || rel.status === 'rolled_back') {
      throw new Error(`release #${rel.seq} is ${rel.status}; nothing to retry`);
    }
    const rows = this.store.getRows(rel.seq);
    let reset = 0;
    for (const r of rows) {
      if (rel.phase === 'rollback') {
        if (r.rollbackState === 'restore_failed' || r.rollbackState === 'pending') {
          if (r.rollbackState === 'restore_failed') reset++;
          this.store.updateRow(rel.seq, r.replicaId, {
            rollbackState: 'pending',
            rollbackAttempts: 0,
            lastError: r.rollbackState === 'restore_failed' ? r.lastError : null,
          });
        }
      } else if (r.releaseState === 'failed' || r.releaseState === 'pending') {
        if (r.releaseState === 'failed') reset++;
        this.store.updateRow(rel.seq, r.replicaId, {
          releaseState: 'pending',
          attempts: 0,
          memberId: null,
        });
      }
    }
    this.store.updateRelease(rel.seq, {
      status: 'running',
      operatorPaused: false,
      pauseReason: null,
      blocker: null,
      finishedAt: null,
    });
    this.event('release_retry', `release #${rel.seq} retry requested (${reset} failed replica(s) reset)`, {
      releaseSeq: rel.seq,
      details: { reset },
    });
    await this.drive(rel.seq);
    return rel.seq;
  }

  /** Record pause intent without needing the drive lease (old driver stops itself). */
  freeze(seq?: number): void {
    const rel = seq ? this.store.getRelease(seq) : this.store.getActiveRelease();
    if (!rel || rel.status !== 'running') return;
    this.store.updateRelease(rel.seq, { status: 'paused', pauseReason: 'paused for rollback' });
    this.event('release_frozen', `release #${rel.seq} frozen for rollback`, { releaseSeq: rel.seq });
  }

  async rollback(seq?: number): Promise<number> {
    const rel = seq ? this.store.getRelease(seq) : this.store.getLatestRelease();
    if (!rel) throw new Error('no release to roll back');
    if (rel.status === 'rolled_back') return rel.seq;
    if (rel.status === 'running') {
      // Freeze first so no new swap starts while we flip phases.
      this.store.updateRelease(rel.seq, { status: 'paused' });
    }
    this.store.updateRelease(rel.seq, {
      phase: 'rollback',
      status: 'running',
      operatorPaused: false,
      pauseReason: null,
      blocker: null,
      finishedAt: null,
    });
    this.event('rollback_started', `rolling release #${rel.seq} back to per-replica pre-release versions`, {
      releaseSeq: rel.seq,
      details: { baselines: rel.baseline },
    });
    await this.drive(rel.seq);
    return rel.seq;
  }

  // ------------------------------------------------------------------ status

  status(seq?: number): {
    release: ReleaseRow;
    replicas: Array<Record<string, unknown>>;
    summary: Record<string, unknown>;
  } | null {
    const rel = seq ? this.store.getRelease(seq) : this.store.getLatestRelease();
    if (!rel) return null;
    const rows = this.store.getRows(rel.seq);
    const replicas = rows.map((r) => ({
      replicaId: r.replicaId,
      batch: r.batchNo + 1,
      order: r.orderNo,
      preReleaseVersion: r.baselineVersion,
      targetVersion: rel.targetVersion,
      release:
        rel.targetVersion === r.baselineVersion && r.releaseState === 'pending'
          ? 'already-on-target'
          : r.releaseState,
      rollback: r.rollbackState,
      attempts: r.attempts,
      rollbackAttempts: r.rollbackAttempts,
      lastError: r.lastError,
      lastErrorPhase: r.lastErrorPhase,
      switchedAt: r.switchedAt,
      restoredAt: r.restoredAt,
    }));
    const total = rows.length;
    const switched = rows.filter((r) => r.releaseState === 'switched').length;
    const failed = rows.filter((r) => r.releaseState === 'failed').length;
    const currentBatch =
      rel.status === 'running' && rel.phase === 'release'
        ? Math.min(Infinity, ...rows.filter((r) => r.releaseState === 'pending').map((r) => r.batchNo + 1))
        : null;
    return {
      release: rel,
      replicas,
      summary: {
        total,
        switched,
        failed,
        pending: total - switched - failed,
        currentBatch: Number.isFinite(currentBatch as number) ? currentBatch : null,
        batches: Math.max(...rows.map((r) => r.batchNo)) + 1,
      },
    };
  }
}
