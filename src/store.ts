/**
 * SQLite persistence for the control plane (node:sqlite, no native deps).
 *
 * All release intent and progress lives here, so the control daemon is
 * stateless: kill it at any point, start it again and it reconciles the rows
 * against the live gateway snapshot before doing anything else.
 */
import { DatabaseSync } from 'node:sqlite';
import * as path from 'node:path';
import * as fs from 'node:fs';
import {
  GroupMins,
  PendingLimitChange,
  ProgressRow,
  ProgressState,
  ReleasePhase,
  ReleaseRow,
  ReleaseStatus,
  EventRow,
} from './types';
import { nowIso } from './util';

type Raw = Record<string, any>;

const SCHEMA = `
CREATE TABLE IF NOT EXISTS releases (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  target_version TEXT NOT NULL,
  batch_size INTEGER NOT NULL,
  group_mins TEXT NOT NULL,
  max_processes INTEGER NOT NULL,
  max_attempts INTEGER NOT NULL,
  pending_limit TEXT,
  phase TEXT NOT NULL,
  status TEXT NOT NULL,
  operator_paused INTEGER NOT NULL DEFAULT 0,
  pause_reason TEXT,
  blocker TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  finished_at TEXT
);
CREATE TABLE IF NOT EXISTS release_replicas (
  release_seq INTEGER NOT NULL,
  replica_id TEXT NOT NULL,
  baseline_version TEXT,
  batch_no INTEGER NOT NULL,
  order_no INTEGER NOT NULL,
  release_state TEXT NOT NULL DEFAULT 'pending',
  rollback_state TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  rollback_attempts INTEGER NOT NULL DEFAULT 0,
  member_id TEXT,
  last_error TEXT,
  last_error_phase TEXT,
  switched_at TEXT,
  restored_at TEXT,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (release_seq, replica_id)
);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ts TEXT NOT NULL,
  source TEXT NOT NULL,
  kind TEXT NOT NULL,
  release_seq INTEGER,
  replica_id TEXT,
  member_id TEXT,
  message TEXT NOT NULL,
  details TEXT
);
CREATE TABLE IF NOT EXISTS control_lease (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  owner TEXT NOT NULL,
  expires_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_release ON events(release_seq, id);
CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts);
`;

function parsePendingLimit(raw: string | null): PendingLimitChange | null {
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw) as PendingLimitChange;
    if (typeof parsed.value !== 'number' || typeof parsed.token !== 'string') return null;
    return { value: parsed.value, token: parsed.token, requestedAt: String(parsed.requestedAt ?? '') };
  } catch {
    return null;
  }
}

function parseRelease(r: Raw): ReleaseRow {
  return {
    seq: Number(r.seq),
    targetVersion: String(r.target_version),
    batchSize: Number(r.batch_size),
    groupMins: JSON.parse(r.group_mins) as GroupMins,
    maxProcesses: Number(r.max_processes),
    pendingLimit: parsePendingLimit(r.pending_limit ?? null),
    maxAttempts: Number(r.max_attempts),
    baseline: {},
    phase: r.phase as ReleasePhase,
    status: r.status as ReleaseStatus,
    operatorPaused: Number(r.operator_paused) !== 0,
    pauseReason: r.pause_reason ?? null,
    blocker: r.blocker ?? null,
    createdAt: String(r.created_at),
    updatedAt: String(r.updated_at),
    finishedAt: r.finished_at ?? null,
  };
}

function parseRow(r: Raw): ProgressRow {
  return {
    releaseSeq: Number(r.release_seq),
    replicaId: String(r.replica_id),
    baselineVersion: r.baseline_version ?? '',
    batchNo: Number(r.batch_no),
    orderNo: Number(r.order_no),
    releaseState: r.release_state as ProgressState,
    rollbackState: r.rollback_state as ProgressState,
    attempts: Number(r.attempts),
    rollbackAttempts: Number(r.rollback_attempts ?? 0),
    memberId: r.member_id ?? null,
    lastError: r.last_error ?? null,
    lastErrorPhase: r.last_error_phase ?? null,
    switchedAt: r.switched_at ?? null,
    restoredAt: r.restored_at ?? null,
    updatedAt: String(r.updated_at),
  } as ProgressRow;
}

export interface CreateReleaseArgs {
  targetVersion: string;
  batchSize: number;
  groupMins: GroupMins;
  maxProcesses: number;
  maxAttempts: number;
  orderedReplicas: Array<{ replicaId: string; baselineVersion: string; batchNo: number; orderNo: number }>;
}

export class Store {
  readonly db: DatabaseSync;

  constructor(dbPath: string) {
    if (dbPath !== ':memory:') {
      fs.mkdirSync(path.dirname(dbPath), { recursive: true });
    }
    this.db = new DatabaseSync(dbPath);
    this.db.exec('PRAGMA journal_mode=WAL;');
    this.db.exec('PRAGMA busy_timeout=5000;');
    this.db.exec('PRAGMA synchronous=NORMAL;');
    this.db.exec(SCHEMA);
    // Databases created by earlier versions predate `pending_limit`; add it in
    // place instead of requiring a fresh state dir.
    const cols = this.db.prepare('PRAGMA table_info(releases)').all() as Raw[];
    if (!cols.some((c) => String(c.name) === 'pending_limit')) {
      this.db.exec('ALTER TABLE releases ADD COLUMN pending_limit TEXT');
    }
    const hasLease = this.db.prepare('SELECT COUNT(*) AS n FROM control_lease').get() as Raw;
    if (Number(hasLease.n) === 0) {
      this.db.prepare('INSERT INTO control_lease(id, owner, expires_at) VALUES (1, ?, 0)').run('');
    }
  }

  close(): void {
    try {
      this.db.close();
    } catch {
      /* ignore */
    }
  }

  // ---- lease ---------------------------------------------------------------

  acquireLease(owner: string, ttlMs: number): boolean {
    const now = Date.now();
    const res = this.db
      .prepare('UPDATE control_lease SET owner=?, expires_at=? WHERE id=1 AND (expires_at < ? OR owner=?)')
      .run(owner, now + ttlMs, now, owner);
    return Number(res.changes) > 0;
  }

  renewLease(owner: string, ttlMs: number): boolean {
    const now = Date.now();
    const res = this.db
      .prepare('UPDATE control_lease SET expires_at=? WHERE id=1 AND owner=?')
      .run(now + ttlMs, owner);
    return Number(res.changes) > 0;
  }

  forceLease(owner: string, ttlMs: number): void {
    this.db.prepare('UPDATE control_lease SET owner=?, expires_at=? WHERE id=1').run(owner, Date.now() + ttlMs);
  }

  releaseLease(owner: string): void {
    this.db.prepare('UPDATE control_lease SET expires_at=0 WHERE id=1 AND owner=?').run(owner);
  }

  leaseOwner(): { owner: string | null; expiresAt: number } {
    const r = this.db.prepare('SELECT owner, expires_at FROM control_lease WHERE id=1').get() as Raw;
    return { owner: r?.owner ?? null, expiresAt: Number(r?.expires_at ?? 0) };
  }

  // ---- releases ------------------------------------------------------------

  createRelease(args: CreateReleaseArgs): number {
    const now = nowIso();
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const res = this.db
        .prepare(
          `INSERT INTO releases(target_version, batch_size, group_mins, max_processes, max_attempts,
             phase, status, operator_paused, pause_reason, blocker, created_at, updated_at, finished_at)
           VALUES (?,?,?,?,?, 'release', 'running', 0, NULL, NULL, ?, ?, NULL)`,
        )
        .run(
          args.targetVersion,
          args.batchSize,
          JSON.stringify(args.groupMins),
          args.maxProcesses,
          args.maxAttempts,
          now,
          now,
        );
      const seq = Number(res.lastInsertRowid);
      const ins = this.db.prepare(
        `INSERT INTO release_replicas(release_seq, replica_id, baseline_version, batch_no, order_no,
           release_state, rollback_state, attempts, member_id, last_error, last_error_phase,
           switched_at, restored_at, updated_at)
         VALUES (?,?,?,?,?, 'pending', 'pending', 0, NULL, NULL, NULL, NULL, NULL, ?)`,
      );
      for (const r of args.orderedReplicas) {
        ins.run(seq, r.replicaId, r.baselineVersion, r.batchNo, r.orderNo, now);
      }
      this.db.exec('COMMIT');
      return seq;
    } catch (err) {
      this.db.exec('ROLLBACK');
      throw err;
    }
  }

  getRelease(seq: number): ReleaseRow | null {
    const r = this.db.prepare('SELECT * FROM releases WHERE seq=?').get(seq) as Raw | undefined;
    if (!r) return null;
    const rel = parseRelease(r);
    const rows = this.getRows(seq);
    for (const row of rows) rel.baseline[row.replicaId] = row.baselineVersion;
    return rel;
  }

  getLatestRelease(): ReleaseRow | null {
    const r = this.db.prepare('SELECT * FROM releases ORDER BY seq DESC LIMIT 1').get() as Raw | undefined;
    return r ? this.getRelease(Number(r.seq)) : null;
  }

  getActiveRelease(): ReleaseRow | null {
    const r = this.db
      .prepare("SELECT seq FROM releases WHERE status IN ('running','paused') ORDER BY seq DESC LIMIT 1")
      .get() as Raw | undefined;
    return r ? this.getRelease(Number(r.seq)) : null;
  }

  listReleases(): ReleaseRow[] {
    const rows = this.db.prepare('SELECT seq FROM releases ORDER BY seq DESC').all() as Raw[];
    return rows.map((r) => this.getRelease(Number(r.seq))!).filter(Boolean);
  }

  updateRelease(
    seq: number,
    patch: Partial<{
      phase: ReleasePhase;
      status: ReleaseStatus;
      operatorPaused: boolean;
      pauseReason: string | null;
      blocker: string | null;
      finishedAt: string | null;
      maxProcesses: number;
      pendingLimit: PendingLimitChange | null;
    }>,
  ): void {
    const sets: string[] = ['updated_at=?'];
    const vals: Array<string | number | null> = [nowIso()];
    const map: Record<string, string> = {
      phase: 'phase',
      status: 'status',
      operatorPaused: 'operator_paused',
      pauseReason: 'pause_reason',
      blocker: 'blocker',
      finishedAt: 'finished_at',
      maxProcesses: 'max_processes',
      pendingLimit: 'pending_limit',
    };
    for (const [k, v] of Object.entries(patch)) {
      if (v === undefined) continue;
      sets.push(`${map[k]}=?`);
      vals.push(
        k === 'pendingLimit' ? (v === null ? null : JSON.stringify(v)) : typeof v === 'boolean' ? (v ? 1 : 0) : (v as string | number | null),
      );
    }
    vals.push(seq);
    this.db.prepare(`UPDATE releases SET ${sets.join(', ')} WHERE seq=?`).run(...vals);
  }

  getRows(seq: number): ProgressRow[] {
    const rows = this.db
      .prepare('SELECT * FROM release_replicas WHERE release_seq=? ORDER BY order_no ASC')
      .all(seq) as Raw[];
    return rows.map(parseRow);
  }

  updateRow(
    seq: number,
    replicaId: string,
    patch: Partial<{
      releaseState: ProgressState;
      rollbackState: ProgressState;
      attempts: number;
      rollbackAttempts: number;
      memberId: string | null;
      lastError: string | null;
      lastErrorPhase: ReleasePhase | null;
      switchedAt: string | null;
      restoredAt: string | null;
      baselineVersion: string;
    }>,
  ): void {
    const sets: string[] = ['updated_at=?'];
    const vals: Array<string | number | null> = [nowIso()];
    const map: Record<string, string> = {
      releaseState: 'release_state',
      rollbackState: 'rollback_state',
      attempts: 'attempts',
      rollbackAttempts: 'rollback_attempts',
      memberId: 'member_id',
      lastError: 'last_error',
      lastErrorPhase: 'last_error_phase',
      switchedAt: 'switched_at',
      restoredAt: 'restored_at',
      baselineVersion: 'baseline_version',
    };
    for (const [k, v] of Object.entries(patch)) {
      if (v === undefined) continue;
      sets.push(`${map[k]}=?`);
      vals.push(v as string | number | null);
    }
    vals.push(seq, replicaId);
    this.db
      .prepare(`UPDATE release_replicas SET ${sets.join(', ')} WHERE release_seq=? AND replica_id=?`)
      .run(...vals);
  }

  // ---- events --------------------------------------------------------------

  addEvent(e: {
    source: string;
    kind: string;
    message: string;
    releaseSeq?: number | null;
    replicaId?: string | null;
    memberId?: string | null;
    details?: unknown;
  }): void {
    this.db
      .prepare('INSERT INTO events(ts, source, kind, release_seq, replica_id, member_id, message, details) VALUES (?,?,?,?,?,?,?,?)')
      .run(
        nowIso(),
        e.source,
        e.kind,
        e.releaseSeq ?? null,
        e.replicaId ?? null,
        e.memberId ?? null,
        e.message,
        e.details === undefined ? null : JSON.stringify(e.details),
      );
  }

  listEvents(opts: { releaseSeq?: number | null; limit?: number; sinceId?: number }): EventRow[] {
    const limit = Math.min(Math.max(opts.limit ?? 100, 1), 2000);
    let sql = 'SELECT * FROM events';
    const where: string[] = [];
    const params: Array<number> = [];
    if (opts.releaseSeq !== undefined && opts.releaseSeq !== null) {
      where.push('release_seq=?');
      params.push(opts.releaseSeq);
    }
    if (opts.sinceId !== undefined) {
      where.push('id>?');
      params.push(opts.sinceId);
    }
    if (where.length) sql += ' WHERE ' + where.join(' AND ');
    sql += ' ORDER BY id DESC LIMIT ?';
    params.push(limit);
    const rows = this.db.prepare(sql).all(...params) as Raw[];
    return rows
      .map((r) => ({
        id: Number(r.id),
        ts: String(r.ts),
        source: String(r.source),
        kind: String(r.kind),
        releaseSeq: r.release_seq === null ? null : Number(r.release_seq),
        replicaId: r.replica_id ?? null,
        memberId: r.member_id ?? null,
        message: String(r.message),
        details: r.details ? JSON.parse(r.details) : null,
      }))
      .reverse();
  }
}
