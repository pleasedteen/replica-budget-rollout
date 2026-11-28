/**
 * Shared data model for the local gateway release tool.
 *
 * Core semantics
 * --------------
 * - A *replica* is a routed endpoint that serves one or more traffic groups.
 *   It reads its config (including the service version) only when its process
 *   starts. A replica is never "hot patched" in place.
 * - A *member* is one service process belonging to a replica. During a swap a
 *   replica briefly owns two members (old draining + new starting/ready).
 *   Traffic only ever goes to the replica's *active* member, so two live
 *   members of one replica count as **one** servable replica but as **two**
 *   process slots.
 * - The *gateway* is the data plane. It owns the member child processes,
 *   routes requests and enforces the process limit. It keeps serving when the
 *   control process dies.
 * - The *control* process (daemon) plans batches, asks the gateway to perform
 *   primitive swaps and persists release progress in SQLite. It can be killed
 *   at any point; a restarted control reconciles with the gateway snapshot
 *   before continuing.
 */

export type ReleaseStatus = 'running' | 'paused' | 'completed' | 'rolled_back';
export type ReleasePhase = 'release' | 'rollback';

/** Minimum servable distinct replicas per group, supplied by the operator. */
export type GroupMins = Record<string, number>;

export interface ReleaseStartInput {
  targetVersion: string;
  batchSize: number;
  groupMins: GroupMins;
  maxProcesses: number;
  maxAttempts?: number;
}

export type ProgressState =
  | 'pending'
  | 'switched'
  | 'failed'
  | 'restored'
  | 'restore_failed';

export interface ProgressRow {
  releaseSeq: number;
  replicaId: string;
  baselineVersion: string;
  batchNo: number;
  orderNo: number;
  releaseState: ProgressState;
  rollbackState: ProgressState;
  /** Failed/consumed start attempts in the release phase. */
  attempts: number;
  /** Failed/consumed start attempts in the rollback phase. */
  rollbackAttempts: number;
  memberId: string | null;
  lastError: string | null;
  lastErrorPhase: ReleasePhase | null;
  switchedAt: string | null;
  restoredAt: string | null;
  updatedAt: string;
}

/**
 * A limit change that was persisted before the gateway was asked, so a control
 * that dies between "gateway accepted" and "reply received" can be resolved by
 * its successor. `token` is echoed by the gateway with the accepted change and
 * identifies *this* request even if another request happens to set the same
 * value.
 */
export interface PendingLimitChange {
  value: number;
  token: string;
  requestedAt: string;
}

export interface ReleaseRow {
  seq: number;
  targetVersion: string;
  batchSize: number;
  groupMins: GroupMins;
  maxProcesses: number;
  /** Set while a `resume --max-processes` change is unconfirmed. */
  pendingLimit: PendingLimitChange | null;
  maxAttempts: number;
  /** replicaId -> active version at the moment the release started. */
  baseline: Record<string, string>;
  phase: ReleasePhase;
  status: ReleaseStatus;
  operatorPaused: boolean;
  pauseReason: string | null;
  blocker: string | null;
  createdAt: string;
  updatedAt: string;
  finishedAt: string | null;
}

export type MemberState = 'starting' | 'ready' | 'draining' | 'exited' | 'failed';

export interface MemberConfig {
  memberId: string;
  replicaId: string;
  serviceName: string;
  groups: string[];
  version: string;
  listenPort: number;
  startDelayMs: number;
  drainDelayMs: number;
  failBeforeReady: boolean;
  failReason: string | null;
}

export interface MemberSnapshot {
  memberId: string;
  replicaId: string;
  serviceName: string;
  version: string;
  /** Who asked for this member: the gateway at boot, or the control plane. */
  origin: 'boot' | 'control' | 'auto';
  state: MemberState;
  pid: number | null;
  port: number | null;
  configPath: string;
  config: MemberConfig;
  startedAt: string;
  readyAt: string | null;
  exitedAt: string | null;
  exitReason: string | null;
  ageMs: number;
  countsTowardLimit: boolean;
}

export interface ReplicaSnapshot {
  replicaId: string;
  /** True while the replica is deliberately out of rotation for a cold swap. */
  coldSwapping?: boolean;
  serviceName: string;
  groups: string[];
  activeMemberId: string | null;
  activeVersion: string | null;
  activeState: MemberState | null;
  serving: boolean;
  members: MemberSnapshot[];
}

export interface GroupSnapshot {
  group: string;
  /** Distinct replicas currently serving this group (active member ready). */
  replicaIds: string[];
  count: number;
  versions: string[];
  /** Every replica assigned to this group at boot (fixed for the gateway's lifetime). */
  assignedReplicaIds: string[];
}

export interface FixtureStatus {
  crashesRemaining: Array<{ replicaId: string; version: string; remaining: number }>;
}

export interface GatewaySnapshot {
  bootId: string;
  now: string;
  pid: number;
  processCount: number;
  /** Slots granted to a start request but whose child is not created yet. */
  reservedProcessCount: number;
  effectiveMaxProcesses: number;
  hardMaxProcesses: number;
  /** Accepted process-limit changes, newest last. */
  limitHistory: Array<{ bootId: string; value: number; token: string | null; ts: string }>;
  replicas: ReplicaSnapshot[];
  groups: Record<string, GroupSnapshot>;
  servingVersions: string[];
  fixtures: FixtureStatus;
}

export interface StartMemberResult {
  ok: boolean;
  duplicate?: boolean;
  error?: string;
  code?: 'process_limit' | 'unknown_replica' | 'spawn_error' | 'duplicate' | 'stopped' | 'bad_request';
  member?: MemberSnapshot;
  processCount: number;
  maxProcesses: number;
}

export interface GatewayConfig {
  listenPort: number;
  stateDir: string;
  /** Hard ceiling for this machine; releases may pick a lower limit. */
  maxProcesses: number;
  defaultVersion: string;
  groupNames?: string[];
  replicas: Array<{
    id: string;
    groups: string[];
    version?: string;
    serviceName?: string;
  }>;
  timing?: {
    startDelayMs?: number;
    drainDelayMs?: number;
    readyTimeoutMs?: number;
    coldSwapGraceMs?: number;
    /** Fault-injection: hold a granted process slot before spawning the child. */
    spawnHoldMs?: number;
  };
  fixtures?: {
    /** Fail the first `times` starts of replicaId@version before it becomes ready. */
    crashes?: Array<{ replicaId: string; version: string; times: number; reason?: string }>;
    /** Per replica/version delay tweaks. */
    delays?: Array<{
      replicaId?: string;
      version?: string;
      startDelayMs?: number;
      drainDelayMs?: number;
    }>;
  };
}

export interface EventRow {
  id: number;
  ts: string;
  source: string;
  kind: string;
  releaseSeq: number | null;
  replicaId: string | null;
  memberId: string | null;
  message: string;
  details: unknown;
}

export interface RequestResult {
  ok: boolean;
  requestId: string;
  group: string;
  servedBy: {
    replicaId: string;
    serviceName: string;
    memberId: string;
    version: string;
    pid: number;
  } | null;
  upstreamMs: number;
  gatewayBootId: string;
  upstream?: unknown;
  error?: string;
}
