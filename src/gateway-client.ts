/**
 * Gateway HTTP client used by the control plane (and the test harness).
 */
import {
  GatewaySnapshot,
  GroupMins,
  MemberSnapshot,
  RequestResult,
  StartMemberResult,
} from './types';
import { httpJson } from './util';

export class GatewayClient {
  constructor(readonly baseUrl: string) {
    this.baseUrl = baseUrl.replace(/\/+$/, '');
  }

  private async call(method: string, p: string, body?: unknown) {
    const res = await httpJson(this.baseUrl + p, { method, body, timeoutMs: 15_000 });
    return res;
  }

  async health(): Promise<{ ok: boolean; bootId: string; pid: number }> {
    const r = await this.call('GET', '/healthz');
    if (r.status !== 200) throw new Error(`gateway health status ${r.status}`);
    return r.body;
  }

  async snapshot(): Promise<GatewaySnapshot> {
    const r = await this.call('GET', '/snapshot');
    if (r.status !== 200) throw new Error(`gateway snapshot failed: ${JSON.stringify(r.body)}`);
    return r.body as GatewaySnapshot;
  }

  async audit(): Promise<any> {
    const r = await this.call('GET', '/audit');
    if (r.status !== 200) throw new Error(`gateway audit failed: ${JSON.stringify(r.body)}`);
    return r.body;
  }

  async expectMins(mins: GroupMins, reset = false): Promise<void> {
    const r = await this.call('POST', '/audit/expect', { mins, reset });
    if (r.status !== 200) throw new Error(`gateway audit/expect failed: ${JSON.stringify(r.body)}`);
  }

  async clearExpectedMins(): Promise<void> {
    const r = await this.call('POST', '/audit/clear');
    if (r.status !== 200) throw new Error(`gateway audit/clear failed: ${JSON.stringify(r.body)}`);
  }

  async setLimit(value: number, token?: string): Promise<{ ok: boolean; status: number; body: any }> {
    const r = await this.call('POST', '/limit', token ? { value, token } : { value });
    return { ok: r.status === 200, status: r.status, body: r.body };
  }

  async startMember(replicaId: string, version: string): Promise<StartMemberResult & { status: number }> {
    const r = await this.call('POST', `/replicas/${encodeURIComponent(replicaId)}/start`, { version });
    return { status: r.status, ...(r.body as StartMemberResult) };
  }

  async activate(replicaId: string, memberId: string): Promise<void> {
    const r = await this.call('POST', `/replicas/${encodeURIComponent(replicaId)}/activate`, { memberId });
    if (r.status !== 200 || !r.body?.ok) {
      throw new Error(`activate ${replicaId}/${memberId} failed: ${JSON.stringify(r.body)}`);
    }
  }

  async discard(replicaId: string, memberId: string): Promise<void> {
    const r = await this.call('POST', `/replicas/${encodeURIComponent(replicaId)}/discard`, { memberId });
    if (r.status !== 200) throw new Error(`discard ${replicaId}/${memberId} failed: ${JSON.stringify(r.body)}`);
  }

  async coldSwap(replicaId: string, mins: GroupMins): Promise<{ ok: boolean; status: number; body: any }> {
    const r = await this.call('POST', `/replicas/${encodeURIComponent(replicaId)}/cold-swap`, { mins });
    return { ok: r.status === 200, status: r.status, body: r.body };
  }

  async endColdSwap(replicaId: string): Promise<void> {
    const r = await this.call('POST', `/replicas/${encodeURIComponent(replicaId)}/end-cold-swap`);
    if (r.status !== 200) throw new Error(`end-cold-swap ${replicaId} failed: ${JSON.stringify(r.body)}`);
  }

  async request(group: string): Promise<RequestResult> {
    const r = await this.call('POST', '/request', { group });
    return r.body as RequestResult;
  }

  async logs(opts: { sinceId?: number; kind?: string; limit?: number } = {}): Promise<any> {
    const qs = new URLSearchParams();
    if (opts.sinceId !== undefined) qs.set('since', String(opts.sinceId));
    if (opts.kind) qs.set('kind', opts.kind);
    if (opts.limit !== undefined) qs.set('limit', String(opts.limit));
    const r = await this.call('GET', '/logs?' + qs.toString());
    if (r.status !== 200) throw new Error(`gateway logs failed: ${JSON.stringify(r.body)}`);
    return r.body;
  }

  async ps(): Promise<any> {
    const r = await this.call('GET', '/ps');
    return r.body;
  }

  async shutdown(): Promise<void> {
    await this.call('POST', '/shutdown').catch(() => undefined);
  }
}

export function memberById(snap: GatewaySnapshot, memberId: string): MemberSnapshot | undefined {
  for (const rep of snap.replicas) {
    const m = rep.members.find((x) => x.memberId === memberId);
    if (m) return m;
  }
  return undefined;
}
