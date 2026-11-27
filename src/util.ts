import { AddressInfo } from 'node:net';
import * as net from 'node:net';

export function nowIso(): string {
  return new Date().toISOString();
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function parseArgs(argv: string[]): { positional: string[]; flags: Record<string, string | true> } {
  const positional: string[] = [];
  const flags: Record<string, string | true> = {};
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a.startsWith('--')) {
      const key = a.slice(2);
      const next = argv[i + 1];
      if (next !== undefined && !next.startsWith('--')) {
        flags[key] = next;
        i++;
      } else {
        flags[key] = true;
      }
    } else {
      positional.push(a);
    }
  }
  return { positional, flags };
}

export function flagString(flags: Record<string, string | true>, name: string): string | undefined {
  const v = flags[name];
  return typeof v === 'string' ? v : undefined;
}

export function flagNumber(flags: Record<string, string | true>, name: string): number | undefined {
  const v = flags[name];
  if (v === undefined) return undefined;
  if (typeof v === 'boolean') return undefined;
  const n = Number(v);
  return Number.isFinite(n) ? n : undefined;
}

export function flagBool(flags: Record<string, string | true>, name: string): boolean {
  return flags[name] === true || flags[name] === 'true' || flags[name] === '1';
}

export function randomId(prefix: string): string {
  return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
}

export async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const port = (srv.address() as AddressInfo).port;
      srv.close(() => resolve(port));
    });
  });
}

export async function httpJson(
  url: string,
  init?: { method?: string; body?: unknown; timeoutMs?: number; headers?: Record<string, string> },
): Promise<{ status: number; body: any }> {
  const timeout = init?.timeoutMs ?? 10_000;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeout);
  try {
    const res = await fetch(url, {
      method: init?.method ?? 'GET',
      headers: {
        'content-type': 'application/json',
        ...(init?.headers ?? {}),
      },
      body: init?.body === undefined ? undefined : JSON.stringify(init.body),
      signal: controller.signal,
    });
    const text = await res.text();
    let body: any = null;
    if (text) {
      try {
        body = JSON.parse(text);
      } catch {
        body = text;
      }
    }
    return { status: res.status, body };
  } finally {
    clearTimeout(timer);
  }
}

export async function waitFor<T>(
  description: string,
  fn: () => Promise<T | null | undefined | false>,
  timeoutMs: number,
  intervalMs = 40,
): Promise<T> {
  const start = Date.now();
  let lastErr: unknown = null;
  while (Date.now() - start < timeoutMs) {
    try {
      const v = await fn();
      if (v) return v as T;
    } catch (err) {
      lastErr = err;
    }
    await sleep(intervalMs);
  }
  const suffix = lastErr ? ` (last error: ${(lastErr as Error).message})` : '';
  throw new Error(`timed out after ${timeoutMs}ms waiting for ${description}${suffix}`);
}

export function formatError(err: unknown): string {
  if (err instanceof Error) {
    const cause = (err as any).cause;
    return cause instanceof Error ? `${err.message}: ${cause.message}` : err.message;
  }
  return String(err);
}

/** Parse "api=2,web=2" into { api: 2, web: 2 }. */
export function parseGroupMins(input: string): Record<string, number> {
  const out: Record<string, number> = {};
  if (!input.trim()) return out;
  for (const part of input.split(',')) {
    const [name, raw] = part.split('=');
    if (!name || raw === undefined) throw new Error(`invalid --min segment "${part}", expected name=count`);
    const n = Number(raw);
    if (!Number.isInteger(n) || n < 0) throw new Error(`invalid minimum for group "${name}": ${raw}`);
    out[name.trim()] = n;
  }
  return out;
}
