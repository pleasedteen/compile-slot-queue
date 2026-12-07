import { randomBytes, randomUUID } from 'node:crypto';

export function newLeaseId(): string {
  return `lease_${Date.now().toString(36)}_${randomBytes(6).toString('hex')}`;
}

export function newToken(): string {
  return randomBytes(24).toString('hex');
}

export function newControlId(): string {
  return `ctl_${randomUUID()}`;
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/** 把未知错误转成可读字符串 */
export function errText(e: unknown): string {
  if (e instanceof Error) return e.message;
  return String(e);
}
