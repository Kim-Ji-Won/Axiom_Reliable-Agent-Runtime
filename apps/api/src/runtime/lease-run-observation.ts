import { types } from 'node:util';
import { runIdSchema, validateTask } from '@axiom/contracts';

export type LeaseRunObservationStop =
  | { readonly kind: 'cancellation_observed' }
  | { readonly kind: 'run_observation_conflict' };

export interface LeaseRunIdentity {
  readonly task: string;
  readonly createdAtMs: number;
}

export type LeaseRunObservation =
  | { readonly kind: 'running'; readonly identity: LeaseRunIdentity }
  | LeaseRunObservationStop;

const fields = ['id', 'task', 'status', 'createdAt'] as const;
const conflict = Object.freeze({ kind: 'run_observation_conflict' } as const);

export function classifyLeaseRunObservation(raw: unknown, runId: string, expected?: LeaseRunIdentity): LeaseRunObservation {
  if (raw === null || typeof raw !== 'object' || types.isProxy(raw) || Array.isArray(raw)) return conflict;
  const proto = Object.getPrototypeOf(raw);
  if (proto !== null && proto !== Object.prototype) return conflict;
  if (Reflect.ownKeys(raw).length !== fields.length) return conflict;
  for (const key of fields) {
    const field = Object.getOwnPropertyDescriptor(raw, key);
    if (!field?.enumerable || !Object.hasOwn(field, 'value')) return conflict;
  }

  const { id, task, status, createdAt } = raw as Record<typeof fields[number], unknown>;
  if (id !== runId || typeof runId !== 'string' || runId.length !== 36 ||
      runId !== runId.toLowerCase() || !runIdSchema.safeParse(runId).success || typeof task !== 'string') return conflict;
  try { validateTask(task); } catch { return conflict; }
  if (!types.isDate(createdAt)) return conflict;
  const createdAtMs = Date.prototype.getTime.call(createdAt);
  if (!Number.isFinite(createdAtMs) || (status !== 'running' && status !== 'cancelled')) return conflict;
  if (expected && (task !== expected.task || createdAtMs !== expected.createdAtMs)) return conflict;
  if (status === 'cancelled') return { kind: 'cancellation_observed' };
  return { kind: 'running', identity: Object.freeze({ task, createdAtMs }) };
}
