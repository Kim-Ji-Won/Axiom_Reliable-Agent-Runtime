import { types } from 'node:util';
import { InvalidRunInputError, runIdSchema } from '@axiom/contracts';
import type { Pool } from 'pg';
import { decodeRecovery, recoveryColumns, recoveryFrom, recoverySelect } from './run-recovery-projection.js';
import { runStepResultKinds, type RunStepResultKind } from './run-step-repository.js';

type Diagnosis = ReturnType<typeof decodeRecovery>;
type Inspection = Readonly<{
  status: Diagnosis['status'];
  lease: Diagnosis['lease'];
  progress: Readonly<NonNullable<Diagnosis['progress']>> | null;
  steps: Readonly<Diagnosis['steps']>;
  category: Diagnosis['category'];
  ambiguousToolAttempt: boolean;
  unconfirmedNonterminalStep: boolean;
}>;
type PersistedStep = Readonly<{ stepNo: number; resultKind: RunStepResultKind; createdAt: string }>;
export type RunObservation =
  | Readonly<{ kind: 'missing_run' }>
  | Readonly<{
      kind: 'observed';
      runId: string;
      observedAt: string;
      inspection: Inspection;
      timeline: Readonly<{ truncated: boolean; items: readonly PersistedStep[] }>;
    }>;

const limit = 50;
// Reject BC and out-of-range years before formatting removes the era.
function utc(column: 'tick.t' | 'recent.created_at') {
  return `CASE WHEN isfinite(${column}) AND extract(year FROM ${column} AT TIME ZONE 'UTC') BETWEEN 1 AND 9999
    THEN to_char(${column} AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') END`;
}

const observationSql = `${recoverySelect},
    ${utc('tick.t')} AS observed_at,
    (SELECT coalesce(json_agg(json_build_object(
       'runId', recent.run_id, 'stepNo', recent.step_no,
       'resultKind', recent.result_kind, 'createdAt', ${utc('recent.created_at')}
     ) ORDER BY recent.step_no ASC), '[]'::json)
     FROM (
       SELECT run_id, step_no, result_kind, created_at FROM run_steps
       WHERE run_id = r.id ORDER BY step_no DESC LIMIT ${limit}
     ) recent) AS timeline_items${recoveryFrom}`;

const columns = [...recoveryColumns, 'observed_at', 'timeline_items'];
const itemKeys = ['runId', 'stepNo', 'resultKind', 'createdAt'];
const missing = Object.freeze({ kind: 'missing_run' } as const);
function invalid(): never { throw new Error('Invalid Run observation'); }
function queryFailed(): never { throw new Error('Run observation query failed'); }

function own(raw: object, key: string): unknown {
  const descriptor = Object.getOwnPropertyDescriptor(raw, key);
  if (!descriptor?.enumerable || !Object.hasOwn(descriptor, 'value')) return invalid();
  return descriptor.value;
}

function record(raw: unknown, keys: readonly string[]): Record<string, unknown> {
  if (!raw || typeof raw !== 'object' || types.isProxy(raw) ||
      ![Object.prototype, null].includes(Object.getPrototypeOf(raw)) ||
      Reflect.ownKeys(raw).length !== keys.length) return invalid();
  const values: Record<string, unknown> = Object.create(null);
  for (const key of keys) values[key] = own(raw, key);
  return values;
}

function array(raw: unknown, length: number): unknown[] {
  if (types.isProxy(raw) || !Array.isArray(raw) || Object.getPrototypeOf(raw) !== Array.prototype ||
      raw.length !== length || Reflect.ownKeys(raw).length !== length + 1) return invalid();
  const values: unknown[] = [];
  for (let i = 0; i < length; i++) values.push(own(raw, String(i)));
  return values;
}

function timestamp(value: unknown): string {
  if (typeof value !== 'string' || value.length !== 27 ||
      !/^\d{4}-\d{2}-\d{2}T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d\.\d{6}Z$/.test(value)) return invalid();
  const year = Number(value.slice(0, 4));
  const month = Number(value.slice(5, 7));
  const day = Number(value.slice(8, 10));
  const leap = year % 4 === 0 && (year % 100 !== 0 || year % 400 === 0);
  const days = [0, 31, leap ? 29 : 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31];
  if (!year || !day || day > (days[month] ?? 0)) return invalid();
  return value;
}

function timeline(raw: unknown, id: string, steps: Diagnosis['steps'], terminals: number, successes: number) {
  const rows = array(raw, Math.min(steps.count, limit));
  const omitted = steps.count - rows.length;
  const items: PersistedStep[] = [];
  // For the first row, omitted <= stepNo - 1. All later numbers strictly increase.
  let previous = omitted;
  let continued = steps.count - terminals - successes;
  for (const value of rows) {
    const row = record(value, itemKeys);
    const no = row.stepNo;
    const kind = runStepResultKinds.find(k => k === row.resultKind);
    if (row.runId !== id || typeof no !== 'number' || !Number.isInteger(no) ||
        no <= previous || no > 2147483647 || !kind) return invalid();
    if (kind === 'continued') continued--;
    else if (kind === 'tool_succeeded') successes--;
    else terminals--;
    previous = no;
    items.push(Object.freeze({ stepNo: no, resultKind: kind, createdAt: timestamp(row.createdAt) }));
  }
  // Remaining counts must fit the omitted prefix (all zero for a complete history).
  const last = items.at(-1);
  if (continued < 0 || successes < 0 || terminals < 0 ||
      (last?.stepNo ?? null) !== steps.maxStepNo || (last?.resultKind ?? null) !== steps.lastKind) return invalid();
  return Object.freeze({ truncated: omitted > 0, items: Object.freeze(items) });
}

function decode(result: unknown, id: string): RunObservation {
  // pg Result has its own prototype and additional driver metadata.
  if (!result || typeof result !== 'object' || types.isProxy(result) || Array.isArray(result) ||
      own(result, 'command') !== 'SELECT') return invalid();
  const count = own(result, 'rowCount');
  if (count !== 0 && count !== 1) return invalid();
  const rows = array(own(result, 'rows'), count);
  if (!count) return missing;

  const row = record(rows[0], columns);
  const common: Record<string, unknown> = Object.create(null);
  for (const key of recoveryColumns) common[key] = row[key];
  // The shared decoder constructs fresh progress and steps and validates both counts.
  const { status, lease, progress, steps, category, ambiguousToolAttempt, unconfirmedNonterminalStep } =
    decodeRecovery(common, id);
  const inspection = Object.freeze({
    status, lease, progress: progress && Object.freeze(progress), steps: Object.freeze(steps),
    category, ambiguousToolAttempt, unconfirmedNonterminalStep,
  });
  const value = Object.freeze({
    kind: 'observed' as const, runId: id, observedAt: timestamp(row.observed_at), inspection,
    timeline: timeline(row.timeline_items, id, steps, row.terminal_count as number, row.tool_successes as number),
  });
  if (Buffer.byteLength(JSON.stringify(value), 'utf8') > 8192) return invalid();
  return value;
}

// The caller owns the Pool or borrowed client. Never start or finish a transaction here.
export function createRunObservationRepository(db: Pick<Pool, 'query'>) {
  return {
    async observeRun(runId: string): Promise<RunObservation> {
      if (arguments.length !== 1 || typeof runId !== 'string' || runId.length !== 36 ||
          !runIdSchema.safeParse(runId).success) {
        throw new InvalidRunInputError('Invalid observation Run ID');
      }
      const id = runId.toLowerCase();
      let pending: unknown;
      try { pending = db.query(observationSql, [id]); }
      catch { return queryFailed(); }
      // Do not assimilate arbitrary thenables supplied in place of a pg Promise.
      if (types.isProxy(pending) || !types.isPromise(pending) || Object.getPrototypeOf(pending) !== Promise.prototype ||
          Object.hasOwn(pending, 'constructor') || Object.hasOwn(pending, 'then')) return invalid();
      let result: unknown;
      try { result = await pending; }
      catch { return queryFailed(); }
      try { return decode(result, id); }
      catch { return invalid(); }
    },
  };
}
