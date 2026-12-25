import { InvalidRunInputError } from '@axiom/contracts';
import type { Pool } from 'pg';
import { expect, it, vi } from 'vitest';
import { createRunObservationRepository } from '../src/persistence/run-observation-repository.js';
import { createRunRecoveryInspectionRepository, type RecoveryInspection } from '../src/persistence/run-recovery-inspection-repository.js';
import { runStepResultKinds, type RunStepResultKind } from '../src/persistence/run-step-repository.js';

const id = 'abcdefab-1234-4567-8abc-abcdef123456';
const time = '2024-02-29T23:59:59.123456Z';
const other = '00000000-0000-4000-8000-000000000000';
const key = 'PRIVATE_SENTINEL';
const absent = { schema_version: null, checkpoint_version: null, max_decisions: null, decisions_reserved: null,
  max_tool_attempts: null, tool_attempts_reserved: null, last_confirmed_step_no: null, progress_clock_ok: null };
const row = {
  id, status: 'running', lease: 'active', schema_version: 1, checkpoint_version: 1,
  max_decisions: 3, decisions_reserved: 1, max_tool_attempts: 1, tool_attempts_reserved: 0,
  last_confirmed_step_no: null, progress_clock_ok: true, step_count: 0, max_step_no: null,
  terminal_count: 0, tool_successes: 0, last_kind: null,
};
const empty = { ...row, ...absent, status: 'queued', lease: 'absent' };
const step = (stepNo: number, resultKind: RunStepResultKind = 'continued') =>
  ({ runId: id, stepNo, resultKind, createdAt: time });
const one = { ...row, step_count: 1, max_step_no: 1, last_kind: 'continued' };
const observed = { ...one, observed_at: time, timeline_items: [step(1)] };
function result(...rows: unknown[]) { return { command: 'SELECT', rowCount: rows.length, rows }; }
function reader(response: unknown) {
  const query = vi.fn(async (_text: string, _params: unknown[]) => response);
  const db = { query: query as unknown as Pool['query'] };
  return { query, ...createRunObservationRepository(db), ...createRunRecoveryInspectionRepository(db) };
}
function frozen(value: unknown) {
  if (value && typeof value === 'object') {
    expect(Object.isFrozen(value)).toBe(true);
    for (const child of Object.values(value)) frozen(child);
  }
}
const invalid = /^Invalid Run observation$/;

it('AC-01 rejects invalid arity and UUIDs before conversion or query, including explicit undefined', async () => {
  const trap = vi.fn(() => { throw Error(key); });
  const r = reader(result());
  const args: unknown[][] = [[], [id, undefined], [id, {}], [null], [12], [id + '\n'], [' ' + id],
    [id.slice(1)], [id.replace('a', 'g')], [new String(id)], [{ toString: trap, [Symbol.toPrimitive]: trap }],
    [new Proxy({}, { get: trap, getPrototypeOf: trap, ownKeys: trap })]];
  for (const a of args) {
    const rejection = Reflect.apply(r.observeRun, undefined, a);
    await expect(rejection).rejects.toBeInstanceOf(InvalidRunInputError);
    await expect(rejection).rejects.toThrow(/^Invalid observation Run ID$/);
  }
  expect(trap).not.toHaveBeenCalled();
  expect(r.query).not.toHaveBeenCalled();
});

it('AC-01 AC-02 AC-04 uses one bound SELECT, one tick and an independently limited ordered suffix', async () => {
  const r = reader({ ...result(), fields: [{ name: key }] });
  const missing = await r.observeRun(id.toUpperCase());
  expect(missing).toStrictEqual({ kind: 'missing_run' });
  frozen(missing);
  expect(r.query).toHaveBeenCalledTimes(1);
  const [sql, params] = r.query.mock.calls[0]!;
  expect(params).toStrictEqual([id]);
  expect(sql).not.toContain(id);
  expect(sql.match(/\$\d+/g)).toStrictEqual(['$1']);
  expect(sql.match(/clock_timestamp\(\)/gi)).toHaveLength(1);
  expect(sql).toContain('AS MATERIALIZED');
  expect(sql).toMatch(/ORDER BY step_no DESC LIMIT 50/i);
  expect(sql).toMatch(/ORDER BY recent.step_no ASC/i);
  expect(sql.match(/\bLIMIT\b/gi)).toHaveLength(1);
  expect(sql).toContain('count(*)::int AS step_count');
  expect(sql).not.toMatch(/\b(task|prompt|owner_id|lease_token|arguments|output|credentials|run_tool_results|tool_name|hash|grant|policy|insert|update|delete|merge|lock|share)\b|;/i);
  expect(sql).not.toMatch(/\bselect\s+(?:\w+\.)?\*|\w+\.\*/i);
  const queued = await reader(result({ ...empty, observed_at: time, timeline_items: [] })).observeRun(id);
  expect(queued).toStrictEqual({ kind: 'observed', runId: id, observedAt: time, inspection: {
    status: 'queued', lease: 'absent', progress: null, steps: { count: 0, maxStepNo: null, lastKind: null },
    category: 'queued_observed', ambiguousToolAttempt: false, unconfirmedNonterminalStep: false,
  }, timeline: { truncated: false, items: [] } });
  frozen(queued);
});

it('AC-03 AC-04 AC-11 separates throw, rejection and malformed results without leaks, retries or ownership changes', async () => {
  const secret = 'SQL credentials ' + key;
  const logs = (['log', 'info', 'error', 'warn', 'debug'] as const).map(method =>
    vi.spyOn(console, method).mockImplementation(() => {}));
  const forbidden = vi.fn(() => { throw Error(secret); });
  try {
    const failed = 'Run observation query failed';
    for (const [failure, message] of [
      [() => { throw Error(secret); }, failed],
      [() => Promise.reject(Error(secret)), failed],
      [() => Promise.resolve(result({ ...observed, lease_token: secret })), 'Invalid Run observation'],
    ] as const) {
      const query = vi.fn(() => failure());
      const db = { query: query as unknown as Pool['query'], connect: forbidden, release: forbidden, end: forbidden };
      const error = await createRunObservationRepository(db).observeRun(id).catch((e: Error) => e);
      if (!(error instanceof Error)) throw Error('Expected rejection');
      expect(error.message).toBe(message);
      expect(error).not.toHaveProperty('cause');
      expect(error.stack).not.toContain(key);
      expect(query).toHaveBeenCalledTimes(1);
    }
    for (const field of ['task', 'prompt', 'owner_id', 'lease_token', 'tool_name', 'arguments', 'output',
      'result_hash', 'credentials', 'grant', 'policy', 'raw_error']) {
      const marker = { [field]: secret };
      const successful = reader({ ...result(observed), fields: [marker] });
      const value = await successful.observeRun(id);
      expect(JSON.stringify(value)).not.toContain(key);
      expect(successful.query.mock.calls[0]![0].toLowerCase()).not.toContain(field);
      await expect(reader(result({ ...observed, ...marker })).observeRun(id)).rejects.toThrow(invalid);
    }
    expect(forbidden).not.toHaveBeenCalled();
    for (const log of logs) expect(log).not.toHaveBeenCalled();
  } finally { for (const log of logs) log.mockRestore(); }
});

it('AC-03 never invokes hooks on envelope, array, row or item', async () => {
  const trap = vi.fn((): never => { throw Error(key); });
  const proxy = new Proxy({}, { get: trap, ownKeys: trap, getPrototypeOf: trap, getOwnPropertyDescriptor: trap });
  const hook = { get then() { return trap(); } };
  const holes = new Array(1);
  const sample = result(observed);
  const accessor = (record: object, field: string) => Object.defineProperty(record, field, { enumerable: true, get: trap });
  const items = [holes, Object.assign([step(1)], { [Symbol.iterator]: trap }),
    Object.defineProperty([step(1)], 'extra', { value: key }), accessor([step(1)], '0'),
    new Proxy([step(1)], { get: trap, ownKeys: trap, getPrototypeOf: trap }), [proxy],
    [accessor(step(1), 'createdAt')], [{ ...step(1), toJSON: trap }], [{ ...step(1), stepNo: { valueOf: trap } }]];
  const malformed = [
    accessor(result(), 'command'), accessor(result(), 'rowCount'), accessor(result(), 'rows'),
    { ...sample, rows: proxy }, { ...sample, rows: holes }, { ...sample, rows: accessor([observed], '0') },
    { ...sample, rows: Object.assign([observed], { [Symbol.iterator]: trap }) },
    result(proxy), result(accessor({ ...observed }, 'status')), result({ ...observed, [Symbol('x')]: key }),
    result({ ...observed, observed_at: { toString: trap } }), result({ ...observed, last_kind: proxy }),
    ...items.map(timeline_items => result({ ...observed, timeline_items })),
  ];
  for (const value of malformed) await expect(reader(value).observeRun(id)).rejects.toThrow(invalid);
  for (const raw of [proxy, hook, Object.defineProperty(Promise.resolve(sample), 'then', { get: trap })]) {
    const db = { query: (() => raw) as unknown as Pool['query'] };
    await expect(createRunObservationRepository(db).observeRun(id)).rejects.toThrow(invalid);
  }
  expect(trap).not.toHaveBeenCalled();
});

// Build projections independently of the reader. Never ask the production
// classifier to choose the expected category.
it('AC-03 rejects forged pg results and impossible summary / suffix combinations', async () => {
  const ok = result(observed);
  const { lease, ...missingColumn } = observed;
  const variants = [
    null, [], { ...ok, command: 'UPDATE' }, { ...ok, rowCount: '1' }, { ...ok, rowCount: 0 },
    { ...ok, rows: {} }, result(observed, observed), result(missingColumn),
    result(Object.create(ok)), Object.create(ok), result(Object.setPrototypeOf({ ...observed }, { lease })),
    result(Object.defineProperty({ ...observed }, 'lease', { enumerable: false })),
    result({ ...observed, timeline_items: Object.setPrototypeOf([step(1)], null) }),
    result({ ...observed, timeline_items: [Object.setPrototypeOf(step(1), { unexpected: true })] }),
    ...[
      { id: other }, { schema_version: null }, { status: key }, { lease: key }, { last_kind: key },
      { checkpoint_version: '1' }, { max_decisions: 6 }, { decisions_reserved: 4 }, { max_tool_attempts: 2 },
      { tool_attempts_reserved: 2 }, { last_confirmed_step_no: 0 }, { progress_clock_ok: null },
      { max_step_no: null }, { step_count: 0 }, { terminal_count: 1 }, { tool_successes: 1 },
      { timeline_items: [] }, { timeline_items: null }, { timeline_items: [null] },
      { timeline_items: [step(0)] }, { timeline_items: [step(1.5)] }, { timeline_items: [step(2147483648)] },
      { timeline_items: [step(2)] }, { timeline_items: [step(1, 'completed')] },
      { timeline_items: [{ ...step(1), runId: other }] }, { timeline_items: [{ ...step(1), resultKind: key }] },
      { timeline_items: [{ ...step(1), task: key }] }, { timeline_items: [{ ...step(1), createdAt: null }] },
      ...[[step(2), step(2)], [step(2), step(1)], [step(1, 'tool_succeeded'), step(2)],
        [step(1, 'cancelled'), step(2)]].map(timeline_items => ({ step_count: 2, max_step_no: 2, timeline_items })),
    ].map(patch => result({ ...observed, ...patch })),
  ];
  for (const value of variants) await expect(reader(value).observeRun(id)).rejects.toThrow(invalid);
});

it('AC-04 returns only frozen copies, even for null-prototype input', async () => {
  const item = Object.assign(Object.create(null), step(1));
  const source = Object.assign(Object.create(null), observed, { timeline_items: [item] });
  const value = await reader(result(source)).observeRun(id);
  frozen(value);
  source.status = key;
  source.decisions_reserved = 2;
  item.resultKind = key;
  source.timeline_items.length = 0;
  expect(value).toStrictEqual({ kind: 'observed', runId: id, observedAt: time,
    inspection: { status: 'running', lease: 'active', progress: { maxDecisions: 3, decisionsReserved: 1,
      maxToolAttempts: 1, toolAttemptsReserved: 0, checkpointVersion: 1, lastConfirmedStepNo: null },
      steps: { count: 1, maxStepNo: 1, lastKind: 'continued' }, category: 'unconfirmed_step_manual_review',
      ambiguousToolAttempt: false, unconfirmedNonterminalStep: true },
    timeline: { truncated: false, items: [{ stepNo: 1, resultKind: 'continued', createdAt: time }] } });
});

it('AC-05 AC-13 preserves the Inspector import, arity behavior, mutable result and original SQL shape', async () => {
  const r = reader(result(one));
  const legacy: RecoveryInspection = await Reflect.apply(r.inspectRunRecovery, undefined, [id.toUpperCase(), undefined]);
  expect(legacy).toMatchObject({ category: 'unconfirmed_step_manual_review', status: 'running' });
  expect(Object.isFrozen(legacy)).toBe(false);
  expect(legacy).not.toHaveProperty('timeline');
  if (legacy.category === 'missing_run') throw Error('Missing fixture');
  expect(Object.isFrozen(legacy.progress)).toBe(false);
  expect(Object.isFrozen(legacy.steps)).toBe(false);
  expect(r.query).toHaveBeenCalledTimes(1);
  expect(r.query.mock.calls[0]![0]).not.toMatch(/timeline|json_agg|observed_at|limit/i);
  expect(r.query.mock.calls[0]![1]).toStrictEqual([id]);
  const inherited = reader(Object.create(result()));
  await expect(inherited.inspectRunRecovery(id)).resolves.toStrictEqual({ category: 'missing_run' });
  await expect(inherited.observeRun(id)).rejects.toThrow(invalid);
  await expect(reader(result(observed)).inspectRunRecovery(id)).rejects.toThrow(/^Invalid recovery observation$/);
});

it.each([
  ['active_lease_unverified', {}, false, false],
  ['claimed_without_progress', absent, false, false],
  ['expired_lease_manual_review', { lease: 'expired' }, false, false],
  ['legacy_or_inconsistent_manual_review', { lease: 'absent', ...absent }, false, false],
  ['legacy_or_inconsistent_manual_review', { lease: 'invalid_clock' }, false, false],
  ['legacy_or_inconsistent_manual_review', { progress_clock_ok: false }, false, false],
  ['legacy_or_inconsistent_manual_review', { checkpoint_version: 2 }, false, false],
  ['unconfirmed_step_manual_review', one, false, true],
  ['ambiguous_attempt_manual_review', { ...one, lease: 'expired', tool_attempts_reserved: 1, checkpoint_version: 2 }, true, true],
  ['queued_observed', empty, false, false],
] as const)('AC-05 classifies %s with independent warnings (%#)', async (category, patch, ambiguous, unconfirmed) => {
  const common = { ...row, ...patch };
  const legacy = await reader(result(common)).inspectRunRecovery(id);
  const items = common.step_count ? [step(1)] : [];
  const value = await reader(result({ ...common, observed_at: time, timeline_items: items })).observeRun(id);
  expect(legacy).toMatchObject({ category, ambiguousToolAttempt: ambiguous, unconfirmedNonterminalStep: unconfirmed });
  if (value.kind !== 'observed') throw Error('Missing fixture');
  expect(value.inspection).toStrictEqual(legacy);
});

it.each(['completed', 'failed', 'cancelled'] as const)('AC-05 retains both warnings alongside %s', async status => {
  const kind = status === 'failed' ? 'tool_failed' : status;
  const common = { ...row, checkpoint_version: 2, tool_attempts_reserved: 1, status,
    step_count: 2, max_step_no: 2, last_kind: kind, terminal_count: 1 };
  const value = await reader(result({ ...common, observed_at: time,
    timeline_items: [step(1), step(2, kind)] })).observeRun(id);
  expect(value).toMatchObject({ inspection: { status, category: 'terminal_observed',
    ambiguousToolAttempt: true, unconfirmedNonterminalStep: true } });
  if (value.kind !== 'observed') throw Error('Missing fixture');
  expect(value.inspection).toStrictEqual(await reader(result(common)).inspectRunRecovery(id));
});

it('AC-09 validates both UTC calendar fields, preserving the full six digits', async () => {
  const sample = (observed_at: unknown, createdAt: unknown) =>
    reader(result({ ...observed, observed_at, timeline_items: [{ ...step(1), createdAt }] })).observeRun(id);
  for (const stamp of [null, 'infinity', time + '\n', time.slice(0, -4) + 'Z', time.replace('Z', '+00:00'),
    ...['0000-01-01', '10000-01-01', '1900-02-29', '2024-04-31', '2024-13-01', '2024-00-01', '2024-01-00']
      .map(d => d + time.slice(10)), ...['24:00:00', '23:60:00', '23:59:60'].map(t => time.replace('23:59:59', t))]) {
    await expect(sample(stamp, time)).rejects.toThrow(invalid);
    await expect(sample(time, stamp)).rejects.toThrow(invalid);
  }
  for (const stamp of ['0001-01-01T00:00:00.000001Z', '2000-02-29T00:00:00.000000Z', '9999-12-31T23:59:59.999999Z']) {
    expect(await sample(stamp, stamp)).toMatchObject({ observedAt: stamp, timeline: { items: [{ createdAt: stamp }] } });
  }
});

it.each([0, 1, 49, 50, 51, 1000, 2147483647])('AC-10 bounds the latest suffix of %i rows', async n => {
  const size = Math.min(50, n);
  const items = Array.from({ length: size }, (_, i) => step(n - size + i + 1));
  const value = await reader(result({ ...observed, step_count: n, last_kind: n ? 'continued' : null,
    max_step_no: n || null, timeline_items: items })).observeRun(id);
  if (value.kind !== 'observed') throw Error('Missing fixture');
  expect(value.timeline.truncated).toBe(n > 50);
  expect(value.timeline.items.map(item => item.stepNo)).toStrictEqual(items.map(item => item.stepNo));
  expect(value.inspection.steps.count).toBe(n);
});

it('AC-10 rejects 1..49,51 for N=51, yet preserves a physically possible gap as a diagnosis', async () => {
  const suffix = Array.from({ length: 50 }, (_, i) => step(i === 49 ? 51 : i + 1));
  const source = { ...observed, step_count: 51, max_step_no: 51, timeline_items: suffix };
  await expect(reader(result(source)).observeRun(id)).rejects.toThrow(invalid);
  await expect(reader(result({ ...source, step_count: 50 })).observeRun(id)).resolves.toMatchObject({
    timeline: { truncated: false }, inspection: { category: 'legacy_or_inconsistent_manual_review' },
  });
});

it('AC-10 stays within 8192 UTF-8 bytes with the longest kind and int4 fields', async () => {
  const max = 2147483647;
  const longest = 'tool_execution_limit_exceeded';
  expect(longest.length).toBe(Math.max(...runStepResultKinds.map(k => k.length)));
  const items = Array.from({ length: 50 }, (_, i) => step(max - 49 + i, longest));
  const value = await reader(result({ ...observed, status: 'cancelled', lease: 'invalid_clock',
    step_count: max, max_step_no: max, terminal_count: max, last_kind: longest, last_confirmed_step_no: max,
    checkpoint_version: max, timeline_items: items })).observeRun(id);
  if (value.kind !== 'observed') throw Error('Missing fixture');
  expect(value.timeline.items).toHaveLength(50);
  expect(value.inspection.category).toBe('legacy_or_inconsistent_manual_review');
  expect(Buffer.byteLength(JSON.stringify(value))).toBeLessThanOrEqual(8192);
});
