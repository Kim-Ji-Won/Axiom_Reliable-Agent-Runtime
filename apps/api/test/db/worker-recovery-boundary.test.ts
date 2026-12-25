import { createRunCancellationRepository } from '../../src/persistence/run-cancellation-repository.js';
import { createRunStepRepository } from '../../src/persistence/run-step-repository.js';
import { createToolApprovalGrant, createToolApprovalPermit, inspectToolApprovalGrant } from '../../src/tools/tool-approval-grant.js';
import { createToolAuthorizationPolicy } from '../../src/tools/tool-authorization-policy.js';
import { z } from 'zod';
import { createToolRegistry } from '../../src/tools/tool-registry.js';
import { createInMemoryToolExecutor } from '../../src/tools/in-memory-tool-executor.js';
import { createRunToolStepRecorder } from '../../src/persistence/run-tool-step-recorder.js';
import { randomUUID } from 'node:crypto';
import { Pool, type PoolClient } from 'pg';
import * as preflight from '../../src/tools/tool-dispatch-preflight.js';
import { expect, it, onTestFinished, vi } from 'vitest';
import { assertDatabaseIdentity, readDatabaseUrl } from '../../../../db/connection.js';
import { migrate } from '../../../../db/migrate.js';
import { createDatabase } from '../../src/persistence/database.js';
import { createRunRepository } from '../../src/persistence/run-repository.js';
import { createRunExecutionLeaseRepository } from '../../src/persistence/run-execution-lease-repository.js';
import { createRunExecutionProgressRepository } from '../../src/persistence/run-execution-progress-repository.js';
import { createRunContinueRecorder } from '../../src/persistence/run-continue-recorder.js';
import { createAtomicRunFinalizer } from '../../src/persistence/atomic-run-finalizer.js';
import type { LeaseToolDependencies } from '../../src/runtime/run-lease-bounded-tool-decisions.js';

import * as worker from '../../src/runtime/run-one-shot-worker.js';
import { createBudgetedOneShotWorker } from '../../src/runtime/run-budgeted-one-shot-worker.js';
import { runOneShotWorker as execute } from '../../src/runtime/run-one-shot-worker.js';
import { createRunObservationRepository } from '../../src/persistence/run-observation-repository.js';
import { createRunRecoveryInspectionRepository } from '../../src/persistence/run-recovery-inspection-repository.js';

const options = { mode: 'tool_enabled', ownerId: randomUUID(), leaseSeconds: 30, maxDecisions: 2, maxToolAttempts: 1 } as const;
const request = { kind: 'tool_request', toolName: 'echo', arguments: { message: 'private argument' } };
const final = { kind: 'final', content: 'done' };
const output = { message: 'private output' };

function repositories(client: PoolClient, db: { connect(): Promise<PoolClient> }) {
  const runs = createRunRepository(client);
  const leases = createRunExecutionLeaseRepository(db);
  const progress = createRunExecutionProgressRepository(db);
  const handler = vi.fn<() => unknown>(() => output);
  const registry = createToolRegistry([{ name: 'echo', inputSchema: z.strictObject({ message: z.string() }) }]);
  const executor = createInMemoryToolExecutor({ registry, handlers: [{ name: 'echo', handle: handler }], permitExecution: () => true });
  const deps = {
    executor: { execute: vi.fn(executor.execute) },
    tryReserveToolAttempt: progress.tryReserveToolAttempt,
    appendToolSucceededStepWithLease: createRunToolStepRecorder(db).appendToolSucceededStepWithLease,
    tryClaimRunLease: vi.fn(leases.tryClaimRunLease),
    initializeProgress: progress.initializeProgress,
    tryReserveDecision: progress.tryReserveDecision,
    tryConfirmCommittedStep: progress.tryConfirmCommittedStep,
    findRunById: runs.findRunById,
    appendContinuedStepWithLease: createRunContinueRecorder(db).appendContinuedStepWithLease,
    tryFinalizeWithStepWithLease: createAtomicRunFinalizer(db).tryFinalizeWithStepWithLease,
    decide: vi.fn<LeaseToolDependencies['decide']>().mockReturnValueOnce(request).mockReturnValue(final),
  };
  const { observeRun } = createRunObservationRepository(client);
  return { client, db, deps, runs, progress, leases, handler, observeRun, inspect: createRunRecoveryInspectionRepository(client).inspectRunRecovery };
}

async function withSchema(test: (f: ReturnType<typeof repositories>, id: string, host: CancellationDb) => Promise<void>) {
  const pool = createDatabase(readDatabaseUrl('test'));
  // A separate pool prevents reuse of a reservation backend by the cancelling Host.
  const hostPool = createDatabase(readDatabaseUrl('test'));
  const schema = 'axiom_test_' + randomUUID().replaceAll('-', '');
  let observer: PoolClient | undefined;
  let created = false;
  const errors: unknown[] = [];
  try {
    observer = await pool.connect();
    await assertDatabaseIdentity(observer, 'test');
    await observer.query(`CREATE SCHEMA "${schema}"`);
    created = true;
    const scope = async (client: PoolClient) => {
      await client.query(`SET search_path TO "${schema}"`);
      await client.query("SET statement_timeout TO '5s'");
    };
    await scope(observer);
    await migrate('test', 'up', schema);
    const scoped = (source: typeof pool) => ({ async connect() {
      const client = await source.connect();
      try { await assertDatabaseIdentity(client, 'test'); await scope(client); return client; }
      catch (error) { client.release(true); throw error; }
    } });
    const f = repositories(observer, scoped(pool));
    const run = await f.runs.createRun('private task');
    await test(f, run.id, scoped(hostPool));
    expect(hostPool.totalCount).toBe(hostPool.idleCount);
    expect(pool.totalCount - pool.idleCount).toBe(1);
  } catch (error) { errors.push(error); }
  finally {
    // Keep the fixture failure if teardown also fails. Never reuse a failed
    // observer for cleanup; a separate verified connection owns that DROP.
    const failed = errors.length > 0;
    try { observer?.release(failed); } catch (error) { errors.push(error); }
    if (created) {
      let cleanup: PoolClient | undefined;
      let discard = false;
      try {
        cleanup = await pool.connect();
        await assertDatabaseIdentity(cleanup, 'test');
        await cleanup.query("SET statement_timeout TO '5s'");
        await cleanup.query(`DROP SCHEMA "${schema}" CASCADE`);
      } catch (error) { discard = true; errors.push(error); }
      finally {
        try { cleanup?.release(discard); } catch (error) { errors.push(error); }
      }
    }
    for (const closed of await Promise.allSettled([pool.end(), hostPool.end()])) {
      if (closed.status === 'rejected') errors.push(closed.reason);
    }
  }
  if (errors.length > 1) throw new AggregateError(errors, 'Fixture and cleanup failures');
  if (errors.length) throw errors[0];
}

async function steps(client: PoolClient, id: string) {
  return (await client.query('SELECT step_no, result_kind FROM run_steps WHERE run_id=$1 ORDER BY step_no', [id])).rows;
}
async function waitForDb(check: () => Promise<boolean>) {
  const end = performance.now() + 4000;
  do {
    if (await check()) return;
    await new Promise(resolve => setTimeout(resolve, 10));
  } while (performance.now() < end);
  throw new Error('Database barrier timeout');
}

it('two fresh claims block on one queued row and admit one handler', async () => withSchema(async (f, id) => {
  const { rows: [{ pid: holder }] } = await f.client.query('SELECT pg_backend_pid() AS pid');
  const pids: number[] = [];
  const leases = createRunExecutionLeaseRepository({ async connect() {
    const client = await f.db.connect();
    try {
      pids.push((await client.query('SELECT pg_backend_pid() AS pid')).rows[0].pid);
      return client;
    } catch (err) { client.release(true); throw err; }
  } });
  const other = repositories(f.client, f.db);
  const workers = [f, other].map(worker => ({ ...worker.deps, tryClaimRunLease: vi.fn(leases.tryClaimRunLease) }));
  expect(await f.inspect(id)).toMatchObject({ category: 'queued_observed' });
  await f.client.query('BEGIN');
  let jobs: Promise<PromiseSettledResult<Awaited<ReturnType<typeof execute>>>[]> | undefined;
  try {
    await f.client.query('SELECT id FROM runs WHERE id=$1 FOR UPDATE', [id]);
    jobs = Promise.allSettled([execute(id, workers[0]!, options), execute(id, workers[1]!, { ...options, ownerId: randomUUID() })]);
    await waitForDb(async () => {
      if (new Set(pids).size !== 2) return false;
      const { rows } = await f.client.query('SELECT pg_blocking_pids(pid) AS blockers FROM unnest($1::int[]) AS pid', [pids]);
      return rows.every(row => row.blockers.some((p: number) => p === holder || pids.includes(p))) &&
        rows.some(row => row.blockers.includes(holder));
    });
  } finally { await f.client.query('ROLLBACK'); await jobs; }
  const results = await jobs!;
  expect(results.map(r => r.status === 'fulfilled' && r.value.kind).sort()).toEqual(['completed', 'not_started']);
  for (const [i, worker] of [f, other].entries()) {
    const settled = results[i]!;
    if (settled.status !== 'fulfilled') throw new Error('Worker unexpectedly rejected');
    const won = settled.value.kind === 'completed';
    expect(workers[i]!.tryClaimRunLease).toHaveBeenCalledTimes(1);
    expect(worker.deps.decide).toHaveBeenCalledTimes(won ? 2 : 0);
    expect(worker.deps.executor.execute).toHaveBeenCalledTimes(won ? 1 : 0);
    expect(worker.handler).toHaveBeenCalledTimes(won ? 1 : 0);
  }
  expect(await f.inspect(id)).toMatchObject({ category: 'terminal_observed', ambiguousToolAttempt: false,
    unconfirmedNonterminalStep: false, steps: { count: 2, lastKind: 'completed' } });
  expect(await steps(f.client, id)).toHaveLength(2);
  expect(await f.progress.getProgressSnapshot(id)).toMatchObject({ checkpointVersion: 4, decisionsReserved: 2, toolAttemptsReserved: 1 });
  console.info('P3-F worker claim race', { holder, contenders: pids, winners: 1, decisions: 2, executions: 1 });
}));


const losses = [
  // Observations after the repository committed and before the caller received its response.
  ['tryClaimRunLease', 'claimed_without_progress', null, 0, 0, 0],
  ['initializeProgress', 'active_lease_unverified', 0, 0, 0, 0],
  ['tryReserveDecision', 'active_lease_unverified', 1, 0, 0, 0],
  ['tryReserveToolAttempt', 'ambiguous_attempt_manual_review', 2, 1, 0, 0],
  ['appendToolSucceededStepWithLease', 'unconfirmed_step_manual_review', 2, 1, 1, 1],
  ['tryConfirmCommittedStep', 'active_lease_unverified', 3, 1, 1, 1],
  ['tryFinalizeWithStepWithLease', 'terminal_observed', 4, 2, 1, 2],
] as const;
it.each(losses)('inspects after losing the %s COMMIT response', async (stage, category, version, decisions, tools, count) =>
  withSchema(async (f, id) => {
    const lost = new Error('Test-owned acknowledgement loss');
    const interrupted = vi.fn(async (...args: unknown[]) => {
      if (!await Reflect.apply(f.deps[stage], undefined, args)) throw new Error('Expected committed write');
      throw lost;
    });
    await expect(execute(id, { ...f.deps, [stage]: interrupted }, options)).rejects.toBe(lost);
    expect(interrupted).toHaveBeenCalledTimes(1);
    const before = await f.inspect(id);
    expect(before).toMatchObject({ category, status: version === 4 ? 'completed' : 'running',
      steps: { count }, ambiguousToolAttempt: stage === 'tryReserveToolAttempt',
      unconfirmedNonterminalStep: stage === 'appendToolSucceededStepWithLease',
      progress: version === null ? null : { checkpointVersion: version, decisionsReserved: version === 4 ? 2 : Math.min(version, 1),
        toolAttemptsReserved: version >= 2 ? 1 : 0, lastConfirmedStepNo: version >= 3 ? 1 : null } });
    const observation = await checkedObservation(f, id);
    expect(observation.inspection).toStrictEqual(before);
    expect(observation.timeline.items).toHaveLength(count);
    console.info('P5-A AC-06 simulated lost ACK', { stage, category, count, decisions, tools });
    expect(f.deps.tryClaimRunLease).toHaveBeenCalledTimes(1);
    expect(await execute(id, f.deps, options)).toEqual({ kind: 'not_started' });
    expect(f.deps.tryClaimRunLease).toHaveBeenCalledTimes(2); // One fresh attempt per explicit invocation.
    expect(await f.inspect(id)).toEqual(before);
    expect(f.deps.decide).toHaveBeenCalledTimes(decisions);
    expect(f.deps.executor.execute).toHaveBeenCalledTimes(tools);
    expect(f.handler).toHaveBeenCalledTimes(tools);
  }));

it('retains ambiguous effect evidence beside a valid failed terminal step', async () => withSchema(async (f, id) => {
  const real = f.deps.executor.execute.getMockImplementation()!;
  f.deps.executor.execute.mockImplementation(async (...args) => { await real(...args); throw new Error('Undelivered outcome'); });
  expect(await execute(id, f.deps, options)).toEqual({ kind: 'tool_failed', code: 'execution_unavailable' });
  expect(await f.inspect(id)).toMatchObject({ category: 'terminal_observed', status: 'failed', ambiguousToolAttempt: true,
    unconfirmedNonterminalStep: false, progress: { checkpointVersion: 2, toolAttemptsReserved: 1, lastConfirmedStepNo: null },
    steps: { count: 1, maxStepNo: 1, lastKind: 'tool_failed' } });
  expect(await execute(id, f.deps, options)).toEqual({ kind: 'not_started' });
  const failed = await checkedObservation(f, id);
  expect(failed.inspection).toMatchObject({ status: 'failed', category: 'terminal_observed', ambiguousToolAttempt: true });
  expect(failed.timeline.items.map(s => s.resultKind)).toEqual(['tool_failed']);
  expect(f.handler).toHaveBeenCalledTimes(1);
  expect(f.deps.decide).toHaveBeenCalledTimes(1);
}));

it.each([false, true])('triages DB-clock expiry with unconfirmed continued Step=%s', async ahead =>
  withSchema(async (f, id) => {
    const claim = await f.leases.tryClaimRunLease(id, { ownerId: options.ownerId, leaseSeconds: 1 });
    if (!claim) throw new Error('Expected fresh claim');
    const auth = { ownerId: claim.ownerId, leaseToken: claim.leaseToken };
    await f.progress.initializeProgress(id, auth, { maxDecisions: 2, maxToolAttempts: 0 });
    if (ahead) {
      await f.progress.tryReserveDecision(id, auth, 0);
      await f.deps.appendContinuedStepWithLease(id, auth);
    }
    await waitForDb(async () => (await f.client.query('SELECT clock_timestamp() >= expires_at AS expired FROM run_execution_leases WHERE run_id=$1', [id])).rows[0].expired);
    const state = await f.inspect(id);
    expect(state).toMatchObject({ category: ahead ? 'unconfirmed_step_manual_review' : 'expired_lease_manual_review',
      lease: 'expired', status: 'running', unconfirmedNonterminalStep: ahead, progress: { lastConfirmedStepNo: null } });
    expect(await execute(id, f.deps, options)).toEqual({ kind: 'not_started' });
    expect(await f.inspect(id)).toEqual(state);
    expect((await checkedObservation(f, id)).inspection).toStrictEqual(state);
    expect(f.handler).not.toHaveBeenCalled();
    expect(f.deps.decide).not.toHaveBeenCalled();
  }));

it('inspects missing, queued, and legacy-running evidence separately', async () => withSchema(async (f, id) => {
  expect(await f.inspect(randomUUID())).toEqual({ category: 'missing_run' });
  expect(await f.observeRun(randomUUID())).toStrictEqual({ kind: 'missing_run' });
  expect(await checkedObservation(f, id)).toMatchObject({ inspection: { category: 'queued_observed',
    lease: 'absent', progress: null }, timeline: { truncated: false, items: [] } });
  expect(await f.inspect(id)).toMatchObject({ category: 'queued_observed', lease: 'absent', progress: null, steps: { count: 0 } });
  await f.runs.tryStartRun(id);
  expect((await checkedObservation(f, id)).inspection.category).toBe('legacy_or_inconsistent_manual_review');
  expect(await f.inspect(id)).toMatchObject({ category: 'legacy_or_inconsistent_manual_review', status: 'running', progress: null });
}));

it('repeated READ ONLY observations leave row versions, counters and timestamps intact', async () => withSchema(async (f, id) => {
  expect(await execute(id, f.deps, options)).toEqual({ kind: 'completed', content: 'done' });
  const tables = [
    ['runs', 'id', 'status, created_at::text'],
    ['run_execution_leases', 'run_id', 'acquired_at::text, renewed_at::text, expires_at::text'],
    ['run_execution_progress', 'run_id', 'checkpoint_version, decisions_reserved, tool_attempts_reserved, last_confirmed_step_no, created_at::text, updated_at::text'],
    ['run_steps', 'run_id', 'step_no, result_kind, created_at::text'],
    ['run_tool_results', 'run_id', 'step_no'],
  ] as const;
  async function versions() {
    const result = [];
    for (const [table, key, fields] of tables) result.push((await f.client.query(
      `SELECT xmin::text, ctid::text, ${fields} FROM ${table} WHERE ${key}=$1 ORDER BY ctid`, [id])).rows);
    return result;
  }
  const before = await versions();
  const statements: string[] = [];
  const reader = createRunRecoveryInspectionRepository({ query: (async (sql: string, args: unknown[]) => {
    statements.push(sql);
    return f.client.query(sql, args);
  }) as PoolClient['query'] });
  await f.client.query('BEGIN READ ONLY');
  try {
    const state = await reader.inspectRunRecovery(id);
    expect(await reader.inspectRunRecovery(id)).toEqual(state);
    expect(state).toMatchObject({ category: 'terminal_observed' });
    expect(JSON.stringify(state)).not.toMatch(/private|leaseToken|ownerId|credentials|output/);
  } finally { await f.client.query('ROLLBACK'); }
  expect(statements).toHaveLength(2);
  for (const sql of statements) {
    expect(sql).not.toMatch(/\b(update|insert|delete|lock|task|owner_id|lease_token|output|arguments)\b|for\s+share/i);
    expect(sql.match(/clock_timestamp\(\)/gi)).toHaveLength(1);
  }
  expect(await versions()).toEqual(before);
  expect(f.deps.decide).toHaveBeenCalledTimes(2);
  expect(f.handler).toHaveBeenCalledTimes(1);
}));

it('sees both Run and Step before or after terminal COMMIT in an independent snapshot', async () => withSchema(async (f, id) => {
  const claim = await f.leases.tryClaimRunLease(id, { ownerId: options.ownerId, leaseSeconds: 30 });
  if (!claim) throw new Error('Expected fresh claim');
  const auth = { ownerId: claim.ownerId, leaseToken: claim.leaseToken };
  await f.progress.initializeProgress(id, auth, { maxDecisions: 1, maxToolAttempts: 0 });
  await f.progress.tryReserveDecision(id, auth, 0);
  const readerPid = (await f.client.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
  let writerPid: number | undefined;
  let signal!: () => void;
  let resume!: () => void;
  const atCommit = new Promise<void>(resolve => { signal = resolve; });
  const gate = new Promise<void>(resolve => { resume = resolve; });
  const finalizer = createAtomicRunFinalizer({ async connect() {
    const client = await f.db.connect();
    try { writerPid = (await client.query('SELECT pg_backend_pid() AS pid')).rows[0].pid; }
    catch (error) { client.release(true); throw error; }
    return { query: (async (sql: string, args?: unknown[]) => {
      if (sql === 'COMMIT') { signal(); await gate; }
      return client.query(sql, args);
    }) as PoolClient['query'], release: (discard?: boolean) => client.release(discard) };
  } });
  await f.client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
  const job = finalizer.tryFinalizeWithStepWithLease(id, 'completed', auth);
  try {
    await Promise.race([atCommit, job.then(() => { throw new Error('Missing commit barrier'); })]);
    expect(readerPid).not.toBe(writerPid);
    const before = await f.inspect(id);
    expect(before).toMatchObject({ category: 'active_lease_unverified', status: 'running', lease: 'active',
      progress: { checkpointVersion: 1 }, steps: { count: 0, lastKind: null } });
    resume();
    expect(await job).not.toBeNull();
    expect(await f.inspect(id)).toEqual(before);
  } finally {
    resume();
    try { await job; } finally { await f.client.query('ROLLBACK'); }
  }
  expect(await f.inspect(id)).toMatchObject({ category: 'terminal_observed', status: 'completed', lease: 'active',
    progress: { checkpointVersion: 1, lastConfirmedStepNo: null }, steps: { count: 1, lastKind: 'completed' } });
  console.info('P3-F snapshot', { readerPid, writerPid, isolation: 'repeatable read' });
}));

it('cannot distinguish handler completion from an unused reservation before the Tool Step', async () =>
  withSchema(async (f, id) => {
    const interrupted = new Error('Stopped before appending');
    const stop = vi.fn(async () => { throw interrupted; });
    await expect(execute(id, { ...f.deps, appendToolSucceededStepWithLease: stop }, options)).rejects.toBe(interrupted);
    expect(stop).toHaveBeenCalledTimes(1);
    const state = await f.inspect(id);
    expect(state).toMatchObject({ category: 'ambiguous_attempt_manual_review', status: 'running', ambiguousToolAttempt: true,
      progress: { checkpointVersion: 2, decisionsReserved: 1, toolAttemptsReserved: 1 }, steps: { count: 0 } });
    expect(await execute(id, f.deps, options)).toEqual({ kind: 'not_started' });
    expect(await f.inspect(id)).toEqual(state);
    expect(f.deps.decide).toHaveBeenCalledTimes(1);
    expect(f.deps.executor.execute).toHaveBeenCalledTimes(1);
    expect(f.handler).toHaveBeenCalledTimes(1);
  }));

it.each(['future renewal', 'missing first step', 'wrong terminal'] as const)(
  'observes %s in a disposable schema without changing constraints', async mode => withSchema(async (f, id) => {
    const claim = await f.leases.tryClaimRunLease(id, { ownerId: options.ownerId, leaseSeconds: 30 });
    if (!claim) throw new Error('Expected fresh claim');
    await f.progress.initializeProgress(id, { ownerId: claim.ownerId, leaseToken: claim.leaseToken }, { maxDecisions: 2, maxToolAttempts: 0 });
    if (mode === 'future renewal') {
      await f.client.query(`UPDATE run_execution_leases SET renewed_at=renewed_at+interval '1 day',
        expires_at=expires_at+interval '1 day' WHERE run_id=$1`, [id]);
    } else if (mode === 'missing first step') {
      await f.client.query("INSERT INTO run_steps(run_id,step_no,result_kind) VALUES($1,2,'continued')", [id]);
    } else {
      await f.client.query("UPDATE runs SET status='failed' WHERE id=$1", [id]);
      await f.client.query("INSERT INTO run_steps(run_id,step_no,result_kind) VALUES($1,1,'completed')", [id]);
    }
    expect(await f.inspect(id)).toMatchObject({ category: 'legacy_or_inconsistent_manual_review',
      lease: mode === 'future renewal' ? 'invalid_clock' : 'active' });
    expect((await checkedObservation(f, id)).inspection.category).toBe('legacy_or_inconsistent_manual_review');
    expect(f.deps.decide).not.toHaveBeenCalled();
    expect(f.handler).not.toHaveBeenCalled();
  }));

type CancellationFixture = ReturnType<typeof repositories>;
type CancellationDb = Pick<CancellationFixture['db'], 'connect'>;

function latch() {
  let open!: () => void;
  const promise = new Promise<void>(resolve => { open = resolve; });
  return { promise, open };
}

// Intercept transaction control on a real, exclusively checked-out backend.
function observeConnection(db: CancellationDb, beforeCommit?: () => Promise<void>, afterCommit?: () => void) {
  const releases: boolean[] = [];
  let pid = 0;
  const observed = { async connect() {
    const client = await db.connect();
    try { pid = (await client.query('SELECT pg_backend_pid() AS pid')).rows[0].pid; }
    catch (error) { client.release(true); throw error; }
    return {
      query: (async (sql: string, args?: unknown[]) => {
        if (sql === 'COMMIT') await beforeCommit?.();
        const result = await client.query(sql, args);
        if (sql === 'COMMIT') afterCommit?.();
        return result;
      }) as PoolClient['query'],
      release(discard?: boolean | Error) { releases.push(Boolean(discard)); client.release(discard); },
    };
  } };
  return { db: observed, pid: () => pid, releases };
}

it.each([
  ['cancel', 'cancel'], ['cancel', 'claim'], ['claim', 'cancel'], ['cancel', 'finish'], ['finish', 'cancel'],
  ['cancel', 'reserve'], ['reserve', 'cancel'], ['cancel', 'append'], ['cancel', 'downgrade'],
] as const)('serializes %s before %s on independent PostgreSQL backends', async (first, second) =>
  withSchema(async (f, id) => {
    const legacyRunning = first === 'finish' || second === 'finish';
    if (legacyRunning) expect(await f.runs.tryStartRun(id)).not.toBeNull();
    const reservation = first === 'reserve' || second === 'reserve';
    const claimArgs = { ownerId: options.ownerId, leaseSeconds: 30 };
    const claim = reservation ? await f.leases.tryClaimRunLease(id, claimArgs) : null;
    const auth = { ownerId: options.ownerId, leaseToken: claim?.leaseToken ?? '' };
    if (reservation) expect(await f.progress.initializeProgress(id, auth, { maxDecisions: 2, maxToolAttempts: 1 })).not.toBeNull();
    const schema = (await f.client.query('SELECT current_schema() AS name')).rows[0].name;
    const gate = latch();
    let atCommit = false;
    const holder = observeConnection(f.db, async () => { atCommit = true; await gate.promise; });
    const waiter = observeConnection(f.db);
    const history = async () => (await f.client.query('SELECT name FROM pgmigrations ORDER BY id')).rows;
    const before = await history();
    async function act(operation: typeof first | typeof second, db: typeof holder.db) {
      switch (operation) {
        case 'cancel': return createRunCancellationRepository(db).tryCancelRun(id);
        case 'claim': return createRunExecutionLeaseRepository(db).tryClaimRunLease(id, claimArgs);
        case 'finish': return createAtomicRunFinalizer(db).tryFinalizeWithStep(id, 'completed');
        case 'reserve': return createRunExecutionProgressRepository(db).tryReserveDecision(id, auth, 0);
        case 'append': return createRunStepRepository(db).appendRunStep(id, 'completed');
        case 'downgrade': return migrate('test', 'down', schema);
      }
    }
    const winner = act(first, holder.db);
    const jobs: Promise<unknown>[] = [winner];
    void winner.catch(() => {});
    try {
      await waitForDb(async () => atCommit);
      const loser = act(second, waiter.db);
      void loser.catch(() => {});
      jobs.push(loser);
      let blockedPid = 0;
      await waitForDb(async () => {
        const { rows } = await f.client.query(`SELECT pid FROM pg_stat_activity
          WHERE datname=current_database() AND $1::int=ANY(pg_blocking_pids(pid))
          AND ($2::int IS NULL OR pid=$2)`, [holder.pid(), second === 'downgrade' ? null : waiter.pid()]);
        blockedPid = rows[0]?.pid;
        return Boolean(blockedPid);
      });
      expect(blockedPid).not.toBe(holder.pid());
      gate.open();
      expect(await winner).not.toBeNull();
      if (second === 'downgrade') await expect(loser).rejects.toThrow('Cannot remove recorded Run cancellation');
      else if (first === 'claim' || first === 'reserve') expect(await loser).toEqual({ kind: 'cancelled', runId: id, stepNo: 1 });
      else expect(await loser).toBeNull();
      expect(holder.releases).toEqual([false]);
      if (second !== 'downgrade') expect(waiter.releases).toEqual([false]);
      console.info('C1 parent lock', { first, second, holder: holder.pid(), waiter: blockedPid });
    } finally { gate.open(); await Promise.allSettled(jobs); }
    const terminal = first === 'finish' ? 'completed' : 'cancelled';
    expect(await f.runs.findRunById(id)).toMatchObject({ status: terminal });
    expect(await steps(f.client, id)).toEqual([{ step_no: 1, result_kind: terminal }]);
    expect(await history()).toEqual(before);
    expect((await f.client.query('SELECT 1 FROM run_execution_leases WHERE run_id=$1', [id])).rowCount)
      .toBe(reservation || first === 'claim' ? 1 : 0);
    if (reservation) expect(await f.progress.getProgressSnapshot(id)).toMatchObject({
      decisionsReserved: first === 'reserve' ? 1 : 0, toolAttemptsReserved: 0, lastConfirmedStepNo: null,
    });
  }));

it.each(['before claim', 'decision pending', 'handler pending', 'reservation ACK pending'] as const)(
  'cancels at %s with an actual Worker, Executor and Host grant', async phase => withSchema(async (f, id, host) => {
    const scope = { runId: id, toolName: request.toolName, arguments: request.arguments };
    const policy = createToolAuthorizationPolicy([{ ...scope, effect: 'approval_required' }]);
    const grant = createToolApprovalGrant(policy, { ...scope, kind: 'pending_authorization' }, 300);
    const gate = vi.fn(createToolApprovalPermit(policy, grant));
    const cancelConnection = observeConnection(host);
    const cancel = createRunCancellationRepository(cancelConnection.db);
    const reader = (await f.client.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
    const statuses: string[] = [];
    const events: string[] = [];
    const reserving = observeConnection(f.db, undefined, () => events.push('Tool COMMIT'));
    const progress = createRunExecutionProgressRepository(reserving.db);
    const prepare = vi.spyOn(preflight, 'prepareToolDispatch');
    onTestFinished(() => { prepare.mockRestore(); });
    const registry = createToolRegistry([{ name: 'echo', inputSchema: z.strictObject({ message: z.string() }) }]);
    const lookup = vi.fn(registry.lookup);
    const proceed = latch();
    const reached = latch();
    const pause = async () => { reached.open(); await bounded(proceed.promise); };
    if (phase === 'handler pending') f.handler.mockImplementationOnce(async () => { await pause(); return output; });
    if (phase === 'decision pending') f.deps.decide.mockReset().mockImplementationOnce(async () => { await pause(); return request; });
    f.deps.executor.execute.mockImplementation(createInMemoryToolExecutor({
      registry: { ...registry, lookup },
      handlers: [{ name: 'echo', handle: f.handler }], permitExecution: gate,
    }).execute);
    lookup.mockClear(); // Exclude handler registration from dispatch counts.
    const deps = { ...f.deps, async findRunById(runId: string) {
      const row = await f.runs.findRunById(runId);
      statuses.push(row?.status ?? 'missing');
      events.push('read ' + row?.status);
      return row;
    }, async tryReserveToolAttempt(...args: Parameters<typeof f.deps.tryReserveToolAttempt>) {
      const result = await progress.tryReserveToolAttempt(...args);
      if (phase === 'reservation ACK pending' && result) await pause();
      events.push('Tool ACK');
      return result;
    } };
    if (phase === 'before claim') expect(await cancel.tryCancelRun(id)).not.toBeNull();
    const job = execute(id, deps, options);
    void job.catch(() => {});
    try {
      if (phase !== 'before claim') {
        await bounded(Promise.race([reached.promise, job.then(() => { throw Error('Worker stopped before barrier'); })]));
        const calls = phase === 'handler pending' ? 1 : 0;
        expect(f.handler).toHaveBeenCalledTimes(calls);
        expect(gate).toHaveBeenCalledTimes(calls);
        const pending = await checkedObservation(f, id);
        expect(pending.timeline.items).toHaveLength(0);
        expect(pending.inspection.ambiguousToolAttempt).toBe(phase !== 'decision pending');
        expect(f.handler).toHaveBeenCalledTimes(calls);
        expect(inspectToolApprovalGrant(grant).kind).toBe(calls ? 'consumed' : 'active');
        const snapshot = await f.progress.getProgressSnapshot(id);
        expect(snapshot).toMatchObject({ decisionsReserved: 1, toolAttemptsReserved: phase === 'decision pending' ? 0 : 1 });
        expect(await cancel.tryCancelRun(id)).toEqual({ kind: 'cancelled', runId: id, stepNo: 1 });
        events.push('cancel COMMIT');
        expect(inspectToolApprovalGrant(grant).kind).toBe(calls ? 'consumed' : 'active');
      }
    } finally { proceed.open(); await job; }
    const admitted = phase === 'handler pending';
    const reserved = admitted || phase === 'reservation ACK pending';
    expect(await job).toEqual({ kind: phase === 'before claim' ? 'not_started' : 'cancellation_observed' });
    expect(await execute(id, deps, options)).toEqual({ kind: 'not_started' });
    expect(f.deps.decide).toHaveBeenCalledTimes(phase === 'before claim' ? 0 : 1);
    expect(f.deps.executor.execute).toHaveBeenCalledTimes(admitted ? 1 : 0);
    expect(prepare).toHaveBeenCalledTimes(admitted ? 1 : 0);
    expect(lookup).toHaveBeenCalledTimes(admitted ? 1 : 0);
    expect(f.handler).toHaveBeenCalledTimes(admitted ? 1 : 0);
    expect(gate).toHaveBeenCalledTimes(admitted ? 1 : 0);
    expect(inspectToolApprovalGrant(grant).kind).toBe(admitted ? 'consumed' : 'active');
    expect(await f.inspect(id)).toMatchObject({ category: 'terminal_observed', status: 'cancelled',
      ambiguousToolAttempt: reserved, unconfirmedNonterminalStep: false,
      progress: phase === 'before claim' ? null : { decisionsReserved: 1, toolAttemptsReserved: reserved ? 1 : 0,
        checkpointVersion: reserved ? 2 : 1, lastConfirmedStepNo: null } });
    expect(await steps(f.client, id)).toEqual([{ step_no: 1, result_kind: 'cancelled' }]);
    const cancelled = await checkedObservation(f, id);
    expect(cancelled.inspection).toMatchObject({ status: 'cancelled', category: 'terminal_observed',
      ambiguousToolAttempt: reserved, unconfirmedNonterminalStep: false });
    expect(cancelled.timeline.items.map(step => step.resultKind)).toEqual(['cancelled']);
    expect(f.handler).toHaveBeenCalledTimes(admitted ? 1 : 0);
    expect(inspectToolApprovalGrant(grant).kind).toBe(admitted ? 'consumed' : 'active');
    if (reserved) console.info('P5-A AC-07', { boundary: admitted ? 'R4' : 'R3', handler: f.handler.mock.calls.length,
      grant: inspectToolApprovalGrant(grant).kind, ambiguous: cancelled.inspection.ambiguousToolAttempt });
    const reads = { 'before claim': 0, 'decision pending': 3, 'handler pending': 5, 'reservation ACK pending': 4 }[phase];
    expect(statuses).toEqual(reads ? [...Array<string>(reads - 1).fill('running'), 'cancelled'] : []);
    expect(cancelConnection.pid()).toBeGreaterThan(0);
    expect(cancelConnection.pid()).not.toBe(reader);
    if (reserved) {
      expect(reserving.pid()).toBeGreaterThan(0);
      expect(reserving.pid()).not.toBe(cancelConnection.pid());
    }
    if (phase === 'reservation ACK pending') {
      expect(events).toEqual(['read running', 'read running', 'read running', 'Tool COMMIT', 'cancel COMMIT', 'Tool ACK', 'read cancelled']);
    }
    console.info('C2 Worker boundary', { phase, reader, writer: cancelConnection.pid(), statuses,
      reservationPid: reserving.pid(), events, reserved, executor: f.deps.executor.execute.mock.calls.length,
      preflight: prepare.mock.calls.length, lookup: lookup.mock.calls.length, gate: gate.mock.calls.length, handler: f.handler.mock.calls.length, grant: inspectToolApprovalGrant(grant).kind });
  }));

it('observes an atomic cancellation pair across snapshots despite a lost COMMIT response', async () => withSchema(async (f, id) => {
  const lost = Error('Test cancellation acknowledgement lost');
  const writer = observeConnection(f.db, undefined, () => { throw lost; });
  await f.client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
  try {
    const before = await f.inspect(id);
    expect(before).toMatchObject({ status: 'queued', steps: { count: 0 } });
    await expect(createRunCancellationRepository(writer.db).tryCancelRun(id)).rejects.toBe(lost);
    expect(writer.releases).toEqual([true]);
    expect(await f.inspect(id)).toEqual(before);
  } finally { await f.client.query('ROLLBACK'); }
  expect(await f.inspect(id)).toMatchObject({ category: 'terminal_observed', status: 'cancelled', steps: { count: 1, lastKind: 'cancelled' } });
  expect(await createRunCancellationRepository(f.db).tryCancelRun(id)).toBeNull();
  expect(await steps(f.client, id)).toEqual([{ step_no: 1, result_kind: 'cancelled' }]);
}));

it('cancels an expired lease and retains ambiguous attempts and unconfirmed nonterminal history', async () => withSchema(async (f, id) => {
  const claim = await f.leases.tryClaimRunLease(id, { ownerId: options.ownerId, leaseSeconds: 1 });
  if (!claim) throw Error('Expected fresh claim');
  const auth = { ownerId: claim.ownerId, leaseToken: claim.leaseToken };
  expect(await f.progress.initializeProgress(id, auth, { maxDecisions: 2, maxToolAttempts: 1 })).not.toBeNull();
  expect(await f.progress.tryReserveDecision(id, auth, 0)).not.toBeNull();
  expect(await f.progress.tryReserveToolAttempt(id, auth, 1)).not.toBeNull();
  expect(await f.deps.appendContinuedStepWithLease(id, auth)).not.toBeNull();
  await waitForDb(async () => (await f.client.query('SELECT clock_timestamp() >= expires_at AS expired FROM run_execution_leases WHERE run_id=$1', [id])).rows[0].expired);
  expect(await createRunCancellationRepository(f.db).tryCancelRun(id)).toEqual({ kind: 'cancelled', runId: id, stepNo: 2 });
  expect(await f.inspect(id)).toMatchObject({ category: 'terminal_observed', lease: 'expired', status: 'cancelled',
    ambiguousToolAttempt: true, unconfirmedNonterminalStep: true, progress: { checkpointVersion: 2, lastConfirmedStepNo: null } });
  expect(await steps(f.client, id)).toEqual([{ step_no: 1, result_kind: 'continued' }, { step_no: 2, result_kind: 'cancelled' }]);
}));

it.each(['gap', 'terminal prefix', 'queued steps', 'queued lease', 'queued progress'])(
  'leaves unsupported %s history intact', async mode => withSchema(async (f, id) => {
    if (mode.startsWith('queued') && mode !== 'queued steps') {
      const claim = await f.leases.tryClaimRunLease(id, { ownerId: options.ownerId, leaseSeconds: 30 });
      if (!claim) throw Error('Expected lease');
      if (mode === 'queued progress') {
        await f.progress.initializeProgress(id, { ownerId: claim.ownerId, leaseToken: claim.leaseToken }, { maxDecisions: 1, maxToolAttempts: 0 });
        await f.client.query('DELETE FROM run_execution_leases WHERE run_id=$1', [id]);
      }
      await f.client.query("UPDATE runs SET status='queued' WHERE id=$1", [id]);
    } else {
      if (mode !== 'queued steps') await f.runs.tryStartRun(id);
      await f.client.query('INSERT INTO run_steps(run_id,step_no,result_kind) VALUES($1,$2,$3)',
        [id, mode === 'gap' ? 2 : 1, mode === 'terminal prefix' ? 'completed' : 'continued']);
    }
    const original = await f.runs.findRunById(id);
    const oldSteps = await steps(f.client, id);
    const inspection = await f.inspect(id);
    expect(await createRunCancellationRepository(f.db).tryCancelRun(id)).toBeNull();
    expect(await f.runs.findRunById(id)).toEqual(original);
    expect(await steps(f.client, id)).toEqual(oldSteps);
    expect(await f.inspect(id)).toEqual(inspection);
  }));

it('rolls back the Run update and marker when COMMIT has not been sent', async () => withSchema(async (f, id) => {
  const lost = Error('Test failure before commit');
  const writer = observeConnection(f.db, async () => { throw lost; });
  await expect(createRunCancellationRepository(writer.db).tryCancelRun(id)).rejects.toBe(lost);
  expect(writer.releases).toEqual([true]);
  expect(await f.runs.findRunById(id)).toMatchObject({ status: 'queued' });
  expect(await steps(f.client, id)).toEqual([]);
}));

it.each(['decision_only', 'tool_enabled'] as const)(
  'observes a committed cancellation after Decision reservation ACK in %s', async mode => withSchema(async (f, id, host) => {
    const committed = latch();
    const deliver = latch();
    const writer = observeConnection(host);
    const reader = (await f.client.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
    const events: string[] = [];
    const reserving = observeConnection(f.db, undefined, () => events.push('Decision COMMIT'));
    const progress = createRunExecutionProgressRepository(reserving.db);
    const common = {
      ...f.deps,
      async findRunById(runId: string) {
        const row = await f.runs.findRunById(runId);
        events.push('read ' + row?.status);
        return row;
      },
      async tryReserveDecision(...args: Parameters<typeof f.deps.tryReserveDecision>) {
        const result = await progress.tryReserveDecision(...args);
        expect(result?.decisionsReserved).toBe(1);
        committed.open();
        await bounded(deliver.promise);
        events.push('Decision ACK');
        return result;
      },
    };
    const { executor, appendToolSucceededStepWithLease, tryReserveToolAttempt, decide, ...decisionDeps } = common;
    const dispatch = () => mode === 'tool_enabled' ? execute(id, common, options) :
      execute(id, { ...decisionDeps, decide: run => decide(run, { kind: 'none' }) },
        { ...options, mode, maxToolAttempts: 0 });
    const job = dispatch();
    try {
      await bounded(Promise.race([committed.promise, job.then(() => { throw Error('Worker stopped before reservation'); })]));
      const pending = await checkedObservation(f, id);
      expect(pending.inspection.progress).toMatchObject({ decisionsReserved: 1, toolAttemptsReserved: 0 });
      expect(decide).not.toHaveBeenCalled();
      expect(await f.progress.getProgressSnapshot(id)).toMatchObject({ decisionsReserved: 1, checkpointVersion: 1 });
      expect(await createRunCancellationRepository(writer.db).tryCancelRun(id)).toStrictEqual({ kind: 'cancelled', runId: id, stepNo: 1 });
      events.push('cancel COMMIT');
    } finally { deliver.open(); await job; }
    expect(await job).toStrictEqual({ kind: 'cancellation_observed' });
    expect(await dispatch()).toStrictEqual({ kind: 'not_started' });
    expect(events).toEqual(['read running', 'Decision COMMIT', 'cancel COMMIT', 'Decision ACK', 'read cancelled']);
    expect(writer.pid()).toBeGreaterThan(0);
    expect(writer.pid()).not.toBe(reader);
    expect(reserving.pid()).toBeGreaterThan(0);
    expect(reserving.pid()).not.toBe(writer.pid());
    expect(decide).not.toHaveBeenCalled();
    expect(executor.execute).not.toHaveBeenCalled();
    expect(await f.inspect(id)).toMatchObject({ status: 'cancelled', progress: { decisionsReserved: 1,
      toolAttemptsReserved: 0, checkpointVersion: 1, lastConfirmedStepNo: null } });
    expect(await steps(f.client, id)).toEqual([{ step_no: 1, result_kind: 'cancelled' }]);
    console.info('C2 Decision reservation ACK', { mode, reader, reservationPid: reserving.pid(), writer: writer.pid(), events });
  }));

it.each(['before watermark', 'next slot'] as const)(
  'preserves an earlier committed tool Step when cancellation occurs at %s', async phase => withSchema(async (f, id) => {
    const cancel = createRunCancellationRepository(f.db);
    const deps = { ...f.deps, async tryConfirmCommittedStep(...args: Parameters<typeof f.deps.tryConfirmCommittedStep>) {
      if (phase === 'before watermark') expect(await cancel.tryCancelRun(id)).not.toBeNull();
      const ack = await f.deps.tryConfirmCommittedStep(...args);
      if (phase === 'next slot') {
        expect(ack?.lastConfirmedStepNo).toBe(1);
        expect(await cancel.tryCancelRun(id)).not.toBeNull();
      }
      return ack;
    } };
    expect(await execute(id, deps, options)).toStrictEqual({
      kind: phase === 'before watermark' ? 'checkpoint_conflict' : 'cancellation_observed',
    });
    expect(f.deps.decide).toHaveBeenCalledTimes(1);
    expect(f.deps.executor.execute).toHaveBeenCalledTimes(1);
    expect(await steps(f.client, id)).toEqual([
      { step_no: 1, result_kind: 'tool_succeeded' }, { step_no: 2, result_kind: 'cancelled' },
    ]);
    expect(await f.inspect(id)).toMatchObject({ status: 'cancelled', ambiguousToolAttempt: false,
      unconfirmedNonterminalStep: phase === 'before watermark', progress: { decisionsReserved: 1, toolAttemptsReserved: 1,
        lastConfirmedStepNo: phase === 'before watermark' ? null : 1 } });
  }));

it.each(['R1', 'R3'] as const)('uses a fresh statement after settlement when %s returned an older snapshot',
  async boundary => withSchema(async (f, id) => {
    const scope = { runId: id, toolName: request.toolName, arguments: request.arguments };
    const policy = createToolAuthorizationPolicy([{ ...scope, effect: 'approval_required' }]);
    const grant = createToolApprovalGrant(policy, { ...scope, kind: 'pending_authorization' }, 300);
    const permit = vi.fn(createToolApprovalPermit(policy, grant));
    const real = createInMemoryToolExecutor({
      registry: createToolRegistry([{ name: 'echo', inputSchema: z.strictObject({ message: z.string() }) }]),
      handlers: [{ name: 'echo', handle: f.handler }], permitExecution: permit,
    });
    f.deps.executor.execute.mockImplementation(real.execute);
    const writer = observeConnection(f.db);
    const reader = (await f.client.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
    const snapshotReady = latch();
    const deliver = latch();
    const events: string[] = [];
    const tool = boundary === 'R3';
    let reads = 0;
    const deps = { ...f.deps, async findRunById(runId: string) {
      const row = await f.runs.findRunById(runId);
      reads++;
      if (reads === (tool ? 4 : 2)) {
        expect(row?.status).toBe('running');
        events.push('SELECT running');
        snapshotReady.open();
        await bounded(deliver.promise);
        events.push('deliver running');
      } else if (row?.status === 'cancelled') events.push('SELECT cancelled');
      return row;
    } };
    const job = execute(id, deps, options);
    try {
      await bounded(Promise.race([snapshotReady.promise, job.then(() => { throw Error('Worker stopped before snapshot'); })]));
      expect(f.deps.decide).toHaveBeenCalledTimes(tool ? 1 : 0);
      expect(f.handler).not.toHaveBeenCalled();
      expect(await f.progress.getProgressSnapshot(id)).toMatchObject({ decisionsReserved: 1, toolAttemptsReserved: tool ? 1 : 0 });
      expect(await createRunCancellationRepository(writer.db).tryCancelRun(id)).toStrictEqual({ kind: 'cancelled', runId: id, stepNo: 1 });
      events.push('cancel COMMIT');
    } finally { deliver.open(); await job; }
    expect(await job).toStrictEqual({ kind: 'cancellation_observed' });
    expect(events).toEqual(['SELECT running', 'cancel COMMIT', 'deliver running', 'SELECT cancelled']);
    expect(writer.pid()).toBeGreaterThan(0);
    expect(writer.pid()).not.toBe(reader);
    expect(f.deps.decide).toHaveBeenCalledTimes(1);
    expect(f.deps.executor.execute).toHaveBeenCalledTimes(tool ? 1 : 0);
    expect(permit).toHaveBeenCalledTimes(tool ? 1 : 0);
    expect(f.handler).toHaveBeenCalledTimes(tool ? 1 : 0);
    expect(inspectToolApprovalGrant(grant).kind).toBe(tool ? 'consumed' : 'active');
    expect(await f.inspect(id)).toMatchObject({ status: 'cancelled', ambiguousToolAttempt: tool,
      progress: { decisionsReserved: 1, toolAttemptsReserved: tool ? 1 : 0, lastConfirmedStepNo: null } });
    expect(await steps(f.client, id)).toEqual([{ step_no: 1, result_kind: 'cancelled' }]);
    expect((await checkedObservation(f, id)).inspection).toMatchObject({ status: 'cancelled', ambiguousToolAttempt: tool });
    console.info('C2 statement snapshot', { boundary, reader, writer: writer.pid(), events,
      decisions: f.deps.decide.mock.calls.length, handlers: f.handler.mock.calls.length, grant: inspectToolApprovalGrant(grant).kind });
  }));

it('delivers confirmed Tool context once and retains the earlier watermark on later-slot cancellation', async () =>
  withSchema(async (f, id) => {
    const cancel = createRunCancellationRepository(f.db);
    f.deps.decide.mockReset().mockReturnValueOnce(request).mockImplementationOnce(async (_run, context) => {
      expect(context).toMatchObject({ kind: 'tool_result', outcome: { kind: 'tool_succeeded', output } });
      expect(await f.progress.getProgressSnapshot(id)).toMatchObject({ lastConfirmedStepNo: 1, decisionsReserved: 2 });
      expect(await cancel.tryCancelRun(id)).toEqual({ kind: 'cancelled', runId: id, stepNo: 2 });
      return { kind: 'continue' };
    });
    expect(await execute(id, f.deps, { ...options, maxDecisions: 3 })).toStrictEqual({ kind: 'cancellation_observed' });
    expect(f.deps.decide.mock.calls.map(call => call[1].kind)).toEqual(['none', 'tool_result']);
    expect(f.handler).toHaveBeenCalledTimes(1);
    expect(await f.inspect(id)).toMatchObject({ status: 'cancelled', ambiguousToolAttempt: false,
      unconfirmedNonterminalStep: false, progress: { decisionsReserved: 2, toolAttemptsReserved: 1, lastConfirmedStepNo: 1 } });
    expect(await steps(f.client, id)).toEqual([{ step_no: 1, result_kind: 'tool_succeeded' }, { step_no: 2, result_kind: 'cancelled' }]);
  }));

it('P4-D denies 3/0 before any DB access at Host 2/0 and leaves a fresh Run intact', async () => withSchema(async (f, id) => {
  const invoke = createBudgetedOneShotWorker({ kind: 'limits', maxDecisions: 2, maxToolAttempts: 0 });
  const observe = async () => ({
    run: await f.runs.findRunById(id),
    counts: (await f.client.query(`SELECT
      (SELECT count(*)::int FROM run_execution_leases WHERE run_id=$1) AS leases,
      (SELECT count(*)::int FROM run_execution_progress WHERE run_id=$1) AS progress,
      (SELECT count(*)::int FROM run_steps WHERE run_id=$1) AS steps,
      (SELECT count(*)::int FROM run_tool_results WHERE run_id=$1) AS results`, [id])).rows[0],
  });
  const initial = await checkedObservation(f, id);
  const before = await observe();
  expect(before.run?.status).toBe('queued');
  expect(before.counts).toStrictEqual({ leases: 0, progress: 0, steps: 0, results: 0 });

  // Count only application calls. The setup and observer use the same scoped fixture.
  const dispatch = vi.spyOn(worker, 'runOneShotWorker');
  const connect = vi.spyOn(f.db, 'connect');
  const query = vi.spyOn(f.client, 'query');
  const { executor, tryClaimRunLease, decide, ...methods } = f.deps;
  const spies = (Object.keys(methods) as (keyof typeof methods)[]).map(key => vi.spyOn(f.deps, key));
  const calls = [tryClaimRunLease, decide, ...spies];
  try {
    const result = await invoke(id, f.deps, { ...options, maxDecisions: 3, maxToolAttempts: 0 });
    expect(result).toStrictEqual({ kind: 'execution_budget_denied', reason: 'exceeds_policy' });
    for (const fn of [dispatch, connect, query, ...calls, executor.execute, f.handler]) expect(fn).not.toHaveBeenCalled();
    console.info('P4-D denied', { result, worker: dispatch.mock.calls.length, connect: connect.mock.calls.length,
      query: query.mock.calls.length, callbacks: calls.reduce((n, fn) => n + fn.mock.calls.length, 0),
      executor: executor.execute.mock.calls.length, handler: f.handler.mock.calls.length });
  } finally {
    for (const spy of [dispatch, connect, query, ...spies]) spy.mockRestore();
  }
  const after = await observe();
  expect(after).toStrictEqual(before);
  const unchanged = await checkedObservation(f, id);
  expect(unchanged.inspection).toStrictEqual(initial.inspection);
  expect(unchanged.timeline).toStrictEqual(initial.timeline);
  console.info('P4-D unchanged', { status: after.run?.status, ...after.counts });

  // Two explicit calls with one shared Host policy still have independent Run budgets.
  const other = await f.runs.createRun('second task');
  f.deps.decide.mockReset().mockReturnValue(final);
  for (const runId of [id, other.id]) {
    const result = await invoke(runId, f.deps, { ...options, maxDecisions: 1, maxToolAttempts: -0 });
    expect(result).toStrictEqual({ kind: 'completed', content: 'done' });
    expect(await f.progress.getProgressSnapshot(runId)).toMatchObject({ runId, maxDecisions: 1, maxToolAttempts: 0,
      decisionsReserved: 1, toolAttemptsReserved: 0, checkpointVersion: 1, runStatus: 'completed' });
  }
  expect(f.deps.decide).toHaveBeenCalledTimes(2);
  expect(f.handler).not.toHaveBeenCalled();
}));

it('P4-D commits requested 2/0 under Host 3/1 before R0 and never reinitializes on a second call', async () => withSchema(async (f, id) => {
  const invoke = createBudgetedOneShotWorker({ kind: 'limits', maxDecisions: 3, maxToolAttempts: 1 });
  const request = { ...options, maxToolAttempts: 0 } as const;
  const writer = observeConnection(f.db);
  const progress = createRunExecutionProgressRepository(writer.db);
  const committed = latch();
  const resume = latch();
  const initializeProgress = vi.fn<typeof f.deps.initializeProgress>(async (...args) => {
    const acknowledged = await progress.initializeProgress(...args);
    committed.open();
    await resume.promise;
    return acknowledged;
  });
  const deps = { ...f.deps, initializeProgress, tryReserveDecision: vi.fn(f.deps.tryReserveDecision),
    tryReserveToolAttempt: vi.fn(f.deps.tryReserveToolAttempt), decide: f.deps.decide.mockReset().mockReturnValue(final) };
  const pending = invoke(id, deps, request);
  try {
    await Promise.race([committed.promise, pending.then(() => { throw new Error('Worker finished before initialization'); })]);
    expect(writer.releases).toEqual([false]);
    expect(deps.tryReserveDecision).not.toHaveBeenCalled();
    expect(deps.decide).not.toHaveBeenCalled();
    const { rows } = await f.client.query(`SELECT pg_backend_pid() AS pid,
      max_decisions AS "maxDecisions", max_tool_attempts AS "maxToolAttempts",
      decisions_reserved AS "decisionsReserved", tool_attempts_reserved AS "toolAttemptsReserved",
      checkpoint_version AS "checkpointVersion", last_confirmed_step_no AS "lastConfirmedStepNo"
      FROM run_execution_progress WHERE run_id=$1`, [id]);
    expect(rows).toHaveLength(1);
    const { pid, ...initial } = rows[0];
    expect(writer.pid()).toBeGreaterThan(0);
    expect(pid).not.toBe(writer.pid());
    expect(initial).toStrictEqual({ maxDecisions: 2, maxToolAttempts: 0, decisionsReserved: 0,
      toolAttemptsReserved: 0, checkpointVersion: 0, lastConfirmedStepNo: null });
    console.info('P4-D after initialization ACK', { writer: writer.pid(), observer: pid, ...initial });
  } finally {
    resume.open();
    await pending;
  }
  expect(await pending).toStrictEqual({ kind: 'completed', content: 'done' });
  const saved = await f.progress.getProgressSnapshot(id);
  expect(saved).toMatchObject({ runStatus: 'completed', maxDecisions: 2, maxToolAttempts: 0,
    decisionsReserved: 1, toolAttemptsReserved: 0, checkpointVersion: 1, lastConfirmedStepNo: null });
  const terminal = await steps(f.client, id);
  expect(terminal).toStrictEqual([{ step_no: 1, result_kind: 'completed' }]);
  expect(deps.tryClaimRunLease).toHaveBeenCalledTimes(1);
  const again = await invoke(id, deps, options);
  expect(again).toStrictEqual({ kind: 'not_started' });
  expect(await f.progress.getProgressSnapshot(id)).toStrictEqual(saved);
  expect(await steps(f.client, id)).toStrictEqual(terminal);
  expect(deps.tryClaimRunLease).toHaveBeenCalledTimes(2);
  for (const fn of [initializeProgress, deps.tryReserveDecision, deps.decide]) expect(fn).toHaveBeenCalledTimes(1);
  for (const fn of [deps.tryReserveToolAttempt, deps.executor.execute, f.handler]) expect(fn).not.toHaveBeenCalled();
  console.info('P4-D finished', { status: saved?.runStatus, decisionsReserved: saved?.decisionsReserved,
    toolAttemptsReserved: saved?.toolAttemptsReserved, checkpointVersion: saved?.checkpointVersion,
    lastConfirmedStepNo: saved?.lastConfirmedStepNo, terminal, again: again.kind,
    claims: deps.tryClaimRunLease.mock.calls.length, initializations: initializeProgress.mock.calls.length,
    decisions: deps.decide.mock.calls.length, handlers: f.handler.mock.calls.length });
}));

// P5-A. Use only while fixture writes are paused or settled. The Inspector is
// an independent compatibility check, never part of the observation query.
async function checkedObservation(f: CancellationFixture, id: string) {
  const value = await f.observeRun(id);
  if (value.kind !== 'observed') throw Error('Expected an existing Run');
  expect(value.runId).toBe(id);
  expect(value.inspection).toStrictEqual(await f.inspect(id));
  expect(value.observedAt).toMatch(/\.\d{6}Z$/);
  expect(JSON.stringify(value)).not.toMatch(/private|leaseToken|ownerId|credentials|output|arguments|grant/i);
  return value;
}

async function bounded<T>(job: Promise<T>): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  try {
    return await Promise.race([job, new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(Error('Observation barrier timeout')), 4000);
    })]);
  } finally { clearTimeout(timer); }
}

async function initialized(f: CancellationFixture, id: string) {
  const claim = await f.leases.tryClaimRunLease(id, { ownerId: options.ownerId, leaseSeconds: 300 });
  if (!claim) throw Error('Expected claim');
  const auth = { ownerId: claim.ownerId, leaseToken: claim.leaseToken };
  expect(await f.progress.initializeProgress(id, auth, { maxDecisions: 3, maxToolAttempts: 1 })).not.toBeNull();
  expect(await f.progress.tryReserveDecision(id, auth, 0)).not.toBeNull();
  return auth;
}

it.each(['continued', 'tool_succeeded'] as const)('P5-A AC-08 observes %s before and after confirmation', async kind =>
  withSchema(async (f, id) => {
    const auth = await initialized(f, id);
    const tool = kind === 'tool_succeeded';
    if (tool) expect(await f.progress.tryReserveToolAttempt(id, auth, 1)).not.toBeNull();
    const version = tool ? 2 : 1;
    const append = tool ? f.deps.appendToolSucceededStepWithLease : f.deps.appendContinuedStepWithLease;
    expect(await append(id, auth)).toMatchObject({ stepNo: 1, resultKind: kind });
    // Withhold the next CAS until an independent reader sees the committed Step.
    const pending = await checkedObservation(f, id);
    expect(pending.inspection).toMatchObject({ unconfirmedNonterminalStep: true, ambiguousToolAttempt: false,
      progress: { lastConfirmedStepNo: null, checkpointVersion: version } });
    expect(await f.progress.tryConfirmCommittedStep(id, auth, { stepNo: 1, expectedVersion: version })).not.toBeNull();
    const confirmed = await checkedObservation(f, id);
    expect(confirmed.inspection).toMatchObject({ unconfirmedNonterminalStep: false,
      progress: { lastConfirmedStepNo: 1, checkpointVersion: version + 1 } });
    expect(confirmed.timeline).toStrictEqual(pending.timeline);
    expect(await f.progress.tryReserveDecision(id, auth, version + 1)).not.toBeNull();
    const terminal = tool ? 'completed' : 'invalid_decision';
    expect(await f.deps.tryFinalizeWithStepWithLease(id, terminal, auth)).not.toBeNull();
    const end = await checkedObservation(f, id);
    expect(end.timeline.items.map(s => s.resultKind)).toEqual([kind, terminal]);
    expect(end.inspection).toMatchObject({ category: 'terminal_observed', lease: 'active',
      status: tool ? 'completed' : 'failed', unconfirmedNonterminalStep: false, progress: { lastConfirmedStepNo: 1 } });
    expect(await f.progress.getProgressSnapshot(id)).toMatchObject({
      diagnostic: 'steps_ahead', leaseState: 'run_not_running', lastConfirmedStepNo: 1 });
    console.info('P5-A AC-08 projection', JSON.stringify({ status: end.inspection.status,
      category: end.inspection.category, lease: end.inspection.lease, steps: end.inspection.steps,
      lastConfirmedStepNo: end.inspection.progress?.lastConfirmedStepNo, kinds: end.timeline.items.map(s => s.resultKind),
      unconfirmedNonterminalStep: end.inspection.unconfirmedNonterminalStep, truncated: end.timeline.truncated }));
  }));

it('P5-A AC-09 samples the real clock and substitutes a single tick for the microsecond boundaries', async () =>
  withSchema(async (f, id) => {
    await initialized(f, id);
    expect((await checkedObservation(f, id)).inspection.lease).toBe('active');
    for (const offset of [-1, 0, 1]) {
      const { rows } = await f.client.query(`SELECT to_char((expires_at + $2::int * interval '1 microsecond')
        AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS stamp FROM run_execution_leases WHERE run_id=$1`, [id, offset]);
      const tick: string = rows[0].stamp;
      const query = vi.fn((sql: string, args: unknown[]) => {
        expect(sql.match(/clock_timestamp\(\)/g)).toHaveLength(1);
        return f.client.query(sql.replace('clock_timestamp()', '$2::timestamptz'), [...args, tick]);
      });
      const result = await createRunObservationRepository({ query: query as unknown as PoolClient['query'] }).observeRun(id);
      expect(query).toHaveBeenCalledTimes(1);
      expect(result).toMatchObject({ observedAt: tick, inspection: { lease: offset < 0 ? 'active' : 'expired',
        category: offset < 0 ? 'active_lease_unverified' : 'expired_lease_manual_review' } });
    }
    await f.client.query(`UPDATE run_execution_progress SET updated_at=updated_at+interval '1 day' WHERE run_id=$1`, [id]);
    expect((await checkedObservation(f, id)).inspection.category).toBe('legacy_or_inconsistent_manual_review');
  }));

it('P5-A AC-09 retains ties, reversed times and sub-ms digits and rejects non-CE Step dates', async () =>
  withSchema(async (f, id) => {
    const times = ['2024-03-01T00:00:00.123456Z', '2024-03-01T00:00:00.123456Z',
      '2024-03-01T00:00:00.123455Z', '2024-02-29T23:59:59.999999Z'];
    await f.client.query(`INSERT INTO run_steps(run_id,step_no,result_kind,created_at)
      SELECT $1, n, 'continued', t FROM unnest($2::timestamptz[]) WITH ORDINALITY AS stamps(t,n)`, [id, times]);
    const value = await checkedObservation(f, id);
    expect(value.timeline.items).toStrictEqual(times.map((createdAt, i) => ({
      stepNo: i + 1, resultKind: 'continued', createdAt,
    })));
    for (const t of ['infinity', '-infinity', '0001-02-03 04:05:06+00 BC', '10000-01-01 00:00:00+00']) {
      await f.client.query('UPDATE run_steps SET created_at=$2 WHERE run_id=$1 AND step_no=1', [id, t]);
      await expect(f.observeRun(id)).rejects.toThrow(/^Invalid Run observation$/);
    }
  }));

it('P5-A AC-10 limits only the suffix and diagnoses the hidden prefix across Run boundaries', async () =>
  withSchema(async (f, id) => {
    const other = await f.runs.createRun('independent fixture');
    await f.client.query("INSERT INTO run_steps(run_id,step_no,result_kind) VALUES ($1,2147483647,'cancelled')", [other.id]);
    const auth = await initialized(f, id);
    expect(await f.progress.tryReserveToolAttempt(id, auth, 1)).not.toBeNull();
    let previous = 0;
    for (const n of [0, 1, 49, 50, 51, 512]) {
      await f.client.query(`INSERT INTO run_steps(run_id,step_no,result_kind)
        SELECT $1, i, 'continued' FROM generate_series($2::int,$3::int) i`, [id, previous + 1, n]);
      previous = n;
      const reference = await steps(f.client, id);
      expect(reference).toHaveLength(n);
      const view = await checkedObservation(f, id);
      expect(view.inspection.steps).toStrictEqual({ count: n, maxStepNo: n || null, lastKind: n ? 'continued' : null });
      expect(view.timeline.truncated).toBe(n > 50);
      expect(view.timeline.items.map(s => ({ step_no: s.stepNo, result_kind: s.resultKind }))).toStrictEqual(reference.slice(-50));
      expect(view.inspection.category).toBe('ambiguous_attempt_manual_review');
      expect(Buffer.byteLength(JSON.stringify(view))).toBeLessThanOrEqual(8192);
    }
    const tail = (await checkedObservation(f, id)).timeline;
    for (const [kind, category] of [['tool_succeeded', 'unconfirmed_step_manual_review'],
      ['completed', 'legacy_or_inconsistent_manual_review']] as const) {
      await f.client.query('UPDATE run_steps SET result_kind=$2 WHERE run_id=$1 AND step_no=1', [id, kind]);
      const view = await checkedObservation(f, id);
      expect(view.timeline).toStrictEqual(tail);
      expect(view.inspection.category).toBe(category);
      expect(view.inspection.ambiguousToolAttempt).toBe(kind !== 'tool_succeeded');
    }
    await f.client.query('DELETE FROM run_steps WHERE run_id=$1 AND step_no=1', [id]);
    const gap = await checkedObservation(f, id);
    expect(gap.timeline).toStrictEqual(tail);
    expect(gap.inspection).toMatchObject({ category: 'legacy_or_inconsistent_manual_review',
      steps: { count: 511, maxStepNo: 512 } });
    expect((await checkedObservation(f, other.id)).timeline.items[0]?.stepNo).toBe(2147483647);
  }));

type ReadLevel = 'READ COMMITTED' | 'REPEATABLE READ';
async function readOnly(db: CancellationDb, level: ReadLevel, work: (client: PoolClient) => Promise<void>) {
  const client = await db.connect();
  const errors: unknown[] = [];
  try {
    await client.query(`BEGIN ISOLATION LEVEL ${level} READ ONLY`);
    await work(client);
  } catch (error) { errors.push(error); }
  finally {
    let discard = false;
    try { await client.query('ROLLBACK'); }
    catch (error) { discard = true; errors.push(error); }
    try { client.release(discard); } catch (error) { errors.push(error); }
  }
  if (errors.length > 1) throw new AggregateError(errors, 'Reader and cleanup failures');
  if (errors.length) throw errors[0];
}

it('P5-A AC-11 leaves all five tables intact, including an expired Result, in READ ONLY', async () =>
  withSchema(async (f, id) => {
    expect(await execute(id, f.deps, options)).toMatchObject({ kind: 'completed' });
    // Test-only Result evidence. Never supply this table or the in-memory outcome to the reader.
    await f.client.query(`INSERT INTO run_tool_results
      (run_id, step_no, schema_version, status, item_count, created_at, expires_at)
      VALUES ($1,1,1,'ok',1,statement_timestamp()-interval '2 hours',statement_timestamp()-interval '1 hour')`, [id]);
    const tables = [
      ['runs', 'id, status, created_at::text'],
      ['run_execution_leases', 'run_id, lease_seconds, acquired_at::text, renewed_at::text, expires_at::text'],
      ['run_execution_progress', 'run_id, checkpoint_version, last_confirmed_step_no, max_decisions, decisions_reserved, max_tool_attempts, tool_attempts_reserved, created_at::text, updated_at::text'],
      ['run_steps', 'run_id, step_no, result_kind, created_at::text'],
      ['run_tool_results', 'run_id, step_no, result_kind, schema_version, status, item_count, created_at::text, expires_at::text'],
    ] as const;
    async function versions() {
      const records = [];
      for (const [table, fields] of tables) {
        records.push((await f.client.query(`SELECT xmin::text, ctid::text, ${fields} FROM ${table} ORDER BY ctid`)).rows);
      }
      return records;
    }
    const before = await versions();
    expect(before.map(rows => rows.length)).toStrictEqual([1, 1, 1, 2, 1]);
    const statements: string[] = [];
    await readOnly(f.db, 'READ COMMITTED', async client => {
      const observe = createRunObservationRepository({ query: ((sql: string, args: unknown[]) => {
        statements.push(sql);
        return client.query(sql, args);
      }) as PoolClient['query'] }).observeRun;
      const expected = await f.inspect(id);
      for (let i = 0; i < 2; i++) {
        const value = await observe(id);
        if (value.kind !== 'observed') throw Error('Missing fixture');
        expect(value.inspection).toStrictEqual(expected);
        expect(value.timeline.items.map(s => s.resultKind)).toEqual(['tool_succeeded', 'completed']);
        expect(JSON.stringify(value)).not.toMatch(/private|ownerId|leaseToken|safeResult|expiresAt|itemCount/);
      }
      expect(statements).toHaveLength(2);
      for (const sql of statements) {
        expect(sql.match(/clock_timestamp\(\)/gi)).toHaveLength(1);
        expect(sql).not.toMatch(/\b(task|owner_id|lease_token|arguments|output|run_tool_results|insert|update|delete|lock|share)\b/i);
      }
      // The caller can still use its own transaction after a decode failure.
      const malformed = createRunObservationRepository({ query: (async (sql: string, args: unknown[]) => {
        const res = await client.query(sql, args);
        res.rows[0].extra = 'private';
        return res;
      }) as PoolClient['query'] });
      await expect(malformed.observeRun(id)).rejects.toThrow(/^Invalid Run observation$/);
      expect((await client.query('SHOW transaction_read_only')).rows[0].transaction_read_only).toBe('on');
      await client.query('SET LOCAL search_path TO pg_catalog');
      await expect(observe(id)).rejects.toThrow(/^Run observation query failed$/);
      expect(statements).toHaveLength(3);
      // The failed statement left this borrowed transaction aborted for its owner to roll back.
      await expect(client.query('SELECT 1')).rejects.toMatchObject({ code: '25P02' });
    });
    expect(await versions()).toStrictEqual(before);
    expect(f.deps.decide).toHaveBeenCalledTimes(2);
    expect(f.deps.executor.execute).toHaveBeenCalledTimes(1);
    expect(f.handler).toHaveBeenCalledTimes(1);
    console.info('P5-A AC-11 unchanged row versions', before.map(rows => rows.length));
  }));

it('P5-A AC-11 returns each Pool.query checkout once on success, malformed data and SQL failure', async () =>
  withSchema(async (f, id) => {
    const schema: string = (await f.client.query('SELECT current_schema() AS name')).rows[0].name;
    if (!/^axiom_test_[0-9a-f]{32}$/.test(schema)) throw Error('Expected isolated schema');
    const pool = new Pool({ connectionString: readDatabaseUrl('test'), max: 1, connectionTimeoutMillis: 5000,
      options: `-c search_path=${schema} -c statement_timeout=5000 -c default_transaction_read_only=on` });
    try {
      const check = await pool.connect();
      try { await assertDatabaseIdentity(check, 'test'); } finally { check.release(); }
      const releases: boolean[] = [];
      let acquired = 0;
      pool.on('acquire', () => { acquired++; });
      pool.on('release', error => { releases.push(Boolean(error)); });
      const { observeRun } = createRunObservationRepository(pool);
      expect(await observeRun(id)).toMatchObject({ kind: 'observed', timeline: { items: [] } });
      await f.client.query("INSERT INTO run_steps(run_id,step_no,result_kind,created_at) VALUES ($1,1,'continued','infinity')", [id]);
      await expect(observeRun(id)).rejects.toThrow(/^Invalid Run observation$/);
      // Change only this private, one-client pool's search path to force an actual relation error.
      await pool.query('SET search_path TO pg_catalog');
      await expect(observeRun(id)).rejects.toThrow(/^Run observation query failed$/);
      expect(acquired).toBe(4);
      expect(releases).toStrictEqual([false, false, false, true]);
      expect(pool.waitingCount).toBe(0);
      expect(pool.totalCount).toBe(pool.idleCount);
    } finally { await pool.end(); }
  }));

for (const level of ['READ COMMITTED', 'REPEATABLE READ'] as const) {
  it.each(['completed', 'cancelled'] as const)(`P5-A AC-12 ${level} sees an atomic %s pair across COMMIT`, async terminal =>
    withSchema(async (f, id, host) => {
      const auth = await initialized(f, id);
      const ready = latch();
      const resume = latch();
      const writer = observeConnection(host, async () => { ready.open(); await bounded(resume.promise); });
      const before = { status: 'running', category: 'active_lease_unverified',
        steps: { count: 0, maxStepNo: null, lastKind: null } };
      const after = { status: terminal, category: 'terminal_observed',
        steps: { count: 1, maxStepNo: 1, lastKind: terminal } };
      const states: string[] = [];
      async function check(client: PoolClient, visible: boolean) {
        const value = await createRunObservationRepository(client).observeRun(id);
        if (value.kind !== 'observed') throw Error('Missing fixture');
        expect(value.inspection).toMatchObject(visible ? after : before);
        expect(value.inspection.progress).toMatchObject({ checkpointVersion: 1, lastConfirmedStepNo: null });
        expect(value.timeline.truncated).toBe(false);
        expect(value.timeline.items.map(s => [s.stepNo, s.resultKind])).toStrictEqual(visible ? [[1, terminal]] : []);
        states.push(value.inspection.status + '/' + value.timeline.items.length);
      }
      let readerPid = 0;
      await readOnly(f.db, level, async client => {
        readerPid = (await client.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
        expect((await client.query('SHOW transaction_isolation')).rows[0].transaction_isolation).toBe(level.toLowerCase());
        const job = terminal === 'cancelled'
          ? createRunCancellationRepository(writer.db).tryCancelRun(id)
          : createAtomicRunFinalizer(writer.db).tryFinalizeWithStepWithLease(id, terminal, auth);
        try {
          await bounded(Promise.race([ready.promise, job.then(() => { throw Error('Writer stopped before barrier'); })]));
          expect(writer.pid()).toBeGreaterThan(0);
          expect(writer.pid()).not.toBe(readerPid);
          await check(client, false);
          resume.open();
          expect(await job).not.toBeNull();
          await check(client, level === 'READ COMMITTED');
        } finally {
          resume.open();
          await Promise.allSettled([job]);
        }
      });
      expect(writer.releases).toStrictEqual([false]);
      await check(f.client, true);
      expect(await steps(f.client, id)).toStrictEqual([{ step_no: 1, result_kind: terminal }]);
      console.info('P5-A AC-12 committed pair', JSON.stringify({ level, terminal, readerPid, writerPid: writer.pid(), states }));
    }));
}
