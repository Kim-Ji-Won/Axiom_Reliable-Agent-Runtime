import { randomUUID } from 'node:crypto';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { InvalidRunInputError } from '@axiom/contracts';
import { runOneShotWorker } from '../src/runtime/run-one-shot-worker.js';
import * as worker from '../src/runtime/run-one-shot-worker.js';
import { createBudgetedOneShotWorker } from '../src/runtime/run-budgeted-one-shot-worker.js';
import * as grants from '../src/tools/tool-approval-grant.js';
import * as preflight from '../src/tools/tool-dispatch-preflight.js';
import { createToolAuthorizationPolicy } from '../src/tools/tool-authorization-policy.js';
import * as decisionRuntime from '../src/runtime/run-lease-bounded-decisions.js';
import * as toolRuntime from '../src/runtime/run-lease-bounded-tool-decisions.js';
import type { LeaseToolDependencies as Dependencies } from '../src/runtime/run-lease-bounded-tool-decisions.js';
import { createInMemoryToolExecutor } from '../src/tools/in-memory-tool-executor.js';
import { createToolRegistry } from '../src/tools/tool-registry.js';

const id = randomUUID();
const ownerId = randomUUID();
const token = randomUUID();
const date = new Date();
const request = { kind: 'tool_request', toolName: 'echo', arguments: { message: 'private' } };
const success = { kind: 'tool_succeeded', output: { nested: ['private output'] } };
const budgets = { ownerId, leaseSeconds: 30, maxDecisions: 2 };
const tool = { ...budgets, mode: 'tool_enabled', maxToolAttempts: 1 } as const;
const decision = { ...budgets, mode: 'decision_only', maxToolAttempts: 0 } as const;
const run = { id, task: 'private input', status: 'running' as const, createdAt: date };
const handle = { runId: id, ownerId, leaseToken: token, leaseSeconds: 30, acquiredAt: date.toISOString().replace('Z', '000Z'),
  renewedAt: date.toISOString().replace('Z', '000Z'), expiresAt: new Date(+date + 30000).toISOString().replace('Z', '000Z') };

function fixture(max = 2, tools = 1) {
  let progress = { runId: id, schemaVersion: 1 as const, maxDecisions: max, maxToolAttempts: tools,
    checkpointVersion: 0, decisionsReserved: 0, toolAttemptsReserved: 0, lastConfirmedStepNo: null as number | null,
    createdAt: date.toISOString().replace('Z', '000Z'), updatedAt: date.toISOString().replace('Z', '000Z') };
  const deps = {
    tryClaimRunLease: vi.fn<Dependencies['tryClaimRunLease']>().mockResolvedValue(handle),
    initializeProgress: vi.fn<Dependencies['initializeProgress']>().mockImplementation(async () => progress),
    findRunById: vi.fn<Dependencies['findRunById']>().mockResolvedValue(run),
    tryReserveDecision: vi.fn<Dependencies['tryReserveDecision']>().mockImplementation(async (_, credentials, version) => {
      expect(credentials.ownerId === ownerId && credentials.leaseToken === token).toBe(true);
      expect(version).toBe(progress.checkpointVersion);
      return progress = { ...progress, checkpointVersion: version + 1, decisionsReserved: progress.decisionsReserved + 1 };
    }),
    tryReserveToolAttempt: vi.fn<Dependencies['tryReserveToolAttempt']>().mockImplementation(async (_, __, version) => {
      expect(version).toBe(progress.checkpointVersion);
      return progress = { ...progress, checkpointVersion: version + 1, toolAttemptsReserved: progress.toolAttemptsReserved + 1 };
    }),
    appendToolSucceededStepWithLease: vi.fn<Dependencies['appendToolSucceededStepWithLease']>().mockImplementation(async () => ({
      runId: id, stepNo: (progress.lastConfirmedStepNo ?? 0) + 1, resultKind: 'tool_succeeded', createdAt: date,
    })),
    executor: { execute: vi.fn<Dependencies['executor']['execute']>().mockReturnValue(success) },
    decide: vi.fn<Dependencies['decide']>().mockReturnValue({ kind: 'continue' }),
    appendContinuedStepWithLease: vi.fn<Dependencies['appendContinuedStepWithLease']>().mockImplementation(async () => ({
      runId: id, stepNo: (progress.lastConfirmedStepNo ?? 0) + 1, resultKind: 'continued', createdAt: date,
    })),
    tryConfirmCommittedStep: vi.fn<Dependencies['tryConfirmCommittedStep']>().mockImplementation(async (_, __, input) => {
      expect(input.expectedVersion).toBe(progress.checkpointVersion);
      return progress = { ...progress, checkpointVersion: input.expectedVersion + 1, lastConfirmedStepNo: input.stepNo };
    }),
    tryFinalizeWithStepWithLease: vi.fn<Dependencies['tryFinalizeWithStepWithLease']>().mockImplementation(async (_, kind) => ({
      run: { ...run, status: kind === 'completed' ? 'completed' : 'failed' },
      step: { runId: id, stepNo: (progress.lastConfirmedStepNo ?? 0) + 1, resultKind: kind, createdAt: date },
    })),
  };
  return deps;
}


function decisionOnly(all: ReturnType<typeof fixture>) {
  const { executor, tryReserveToolAttempt, appendToolSucceededStepWithLease, decide: source, ...common } = all;
  return { ...common, decide: vi.fn<decisionRuntime.LeaseDecisionDependencies['decide']>().mockReturnValue({ kind: 'final', content: 'done' }) };
}
afterEach(() => vi.restoreAllMocks());

it('passes precisely the decision-only contract and leaves the terminal result intact', async () => {
  const d = vi.spyOn(decisionRuntime, 'runLeaseBoundedDecisions');
  const t = vi.spyOn(toolRuntime, 'runLeaseBoundedToolDecisions');
  const deps = decisionOnly(fixture(2, 0));
  expect(await runOneShotWorker(id.toUpperCase(), deps, decision)).toEqual({ kind: 'completed', content: 'done' });
  expect(d).toHaveBeenCalledExactlyOnceWith(id, deps, budgets);
  expect(t).not.toHaveBeenCalled();
  expect(deps.tryClaimRunLease).toHaveBeenCalledTimes(1);
  expect(deps.decide).toHaveBeenCalledTimes(1);
});

it.each(['allow', 'deny'] as const)('preserves executor receiver, pre-await references and %s permit', async mode => {
  const d = vi.spyOn(decisionRuntime, 'runLeaseBoundedDecisions');
  const t = vi.spyOn(toolRuntime, 'runLeaseBoundedToolDecisions');
  const deps = fixture();
  const opts = { ...tool };
  const handle = vi.fn(() => ({ value: 'private output' }));
  const real = createInMemoryToolExecutor({ registry: createToolRegistry([{ name: 'echo', inputSchema: z.strictObject({ message: z.string() }) }]),
    handlers: [{ name: 'echo', handle }], ...(mode === 'allow' && { permitExecution: () => true }) });
  const receiver = deps.executor;
  const method = vi.fn(function(this: unknown, runId: string, proposal: unknown) {
    if (this !== receiver) throw new Error('Wrong receiver');
    return real.execute(runId, proposal);
  });
  receiver.execute = method;
  const source = deps.decide.mockReturnValueOnce(request).mockReturnValueOnce({ kind: 'final', content: 'done' });
  const pending = runOneShotWorker(id, deps, opts);
  expect(t).toHaveBeenCalledExactlyOnceWith(id, deps, { ...budgets, maxToolAttempts: 1 });
  Object.assign(opts, { mode: 'decision_only', maxDecisions: 1, maxToolAttempts: 0 });
  deps.decide = vi.fn(); receiver.execute = vi.fn();
  expect(await pending).toEqual(mode === 'allow' ? { kind: 'completed', content: 'done' } : { kind: 'tool_failed', code: 'execution_unavailable' });
  expect(source).toHaveBeenCalledTimes(mode === 'allow' ? 2 : 1);
  expect(deps.tryClaimRunLease).toHaveBeenCalledTimes(1);
  expect(method).toHaveBeenCalledTimes(1);
  expect(handle).toHaveBeenCalledTimes(mode === 'allow' ? 1 : 0);
  expect(deps.decide).not.toHaveBeenCalled();
  expect(receiver.execute).not.toHaveBeenCalled();
  expect(d).not.toHaveBeenCalled();
});

it.each(['not_started', 'checkpoint_conflict', 'decision_admission_conflict', 'finalize_conflict', 'invalid_decision'] as const)(
  'passes %s through one dispatch', async kind => {
    const result = { kind };
    const t = vi.spyOn(toolRuntime, 'runLeaseBoundedToolDecisions').mockResolvedValue(result);
    const d = vi.spyOn(decisionRuntime, 'runLeaseBoundedDecisions');
    expect(await runOneShotWorker(id, fixture(), tool)).toBe(result);
    expect(t).toHaveBeenCalledTimes(1);
    expect(d).not.toHaveBeenCalled();
  });

it('preserves an internal rejection without a fallback, public result or log', async () => {
  const deps = fixture();
  const error = new Error('private persistence rejection');
  deps.tryClaimRunLease.mockRejectedValueOnce(error);
  const log = vi.spyOn(console, 'error').mockImplementation(() => {});
  await expect(runOneShotWorker(id, deps, tool)).rejects.toBe(error);
  expect(deps.tryClaimRunLease).toHaveBeenCalledTimes(1);
  expect(deps.decide).not.toHaveBeenCalled();
  expect(deps.executor.execute).not.toHaveBeenCalled();
  expect(log).not.toHaveBeenCalled();
});

it('rejects unsafe inputs before either dispatch or any callback', async () => {
  const d = vi.spyOn(decisionRuntime, 'runLeaseBoundedDecisions');
  const t = vi.spyOn(toolRuntime, 'runLeaseBoundedToolDecisions');
  const deps = fixture();
  const trap = vi.fn((): never => { throw new Error('Unsafe access'); });
  const proxy = new Proxy({}, { get: trap, ownKeys: trap, getPrototypeOf: trap });
  const invalidOptions = [proxy, Object.create(tool), { ...tool, mode: 'other' }, { ...tool, ownerId: 'invalid' },
    { ...tool, [Symbol()]: 1 }, { ...tool, extra: true }, { ...tool, get mode() { return trap(); } },
    { ...tool, get then() { return trap(); } }, { ...tool, maxToolAttempts: { valueOf: trap } },
    ...[0, 301, 1.5].map(leaseSeconds => ({ ...tool, leaseSeconds })),
    ...[0, 6, '2'].map(maxDecisions => ({ ...tool, maxDecisions })),
    ...[-1, 2, '0'].map(maxToolAttempts => ({ ...tool, maxToolAttempts })),
    { ...decision, maxToolAttempts: 1 }, { ...budgets, mode: 'decision_only' }];
  for (const options of invalidOptions) await expect(runOneShotWorker(id, deps, options as never)).rejects.toThrow('Invalid one-shot worker input');
  for (const raw of [proxy, Object.create(deps), { ...deps, extra: 1 }, { ...deps, get decide() { return trap(); } },
    { ...deps, findRunById: null }, { ...deps, decide: new Proxy(trap, { apply: trap }) },
    { ...deps, executor: proxy }, { ...deps, executor: { get execute() { return trap(); } } }, decisionOnly(deps)]) {
    await expect(runOneShotWorker(id, raw as never, tool)).rejects.toThrow('Invalid one-shot worker input');
  }
  await expect(runOneShotWorker(id, deps as never, decision)).rejects.toThrow('Invalid one-shot worker input');
  await expect(runOneShotWorker('bad', deps, tool)).rejects.toThrow('Invalid one-shot worker input');
  for (const fn of [d, t, trap, ...Object.values({ ...deps, executor: deps.executor.execute })]) expect(fn).not.toHaveBeenCalled();
});

it.each(['decision_only', 'tool_enabled'] as const)('rejects a class callback before the %s claim', async mode => {
  const d = vi.spyOn(decisionRuntime, 'runLeaseBoundedDecisions');
  const t = vi.spyOn(toolRuntime, 'runLeaseBoundedToolDecisions');
  const handler = vi.fn();
  class Unsupported { constructor() { handler(); } }
  const deps = fixture();
  deps.tryClaimRunLease.mockResolvedValue(null);
  deps.executor.execute.mockImplementation(handler);
  const result = mode === 'decision_only'
    ? runOneShotWorker(id, { ...decisionOnly(deps), decide: Unsupported as never }, decision)
    : runOneShotWorker(id, { ...deps, executor: { execute: Unsupported as never } }, tool);
  await expect.soft(result).rejects.toBeInstanceOf(InvalidRunInputError);
  expect.soft(d).not.toHaveBeenCalled();
  expect.soft(t).not.toHaveBeenCalled();
  expect.soft(deps.tryClaimRunLease).not.toHaveBeenCalled();
  expect(deps.decide).not.toHaveBeenCalled();
  expect(deps.executor.execute).not.toHaveBeenCalled();
  expect(handler).not.toHaveBeenCalled();
});

it('checks every callback slot in both modes before dispatch', async () => {
  const d = vi.spyOn(decisionRuntime, 'runLeaseBoundedDecisions');
  const t = vi.spyOn(toolRuntime, 'runLeaseBoundedToolDecisions');
  const all = fixture();
  const common = decisionOnly(all);
  const touched = vi.fn((): never => { throw new Error('Unexpected candidate access'); });
  const candidate = class /* anonymous */ { constructor() { touched(); } };
  Object.defineProperty(candidate, 'toString', { get: touched });
  for (const key of Object.keys(common)) {
    await expect(runOneShotWorker(id, { ...common, [key]: candidate }, decision)).rejects.toBeInstanceOf(InvalidRunInputError);
  }
  for (const key of Object.keys(all)) {
    const value = key === 'executor' ? { execute: candidate } : candidate;
    await expect(runOneShotWorker(id, { ...all, [key]: value }, tool)).rejects.toBeInstanceOf(InvalidRunInputError);
  }
  for (const spy of [d, t, touched, ...Object.values(common), ...Object.values({ ...all, executor: all.executor.execute })]) {
    expect(spy).not.toHaveBeenCalled();
  }
});

it('rejects opaque functions, generators and proxies without observing candidate properties', async () => {
  const d = vi.spyOn(decisionRuntime, 'runLeaseBoundedDecisions');
  const deps = decisionOnly(fixture());
  const touched = vi.fn((): never => { throw new Error('Unexpected candidate access'); });
  const bound = (function ordinary() { touched(); }).bind(null);
  Object.defineProperties(bound, { name: { value: 'decide' }, toString: { get: touched } });
  const boundClass = (class Named { constructor() { touched(); } }).bind(null);
  Object.defineProperty(boundClass, 'toString', { value: () => 'function decide() {}' });
  const traps = { get: touched, getPrototypeOf: touched, apply: touched, construct: touched };
  const revoked = Proxy.revocable(() => touched(), traps);
  revoked.revoke();
  for (const candidate of [bound, boundClass, Math.abs, function* () { touched(); }, async function* () { touched(); },
    new Proxy(() => touched(), traps), revoked.proxy]) {
    await expect(runOneShotWorker(id, { ...deps, decide: candidate as never }, decision)).rejects.toBeInstanceOf(InvalidRunInputError);
  }
  for (const spy of [d, touched, ...Object.values(deps)]) expect(spy).not.toHaveBeenCalled();
});

it('executes inspectable callbacks including keyword and computed methods', async () => {
  const done = { kind: 'final', content: 'class [native code]' } as const;
  const methods = {
    class /* trivia before parameters */ () { return done; },
    async ['computed' + 'Name']() { return done; },
  };
  const destructured = ({ task }: { task: string }) => ({ ...done, content: task ? done.content : '' });
  const callbacks = [function ordinary() { return { kind: 'final', content: 'class [native code]' } as const; },
    async function asyncDecision() { return done; }, () => done, methods.class, methods.computedName!, destructured];
  const touched = vi.fn((): never => { throw new Error('Unexpected candidate access'); });
  for (const decide of callbacks) {
    Object.defineProperty(decide, 'toString', { get: touched });
    const deps = decisionOnly(fixture(2, 0));
    expect(await runOneShotWorker(id, { ...deps, decide }, decision)).toEqual({ kind: 'completed', content: done.content });
    expect(deps.tryClaimRunLease).toHaveBeenCalledTimes(1);
  }
  expect(touched).not.toHaveBeenCalled();
});

for (const mode of ['decision_only', 'tool_enabled'] as const) {
  it.each(['cancellation_observed', 'run_observation_conflict'] as const)(mode + ' forwards %s by identity', async kind => {
    const result = { kind };
    const d = vi.spyOn(decisionRuntime, 'runLeaseBoundedDecisions').mockResolvedValue(result);
    const t = vi.spyOn(toolRuntime, 'runLeaseBoundedToolDecisions').mockResolvedValue(result);
    const job = mode === 'decision_only' ? runOneShotWorker(id, decisionOnly(fixture(2, 0)), decision)
      : runOneShotWorker(id, fixture(), tool);
    expect(await job).toBe(result);
    expect(d).toHaveBeenCalledTimes(mode === 'decision_only' ? 1 : 0);
    expect(t).toHaveBeenCalledTimes(mode === 'tool_enabled' ? 1 : 0);
  });

  for (const boundary of mode === 'tool_enabled' ? [0, 1, 2, 3, 4] : [0, 1, 2]) {
    const cases = ['cancelled', 'missing', 'malformed', 'other terminal', 'wrong Run', 'reject', 'throw',
      'thenable', 'promise proxy', 'own then', 'own constructor'];
    if (boundary > 0) cases.push('changed identity');
    it.each(cases)(mode + ' R' + boundary + ' stops at %s', async failure => {
      const deps = fixture(2, mode === 'decision_only' ? 0 : 1);
      const only = decisionOnly(deps);
      deps.decide.mockReturnValue(request);
      let reads = 0;
      const error = Error('private observation failure');
      const unsafe = vi.fn((): never => { throw error; });
      // Mock call tracking inspects returned Promises. Hand the value directly to the Runtime.
      const findRunById: Dependencies['findRunById'] = () => {
        if (reads++ < boundary) return Promise.resolve(run);
        switch (failure) {
          case 'cancelled': return Promise.resolve({ ...run, status: 'cancelled' });
          case 'missing': return Promise.resolve(null);
          case 'malformed': return Promise.resolve({ ...run, privateField: true });
          case 'other terminal': return Promise.resolve({ ...run, status: 'completed' });
          case 'wrong Run': return Promise.resolve({ ...run, status: 'cancelled', id: ownerId });
          case 'changed identity': return Promise.resolve({ ...run, status: 'cancelled', task: 'different' });
          case 'reject': return Promise.reject(error);
          case 'throw': throw error;
          case 'thenable': return { get then() { return unsafe(); } } as never;
          case 'promise proxy': return new Proxy(Promise.resolve(run), { get: unsafe, getPrototypeOf: unsafe });
          case 'own then': return Object.defineProperty(Promise.resolve(run), 'then', { get: unsafe });
          case 'own constructor': return Object.defineProperty(Promise.resolve(run), 'constructor', { get: unsafe });
          default: throw Error('Unknown test case');
        }
      };
      const job = mode === 'decision_only' ? runOneShotWorker(id, { ...only, findRunById }, decision) :
        runOneShotWorker(id, { ...deps, findRunById }, tool);
      if (failure === 'reject' || failure === 'throw') await expect(job).rejects.toBe(error);
      else if (['thenable', 'promise proxy', 'own then', 'own constructor'].includes(failure)) {
        await expect(job).rejects.toThrow(/^Invalid persistence response$/);
      } else {
        const kind = failure === 'cancelled' ? 'cancellation_observed' :
          boundary === 0 ? 'decision_admission_conflict' : 'run_observation_conflict';
        await expect(job).resolves.toStrictEqual({ kind });
      }
      expect(unsafe).not.toHaveBeenCalled();
      expect(reads).toBe(boundary + 1);
      expect(deps.tryReserveDecision).toHaveBeenCalledTimes(boundary >= 1 ? 1 : 0);
      expect((mode === 'decision_only' ? only : deps).decide).toHaveBeenCalledTimes(boundary >= 2 ? 1 : 0);
      expect(deps.tryReserveToolAttempt).toHaveBeenCalledTimes(boundary >= 3 ? 1 : 0);
      expect(deps.executor.execute).toHaveBeenCalledTimes(boundary === 4 ? 1 : 0);
      for (const write of [deps.tryFinalizeWithStepWithLease, deps.tryConfirmCommittedStep,
        deps.appendToolSucceededStepWithLease, deps.appendContinuedStepWithLease]) expect(write).not.toHaveBeenCalled();
    });
  }
}

describe('P4-D Host execution budgets', () => {
  const limits = { kind: 'limits', maxDecisions: 2, maxToolAttempts: 0 } as const;
  const full = { ...limits, maxDecisions: 5, maxToolAttempts: 1 } as const;

  function hostileInputs() {
    const hook = vi.fn((): never => { throw new Error('Unexpected input hook'); });
    const proxy = new Proxy({}, { get: hook, ownKeys: hook, getPrototypeOf: hook, getOwnPropertyDescriptor: hook });
    const revoked = Proxy.revocable({}, {});
    revoked.revoke();
    const numbers = [1.5, NaN, Infinity, -Infinity, '1', true, null, undefined, 1n, new Number(1),
      { valueOf: hook, toJSON: hook, [Symbol.toPrimitive]: hook }];
    function records(fields: object) {
      return [null, proxy, revoked.proxy, Object.create(fields), Object.assign([], fields),
        Object.assign(new class {}(), fields), Object.assign(Object.setPrototypeOf(new Number(1), null), fields),
        { ...fields, [Symbol()]: 1 }, { ...fields, toJSON: hook },
        Object.defineProperty({ ...fields }, 'extra', { value: 1 }),
        ...Object.keys(fields).flatMap(key => [
          Object.defineProperty({ ...fields }, key, { enumerable: false }),
          Object.defineProperty({ ...fields }, key, { get: hook }),
        ])];
    }
    return { hook, proxy, numbers, records };
  }

  it('rejects invalid policies synchronously without inspecting hooks or disclosing input', () => {
    const { hook, numbers, records } = hostileInputs();
    const deny = { kind: 'deny_all' };
    const invalid = [...records(deny), ...records(limits), {}, { kind: 'private' }, { ...deny, maxDecisions: 1 },
      { ...limits, kind: 'deny_all' }, { kind: 'limits' }, { kind: 'limits', maxDecisions: 2 },
      { kind: 'limits', maxToolAttempts: 0 }, { ...limits, mode: 'tool_enabled' }, { ...limits, runId: id },
      ...[...numbers, 0, -1, 6].map(maxDecisions => ({ ...limits, maxDecisions })),
      ...[...numbers, -1, 2].map(maxToolAttempts => ({ ...limits, maxToolAttempts }))];
    for (const policy of invalid) {
      let error: unknown;
      try { createBudgetedOneShotWorker(policy as never); } catch (caught) { error = caught; }
      expect(error).toBeInstanceOf(InvalidRunInputError);
      expect((error as Error).message).toBe('Invalid execution budget policy');
      expect(error).not.toHaveProperty('cause');
    }
    expect(hook).not.toHaveBeenCalled();
  });

  it('resolves missing and denied policy before reading any input, even for an omitted JS argument', async () => {
    const { hook, proxy } = hostileInputs();
    const dispatch = vi.spyOn(worker, 'runOneShotWorker');
    const deny = { kind: 'deny_all' } as const;
    const denied = createBudgetedOneShotWorker(deny);
    Object.assign(deny, full);
    const missing = createBudgetedOneShotWorker(undefined);
    const omitted = Reflect.apply(createBudgetedOneShotWorker, undefined, []);
    for (const [invoke, reason] of [[missing, 'missing_policy'], [omitted, 'missing_policy'], [denied, 'host_denied']] as const) {
      const result = { kind: 'execution_budget_denied', reason };
      const getter = { ...tool, get mode() { return hook(); } };
      await expect(invoke('bad', proxy as never, getter)).resolves.toStrictEqual(result);
      await expect(invoke(id, proxy as never, proxy as never)).resolves.toStrictEqual(result);
      await expect(invoke(id, proxy as never, tool)).resolves.toStrictEqual(result);
    }
    expect(dispatch).not.toHaveBeenCalled();
    expect(hook).not.toHaveBeenCalled();
  });

  it('rejects invalid requests before Host limits or dependencies with the same async Worker error', async () => {
    const { hook, numbers, records, proxy } = hostileInputs();
    const invoke = createBudgetedOneShotWorker(limits);
    const dispatch = vi.spyOn(worker, 'runOneShotWorker');
    const { mode, ...missingMode } = tool;
    const invalid = [...records(tool), undefined, missingMode, { ...tool, mode: 'unknown' }, { ...tool, ownerId: 'bad' },
      { ...tool, ownerId: proxy }, { ...tool, policy: full }, { ...tool, permit: hook }, { ...decision, maxToolAttempts: 1 },
      ...[...numbers, 0, 301].map(leaseSeconds => ({ ...tool, leaseSeconds })),
      ...[...numbers, -1, 0, 6].map(maxDecisions => ({ ...tool, maxDecisions })),
      ...[...numbers, -1, 2].map(maxToolAttempts => ({ ...tool, maxToolAttempts }))];
    const calls = [...invalid.map(value => [id, value]), ['bad', tool], [id + ' ', tool], [proxy, tool]];
    for (const [rawId, raw] of calls) {
      const job = invoke(rawId as never, proxy as never, raw as never);
      await expect(job).rejects.toBeInstanceOf(InvalidRunInputError);
      await expect(job).rejects.toThrow(/^Invalid one-shot worker input$/);
    }
    expect(dispatch).not.toHaveBeenCalled();
    expect(hook).not.toHaveBeenCalled();
  });

  it('rejects either or both excesses before deps, execution, preflight or Grant use', async () => {
    const policy = { ...limits };
    const invoke = createBudgetedOneShotWorker(policy);
    Object.assign(policy, full);
    const scope = { runId: id, toolName: request.toolName, arguments: request.arguments };
    const auth = createToolAuthorizationPolicy([{ ...scope, effect: 'approval_required' }]);
    const grant = grants.createToolApprovalGrant(auth, { ...scope, kind: 'pending_authorization' }, 300);
    const permit = vi.fn(grants.createToolApprovalPermit(auth, grant));
    const registry = createToolRegistry([{ name: 'echo', inputSchema: z.strictObject({ message: z.string() }) }]);
    const lookup = vi.fn(registry.lookup);
    const handler = vi.fn(() => ({}));
    const deps = fixture();
    deps.executor.execute.mockImplementation(createInMemoryToolExecutor({
      registry: { ...registry, lookup }, handlers: [{ name: 'echo', handle: handler }], permitExecution: permit,
    }).execute);
    lookup.mockClear();
    const dispatch = vi.spyOn(worker, 'runOneShotWorker');
    const prepare = vi.spyOn(preflight, 'prepareToolDispatch');
    const inspect = vi.spyOn(grants, 'inspectToolApprovalGrant');
    const revoke = vi.spyOn(grants, 'revokeToolApprovalGrant');
    const { proxy, hook } = hostileInputs();
    for (const [maxDecisions, maxToolAttempts] of [[3, 0], [2, 1], [3, 1]] as const) {
      const options = { ...tool, maxDecisions, maxToolAttempts };
      for (const input of [deps, proxy as never]) {
        await expect(invoke(id, input, options)).resolves.toStrictEqual({ kind: 'execution_budget_denied', reason: 'exceeds_policy' });
      }
    }
    const { executor, ...callbacks } = deps;
    for (const fn of [dispatch, ...Object.values(callbacks), executor.execute, prepare, lookup, permit, handler, inspect, revoke, hook]) {
      expect(fn).not.toHaveBeenCalled();
    }
    expect(grants.inspectToolApprovalGrant(grant).kind).toBe('active');
  });

  it.each([
    [1, 0, 1], [5, 1, 300], [2, 0, 30], [2, -0, 1],
  ] as const)('delegates exactly %i/%i with Lease %i using a fresh snapshot and unchanged deps', async (maxDecisions, maxToolAttempts, leaseSeconds) => {
    const result = { kind: 'not_started' } as const;
    const dispatch = vi.spyOn(worker, 'runOneShotWorker').mockResolvedValue(result);
    const policy = { ...full, maxDecisions: maxDecisions === 2 ? 3 : maxDecisions };
    const invoke = createBudgetedOneShotWorker(Object.assign(Object.create(null), policy));
    const options = Object.assign(Object.create(null), tool, { ownerId: ownerId.toUpperCase(), leaseSeconds, maxDecisions, maxToolAttempts });
    const deps = fixture();
    const pending = invoke(id.toUpperCase(), deps, options);
    expect(dispatch).toHaveBeenCalledTimes(1);
    const [runId, actualDeps, snapshot] = dispatch.mock.calls[0]!;
    expect(runId).toBe(id);
    expect(actualDeps).toBe(deps);
    expect(snapshot).not.toBe(options);
    expect(snapshot).toStrictEqual({ ...tool, ownerId, maxDecisions, maxToolAttempts, leaseSeconds });
    expect(Object.is(snapshot.maxToolAttempts, maxToolAttempts)).toBe(true);
    expect(await pending).toBe(result);
    expect(dispatch).toHaveBeenCalledTimes(1);
  });

  it.each(['cancellation_observed', 'run_observation_conflict', 'checkpoint_conflict', 'not_started'] as const)(
    'preserves %s by identity and never retries a rejected call', async kind => {
      const result = { kind };
      const reason = new Error('lost ACK');
      const dispatch = vi.spyOn(worker, 'runOneShotWorker').mockResolvedValueOnce(result).mockRejectedValueOnce(reason);
      const invoke = createBudgetedOneShotWorker(limits);
      const deps = decisionOnly(fixture(2, 0));
      await expect(invoke(id, deps, decision)).resolves.toBe(result);
      expect(dispatch).toHaveBeenCalledTimes(1);
      await expect(invoke(id, deps, decision)).rejects.toBe(reason);
      expect(dispatch).toHaveBeenCalledTimes(2);
    });

  it.each(['decision_only', 'tool_enabled'] as const)('enters only the selected %s path for a first final', async mode => {
    const invoke = createBudgetedOneShotWorker({ ...limits, maxToolAttempts: -0 });
    const dispatch = vi.spyOn(worker, 'runOneShotWorker');
    const d = vi.spyOn(decisionRuntime, 'runLeaseBoundedDecisions');
    const t = vi.spyOn(toolRuntime, 'runLeaseBoundedToolDecisions');
    const deps = fixture(2, 0);
    const only = decisionOnly(deps);
    deps.decide.mockReturnValue({ kind: 'final', content: 'done' });
    const result = mode === 'decision_only' ? await invoke(id, only, decision)
      : await invoke(id, deps, { ...tool, maxToolAttempts: 0 });
    expect(result).toStrictEqual({ kind: 'completed', content: 'done' });
    expect(dispatch).toHaveBeenCalledTimes(1);
    expect(d).toHaveBeenCalledTimes(mode === 'decision_only' ? 1 : 0);
    expect(t).toHaveBeenCalledTimes(mode === 'tool_enabled' ? 1 : 0);
    for (const fn of [deps.tryClaimRunLease, deps.initializeProgress, deps.tryReserveDecision,
      mode === 'decision_only' ? only.decide : deps.decide]) expect(fn).toHaveBeenCalledTimes(1);
    expect(deps.tryReserveToolAttempt).not.toHaveBeenCalled();
    expect(deps.executor.execute).not.toHaveBeenCalled();
  });

  it('captures limits and request before Claim ACK and preserves the executor receiver', async () => {
    const policy = { ...full };
    const invoke = createBudgetedOneShotWorker(policy);
    Object.assign(policy, { kind: 'deny_all', maxDecisions: 1, maxToolAttempts: 0 });
    const options = { ...tool, ownerId: ownerId.toUpperCase() };
    const deps = fixture();
    let release!: (claim: typeof handle) => void;
    deps.tryClaimRunLease.mockReturnValueOnce(new Promise<typeof handle>(resolve => { release = resolve; }));
    deps.decide.mockReturnValueOnce(request).mockReturnValueOnce({ kind: 'final', content: 'done' });
    const method = deps.executor.execute;
    const pending = invoke(id.toUpperCase(), deps, options);
    expect(deps.tryClaimRunLease).toHaveBeenCalledExactlyOnceWith(id, { ownerId, leaseSeconds: 30 });
    expect(deps.initializeProgress).not.toHaveBeenCalled();
    Object.assign(options, { mode: 'decision_only', ownerId: randomUUID(), leaseSeconds: 1, maxDecisions: 1, maxToolAttempts: 0 });
    deps.executor.execute = vi.fn();
    release(handle);
    await expect(pending).resolves.toStrictEqual({ kind: 'completed', content: 'done' });
    expect(deps.initializeProgress).toHaveBeenCalledExactlyOnceWith(id, { ownerId, leaseToken: token },
      { maxDecisions: 2, maxToolAttempts: 1 });
    expect(method).toHaveBeenCalledTimes(1);
    expect(method.mock.contexts[0]).toBe(deps.executor);
    expect(deps.executor.execute).not.toHaveBeenCalled();
  });

  it('leaves bad callbacks and missing Tool deps at Tool 0 to the Worker before Claim', async () => {
    const invoke = createBudgetedOneShotWorker(limits);
    const dispatch = vi.spyOn(worker, 'runOneShotWorker');
    const d = vi.spyOn(decisionRuntime, 'runLeaseBoundedDecisions');
    const t = vi.spyOn(toolRuntime, 'runLeaseBoundedToolDecisions');
    const deps = fixture();
    const { hook } = hostileInputs();
    for (const input of [decisionOnly(deps), { ...deps, executor: { get execute() { return hook(); } } },
      ...[class {}, function* () {}, async function* () {}, Math.max, hook.bind(null), new Proxy(hook, { apply: hook })]
        .map(decide => ({ ...deps, decide }))]) {
      dispatch.mockClear();
      await expect(invoke(id, input as never, { ...tool, maxToolAttempts: 0 })).rejects.toThrow(/^Invalid one-shot worker input$/);
      expect(dispatch).toHaveBeenCalledTimes(1);
    }
    for (const fn of [d, t, deps.tryClaimRunLease, hook]) expect(fn).not.toHaveBeenCalled();
  });

  it('keeps the native persistence Promise check and passes DB rejection through once', async () => {
    const invoke = createBudgetedOneShotWorker(full);
    const deps = fixture();
    const { hook } = hostileInputs();
    const findRunById = () => ({ get then() { return hook(); } } as never);
    await expect(invoke(id, { ...deps, findRunById }, tool)).rejects.toThrow(/^Invalid persistence response$/);
    const reason = new Error('DB unavailable');
    deps.tryClaimRunLease.mockRejectedValueOnce(reason);
    await expect(invoke(id, deps, tool)).rejects.toBe(reason);
    expect(deps.tryClaimRunLease).toHaveBeenCalledTimes(2);
    expect(hook).not.toHaveBeenCalled();
    expect(deps.decide).not.toHaveBeenCalled();
  });

  it.each([
    [1, 1, 'decision_limit_exceeded'], [1, 0, 'decision_limit_exceeded'], [2, 0, 'tool_execution_limit_exceeded'],
  ] as const)('preserves slot precedence for Tool requests at %i/%i', async (maxDecisions, maxToolAttempts, kind) => {
    const deps = fixture(maxDecisions, maxToolAttempts);
    deps.decide.mockReturnValue(request);
    const invoke = createBudgetedOneShotWorker(full);
    await expect(invoke(id, deps, { ...tool, maxDecisions, maxToolAttempts })).resolves.toStrictEqual({ kind });
    expect(deps.decide).toHaveBeenCalledTimes(1);
    expect(deps.tryReserveToolAttempt).not.toHaveBeenCalled();
    expect(deps.executor.execute).not.toHaveBeenCalled();
  });

  it('keeps unsupported_tool_request in decision-only mode', async () => {
    const deps = decisionOnly(fixture(2, 0));
    deps.decide.mockReturnValue(request);
    await expect(createBudgetedOneShotWorker(full)(id, deps, decision)).resolves.toStrictEqual({ kind: 'unsupported_tool_request' });
  });

  it.each(['completed', 'invalid_decision', 'decision_source_error', 'cancellation_observed'] as const)(
    'keeps %s ahead of last-slot budget outcomes', async kind => {
      const deps = fixture(1, 0);
      if (kind === 'completed') deps.decide.mockReturnValue({ kind: 'final', content: 'done' });
      if (kind === 'invalid_decision') deps.decide.mockReturnValue({});
      if (kind === 'decision_source_error') deps.decide.mockImplementation(() => { throw new Error('source'); });
      if (kind === 'cancellation_observed') {
        deps.decide.mockReturnValue(request);
        deps.findRunById.mockResolvedValueOnce(run).mockResolvedValueOnce(run).mockResolvedValueOnce({ ...run, status: 'cancelled' });
      }
      const result = await createBudgetedOneShotWorker(full)(id, deps, { ...tool, maxDecisions: 1, maxToolAttempts: 0 });
      expect(result.kind).toBe(kind);
      expect(deps.tryReserveDecision).toHaveBeenCalledTimes(1);
      expect(deps.decide).toHaveBeenCalledTimes(1);
      expect(deps.tryReserveToolAttempt).not.toHaveBeenCalled();
      expect(deps.executor.execute).not.toHaveBeenCalled();
      expect(deps.tryFinalizeWithStepWithLease).toHaveBeenCalledTimes(kind === 'cancellation_observed' ? 0 : 1);
    });
});
