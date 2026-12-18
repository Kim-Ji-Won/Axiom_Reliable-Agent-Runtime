import { InvalidRunInputError } from '@axiom/contracts';
import type { LeaseDecisionDependencies, LeaseDecisionResult } from './run-lease-bounded-decisions.js';
import type { LeaseToolDependencies, LeaseToolResult } from './run-lease-bounded-tool-decisions.js';
import { captureOneShotWorkerRequest, isExactWorkerRecord, runOneShotWorker,
  type OneShotWorkerOptions } from './run-one-shot-worker.js';

export type ExecutionBudgetPolicy =
  | Readonly<{ kind: 'deny_all' }>
  | Readonly<{ kind: 'limits'; maxDecisions: number; maxToolAttempts: 0 | 1 }>;

export type BudgetDenied = Readonly<{
  kind: 'execution_budget_denied';
  reason: 'missing_policy' | 'host_denied' | 'exceeds_policy';
}>;

function denied(reason: BudgetDenied['reason']): BudgetDenied {
  return Object.freeze({ kind: 'execution_budget_denied', reason });
}

function capturePolicy(policy: ExecutionBudgetPolicy | undefined) {
  if (policy === undefined) return denied('missing_policy');
  if (isExactWorkerRecord(policy, ['kind']) && policy.kind === 'deny_all') return denied('host_denied');
  if (!isExactWorkerRecord(policy, ['kind', 'maxDecisions', 'maxToolAttempts']) || policy.kind !== 'limits' ||
      !Number.isInteger(policy.maxDecisions) || policy.maxDecisions < 1 || policy.maxDecisions > 5 ||
      (policy.maxToolAttempts !== 0 && policy.maxToolAttempts !== 1)) {
    throw new InvalidRunInputError('Invalid execution budget policy');
  }
  const { kind, maxDecisions, maxToolAttempts } = policy;
  return Object.freeze({ kind, maxDecisions, maxToolAttempts });
}

export function createBudgetedOneShotWorker(policy: ExecutionBudgetPolicy | undefined) {
  const budget = capturePolicy(policy);

  function run(id: string, dependencies: LeaseDecisionDependencies,
    request: Extract<OneShotWorkerOptions, { mode: 'decision_only' }>): Promise<LeaseDecisionResult | BudgetDenied>;
  function run(id: string, dependencies: LeaseToolDependencies,
    request: Extract<OneShotWorkerOptions, { mode: 'tool_enabled' }>): Promise<LeaseToolResult | BudgetDenied>;
  async function run(id: string, dependencies: LeaseDecisionDependencies | LeaseToolDependencies,
    request: OneShotWorkerOptions): Promise<LeaseDecisionResult | LeaseToolResult | BudgetDenied> {
    if (budget.kind === 'execution_budget_denied') return budget;

    const { runId, options } = captureOneShotWorkerRequest(id, request);
    if (options.maxDecisions > budget.maxDecisions || options.maxToolAttempts > budget.maxToolAttempts) {
      return denied('exceeds_policy');
    }

    // The overloads pair each mode with its dependencies. Only the Worker inspects them.
    if (options.mode === 'decision_only') {
      return runOneShotWorker(runId, dependencies as LeaseDecisionDependencies, options);
    }
    return runOneShotWorker(runId, dependencies as LeaseToolDependencies, options);
  }

  return run;
}

export type BudgetedOneShotWorker = ReturnType<typeof createBudgetedOneShotWorker>;
