import { expect, it, vi } from 'vitest';
import { classifyLeaseRunObservation as classify } from '../src/runtime/lease-run-observation.js';

const id = '10000000-00aa-4000-8000-000000000001';
const row = () => ({ id, task: '  task  ', status: 'running', createdAt: new Date(123) });
const conflict = { kind: 'run_observation_conflict' };

it('pins a frozen primitive snapshot and requires exact task and millisecond time even on cancellation', () => {
  const raw = row();
  const result = classify(raw, id);
  expect(result).toStrictEqual({ kind: 'running', identity: { task: '  task  ', createdAtMs: 123 } });
  if (result.kind !== 'running') throw Error('Missing snapshot');
  expect(Object.isFrozen(result.identity)).toBe(true);
  const cancelled = { ...row(), status: 'cancelled' };
  expect(classify(cancelled, id)).toStrictEqual({ kind: 'cancellation_observed' });
  expect(classify(cancelled, id, result.identity)).toStrictEqual({ kind: 'cancellation_observed' });
  raw.task = 'task';
  raw.createdAt.setTime(124);
  expect(result.identity).toStrictEqual({ task: '  task  ', createdAtMs: 123 });
  expect(classify({ ...cancelled, task: raw.task }, id, result.identity)).toStrictEqual(conflict);
  expect(classify({ ...cancelled, createdAt: raw.createdAt }, id, result.identity)).toStrictEqual(conflict);
});

const trap = vi.fn((): never => { throw Error('private'); });
const raw = { ...row(), status: 'cancelled' };
it.each([
  null, 12, [], Object.create(raw), { ...raw, id: id.toUpperCase() }, { ...raw, id: id.replace(/1$/, '2') },
  { ...raw, task: '  ' }, { ...raw, task: { toString: trap } }, { ...raw, createdAt: new Date(NaN) },
  { ...raw, createdAt: { getTime: trap } }, { ...raw, createdAt: new Proxy(new Date(), { get: trap }) },
  ...['queued', 'completed', 'failed', 'unknown'].map(status => ({ ...raw, status })),
  { ...raw, reason: 'private' }, { ...raw, [Symbol()]: true }, Object.defineProperty({ ...raw }, 'task', { enumerable: false }),
  { ...raw, get task() { return trap(); } }, { ...raw, set status(_: string) { trap(); } },
].map(value => [value] as const))('rejects invalid row %# with a fixed result', value => {
  expect(classify(value, id)).toStrictEqual(conflict);
  expect(trap).not.toHaveBeenCalled();
});

it('rejects a Proxy without reflection and uses the Date intrinsic on a genuine date', () => {
  expect(classify(new Proxy(raw, { get: trap, getPrototypeOf: trap, ownKeys: trap, getOwnPropertyDescriptor: trap }), id))
    .toStrictEqual(conflict);
  expect(classify({ ...raw, id: id.toUpperCase() }, id.toUpperCase())).toStrictEqual(conflict);
  expect(classify({ ...raw, createdAt: Object.assign(new Date(123), { getTime: trap, valueOf: trap }) }, id))
    .toStrictEqual({ kind: 'cancellation_observed' });
  expect(trap).not.toHaveBeenCalled();
});
