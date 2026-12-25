import { InvalidRunInputError, runIdSchema } from '@axiom/contracts';
import type { Pool } from 'pg';
import { decodeRecovery, recoveryFrom, recoverySelect } from './run-recovery-projection.js';

const inspectionSql = recoverySelect + recoveryFrom;
const invalidRow = () => new Error('Invalid recovery observation');
export type RecoveryInspection = { category: 'missing_run' } | ReturnType<typeof decodeRecovery>;

// Pool.query owns checkout/release; a transaction owner may also supply its own client.
export function createRunRecoveryInspectionRepository(db: Pick<Pool, 'query'>) {
  return {
    async inspectRunRecovery(runId: string): Promise<RecoveryInspection> {
      if (typeof runId !== 'string' || runId.length !== 36 || !runIdSchema.safeParse(runId).success) {
        throw new InvalidRunInputError('Invalid recovery Run ID');
      }
      const id = runId.toLowerCase();
      let result;
      try { result = await db.query(inspectionSql, [id]); }
      catch { throw new Error('Recovery inspection query failed'); }
      try {
        if (result.command !== 'SELECT' || !Array.isArray(result.rows) || result.rowCount !== result.rows.length || result.rowCount > 1) throw invalidRow();
        if (result.rowCount === 0) return { category: 'missing_run' };
        return decodeRecovery(result.rows[0], id);
      } catch { throw invalidRow(); }
    },
  };
}
