import type { CronServiceState } from "./state.js";

const storeLocks = new Map<string, Promise<void>>();

/**
 * Per-job execution locks to prevent concurrent execution of the same job.
 * This prevents race conditions where the same job might be triggered by
 * multiple paths (timer, run command, missed jobs) simultaneously.
 * See: https://github.com/openclaw/openclaw/issues/18875
 */
const jobExecutionLocks = new Map<string, Promise<void>>();

const resolveChain = (promise: Promise<unknown>) =>
  promise.then(
    () => undefined,
    () => undefined,
  );

export async function locked<T>(state: CronServiceState, fn: () => Promise<T>): Promise<T> {
  const storePath = state.deps.storePath;
  const storeOp = storeLocks.get(storePath) ?? Promise.resolve();
  const next = Promise.all([resolveChain(state.op), resolveChain(storeOp)]).then(fn);

  // Keep the chain alive even when the operation fails.
  const keepAlive = resolveChain(next);
  state.op = keepAlive;
  storeLocks.set(storePath, keepAlive);

  return (await next) as T;
}

/**
 * Acquire a per-job execution lock before running a job. This prevents the
 * race condition where multiple concurrent paths (timer tick, run command,
 * missed jobs recovery) could trigger the same job simultaneously.
 *
 * The lock is released when the returned function is called.
 *
 * Returns `null` if the job is already being executed (lock not acquired).
 * See: https://github.com/openclaw/openclaw/issues/18875
 */
export function acquireJobLock(jobId: string): { release: () => void } | null {
  const existing = jobExecutionLocks.get(jobId);
  if (existing) {
    // Job is already being executed
    return null;
  }

  let releaseResolve: () => void;
  const lockPromise = new Promise<void>((resolve) => {
    releaseResolve = resolve;
  });

  jobExecutionLocks.set(jobId, lockPromise);

  return {
    release: () => {
      releaseResolve();
      jobExecutionLocks.delete(jobId);
    },
  };
}

/**
 * Check if a job execution lock is currently held.
 */
export function isJobLocked(jobId: string): boolean {
  return jobExecutionLocks.has(jobId);
}
