import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { CronService } from "./service.js";
import { acquireJobLock, isJobLocked } from "./service/locked.js";
import type { CronJob } from "./types.js";

/**
 * Tests for #18875: Cron spawns duplicate isolated sessions for single job trigger
 *
 * This tests the per-job execution mutex that prevents race conditions where
 * multiple paths (timer, run command, missed jobs) could trigger the same job
 * simultaneously.
 */

const noopLogger = {
  info: vi.fn(),
  warn: vi.fn(),
  error: vi.fn(),
  debug: vi.fn(),
  trace: vi.fn(),
};

let fixtureRoot = "";
let fixtureCount = 0;

async function makeStorePath() {
  const dir = path.join(fixtureRoot, `case-${fixtureCount++}`);
  await fs.mkdir(dir, { recursive: true });
  const storePath = path.join(dir, "jobs.json");
  return { storePath };
}

function createDueJob(params: { id: string; nowMs: number }): CronJob {
  return {
    id: params.id,
    name: `job-${params.id}`,
    enabled: true,
    deleteAfterRun: false,
    createdAtMs: params.nowMs - 3600_000,
    updatedAtMs: params.nowMs - 3600_000,
    schedule: { kind: "every", everyMs: 60_000, anchorMs: params.nowMs - 60_000 },
    sessionTarget: "isolated",
    wakeMode: "next-heartbeat",
    payload: { kind: "agentTurn", message: "test" },
    delivery: { mode: "none" },
    state: { nextRunAtMs: params.nowMs - 1000 }, // Due 1 second ago
  };
}

describe("#18875: Job execution mutex", () => {
  beforeAll(async () => {
    fixtureRoot = await fs.mkdtemp(path.join(os.tmpdir(), "cron-mutex-"));
  });

  beforeEach(() => {
    vi.useFakeTimers();
    vi.setSystemTime(new Date("2026-02-06T10:00:00.000Z"));
  });

  afterAll(async () => {
    await fs.rm(fixtureRoot, { recursive: true, force: true });
  });

  afterEach(() => {
    vi.useRealTimers();
    vi.clearAllMocks();
  });

  describe("acquireJobLock", () => {
    it("returns lock object on first acquisition", () => {
      const lock = acquireJobLock("test-job-1");
      expect(lock).not.toBeNull();
      expect(lock).toHaveProperty("release");
      lock!.release();
    });

    it("returns null when job is already locked", () => {
      const lock1 = acquireJobLock("test-job-2");
      expect(lock1).not.toBeNull();

      const lock2 = acquireJobLock("test-job-2");
      expect(lock2).toBeNull();

      lock1!.release();
    });

    it("allows reacquisition after release", () => {
      const lock1 = acquireJobLock("test-job-3");
      expect(lock1).not.toBeNull();
      lock1!.release();

      const lock2 = acquireJobLock("test-job-3");
      expect(lock2).not.toBeNull();
      lock2!.release();
    });

    it("independent jobs have independent locks", () => {
      const lockA = acquireJobLock("job-a");
      const lockB = acquireJobLock("job-b");

      expect(lockA).not.toBeNull();
      expect(lockB).not.toBeNull();

      lockA!.release();
      lockB!.release();
    });
  });

  describe("isJobLocked", () => {
    it("returns false when job is not locked", () => {
      expect(isJobLocked("unlocked-job")).toBe(false);
    });

    it("returns true when job is locked", () => {
      const lock = acquireJobLock("locked-job");
      expect(isJobLocked("locked-job")).toBe(true);
      lock!.release();
    });

    it("returns false after lock is released", () => {
      const lock = acquireJobLock("released-job");
      lock!.release();
      expect(isJobLocked("released-job")).toBe(false);
    });
  });

  describe("CronService execution mutex", () => {
    it("prevents concurrent execution of the same job", async () => {
      const store = await makeStorePath();
      const nowMs = Date.now();
      let concurrentExecutions = 0;
      let maxConcurrent = 0;

      const runIsolatedAgentJob = vi.fn().mockImplementation(async () => {
        concurrentExecutions++;
        maxConcurrent = Math.max(maxConcurrent, concurrentExecutions);

        // Simulate job taking some time
        await new Promise((resolve) => setTimeout(resolve, 100));

        concurrentExecutions--;
        return { status: "ok", summary: "ok" };
      });

      const job = createDueJob({ id: "concurrent-test", nowMs });
      await fs.writeFile(store.storePath, JSON.stringify({ jobs: [job] }), "utf-8");

      const cron = new CronService({
        cronEnabled: true,
        storePath: store.storePath,
        log: noopLogger,
        enqueueSystemEvent: vi.fn(),
        requestHeartbeatNow: vi.fn(),
        runIsolatedAgentJob,
      });

      await cron.start();

      // Try to run the same job multiple times concurrently via the run command
      const results = await Promise.all([
        cron.run("concurrent-test", "force"),
        cron.run("concurrent-test", "force"),
        cron.run("concurrent-test", "force"),
      ]);

      // Advance timers to let the job complete
      await vi.advanceTimersByTimeAsync(200);

      // Verify concurrent execution was limited
      expect(results.length).toBe(3);
      // At most one execution should succeed at a time
      expect(maxConcurrent).toBeLessThanOrEqual(1);
    });

    it("logs when skipping due to mutex", async () => {
      const store = await makeStorePath();
      const nowMs = Date.now();
      const logDebug = vi.fn();

      // Create a slow job
      const runIsolatedAgentJob = vi.fn().mockImplementation(async () => {
        await new Promise((resolve) => setTimeout(resolve, 500));
        return { status: "ok", summary: "ok" };
      });

      const job = createDueJob({ id: "log-test", nowMs });
      await fs.writeFile(store.storePath, JSON.stringify({ jobs: [job] }), "utf-8");

      const cron = new CronService({
        cronEnabled: true,
        storePath: store.storePath,
        log: { ...noopLogger, debug: logDebug },
        enqueueSystemEvent: vi.fn(),
        requestHeartbeatNow: vi.fn(),
        runIsolatedAgentJob,
      });

      await cron.start();

      // Start first execution
      const run1Promise = cron.run("log-test", "force");

      // Advance a bit then try another
      await vi.advanceTimersByTimeAsync(10);
      await cron.run("log-test", "force");

      // Advance to complete
      await vi.advanceTimersByTimeAsync(600);
      await run1Promise;

      // Check if debug log was called about mutex
      const mutexLogCall = logDebug.mock.calls.find(
        (call) => typeof call[1] === "string" && call[1].includes("mutex held"),
      );
      expect(mutexLogCall).toBeDefined();
    });
  });
});
