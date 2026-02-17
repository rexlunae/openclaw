import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { CronService } from "./service.js";
import type { CronEvent } from "./service/state.js";
import type { CronJob } from "./types.js";

/**
 * Tests for #18880: Deleted cron job continues sending completion notifications
 *
 * When a cron job is deleted while still running, its completion notifications
 * should be suppressed to prevent stale/orphan notifications.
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

function createDueIsolatedJob(params: { id: string; nowMs: number }): CronJob {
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
    state: { nextRunAtMs: params.nowMs - 1000 },
  };
}

describe("#18880: Suppress notifications for deleted jobs", () => {
  beforeAll(async () => {
    fixtureRoot = await fs.mkdtemp(path.join(os.tmpdir(), "cron-delete-notify-"));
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

  it("suppresses finished event when job is deleted during execution", async () => {
    const store = await makeStorePath();
    const nowMs = Date.now();
    const events: CronEvent[] = [];

    let resolveJobExecution: () => void;
    const jobExecutionPromise = new Promise<void>((resolve) => {
      resolveJobExecution = resolve;
    });

    const runIsolatedAgentJob = vi.fn().mockImplementation(async () => {
      // Wait for external signal to complete
      await jobExecutionPromise;
      return { status: "ok", summary: "completed" };
    });

    const job = createDueIsolatedJob({ id: "delete-during-run", nowMs });
    await fs.writeFile(store.storePath, JSON.stringify({ jobs: [job] }), "utf-8");

    const cron = new CronService({
      cronEnabled: true,
      storePath: store.storePath,
      log: noopLogger,
      enqueueSystemEvent: vi.fn(),
      requestHeartbeatNow: vi.fn(),
      runIsolatedAgentJob,
      onEvent: (evt) => events.push(evt),
    });

    await cron.start();

    // Start job execution
    const runPromise = cron.run("delete-during-run", "force");

    // Give it a moment to start
    await vi.advanceTimersByTimeAsync(10);

    // Delete the job while it's still running
    const removeResult = await cron.remove("delete-during-run");
    expect(removeResult.ok).toBe(true);
    expect(removeResult.removed).toBe(true);

    // Verify we got the "removed" event
    expect(events.some((e) => e.action === "removed" && e.jobId === "delete-during-run")).toBe(
      true,
    );

    // Now let the job complete
    resolveJobExecution!();
    await vi.advanceTimersByTimeAsync(10);
    await runPromise;

    // The "finished" event should be suppressed
    const finishedEvents = events.filter(
      (e) => e.action === "finished" && e.jobId === "delete-during-run",
    );
    expect(finishedEvents.length).toBe(0);
  });

  it("allows removed event to be emitted", async () => {
    const store = await makeStorePath();
    const nowMs = Date.now();
    const events: CronEvent[] = [];

    const job = createDueIsolatedJob({ id: "allow-removed", nowMs });
    await fs.writeFile(store.storePath, JSON.stringify({ jobs: [job] }), "utf-8");

    const cron = new CronService({
      cronEnabled: true,
      storePath: store.storePath,
      log: noopLogger,
      enqueueSystemEvent: vi.fn(),
      requestHeartbeatNow: vi.fn(),
      runIsolatedAgentJob: vi.fn().mockResolvedValue({ status: "ok", summary: "ok" }),
      onEvent: (evt) => events.push(evt),
    });

    await cron.start();

    // Delete the job
    await cron.remove("allow-removed");

    // The "removed" event should still be emitted
    const removedEvents = events.filter(
      (e) => e.action === "removed" && e.jobId === "allow-removed",
    );
    expect(removedEvents.length).toBe(1);
  });

  it("logs debug message when suppressing event", async () => {
    const store = await makeStorePath();
    const nowMs = Date.now();
    const logDebug = vi.fn();

    let resolveJobExecution: () => void;
    const jobExecutionPromise = new Promise<void>((resolve) => {
      resolveJobExecution = resolve;
    });

    const runIsolatedAgentJob = vi.fn().mockImplementation(async () => {
      await jobExecutionPromise;
      return { status: "ok", summary: "completed" };
    });

    const job = createDueIsolatedJob({ id: "log-suppress", nowMs });
    await fs.writeFile(store.storePath, JSON.stringify({ jobs: [job] }), "utf-8");

    const cron = new CronService({
      cronEnabled: true,
      storePath: store.storePath,
      log: { ...noopLogger, debug: logDebug },
      enqueueSystemEvent: vi.fn(),
      requestHeartbeatNow: vi.fn(),
      runIsolatedAgentJob,
      onEvent: vi.fn(),
    });

    await cron.start();

    // Start job execution
    const runPromise = cron.run("log-suppress", "force");
    await vi.advanceTimersByTimeAsync(10);

    // Delete while running
    await cron.remove("log-suppress");

    // Complete the job
    resolveJobExecution!();
    await vi.advanceTimersByTimeAsync(10);
    await runPromise;

    // Check for suppression log
    const suppressLogCall = logDebug.mock.calls.find(
      (call) =>
        typeof call[1] === "string" && call[1].includes("suppressing event for deleted job"),
    );
    expect(suppressLogCall).toBeDefined();
  });

  it("normal job completion still emits events", async () => {
    const store = await makeStorePath();
    const nowMs = Date.now();
    const events: CronEvent[] = [];

    const job = createDueIsolatedJob({ id: "normal-run", nowMs });
    await fs.writeFile(store.storePath, JSON.stringify({ jobs: [job] }), "utf-8");

    const cron = new CronService({
      cronEnabled: true,
      storePath: store.storePath,
      log: noopLogger,
      enqueueSystemEvent: vi.fn(),
      requestHeartbeatNow: vi.fn(),
      runIsolatedAgentJob: vi.fn().mockResolvedValue({ status: "ok", summary: "ok" }),
      onEvent: (evt) => events.push(evt),
    });

    await cron.start();

    // Run the job normally
    await cron.run("normal-run", "force");

    // Should have started and finished events
    expect(events.some((e) => e.action === "started" && e.jobId === "normal-run")).toBe(true);
    expect(events.some((e) => e.action === "finished" && e.jobId === "normal-run")).toBe(true);
  });
});
