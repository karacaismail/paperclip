import { hostname } from "node:os";
import { randomUUID } from "node:crypto";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { agents, companies, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase,
} from "../__tests__/helpers/embedded-postgres.js";
import { agentExecutionsHaveStopped } from "./agent-execution-stop.js";
import { currentProcessSpaceHash } from "./controller-process-identity.js";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "./native-local-process-stop.js";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("agent execution stop", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-agent-execution-stop-");
    db = createDb(database.connectionString);
  }, 90_000);

  afterAll(async () => {
    await database?.cleanup();
  });

  it.each([
    { adapterType: "claude_local", issuePrefix: "CL", errorCode: "provider_limit_wait", kind: "ai_connection_wait" },
    { adapterType: "codex_local", issuePrefix: "CX", errorCode: "provider_limit_wait", kind: "ai_connection_wait" },
    { adapterType: "codex_local", issuePrefix: "CW", errorCode: "workspace_busy", kind: "workspace_wait" },
  ])("settles $adapterType $errorCode only with pre-dispatch evidence", async ({ adapterType, issuePrefix, errorCode, kind }) => {
    const [company] = await db.insert(companies).values({ name: "Test company", issuePrefix }).returning();
    const companyId = company.id;
    const [agent] = await db.insert(agents).values({ companyId, name: "Test agent", adapterType }).returning();
    const [run] = await db.insert(heartbeatRuns).values({
      companyId, agentId: agent.id, status: "cancelled", invocationSource: "on_demand",
      runtimeMode: "legacy", startedAt: new Date(), finishedAt: new Date(),
      errorCode, executionStage: "settled",
      controllerLeaseExpiresAt: new Date(Date.now() + 60_000),
      runnerProfileJson: { adapterDispatch: { adapterType } },
      resultJson: { executionRecovery: { kind, providerWorkStarted: false } },
    }).returning();

    expect(await agentExecutionsHaveStopped(db, [agent.id])).toBe(false);
    await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(0) }).where(eq(heartbeatRuns.id, run.id));
    expect(await agentExecutionsHaveStopped(db, [agent.id])).toBe(true);

    await db.insert(heartbeatRunEvents).values({
      companyId, agentId: agent.id, runId: run.id, seq: 1, eventType: "adapter.invoke",
      stream: "system", level: "info", message: "Adapter invoked",
    });
    expect(await agentExecutionsHaveStopped(db, [agent.id])).toBe(false);
  });

  it.each([
    { change: "restore failure", issuePrefix: "RR" },
    { change: "active environment lease", issuePrefix: "LR" },
  ])("keeps the stop pending when an earlier read misses a new $change", async ({ change, issuePrefix }) => {
    const [company] = await db.insert(companies).values({ name: "Stop proof race", issuePrefix }).returning();
    const [agent] = await db.insert(agents).values({
      companyId: company.id, name: "Test agent", adapterType: "claude_local",
    }).returning();
    const resultJson = { executionRecovery: { kind: "ai_connection_wait", providerWorkStarted: false } };
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: company.id, agentId: agent.id, status: "cancelled", invocationSource: "on_demand",
      runtimeMode: "legacy", startedAt: new Date(), finishedAt: new Date(),
      errorCode: "provider_limit_wait", executionStage: "settled",
      runnerProfileJson: { adapterDispatch: { adapterType: "claude_local" } },
      resultJson,
    }).returning();

    const select = db.select.bind(db);
    const restoreRace = change === "restore failure";
    const read = select().from(restoreRace ? heartbeatRuns : environmentLeases);
    const where = read.where.bind(read);
    const intercept = vi.spyOn(db, "select");
    if (!restoreRace) intercept.mockImplementationOnce(select).mockImplementationOnce(select);
    intercept.mockImplementationOnce(() => ({
      from: () => ({
        where: async (condition: Parameters<typeof where>[0]) => {
          const rows = await where(condition);
          if (restoreRace) {
            await db.update(heartbeatRuns).set({
              resultJson: {
                ...resultJson,
                workspaceRestoreFailure: "restore_failed",
                workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1" },
              },
            }).where(eq(heartbeatRuns.id, run.id));
          } else {
            await db.insert(environmentLeases).values({
              companyId: company.id, heartbeatRunId: run.id, provider: "local",
            });
          }
          return rows;
        },
      }),
    }) as unknown as ReturnType<typeof db.select>);
    try {
      expect(await agentExecutionsHaveStopped(db, [agent.id])).toBe(false);
    } finally {
      intercept.mockRestore();
    }
  });

  async function recordReassignmentStop(pid: number, evidence: string) {
    const [company] = await db.insert(companies).values({
      name: "Reassignment stop", issuePrefix: randomUUID().slice(0, 8),
    }).returning();
    const companyId = company.id;
    const [agent] = await db.insert(agents).values({ companyId, name: "Old owner" }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Reassigned issue" }).returning();
    const processStartedAt = new Date("2026-11-30T00:42:18.000Z");
    const finishedAt = new Date("2026-11-30T00:43:24.866Z");
    const [run] = await db.insert(heartbeatRuns).values({
      companyId, agentId: agent.id, issueId: issue.id, status: "cancelled", invocationSource: "on_demand",
      runtimeMode: "legacy", executionStage: "settled", errorCode: "issue_reassigned",
      startedAt: processStartedAt, finishedAt, processPid: pid, processGroupId: pid,
      controllerBootId: randomUUID(), processHostHash: currentProcessSpaceHash(), processStartedAt,
      resultJson: {
        reassignmentStopConfirmed: true, issueMutationStopId: randomUUID(),
        ...(evidence !== "missing acknowledgement" ? {
          executionCancellation: { state: "acknowledged", acknowledgedAt: finishedAt.toISOString() },
        } : {}),
        ...(evidence === "restore failure" ? { workspaceRestoreFailure: "restore_failed" } : {}),
      },
    }).returning();
    await db.insert(heartbeatRunEvents).values([
      {
        companyId, agentId: agent.id, runId: run.id, seq: 1, eventType: PROCESS_IDENTITY_RECORDED,
        stream: "system", createdAt: processStartedAt,
        payload: { targetKind: "local", hostname: hostname(), processPid: pid,
          processGroupId: evidence === "different group" ? pid + 1 : pid, processStartedAt: processStartedAt.toISOString() },
      },
      {
        companyId, agentId: agent.id, runId: run.id, seq: 2, eventType: "lifecycle", stream: "system", level: "warn",
        message: "run cancelled before issue reassignment", createdAt: finishedAt, payload: { issueId: issue.id },
      },
    ]);
    if (evidence === "later launch") {
      await db.insert(heartbeatRunEvents).values({
        companyId, agentId: agent.id, runId: run.id, seq: 3, eventType: PROCESS_START_REQUESTED,
      });
    }
    if (evidence === "open lease") {
      await db.insert(environmentLeases).values({ companyId, heartbeatRunId: run.id, provider: "local" });
    }
    return agent.id;
  }

  it.skipIf(process.platform === "win32").each([
    { evidence: "matching receipt", stopped: true },
    { evidence: "missing acknowledgement", stopped: false },
    { evidence: "different group", stopped: false },
    { evidence: "later launch", stopped: false },
    { evidence: "restore failure", stopped: false },
    { evidence: "open lease", stopped: false },
  ])("handles a reused leaderless group with $evidence", async ({ evidence, stopped }) => {
    const pid = 2_000_000_001;
    const agentId = await recordReassignmentStop(pid, evidence);
    const kill = process.kill.bind(process);
    const probe = vi.spyOn(process, "kill").mockImplementation((target, signal) => {
      if (target === pid) throw Object.assign(new Error("No such process"), { code: "ESRCH" });
      if (target === -pid && signal === 0) return true;
      if (target === -pid) throw new Error("Must never signal the replacement group");
      return kill(target, signal);
    });
    try {
      expect(await agentExecutionsHaveStopped(db, [agentId])).toBe(stopped);
      if (stopped) expect(probe.mock.calls.some(([target]) => target === -pid)).toBe(false);
    } finally {
      probe.mockRestore();
    }
  });

  it.skipIf(process.platform === "win32")("keeps a real surviving child group pending without stop proof", async () => {
    const child = spawn(process.execPath, ["-e", "process.on('disconnect', () => process.exit())"], {
      detached: true, stdio: ["ignore", "ignore", "ignore", "ipc"],
    });
    const exited = once(child, "exit");
    try {
      await once(child, "spawn");
      const agentId = await recordReassignmentStop(child.pid!, "missing acknowledgement");
      expect(await agentExecutionsHaveStopped(db, [agentId])).toBe(false);
      expect(child.exitCode).toBeNull();
    } finally {
      if (child.connected) child.disconnect();
      await exited;
    }
  });

});
