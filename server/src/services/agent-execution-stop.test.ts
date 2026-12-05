import { agents, companies, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase,
} from "../__tests__/helpers/embedded-postgres.js";
import { agentExecutionsHaveStopped } from "./agent-execution-stop.js";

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

});
