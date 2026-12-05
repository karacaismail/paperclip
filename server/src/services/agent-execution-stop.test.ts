import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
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

});
