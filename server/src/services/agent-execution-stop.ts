import { hostname } from "node:os";
import { readProcessStartedAt } from "./hot-restart.js";
import { runUsedConversationAdapter } from "./conversation-continuation.js";
import { and, desc, eq, exists, gte, gt, inArray, isNotNull, isNull, notInArray, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { hasNativeLocalProcessStop, PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "./native-local-process-stop.js";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { isCancelledNativeStartup } from "./cancelled-native-startup.js";
import { hasWorkspaceRestoreFailure, WORKSPACE_RESTORE_FAILURE_CODES } from "@paperclipai/shared";
import { executionStartedEventPredicate } from "./pre-dispatch-execution-evidence.js";
import { LEGACY_WORKSPACE_RECOVERY_KEY, LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "./workspace-restore-recovery-state.js";
import { sameProcessSpace } from "./controller-process-identity.js";
import { canonicalExecutionUuid } from "./execution-identity.js";

function noLocalCleanupDebt() {
  return [
    notInArray(sql<string>`coalesce(${heartbeatRuns.resultJson}->>'workspaceRestoreFailure', '')`,
      [...WORKSPACE_RESTORE_FAILURE_CODES]),
    sql`coalesce(${heartbeatRuns.resultJson}->${LEGACY_WORKSPACE_RECOVERY_KEY}::text->>'schema', '')
      <> ${LEGACY_WORKSPACE_RECOVERY_SCHEMA}`,
    sql`not exists (select 1 from ${environmentLeases}
      where ${environmentLeases.companyId} = ${heartbeatRuns.companyId}
        and (${environmentLeases.heartbeatRunId} = ${heartbeatRuns.id}
          or ${environmentLeases.metadata}->>'agentId' = ${heartbeatRuns.agentId}::text)
        and ((${environmentLeases.releasedAt} is null
          and (${environmentLeases.status} <> 'retained' or ${environmentLeases.cleanupStatus} is distinct from 'success'))
          or ${environmentLeases.status} = 'pending_cleanup'
          or ${environmentLeases.cleanupStatus} = 'failed'
          or coalesce(${environmentLeases.provider}, '') not in ('', 'local')))`,
  ];
}

/** Older local reassignments stored a group Stop acknowledgement on the run.
 * Rebind it to the last local launch and the server's reassignment audit before
 * trusting it over a numeric group that can now belong to a different process.
 */
async function hasHistoricalLocalReassignmentStop(db: Db, run: typeof heartbeatRuns.$inferSelect) {
  const { processPid, processGroupId, processStartedAt, finishedAt, controllerBootId, processHostHash, issueId } = run;
  if (process.platform === "win32" || !processPid || processPid <= 1 || processGroupId !== processPid ||
      !processStartedAt || !finishedAt || !controllerBootId || !issueId || !sameProcessSpace(processHostHash)) return false;
  const start = processStartedAt.toISOString();
  const acknowledgement = JSON.stringify({ state: "acknowledged", acknowledgedAt: finishedAt.toISOString() });
  const latestIdentity = db.select({
    seq: heartbeatRunEvents.seq, eventType: heartbeatRunEvents.eventType,
    agentId: heartbeatRunEvents.agentId, payload: heartbeatRunEvents.payload,
    createdAt: heartbeatRunEvents.createdAt,
  }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, heartbeatRuns.companyId), eq(heartbeatRunEvents.runId, heartbeatRuns.id),
    isNull(heartbeatRunEvents.sourceEventId),
    inArray(heartbeatRunEvents.eventType, [PROCESS_START_REQUESTED, PROCESS_IDENTITY_RECORDED]),
  )).orderBy(desc(heartbeatRunEvents.seq)).limit(1).as("last_process_identity");
  const cancelledForReassignment = db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, heartbeatRuns.companyId), eq(heartbeatRunEvents.runId, heartbeatRuns.id),
    eq(heartbeatRunEvents.agentId, heartbeatRuns.agentId), isNull(heartbeatRunEvents.sourceEventId),
    eq(heartbeatRunEvents.eventType, "lifecycle"), eq(heartbeatRunEvents.stream, "system"),
    eq(heartbeatRunEvents.message, "run cancelled before issue reassignment"),
    gt(heartbeatRunEvents.seq, latestIdentity.seq), gte(heartbeatRunEvents.createdAt, finishedAt),
    sql`${heartbeatRunEvents.payload}->>'issueId' = ${issueId}`,
  ));
  const matchedProcess = db.select({ seq: latestIdentity.seq }).from(latestIdentity).where(and(
    eq(latestIdentity.eventType, PROCESS_IDENTITY_RECORDED), eq(latestIdentity.agentId, heartbeatRuns.agentId),
    sql`${latestIdentity.createdAt} <= ${heartbeatRuns.finishedAt}`,
    sql`${latestIdentity.payload} @> ${JSON.stringify({ targetKind: "local", hostname: hostname(),
      processPid, processGroupId, processStartedAt: start })}::jsonb`,
    exists(cancelledForReassignment),
  ));
  const [verified] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
    eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.runtimeMode, "legacy"),
    eq(heartbeatRuns.status, "cancelled"), eq(heartbeatRuns.errorCode, "issue_reassigned"),
    eq(heartbeatRuns.executionStage, "settled"), eq(heartbeatRuns.finishedAt, finishedAt),
    eq(heartbeatRuns.controllerBootId, controllerBootId), eq(heartbeatRuns.processHostHash, processHostHash!),
    eq(heartbeatRuns.processPid, processPid), eq(heartbeatRuns.processGroupId, processGroupId),
    eq(heartbeatRuns.processStartedAt, processStartedAt),
    or(isNull(heartbeatRuns.controllerLeaseExpiresAt), sql`${heartbeatRuns.controllerLeaseExpiresAt} <= now()`),
    isNull(heartbeatRuns.nativeIssueId), isNull(heartbeatRuns.nativeSessionId),
    sql`${heartbeatRuns.resultJson}->'reassignmentStopConfirmed' = 'true'::jsonb`,
    isNotNull(canonicalExecutionUuid(sql`${heartbeatRuns.resultJson}->>'issueMutationStopId'`)),
    sql`${heartbeatRuns.resultJson}->'executionCancellation' = ${acknowledgement}::jsonb`,
    ...noLocalCleanupDebt(),
    sql`not exists (select 1 from ${nativeRunFinalizations}
      where ${nativeRunFinalizations.companyId} = ${heartbeatRuns.companyId}
        and ${nativeRunFinalizations.runId} = ${heartbeatRuns.id})`,
    exists(matchedProcess),
  )).limit(1);
  return Boolean(verified);
}

async function hasLegacyPreDispatchWaitProof(db: Db, run: typeof heartbeatRuns.$inferSelect) {
  const recovery = run.resultJson?.executionRecovery as Record<string, unknown> | undefined;
  const code = run.errorCode;
  if (!code || recovery?.providerWorkStarted !== false) return null;
  const connectionWait = recovery.kind === "ai_connection_wait" &&
    ["provider_limit_wait", "ai_connection_busy", "ai_connection_pool_exhausted"].includes(code);
  const workspaceWait = recovery.kind === "workspace_wait" && code === "workspace_busy";
  if (!connectionWait && !workspaceWait) return null;

  const [verified] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id),
    eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.status, "cancelled"),
    eq(heartbeatRuns.errorCode, code), isNotNull(heartbeatRuns.finishedAt),
    or(isNull(heartbeatRuns.controllerLeaseExpiresAt), sql`${heartbeatRuns.controllerLeaseExpiresAt} <= now()`),
    isNull(heartbeatRuns.processPid), isNull(heartbeatRuns.processGroupId), isNull(heartbeatRuns.processStartedAt),
    isNull(heartbeatRuns.nativeIssueId), isNull(heartbeatRuns.nativeSessionId), isNull(heartbeatRuns.sessionIdAfter),
    sql`${heartbeatRuns.resultJson}->'executionRecovery'->>'kind' = ${recovery.kind}`,
    sql`${heartbeatRuns.resultJson}->'executionRecovery'->'providerWorkStarted' = 'false'::jsonb`,
    ...noLocalCleanupDebt(),
    sql`not exists (select 1 from ${nativeRunFinalizations}
      where ${nativeRunFinalizations.companyId} = ${heartbeatRuns.companyId}
        and ${nativeRunFinalizations.runId} = ${heartbeatRuns.id})`,
    sql`not exists (select 1 from ${heartbeatRunEvents}
      where ${and(eq(heartbeatRunEvents.companyId, heartbeatRuns.companyId),
        eq(heartbeatRunEvents.runId, heartbeatRuns.id), executionStartedEventPredicate())})`,
  )).limit(1);
  return Boolean(verified);
}

/** Cancellation changes admission. Process and lease evidence controls cleanup. */
export async function agentExecutionsHaveStopped(db: Db, agentIds: string[]) {
  if (!agentIds.length) return true;
  const runs = await db.select().from(heartbeatRuns).where(inArray(heartbeatRuns.agentId, agentIds));
  const runIds = db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(inArray(heartbeatRuns.agentId, agentIds));
  const leases = await db.select().from(environmentLeases).where(or(
    inArray(environmentLeases.heartbeatRunId, runIds),
    inArray(sql`${environmentLeases.metadata}->>'agentId'`, agentIds),
  ));
  if (leases.some(lease => (!lease.releasedAt && !(lease.status === "retained" && lease.cleanupStatus === "success")) || lease.status === "pending_cleanup" || lease.cleanupStatus === "failed")) return false;
  const coordinators = await db.select().from(nativeRunFinalizations)
    .where(inArray(nativeRunFinalizations.runId, runIds));
  const now = new Date();
  const abandoned = coordinators.filter(row => row.leaseOwner);
  if (abandoned.some(row => !row.leaseExpiresAt || row.leaseExpiresAt > now || row.resultId ||
      runs.find(run => run.id === row.runId)?.status !== "cancelled")) return false;
  const absent = (pid: number) => {
    try { process.kill(pid, 0); return false; }
    catch (error) { return (error as NodeJS.ErrnoException).code === "ESRCH"; }
  };
  for (const coordinator of abandoned) {
    if (!coordinator.controllerPid || absent(coordinator.controllerPid)) continue;
    const observed = await readProcessStartedAt(coordinator.controllerPid).catch(() => null);
    if (!observed || !coordinator.controllerProcessStartedAt ||
        new Date(observed).getTime() === coordinator.controllerProcessStartedAt.getTime()) return false;
  }
  for (const run of runs) {
    if (!["succeeded", "failed", "cancelled", "timed_out", "interrupted"].includes(run.status)) return false;
    if (run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt > new Date()) return false;
    const runLeases = leases.filter(lease => lease.heartbeatRunId === run.id);
    if (runLeases.some(lease => lease.provider && lease.provider !== "local")) {
      if (run.status === "cancelled" && !runLeases.every(hasRemoteTerminationReceipt)) return false;
      continue;
    }
    let processAlive = Boolean(run.processPid && !absent(run.processPid));
    const legacyReassignment = run.runtimeMode === "legacy" && run.status === "cancelled" &&
      run.errorCode === "issue_reassigned";
    if (legacyReassignment && !processAlive && await hasHistoricalLocalReassignmentStop(db, run)) continue;
    let groupAlive = Boolean(run.processGroupId && !absent(-run.processGroupId));
    if (processAlive && run.processStartedAt) {
      const observed = await readProcessStartedAt(run.processPid!).catch(() => null);
      if (observed && new Date(observed).getTime() !== run.processStartedAt.getTime()) {
        processAlive = false;
        if (!legacyReassignment && run.processGroupId === run.processPid) groupAlive = false;
      }
    }
    if (processAlive || groupAlive) return false;
    if (run.status !== "cancelled" || !run.startedAt) continue;
    if (run.runtimeMode === "native" && !run.processPid && !run.processGroupId &&
        !await hasNativeLocalProcessStop(db, run.companyId, run.id) &&
        !await isCancelledNativeStartup(db, run, coordinators.find(row => row.runId === run.id))) return false;
    if (run.runtimeMode === "legacy" && !run.processPid && !run.processGroupId) {
      const waitProof = await hasLegacyPreDispatchWaitProof(db, run);
      if (waitProof !== null) {
        // Contradictory evidence cannot fall through to a weaker stop proof.
        if (!waitProof) return false;
        continue;
      }
      if (hasWorkspaceRestoreFailure(run.resultJson)) return false;
      if ((run.resultJson?.executionCancellation as Record<string, unknown> | undefined)?.state !== "acknowledged" &&
          !(run.executionStage === "settled" && !await runUsedConversationAdapter(db, run)) &&
          !await isCancelledNativeStartup(db, run, coordinators.find(row => row.runId === run.id))) return false;
    }
  }
  // Release an expired owner only after its cancelled execution has stop proof.
  for (const coordinator of abandoned) {
    const [cleared] = await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null, updatedAt: now })
      .where(and(eq(nativeRunFinalizations.runId, coordinator.runId),
        eq(nativeRunFinalizations.leaseOwner, coordinator.leaseOwner!),
        sql`date_trunc('milliseconds', ${nativeRunFinalizations.leaseExpiresAt}) = ${coordinator.leaseExpiresAt!.toISOString()}::timestamptz`,
        eq(nativeRunFinalizations.controllerGeneration, coordinator.controllerGeneration),
        eq(nativeRunFinalizations.phase, coordinator.phase), isNull(nativeRunFinalizations.resultId)))
      .returning({ runId: nativeRunFinalizations.runId });
    if (!cleared) return false;
  }
  return true;
}
