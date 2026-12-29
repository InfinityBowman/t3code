import { CommandId, MessageId, type RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { IDLE_COMPACTION_TEXT, type OrchestrationV2Run } from "@t3tools/contracts/orchestrationV2";
import { type ScheduledTask, scheduledTaskThreadMode } from "@t3tools/contracts/scheduledTask";
import {
  resolveIdleCompaction,
  resolveProjectProviderInstanceEnabled,
} from "@t3tools/contracts/settings";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import { poolAccountBlockedUntil } from "../provider/accountPool.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import { BackgroundCompactions } from "./BackgroundCompactionService.ts";
import {
  idleCompactionWindow,
  isKeepWarmRun,
  KEEP_WARM_MESSAGE_ID_PREFIX,
  KEEP_WARM_TEXT,
  lastRealRun,
} from "./IdleCompaction.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";

function continuesThread(task: ScheduledTask, threadId: ThreadId): boolean {
  return task.enabled && task.threadId === threadId && scheduledTaskThreadMode(task) === "continue";
}

/** When this task next continues the thread's conversation, or null. */
function nextRunInThreadMs(task: ScheduledTask, threadId: ThreadId): number | null {
  if (!continuesThread(task, threadId) || task.nextRunAt === null) return null;
  const nextRunMs = Date.parse(task.nextRunAt);
  return Number.isFinite(nextRunMs) ? nextRunMs : null;
}

/**
 * Shortly before an idle Claude thread's prompt cache expires, sends `/compact` or a keep-warm ping
 * (IdleCompaction.ts decides which) as a visible turn, or compacts right after a scheduled run when
 * the next task to continue it runs after expiry (Codex's cache never expires). Timers live in
 * memory, so a server restart skips the ones still waiting.
 */
export const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const providers = yield* ProviderRegistry.ProviderRegistry;
  const scheduledTasks = yield* ScheduledTaskService.ScheduledTaskService;
  const backgroundCompactions = yield* BackgroundCompactions;
  const providerSessions = yield* ProviderSessionManager.ProviderSessionManagerV2;

  /** When the task behind this message next continues the thread, or null to not compact for it. */
  const scheduledContinuation = Effect.fn("IdleCompactionService.scheduledContinuation")(function* (
    threadId: ThreadId,
    userMessageId: MessageId,
  ) {
    const message = (yield* projections.getMessagesById(threadId, [userMessageId])).get(
      userMessageId,
    );
    if (message?.scheduledTaskId === undefined) return null;
    const task = yield* scheduledTasks.findSettled(message.scheduledTaskId);
    // A one-time task can already be gone when its turn completes.
    if (task === null) return { nextRunMs: null };
    if (!continuesThread(task, threadId)) return null;
    const nextRunMs = nextRunInThreadMs(task, threadId);
    // Only a one-time task is finished without a next run; a webhook can fire again at any time.
    return nextRunMs === null && task.schedule.type !== "once" ? null : { nextRunMs };
  });

  const compactWhenDue = Effect.fn("IdleCompactionService.compactWhenDue")(
    function* (
      threadId: ThreadId,
      completedRun: {
        readonly id: RunId;
        readonly userMessageId: MessageId;
        readonly freshContext?: boolean | undefined;
      },
    ) {
      let run = completedRun;
      // Loops after the wait or a retarget: the thread may have moved on.
      while (true) {
        const current = yield* settings.getSettings;
        const thread = yield* projections.getThread(threadId);
        const claudeInstance = Object.hasOwn(current.providerInstances, thread.providerInstanceId)
          ? current.providerInstances[thread.providerInstanceId]?.driver === "claudeAgent"
          : thread.providerInstanceId === "claudeAgent";
        const mode = resolveIdleCompaction(current, thread.providerInstanceId);
        if (
          !claudeInstance ||
          mode === "off" ||
          !resolveProjectProviderInstanceEnabled(
            current,
            thread.projectId,
            thread.providerInstanceId,
          )
        )
          return;
        const scheduled = run.freshContext
          ? null
          : yield* scheduledContinuation(threadId, run.userMessageId);
        if (mode !== "beforeCacheExpires" && scheduled === null) return;
        const activeProviderThreadIds =
          thread.activeProviderThreadId === null ? [] : [thread.activeProviderThreadId];
        const records = yield* projections.getThreadRecords(
          threadId,
          [
            "runs",
            "messages",
            "providerThreads",
            "providerTurns",
            "runtimeRequests",
            "turnItems",
            "contextTransfers",
          ],
          {
            messageRunIds: [run.id],
            turnItemTypes: ["command_execution", "dynamic_tool", "subagent"],
            turnItemStatuses: ["pending", "running", "waiting"],
            // The latest run, active runs that hold background work, and rolled-back runs whose
            // items it ignores.
            runStatuses: ["preparing", "starting", "running", "rolled_back"],
            includeLatestRun: true,
            // After a ping, the run before it says how long the thread has idled, so pings repeat.
            includeLatestRealRun: true,
            // Without an active provider thread there is no session to compact.
            providerThreadIds: activeProviderThreadIds,
            providerTurnThreadIds: activeProviderThreadIds,
            latestProviderTurnUsageOnly: true,
            runtimeRequestStatuses: ["pending"],
            contextTransferStatuses: ["pending"],
          },
        );
        const recordsMode = resolveIdleCompaction(current, records.thread.providerInstanceId);
        if (
          recordsMode === "off" ||
          (recordsMode !== "beforeCacheExpires" && scheduled === null) ||
          !resolveProjectProviderInstanceEnabled(
            current,
            records.thread.projectId,
            records.thread.providerInstanceId,
          )
        )
          return;
        const latestRun = records.runs
          .filter((run) => run.status !== "cancelled" || run.startedAt !== null)
          .reduce<(typeof records.runs)[number] | undefined>(
            (latest, run) => (latest === undefined || run.ordinal > latest.ordinal ? run : latest),
            undefined,
          );
        // A late update for an earlier run replaced the latest run's timer, so take it over.
        if (latestRun?.status === "completed" && latestRun.id !== run.id) {
          run = latestRun;
          continue;
        }
        // A delegated worker's last real run's finished tool calls show whether it scheduled a turn of its own.
        const real = lastRealRun(records.runs);
        const scheduling =
          real === null || records.thread.lineage.relationshipToParent !== "subagent"
            ? []
            : (yield* projections.getThreadRecords(threadId, ["turnItems"], {
                turnItemRunIds: [real.id],
                turnItemTypes: ["dynamic_tool"],
                turnItemStatuses: ["completed"],
              })).turnItems;
        const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
        const window = idleCompactionWindow(
          { ...records, turnItems: [...records.turnItems, ...scheduling] },
          nowMs,
        );
        if (window?.runId !== run.id) return;
        // The next scheduled run would miss the cache, so compact while it is warm. A thread kept
        // warm by pings waits for its window instead: the pings hold the cache until that run.
        let compactNow =
          window.action === "compact" &&
          scheduled !== null &&
          (scheduled.nextRunMs === null || scheduled.nextRunMs > window.endMs);
        if (compactNow) {
          // Another task may still reuse the warm cache, or be the only one left to continue.
          const { tasks } = yield* scheduledTasks.list();
          const nextRuns = tasks.flatMap((task) => nextRunInThreadMs(task, threadId) ?? []);
          compactNow = nextRuns.length > 0 && nextRuns.every((runMs) => runMs > window.endMs);
        }
        if (!compactNow && recordsMode !== "beforeCacheExpires") return;
        if (!compactNow && nowMs < window.startMs) {
          yield* Effect.sleep(Duration.millis(window.startMs - nowMs));
          continue;
        }
        // Dispatch treats the run as busy until its turn-end capture commits, and that commit
        // reports the run again, with its checkpoint, before the capture effect settles.
        if (
          !latestRun?.checkpointId &&
          (yield* orchestrator.hasUnsettledCheckpointCapture(threadId))
        )
          return;
        // A copy still being prepared answers this /compact once ready; a second compaction now
        // would discard it. If it is dropped instead, the next pass sends a plain /compact. A ping
        // waits too: its turn would drop the copy, and once ready the ping's turn applies it.
        // Past the cache expiry the window closes, so a copy that never settles sends nothing.
        if (records.thread.activeProviderThreadId !== null) {
          const waited = yield* backgroundCompactions
            .settled(records.thread.activeProviderThreadId)
            .pipe(Effect.timeoutOption(Duration.millis(window.endMs - nowMs)));
          if (Option.isNone(waited) || waited.value) continue;
        }
        // An owed wake is about to start its own run; a /compact or a ping now would get ahead of it.
        if (window.hasNativeBackgroundWork) {
          const providerThread = records.providerThreads.find(
            (candidate) => candidate.id === records.thread.activeProviderThreadId,
          );
          const session =
            providerThread?.providerSessionId == null
              ? Option.none()
              : yield* providerSessions.get(providerThread.providerSessionId);
          if (
            providerThread !== undefined &&
            Option.isSome(session) &&
            session.value.owesBackgroundWake !== undefined &&
            (yield* session.value.owesBackgroundWake(providerThread))
          )
            return;
        }
        if (window.action === "compact") {
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            // One compaction per completed run, even across duplicate events.
            commandId: CommandId.make(`server:idle-compact:${threadId}:${run.id}`),
            messageId: MessageId.make(`idle-compact:${threadId}:${run.id}`),
            threadId,
            text: IDLE_COMPACTION_TEXT,
            attachments: [],
            createdBy: "agent",
            creationSource: "server",
            idleCompaction: "beforeCacheExpires",
            dispatchMode: { type: "start_immediately" },
          });
          return;
        }
        // A ping on a used-up account fails, notifies the phone and sends the thread to limit recovery.
        const provider = (yield* providers.getProviders).find(
          (candidate) => candidate.instanceId === records.thread.providerInstanceId,
        );
        if (
          provider !== undefined &&
          poolAccountBlockedUntil(provider, records.thread.modelSelection.model, nowMs) !==
            undefined
        )
          return;
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`server:keep-warm:${threadId}:${run.id}`),
          messageId: MessageId.make(`${KEEP_WARM_MESSAGE_ID_PREFIX}${threadId}:${run.id}`),
          threadId,
          text: KEEP_WARM_TEXT,
          attachments: [],
          createdBy: "agent",
          creationSource: "server",
          dispatchMode: { type: "start_immediately" },
        });
        return;
      }
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.catch((cause) => Effect.logWarning("idle compaction skipped", { threadId, cause })),
      ),
  );

  // A ping's completion is nobody's news: a thread read before it stays read.
  const keepPingRead = Effect.fn("IdleCompactionService.keepPingRead")(
    function* (run: OrchestrationV2Run) {
      if (run.completedAt === null) return;
      const { thread, runs } = yield* projections.getThreadRecords(run.threadId, ["runs"]);
      const previous = runs
        .filter((candidate) => candidate.ordinal < run.ordinal && candidate.completedAt !== null)
        .reduce<OrchestrationV2Run | null>(
          (latest, candidate) =>
            latest === null || candidate.ordinal > latest.ordinal ? candidate : latest,
          null,
        );
      if (
        thread.lastVisitedAt === null ||
        previous?.completedAt == null ||
        DateTime.toEpochMillis(previous.completedAt) > DateTime.toEpochMillis(thread.lastVisitedAt)
      )
        return;
      yield* orchestrator.dispatch({
        type: "thread.visit",
        commandId: CommandId.make(`server:keep-warm-read:${run.id}`),
        threadId: run.threadId,
        visitedAt: DateTime.formatIso(run.completedAt),
      });
    },
    (effect, run) =>
      effect.pipe(
        Effect.catch((cause) =>
          Effect.logWarning("keep-warm read mark skipped", { threadId: run.threadId, cause }),
        ),
      ),
  );

  const start = Effect.fn("IdleCompactionService.start")(function* () {
    // Keyed by thread: a newer completed run replaces the waiting timer.
    const timers = yield* FiberMap.make<ThreadId>();
    yield* forkParked(
      Stream.runForEach(orchestrator.streamReactorEvents("lifecycle"), (event) =>
        event.type === "run.updated" && event.payload.status === "completed"
          ? FiberMap.run(
              timers,
              event.threadId,
              Effect.andThen(
                isKeepWarmRun(event.payload) ? keepPingRead(event.payload) : Effect.void,
                compactWhenDue(event.threadId, event.payload),
              ),
            )
          : Effect.void,
      ),
    );
  });
  return { start };
});
