import type { ProviderThreadId } from "@t3tools/contracts/baseSchemas";
import {
  isListedThreadLineage,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts/orchestrationV2";
import {
  COMPACTION_SUGGESTION_MIN_TOKENS,
  resumeCompactionAvailableAtMs,
} from "@t3tools/shared/claudeCompaction";
import { derivePendingBackgroundWork } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import { runRanAfter } from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";
import * as Predicate from "effect/Predicate";

import { isActiveRun } from "./CommandPolicy.ts";
import { runOutcome } from "./RestartBackgroundNote.ts";

// Claude Code's idleCompaction defaults to 200K and won't go below 100K. Below
// that a cold re-read is cheap, so compacting mostly loses context for little
// saving.
const MIN_CONTEXT_TOKENS = COMPACTION_SUGGESTION_MIN_TOKENS;
// Start this long before the cache expires: enough for the session to resume
// and send the compaction while the cache is still warm.
const LEAD_MS = 2 * 60_000;
// The longest a request runs before its final usage arrives, when its start went unrecorded.
const UNKNOWN_START_MS = 5 * 60_000;
// A thread nobody has woken this long lets its cache lapse.
const KEEP_WARM_MAX_IDLE_MS = 6 * 60 * 60_000;
// A ping costs a tenth of the context per cache lifetime: worth it each hour, not every five minutes.
const KEEP_WARM_MIN_TTL_MS = 60 * 60_000;

// The model may also see a background report that landed with the ping, or work a hook hands it with
// the ping, so it must not drop either. Hooks match the ping by its opening words; keep them.
export const KEEP_WARM_TEXT =
  'Keep-warm ping from T3 to hold the prompt cache: reply with just "ok" and take no action, unless a background task reports in or a hook hands you work with this ping. Then handle those as usual.';
// Marks the ping's message, so its turn never counts as someone's activity.
export const KEEP_WARM_MESSAGE_ID_PREFIX = "keep-warm:";

export function isKeepWarmRun(run: { readonly userMessageId: string }): boolean {
  return run.userMessageId.startsWith(KEEP_WARM_MESSAGE_ID_PREFIX);
}

/** The thread's latest run that wasn't a keep-warm ping. */
export function lastRealRun<
  Run extends { readonly ordinal: number; readonly userMessageId: string },
>(runs: ReadonlyArray<Run>): Run | null {
  return runs
    .filter((run) => !isKeepWarmRun(run))
    .reduce<Run | null>(
      (latest, run) => (latest === null || run.ordinal > latest.ordinal ? run : latest),
      null,
    );
}

// Whether a run left Claude a turn of its own to come (a cron or a scheduled wakeup it didn't cancel). Claude
// fires these itself, so the thread lists no background work, but the next turn re-reads the whole context.
function scheduledOwnTurn(turnItems: IdleCompactionRecords["turnItems"], runId: string): boolean {
  let scheduled = false;
  for (const item of turnItems.toSorted((left, right) => left.ordinal - right.ordinal)) {
    if (item.type !== "dynamic_tool" || item.runId !== runId || item.status !== "completed")
      continue;
    if (item.toolName === "CronCreate") scheduled = true;
    else if (item.toolName === "CronDelete") scheduled = false;
    else if (item.toolName === "ScheduleWakeup")
      scheduled = !(Predicate.isObject(item.input) && Reflect.get(item.input, "stop") === true);
  }
  return scheduled;
}

function latestTokenUsage(
  providerTurns: OrchestrationV2ThreadProjection["providerTurns"],
  providerThreadId: ProviderThreadId | null,
) {
  return providerTurns
    .filter((turn) => turn.providerThreadId === providerThreadId && turn.tokenUsage !== undefined)
    .map((turn) => turn.tokenUsage!)
    .toSorted((left, right) => Date.parse(right.updatedAt) - Date.parse(left.updatedAt))[0];
}

/**
 * A request served fully from cache creates no cache entry and reports no TTL, but it still
 * refreshes the cache. That expiry is unknown, so it is null. Usage known only from the final
 * snapshot has a TTL but no request start: it started at most this long before the snapshot.
 */
function promptCacheEndMs(usage: ReturnType<typeof latestTokenUsage>): number | null {
  const endMs =
    usage?.promptCacheExpiresAt === undefined && usage?.promptCacheTtlMs !== undefined
      ? Date.parse(usage.updatedAt) + usage.promptCacheTtlMs - UNKNOWN_START_MS
      : Date.parse(usage?.promptCacheExpiresAt ?? "");
  return Number.isFinite(endMs) ? endMs : null;
}

export function isPromptCacheWarm(
  providerTurns: OrchestrationV2ThreadProjection["providerTurns"],
  providerThreadId: ProviderThreadId | null,
  nowMs: number,
): boolean {
  const endMs = promptCacheEndMs(latestTokenUsage(providerTurns, providerThreadId));
  return endMs !== null && nowMs < endMs;
}

export type IdleCompactionRecords = Pick<
  OrchestrationV2ThreadProjection,
  | "thread"
  | "runs"
  | "messages"
  | "providerThreads"
  | "providerTurns"
  | "runtimeRequests"
  | "turnItems"
  | "contextTransfers"
>;

/**
 * When an idle Claude thread should compact or have its cache kept warm, or
 * null when neither. The window ends when the prompt cache of Claude's last
 * request expires (1h on subscriptions, 5m on API keys); after that the next
 * turn pays a full uncached read.
 */
export function idleCompactionWindow(
  {
    thread,
    runs,
    messages,
    providerThreads,
    providerTurns,
    runtimeRequests,
    turnItems,
    contextTransfers,
  }: IdleCompactionRecords,
  nowMs: number,
): {
  readonly action: "compact" | "keep_warm";
  readonly runId: (typeof runs)[number]["id"];
  readonly startMs: number;
  readonly endMs: number;
  readonly hasNativeBackgroundWork: boolean;
} | null {
  if (thread.deletedAt !== null || thread.archivedAt !== null) return null;
  const settled = thread.settledAt !== null || thread.settledOverride === "settled";
  if (thread.snoozedUntil != null && DateTime.toEpochMillis(thread.snoozedUntil) > nowMs)
    return null;
  const delegated = thread.lineage.relationshipToParent === "subagent";
  if (settled && !delegated) return null;
  // A side chat is never compacted or pinged: it rides beside its main thread.
  if (!delegated && !isListedThreadLineage(thread.lineage)) return null;
  // A removed or steered queued message leaves a cancelled run that never started.
  const latestRun = runs
    .filter((run) => run.status !== "cancelled" || run.startedAt !== null)
    .reduce<(typeof runs)[number] | null>(
      (latest, run) => (latest === null || run.ordinal > latest.ordinal ? run : latest),
      null,
    );
  // A completed run that lost awaited background work waits for its restart-continuation note.
  if (latestRun === null || runOutcome(latestRun) !== "completed" || latestRun.completedAt === null)
    return null;
  const message = messages.find((candidate) => candidate.id === latestRun.userMessageId);
  // Never follow a compaction: one idle spell compacts at most once, and its
  // summary isn't cached yet, so a ping would pay the write coming back pays.
  if (message === undefined || message.text.trim().toLowerCase() === "/compact") return null;
  // Delegated children report later as their own message, so they never count as native work.
  const pendingNativeBackgroundWork = derivePendingBackgroundWork({
    latestRun,
    runs,
    providerThreads,
    turnItems: turnItems.filter((item) => item.type !== "subagent" || item.origin !== "app_owned"),
    activeProviderThreadId: thread.activeProviderThreadId,
  });
  if (
    runtimeRequests.some((request) => request.status === "pending") ||
    // A pending merge-back belongs to the user's next message.
    contextTransfers.some(
      (transfer) =>
        transfer.type === "merge_back" &&
        transfer.targetThreadId === thread.id &&
        transfer.status === "pending",
    )
  )
    return null;
  const providerThread = providerThreads.find(
    (candidate) => candidate.id === thread.activeProviderThreadId,
  );
  // The thread's current selection receives the turn, so it must still be this Claude session.
  if (
    providerThread?.driver !== "claudeAgent" ||
    providerThread.id !== latestRun.providerThreadId ||
    providerThread.providerInstanceId !== thread.providerInstanceId ||
    latestRun.providerInstanceId !== thread.providerInstanceId ||
    // The prompt cache is per model, so compacting on a newly selected model reads cold.
    latestRun.modelSelection.model !== thread.modelSelection.model
  )
    return null;
  const usage = latestTokenUsage(providerTurns, providerThread.id);
  const endMs = promptCacheEndMs(usage);
  if (endMs === null || nowMs >= endMs) return null;
  const hasNativeBackgroundWork = pendingNativeBackgroundWork.length > 0;
  const startMs = endMs - LEAD_MS;
  // Background work reports into the next turn and compaction would swallow
  // it, but a ping leaves it to arrive as usual.
  const backgroundWork =
    derivePendingBackgroundWork({
      latestRun,
      runs,
      providerThreads,
      turnItems,
      activeProviderThreadId: thread.activeProviderThreadId,
    }).length > 0;
  const real = lastRealRun(runs);
  const willWakeItself = backgroundWork || (real !== null && scheduledOwnTurn(turnItems, real.id));
  // A delegated worker's first turn is its parent's result, so it is never compacted then. One that
  // has been messaged since is a standing role: two in three are woken again, settled or not (workers settle
  // themselves as each piece of work ends), and /compact leaves a settled thread settled.
  const compactable = !delegated || (real !== null && real.ordinal > 1 && !willWakeItself);
  if (compactable && !backgroundWork && (usage?.usedTokens ?? 0) >= MIN_CONTEXT_TOKENS)
    return { action: "compact", runId: latestRun.id, startMs, endMs, hasNativeBackgroundWork };
  if (settled) return null;
  // Below that, or on its first turn, a delegated worker is pinged only while a background job or a
  // turn it scheduled will wake it.
  if (delegated && !willWakeItself) return null;
  const idleSince = real?.completedAt ?? real?.requestedAt;
  if (
    idleSince === undefined ||
    startMs - DateTime.toEpochMillis(idleSince) >= KEEP_WARM_MAX_IDLE_MS ||
    (usage?.promptCacheTtlMs ?? 0) < KEEP_WARM_MIN_TTL_MS
  )
    return null;
  return { action: "keep_warm", runId: latestRun.id, startMs, endMs, hasNativeBackgroundWork };
}

/**
 * Whether a client's "When you return" compaction came from a copy of the thread that is behind:
 * the thread is busy, or the run that ended last left a conversation that is small or still
 * cached, so an up-to-date client would have sent the message as is. Reads only that run, which a
 * dispatch always loads; a run without usage, such as a failed compaction, proves nothing.
 */
export function isStaleReturnCompaction(
  {
    thread,
    runs,
    attempts,
    providerTurns,
  }: Pick<OrchestrationV2ThreadProjection, "thread" | "runs" | "attempts" | "providerTurns">,
  nowMs: number,
): boolean {
  if (runs.some((run) => run.status === "queued" || isActiveRun(run))) return true;
  const latestRun = runs
    .filter((run) => run.startedAt !== null)
    .reduce<(typeof runs)[number] | null>(
      (latest, run) => (latest === null || runRanAfter(run, latest) ? run : latest),
      null,
    );
  // A rewound run's usage describes context the conversation dropped.
  if (latestRun === null || latestRun.status === "rolled_back") return false;
  const attemptIds = new Set(
    attempts.filter((attempt) => attempt.runId === latestRun.id).map((attempt) => attempt.id),
  );
  const usage = providerTurns
    .filter(
      (turn) =>
        turn.providerThreadId === thread.activeProviderThreadId &&
        turn.runAttemptId !== null &&
        attemptIds.has(turn.runAttemptId),
    )
    .flatMap((turn) => (turn.tokenUsage === undefined ? [] : [turn.tokenUsage]))
    .reduce<(typeof providerTurns)[number]["tokenUsage"]>(
      (latest, candidate) =>
        latest === undefined || Date.parse(candidate.updatedAt) >= Date.parse(latest.updatedAt)
          ? candidate
          : latest,
      undefined,
    );
  if (usage === undefined) return false;
  if (usage.usedTokens < MIN_CONTEXT_TOKENS) return true;
  const availableAt = resumeCompactionAvailableAtMs({ provider: "claudeAgent", ...usage });
  return availableAt !== null && nowMs < availableAt;
}
