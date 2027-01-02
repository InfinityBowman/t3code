import { CommandId, MessageId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import { type ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts/orchestrationV2";
import { type ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import {
  ACCOUNT_MOVE_MIN_WAIT_MS,
  pickPoolAccount,
  ACCOUNT_MOVE_COMMAND_PREFIX,
  poolAccountBlockedUntil,
} from "../provider/accountPool.ts";
import type { ServerProvider } from "@t3tools/contracts/server";
import { resolveServerBackgroundActivitySettings } from "@t3tools/shared/backgroundActivitySettings";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { routineSpan } from "@t3tools/shared/observability";
import { limitRecoveryCommand, makeRefillTracker } from "./usageLimitRecovery.ts";

// Usage is probed only on demand, so an idle pooled account is re-probed this often to route on.
const POOL_USAGE_MAX_AGE_MS = 10 * 60 * 1000;
// A thread between turns leaves an account this full, before a limit would stop it mid-turn.
const NEARLY_FULL_PERCENT = 97;
const LIMIT_MOVE_STOP_REASON =
  "Stopped to move this thread to another account: this one is at its usage limit.";

const MOVE_TEXT = {
  limit:
    "The previous account reached its usage limit, so this thread moved to another account. Continue where you left off.",
  nearlyFull:
    "The previous account was nearly at its usage limit, so this thread moved to another account. Continue where you left off.",
  apart:
    "This thread moved to another account, so it never shares one with the other threads kept apart from it. Continue where you left off.",
} as const;
// The move starts a new process, which takes none of the old one's session state.
const MOVE_AFTER =
  " Your crons, watchers and background jobs ended with the previous process: re-create them from your notes and check them with CronList.";

/**
 * Moves a thread to another account in place. The switch ends a turn the old account still
 * holds and hands the thread's context to the new one; the queued message starts the next turn
 * there as soon as no turn is active.
 */
function accountMoveCommands(input: {
  readonly threadId: ThreadId;
  readonly modelSelection: ModelSelection;
  readonly targetInstanceId: ProviderInstanceId;
  /** Names this move among the thread's moves: the run it cuts, or when it was made. */
  readonly key: string;
  readonly reason?: keyof typeof MOVE_TEXT;
}): readonly [OrchestrationV2Command, OrchestrationV2Command] {
  const identity = `${input.threadId}:${input.key}:${input.targetInstanceId}`;
  return [
    {
      type: "provider.switch",
      commandId: CommandId.make(`account-move-switch:${identity}`),
      threadId: input.threadId,
      modelSelection: { ...input.modelSelection, instanceId: input.targetInstanceId },
    },
    {
      type: "message.dispatch",
      commandId: CommandId.make(`${ACCOUNT_MOVE_COMMAND_PREFIX}${identity}`),
      messageId: MessageId.make(`account-move:${identity}`),
      threadId: input.threadId,
      text: MOVE_TEXT[input.reason ?? "limit"] + MOVE_AFTER,
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "server",
    },
  ];
}

// Events that can make a thread a candidate or change its command; streaming items cannot.
const affectsLimitRecovery = (event: OrchestrationV2DomainEvent) =>
  event.type.startsWith("thread.") ||
  event.type === "run.created" ||
  event.type === "run.updated" ||
  event.type === "runtime-request.updated" ||
  event.type.startsWith("provider-session.") ||
  (event.type === "turn-item.updated" && event.payload.type === "error");

// Followed from here on: a window can be used up and refill before the next sweep.
const startsLimitWait = (event: OrchestrationV2DomainEvent) =>
  (event.type === "turn-item.updated" &&
    event.payload.type === "error" &&
    event.payload.failure.class === "usage_limit") ||
  (event.type === "thread.metadata-updated" && event.payload.limitRecovery?.autoResume === true);

// A reading can clear before the provider accepts work again, but must not start a retry loop.
const MAX_EARLY_TRIES = 3;

export const makeSweep = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const registry = yield* ProviderRegistry.ProviderRegistry;
  const probedAt = new Map<ProviderInstanceId, number>();

  const dispatchAll = (threadId: ThreadId, commands: ReadonlyArray<OrchestrationV2Command>) =>
    Effect.forEach(commands, (command) => threads.dispatch(command), { discard: true }).pipe(
      Effect.as(true),
      Effect.catchCause((cause) =>
        Effect.logWarning("orchestration-v2.limit-recovery.dispatch-failed", {
          threadId,
          cause,
        }).pipe(Effect.as(false)),
      ),
    );
  // A move's commands are keyed on what it moves for, so a refused one would only replay its
  // refusal: each refusal gives the next try a new key.
  const refusedMoves = new Map<string, number>();
  // Moves off a limit whose refusal already stopped the thread's work.
  const stoppedForMove = new Set<string>();

  const poolSnapshots = Effect.fn("UsageLimitRecoveryWorker.poolSnapshots")(function* (
    pool: ReadonlyArray<ProviderInstanceId>,
    nowMs: number,
  ) {
    const current = yield* registry.getProviders;
    for (const instanceId of pool) {
      const checkedAt = current.find((provider) => provider.instanceId === instanceId)?.usageLimits
        ?.checkedAt;
      const lastMs = Math.max(checkedAt ? Date.parse(checkedAt) : 0, probedAt.get(instanceId) ?? 0);
      if (nowMs - lastMs < POOL_USAGE_MAX_AGE_MS) continue;
      probedAt.set(instanceId, nowMs);
      yield* registry.refreshInstance(instanceId);
    }
    return yield* registry.getProviders;
  });

  const scope = yield* Effect.scope;
  // Null while no thread waits for a reset, so provider updates cost nothing then.
  let refills: ReturnType<typeof makeRefillTracker> | null = null;
  // Early tries per thread, read only while its latest one stands refused ahead of the same reset.
  const earlyTries = new Map<ThreadId, number>();
  let refillsSeen = 0;
  // The refill each thread last tried to resume on. One held back, as by a snooze, tries later.
  const refillsTried = new Map<ThreadId, number>();
  const due = DueHint.make();
  const followRefills = Effect.gen(function* () {
    if (refills !== null) return;
    const tracker = makeRefillTracker();
    refills = tracker;
    tracker.observe(yield* registry.getProviders, DateTime.toEpochMillis(yield* DateTime.now));
  });
  yield* forkParked(
    Stream.runForEach(orchestrator.streamReactorEvents("withTurnItems"), (event) =>
      affectsLimitRecovery(event)
        ? Effect.andThen(due.invalidate, startsLimitWait(event) ? followRefills : Effect.void)
        : Effect.void,
    ),
  );
  yield* forkParked(Stream.runForEach(settings.streamChanges, () => due.invalidate));
  // Idle accounts report no usage, so the worker asks while threads wait on them.
  const rereads = new Map<ProviderInstanceId, { atMs: number; running: boolean }>();
  // The latest failure per instance whose threads could still resume early.
  let waitingSince = new Map<ProviderInstanceId, number>();
  let minIntervalMs = 0;
  let nextAt = Infinity;
  const rereadAt = (instanceId: ProviderInstanceId, sinceMs: number, nowMs: number) => {
    const attempt = rereads.get(instanceId);
    return attempt?.running || refills === null
      ? Infinity
      : refills.rereadAt(instanceId, sinceMs, attempt?.atMs ?? -Infinity, minIntervalMs, nowMs);
  };
  const observe = Effect.fnUntraced(function* (providers: ReadonlyArray<ServerProvider>) {
    const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
    if (refills?.observe(providers, nowMs)) {
      refillsSeen++;
      yield* due.invalidate;
    } else if (
      waitingSince.entries().some(([id, sinceMs]) => rereadAt(id, sinceMs, nowMs) < nextAt)
    )
      yield* due.invalidate;
  });
  yield* forkParked(Stream.runForEach(registry.streamChanges, observe));
  const reread = Effect.fnUntraced(function* (instanceId: ProviderInstanceId, atMs: number) {
    const attempt = { atMs, running: true };
    rereads.set(instanceId, attempt);
    yield* registry.refreshUsageLimits(instanceId).pipe(
      Effect.ignoreCause({ log: true }),
      Effect.andThen(Effect.flatMap(registry.getProviders, observe)),
      Effect.ensuring(
        Effect.suspend(() => {
          attempt.running = false;
          return due.invalidate;
        }),
      ),
      Effect.forkIn(scope),
    );
  });
  return Effect.fn("UsageLimitRecoveryWorker.sweep", { attributes: routineSpan })(function* () {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    // Usage moves with time, not events, so the pool is checked every tick.
    const readVersion = yield* due.version;
    const refill = refillsSeen;
    const preferences = yield* settings.getSettings;
    const pool = preferences.accountPool.length > 1 ? preferences.accountPool : [];
    const moved = new Set<ThreadId>();
    if (pool.length > 0) {
      const providers = yield* poolSnapshots(pool, nowMs);
      const active = yield* projections.getActiveThreads({
        since: DateTime.subtract(now, { hours: 1 }),
      });
      const placed = new Map<ThreadId, ProviderInstanceId>();
      const accountOf = (thread: (typeof active)[number]) =>
        placed.get(thread.id) ?? thread.providerInstanceId;
      const apart = new Set(preferences.accountPoolApart);
      // The accounts holding another thread kept apart from this one.
      const apartFrom = (thread: (typeof active)[number]) =>
        apart.has(thread.id)
          ? active.filter((other) => other.id !== thread.id && apart.has(other.id)).map(accountOf)
          : [];
      const pickFor = (
        model: string,
        exclude: ProviderInstanceId,
        apartAccounts: ReadonlyArray<ProviderInstanceId>,
      ) => pickPoolAccount({ pool, providers, model, nowMs, exclude: [exclude, ...apartAccounts] });
      // A thread off a used-up account shares one with a thread kept apart from it when no other
      // account has room: sharing beats waiting out the reset.
      const pickOff = (
        model: string,
        exclude: ProviderInstanceId,
        apartAccounts: ReadonlyArray<ProviderInstanceId>,
      ) => pickFor(model, exclude, apartAccounts) ?? pickFor(model, exclude, []);
      const pick = (thread: (typeof active)[number], exclude: ProviderInstanceId) =>
        pickOff(thread.modelSelection.model, exclude, apartFrom(thread));
      const move = Effect.fn("move")(function* (
        thread: (typeof active)[number] | ProjectionStore.ProjectionLimitRecoveryCandidate,
        targetInstanceId: ProviderInstanceId,
        key: string,
        options: {
          readonly reason?: "nearlyFull" | "apart";
          /** The key names this tick, so a refused move is tried afresh on the next anyway. */
          readonly perTick?: true;
          /**
           * Off a used-up account: a refusal stops the thread's work, once per this key. Nothing
           * the work finishes can reach the thread before the reset; a nearly full account still
           * serves it, so that move waits.
           */
          readonly stopKey?: string;
        } = {},
      ) {
        const { reason } = options;
        const base = `${thread.id}:${key}`;
        const refusals = options.perTick ? 0 : (refusedMoves.get(base) ?? 0);
        const switched = yield* dispatchAll(
          thread.id,
          accountMoveCommands({
            threadId: thread.id,
            modelSelection: thread.modelSelection,
            targetInstanceId,
            key: refusals === 0 ? key : `${key}:retry:${refusals}`,
            ...(reason === undefined ? {} : { reason }),
          }),
        );
        moved.add(thread.id);
        // A move that went through keeps its key, so a repeat replays it rather than moving again.
        if (switched) {
          placed.set(thread.id, targetInstanceId);
          return;
        }
        if (!options.perTick) refusedMoves.set(base, refusals + 1);
        // A switch waits for background work and refuses a running turn; the stop ends them and
        // a later tick moves the thread.
        const { stopKey } = options;
        if (stopKey === undefined || stoppedForMove.has(stopKey)) return;
        stoppedForMove.add(stopKey);
        yield* threads
          .dispatch({
            type: "thread.stop",
            commandId: CommandId.make(`account-move-stop:${stopKey}`),
            threadId: thread.id,
            reason: LIMIT_MOVE_STOP_REASON,
            stopDelegatedTasks: false,
          })
          .pipe(
            Effect.catchCause((cause) =>
              Effect.logWarning("orchestration-v2.limit-recovery.stop-failed", {
                threadId: thread.id,
                cause,
              }),
            ),
          );
      });
      // A limit that lifts soon is waited out; a long one moves the thread to an account with room.
      const longLimit = (current: ProviderInstanceId, resetMs: number) =>
        pool.includes(current) && resetMs - nowMs > ACCOUNT_MOVE_MIN_WAIT_MS;
      // Claude Code can hold a turn at a limit rather than fail it, so a running thread on a
      // used-up account is stuck until the reset.
      for (const thread of active) {
        if (thread.runningRunId === null) continue;
        const provider = providers.find((p) => p.instanceId === thread.providerInstanceId);
        const blockedUntil =
          provider && poolAccountBlockedUntil(provider, thread.modelSelection.model, nowMs);
        if (blockedUntil === undefined || !longLimit(thread.providerInstanceId, blockedUntil))
          continue;
        const targetInstanceId = pick(thread, thread.providerInstanceId);
        if (targetInstanceId === undefined) continue;
        yield* move(thread, targetInstanceId, thread.runningRunId, {
          stopKey: `${thread.id}:${thread.runningRunId}`,
        });
      }
      const failed = yield* projections.getLimitRecoveryCandidates({
        now,
        autoResume: true,
        snooze: preferences.snoozeLimitedThreads,
      });
      for (const thread of failed) {
        if (moved.has(thread.id) || !thread.latestRunId || !thread.usageLimitResetAt) continue;
        if (!longLimit(thread.providerInstanceId, Date.parse(thread.usageLimitResetAt))) continue;
        const listed = active.find((candidate) => candidate.id === thread.id);
        const targetInstanceId = pickOff(
          thread.modelSelection.model,
          thread.providerInstanceId,
          listed ? apartFrom(listed) : [],
        );
        if (targetInstanceId === undefined) continue;
        yield* move(thread, targetInstanceId, thread.latestRunId, {
          stopKey: `${thread.id}:${thread.latestRunId}`,
        });
      }
      // Threads kept apart that share an account: an idle one moves to an account with room and none of the
      // others, so the move cuts no turn.
      for (const thread of active) {
        if (!apart.has(thread.id) || thread.runningRunId !== null || moved.has(thread.id)) continue;
        if (!pool.includes(thread.providerInstanceId)) continue;
        const apartAccounts = apartFrom(thread);
        if (!apartAccounts.includes(accountOf(thread))) continue;
        const targetInstanceId = pickFor(
          thread.modelSelection.model,
          thread.providerInstanceId,
          apartAccounts,
        );
        if (targetInstanceId === undefined) continue;
        yield* move(thread, targetInstanceId, `idle:${nowMs}`, { reason: "apart", perTick: true });
      }
      // Only a nearly used-up account moves threads, between turns so no turn is cut; 90% only steers new ones.
      for (const thread of active) {
        if (thread.runningRunId !== null || moved.has(thread.id)) continue;
        const provider = providers.find((p) => p.instanceId === thread.providerInstanceId);
        const fullUntil =
          provider &&
          poolAccountBlockedUntil(
            provider,
            thread.modelSelection.model,
            nowMs,
            NEARLY_FULL_PERCENT,
          );
        if (fullUntil === undefined || !longLimit(thread.providerInstanceId, fullUntil)) continue;
        const targetInstanceId = pick(thread, thread.providerInstanceId);
        if (targetInstanceId === undefined) continue;
        // An idle thread on a used-up account, as one whose failed turn a later run replaced.
        const usedUpUntil =
          provider && poolAccountBlockedUntil(provider, thread.modelSelection.model, nowMs);
        yield* move(
          thread,
          targetInstanceId,
          `idle:${nowMs}`,
          usedUpUntil !== undefined && longLimit(thread.providerInstanceId, usedUpUntil)
            ? { perTick: true, stopKey: `${thread.id}:used-up:${usedUpUntil}` }
            : { reason: "nearlyFull", perTick: true },
        );
      }
    }
    if (yield* due.isIdle(nowMs)) return;
    const candidates = yield* projections.getLimitRecoveryCandidates({
      now,
      includePendingResumes: true,
      autoResume: preferences.autoResumeLimitedThreads,
      snooze: preferences.snoozeLimitedThreads,
    });
    let acted = false;
    const waiting = new Map<ProviderInstanceId, number>();
    for (const thread of candidates) {
      if (moved.has(thread.id)) continue;
      const tries =
        thread.refusedContinuationOfRunId === undefined ? 0 : (earlyTries.get(thread.id) ?? 0);
      // Another refusal without a reset would lose the one this thread still waits for.
      const mayResumeEarly = !thread.refusedWithoutReset && tries < MAX_EARLY_TRIES;
      const commandFor = (refilled: boolean, candidate = thread) =>
        limitRecoveryCommand(
          candidate,
          preferences.autoResumeLimitedThreads,
          nowMs,
          preferences.snoozeLimitedThreads,
          refilled,
        );
      const command = commandFor(
        refill > (refillsTried.get(thread.id) ?? 0) &&
          mayResumeEarly &&
          refills?.hasRefilled(thread, nowMs) === true,
      );
      if (command === null) {
        const { providerInstanceId, latestRunCompletedAt, snoozedUntil } = thread;
        // Reads go on through a snooze that ends before the reset, so its refill is not missed.
        const wakesEarly =
          snoozedUntil != null &&
          DateTime.toEpochMillis(snoozedUntil) < Date.parse(thread.usageLimitResetAt ?? "");
        if (
          mayResumeEarly &&
          latestRunCompletedAt != null &&
          commandFor(true, wakesEarly ? { ...thread, snoozedUntil: null } : thread)?.type ===
            "message.dispatch"
        )
          waiting.set(
            providerInstanceId,
            Math.max(
              waiting.get(providerInstanceId) ?? -Infinity,
              DateTime.toEpochMillis(latestRunCompletedAt),
            ),
          );
        continue;
      }
      // A failed early send waits for the reset or another refill instead of repeating every tick.
      const early =
        command.type === "message.dispatch" && Date.parse(thread.usageLimitResetAt ?? "") > nowMs;
      acted ||= !early;
      if (early) refillsTried.set(thread.id, refill);
      yield* Effect.gen(function* () {
        if (command.type === "thread.metadata.update" && command.limitRecovery != null) {
          yield* orchestrator.autoArmLimitRecovery({
            commandId: command.commandId,
            threadId: command.threadId,
            limitRecovery: command.limitRecovery,
          });
        } else {
          yield* threads.dispatch(command);
          if (early) earlyTries.set(thread.id, tries + 1);
        }
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestration-v2.limit-recovery.dispatch-failed", {
            threadId: thread.id,
            cause,
          }),
        ),
      );
    }
    waitingSince = waiting;
    minIntervalMs = Duration.toMillis(
      resolveServerBackgroundActivitySettings(preferences).providerHealthRefreshInterval,
    );
    if (waiting.size > 0) yield* followRefills;
    let rereadDueAt = Infinity;
    for (const [instanceId, attempt] of rereads)
      if (!attempt.running && !waiting.has(instanceId)) rereads.delete(instanceId);
    for (const [instanceId, sinceMs] of waiting) {
      const at = rereadAt(instanceId, sinceMs, nowMs);
      if (at <= nowMs) yield* reread(instanceId, nowMs);
      else rereadDueAt = Math.min(rereadDueAt, at);
    }
    // A sweep that acted, or failed to, re-checks on the next tick.
    if (acted) return;
    const wakeAt = yield* projections.getLimitRecoveryWakeAt(now);
    if (wakeAt !== null) yield* followRefills;
    // A thread that began waiting during this sweep keeps its readings.
    else if ((yield* due.version) === readVersion) refills = null;
    nextAt = Math.min(wakeAt ?? Infinity, rereadDueAt);
    yield* due.record(readVersion, nextAt, nowMs);
  });
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const sweep = yield* makeSweep;
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("usage-limit-recovery", sweep());
  }),
);
