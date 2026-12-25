// oxlint-disable effecttsgo/node-builtin-import -- empty temporary Claude homes for the session count.
import type { ServerProvider } from "@t3tools/contracts/server";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2Command,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import {
  makeRun,
  makeThread,
  runEvent,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { limitRecoveryCommand } from "./usageLimitRecovery.ts";

// The fork's account-pool sweep, read one decision at a time: the registry's usage, the threads and the
// dispatches are the inputs and outputs, so they stay mocks here (upstream's rule targets its own tests).
/* oxlint-disable t3code/no-mock-soup-in-tests */
const now = Date.parse("2026-10-18T15:00:00.000Z");
const a = ProviderInstanceId.make("claude_a");
const b = ProviderInstanceId.make("claude_b");
const threadId = ThreadId.make("thread:limited");
const runId = RunId.make("run:limited");
const modelSelection = { instanceId: a, model: "claude-opus-5-5" };
// Empty homes, so the session counts never read this machine's transcripts.
const home = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "pool-sweep-"));
const providerInstances = Object.fromEntries(
  [a, b].map((instanceId) => [
    instanceId,
    {
      driver: ProviderDriverKind.make("claudeAgent"),
      config: { homePath: NodePath.join(home, instanceId) },
    },
  ]),
);

const account = (instanceId: ProviderInstanceId, usedPercent: number, resetsAt: string) =>
  ({
    instanceId,
    enabled: true,
    status: "ready",
    auth: { status: "authenticated" },
    usageLimits: {
      checkedAt: "2026-10-18T14:59:00.000Z",
      windows: [{ id: "seven_day", kind: "weekly", label: "Weekly", usedPercent, resetsAt }],
    },
  }) as unknown as ServerProvider;

const sweepOnce = (input: {
  readonly aResetsAt: string;
  readonly aUsed?: number;
  readonly running: boolean;
  readonly failed: boolean;
  // A thread kept apart from this one, on B.
  readonly apartOnB?: boolean;
  // Refuses this many account switches, as for background work, before taking one.
  readonly refuseSwitches?: number;
  readonly sweeps?: number;
}) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(now);
    const dispatched: Array<OrchestrationV2Command> = [];
    let refused = 0;
    const candidate = {
      id: threadId,
      providerInstanceId: a,
      modelSelection,
      status: "failed",
      lastErrorClass: "usage_limit",
      latestRunId: runId,
      latestRunModel: modelSelection.model,
      usageLimitResetAt: input.aResetsAt,
      archivedAt: null,
      settledOverride: null,
      pendingRuntimeRequest: null,
      latestRunCompletedAt: DateTime.makeUnsafe(now - 60_000),
      updatedAt: DateTime.makeUnsafe(now - 60_000),
      limitRecovery: null,
      snoozedUntil: null,
    } as unknown as ProjectionStore.ProjectionLimitRecoveryCandidate & {
      readonly latestRunModel: string;
    };
    const layer = Layer.mergeAll(
      ServerSettings.layerTest({
        accountPool: [a, b],
        accountPoolApart: input.apartOnB ? [threadId, ThreadId.make("thread:apart")] : [],
        providerInstances,
      }),
      Layer.mock(ProviderRegistry.ProviderRegistry)({
        getProviders: Effect.succeed([
          account(a, input.aUsed ?? 100, input.aResetsAt),
          account(b, 5, "2026-10-21T23:00:00.000Z"),
        ]),
      }),
      Layer.mock(ProjectionStore.ProjectionStoreV2)({
        getActiveThreads: () =>
          Effect.succeed([
            {
              id: threadId,
              providerInstanceId: a,
              modelSelection,
              createdAt: DateTime.makeUnsafe(now - 3_600_000),
              runningRunId: input.running ? runId : null,
            },
            ...(input.apartOnB
              ? [
                  {
                    id: ThreadId.make("thread:apart"),
                    providerInstanceId: b,
                    modelSelection: { instanceId: b, model: "claude-opus-5-5" },
                    createdAt: DateTime.makeUnsafe(now - 3_600_000),
                    runningRunId: RunId.make("run:apart"),
                  },
                ]
              : []),
          ]),
        getLimitRecoveryCandidates: () => Effect.succeed(input.failed ? [candidate] : []),
        getLimitRecoveryWakeAt: () => Effect.succeed(null),
      }),
      Layer.mock(Orchestrator.OrchestratorV2)({ streamDomainEvents: Stream.empty }),
      Layer.mock(ThreadManagement.ThreadManagementService)({
        dispatch: (command) =>
          Effect.suspend(() => {
            dispatched.push(command as OrchestrationV2Command);
            if (command.type === "provider.switch" && refused < (input.refuseSwitches ?? 0)) {
              refused += 1;
              return Effect.die(new Error("still running background work"));
            }
            return Effect.succeed({ sequence: dispatched.length, storedEvents: [] });
          }),
      }),
    );
    const sweep = yield* UsageLimitRecoveryWorker.makeSweep.pipe(
      Effect.provide(layer),
      Effect.scoped,
    );
    for (let index = 0; index < (input.sweeps ?? 1); index++) {
      yield* sweep().pipe(Effect.provide(layer));
    }
    return dispatched;
  });

it.effect("moves a turn held by a used-up account to the account with room", () =>
  Effect.gen(function* () {
    const dispatched = yield* sweepOnce({
      aResetsAt: "2026-10-19T19:00:00.000Z",
      running: true,
      failed: false,
    });
    assert.deepEqual(
      dispatched.map((command) => command.type),
      ["provider.switch", "message.dispatch"],
    );
    const [switched, message] = dispatched;
    assert.equal(switched?.type === "provider.switch" && switched.modelSelection.instanceId, b);
    assert.deepEqual(message?.type === "message.dispatch" && message.dispatchMode, {
      type: "queue_after_active",
    });
  }),
);

it.effect("shares an account with a thread kept apart when no other account has room", () =>
  Effect.gen(function* () {
    const dispatched = yield* sweepOnce({
      aResetsAt: "2026-10-19T19:00:00.000Z",
      running: true,
      failed: false,
      apartOnB: true,
    });
    const [switched] = dispatched;
    assert.equal(switched?.type === "provider.switch" && switched.modelSelection.instanceId, b);
  }),
);

it.effect("moves a thread whose turn failed on a long limit and starts it again", () =>
  Effect.gen(function* () {
    const dispatched = yield* sweepOnce({
      aResetsAt: "2026-10-19T19:00:00.000Z",
      running: false,
      failed: true,
    });
    const message = dispatched.find((command) => command.type === "message.dispatch");
    assert.deepEqual(message?.type === "message.dispatch" && message.dispatchMode, {
      type: "queue_after_active",
    });
  }),
);

it.effect("stops a thread's work once when it holds up a move off a limit, then moves it", () =>
  Effect.gen(function* () {
    const dispatched = yield* sweepOnce({
      aResetsAt: "2026-10-19T19:00:00.000Z",
      running: false,
      failed: true,
      refuseSwitches: 2,
      sweeps: 3,
    });
    assert.deepEqual(
      dispatched.map((command) => command.type),
      ["provider.switch", "thread.stop", "provider.switch", "provider.switch", "message.dispatch"],
    );
    const stop = dispatched[1];
    assert.equal(stop?.type === "thread.stop" && stop.stopDelegatedTasks, false);
    // A refused command replays its refusal, so each try has its own.
    const ids = dispatched
      .filter((command) => command.type === "provider.switch")
      .map((command) => command.commandId);
    assert.equal(new Set(ids).size, 3);
  }),
);

it.effect("stops an idle thread's work once when it holds up a move off a used-up account", () =>
  Effect.gen(function* () {
    // As after a restart, when a run that reattached the thread replaced its failed turn.
    const dispatched = yield* sweepOnce({
      aResetsAt: "2026-10-19T19:00:00.000Z",
      running: false,
      failed: false,
      refuseSwitches: 2,
      sweeps: 3,
    });
    assert.deepEqual(
      dispatched.map((command) => command.type),
      ["provider.switch", "thread.stop", "provider.switch", "provider.switch", "message.dispatch"],
    );
    const message = dispatched.at(-1);
    assert.match(
      message?.type === "message.dispatch" ? message.text : "",
      /reached its usage limit/,
    );
  }),
);

it.effect("waits for work to finish before moving a thread off a nearly full account", () =>
  Effect.gen(function* () {
    const dispatched = yield* sweepOnce({
      aResetsAt: "2026-10-19T19:00:00.000Z",
      aUsed: 98,
      running: false,
      failed: false,
      refuseSwitches: 2,
      sweeps: 3,
    });
    assert.deepEqual(
      dispatched.map((command) => command.type),
      ["provider.switch", "provider.switch", "provider.switch", "message.dispatch"],
    );
  }),
);

it.effect("waits out a limit that lifts within half an hour", () =>
  Effect.gen(function* () {
    const dispatched = yield* sweepOnce({
      aResetsAt: "2026-10-18T15:20:00.000Z",
      running: true,
      failed: true,
    });
    assert.deepEqual(dispatched, []);
  }),
);

it.effect("moves a thread off a nearly used-up account between turns, never cutting one", () =>
  Effect.gen(function* () {
    const at = (aUsed: number, running: boolean) =>
      sweepOnce({ aResetsAt: "2026-10-19T19:00:00.000Z", aUsed, running, failed: false });
    assert.deepEqual(yield* at(97, true), []);
    // 96% would pass the 90% room by the reset, but a projection never moves a thread.
    assert.deepEqual(yield* at(96, false), []);
    const [switched, message] = yield* at(97, false);
    assert.equal(switched?.type === "provider.switch" && switched.modelSelection.instanceId, b);
    assert.match(
      message?.type === "message.dispatch" ? message.text : "",
      /nearly at its usage limit/,
    );
  }),
);

// B holds six running threads and sits at 50% of a five-hour window that resets in three hours.
const busyHome = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "pool-busy-"));
const busyInstances = Object.fromEntries(
  [a, b].map((instanceId) => [
    instanceId,
    {
      driver: ProviderDriverKind.make("claudeAgent"),
      config: { homePath: NodePath.join(busyHome, instanceId) },
    },
  ]),
);
NodeFS.mkdirSync(NodePath.join(busyHome, b, "projects", "repo"), { recursive: true });
for (let index = 0; index < 6; index++) {
  const transcript = NodePath.join(busyHome, b, "projects", "repo", `${index}.jsonl`);
  NodeFS.writeFileSync(transcript, "{}\n");
  NodeFS.utimesSync(transcript, (now - 60_000) / 1000, (now - 60_000) / 1000);
}
const withWindows = (instanceId: ProviderInstanceId, windows: ReadonlyArray<unknown>) =>
  ({
    instanceId,
    enabled: true,
    status: "ready",
    auth: { status: "authenticated" },
    usageLimits: { checkedAt: "2026-10-18T14:59:00.000Z", windows },
  }) as unknown as ServerProvider;
const busyB = withWindows(b, [
  {
    id: "five_hour",
    kind: "session",
    label: "Session",
    usedPercent: 50,
    resetsAt: "2026-10-18T18:00:00.000Z",
    windowDurationMins: 300,
  },
  {
    id: "seven_day",
    kind: "weekly",
    label: "Weekly",
    usedPercent: 20,
    resetsAt: "2026-10-21T23:00:00.000Z",
    windowDurationMins: 7 * 24 * 60,
  },
]);
const quietA = withWindows(a, [
  { id: "five_hour", kind: "session", label: "Session", usedPercent: 0, windowDurationMins: 300 },
  {
    id: "seven_day",
    kind: "weekly",
    label: "Weekly",
    usedPercent: 0,
    resetsAt: "2026-10-25T19:00:00.000Z",
    windowDurationMins: 7 * 24 * 60,
  },
]);

const sweepBusy = (
  threads: ReadonlyArray<{ id: string; running: boolean; ageHours: number }>,
  apart: ReadonlyArray<string>,
) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(now);
    const dispatched: Array<OrchestrationV2Command> = [];
    const layer = Layer.mergeAll(
      ServerSettings.layerTest({
        accountPool: [a, b],
        accountPoolApart: apart.map((id) => ThreadId.make(id)),
        providerInstances: busyInstances,
      }),
      Layer.mock(ProviderRegistry.ProviderRegistry)({
        getProviders: Effect.succeed([quietA, busyB]),
      }),
      Layer.mock(ProjectionStore.ProjectionStoreV2)({
        getActiveThreads: () =>
          Effect.succeed(
            threads.map((thread) => ({
              id: ThreadId.make(thread.id),
              providerInstanceId: b,
              modelSelection: { instanceId: b, model: "claude-opus-5-5" },
              createdAt: DateTime.makeUnsafe(now - thread.ageHours * 3_600_000),
              runningRunId: thread.running ? RunId.make(`run:${thread.id}`) : null,
            })),
          ),
        getLimitRecoveryCandidates: () => Effect.succeed([]),
        getLimitRecoveryWakeAt: () => Effect.succeed(null),
      }),
      Layer.mock(Orchestrator.OrchestratorV2)({ streamDomainEvents: Stream.empty }),
      Layer.mock(ThreadManagement.ThreadManagementService)({
        dispatch: (command) =>
          Effect.sync(() => {
            dispatched.push(command as OrchestrationV2Command);
            return { sequence: dispatched.length, storedEvents: [] };
          }),
      }),
    );
    const sweep = yield* UsageLimitRecoveryWorker.makeSweep.pipe(
      Effect.provide(layer),
      Effect.scoped,
    );
    yield* sweep().pipe(Effect.provide(layer));
    return dispatched.flatMap((command) =>
      command.type === "provider.switch" ? [command.threadId] : [],
    );
  });

it.effect("moves an idle thread kept apart off the account it shares, never a running one", () =>
  Effect.gen(function* () {
    const moved = yield* sweepBusy(
      [
        { id: "thread:ltm", running: false, ageHours: 9 },
        { id: "thread:infra", running: true, ageHours: 8 },
        { id: "thread:worker", running: true, ageHours: 1 },
      ],
      ["thread:ltm", "thread:infra"],
    );
    // The running infra lead stays put.
    assert.deepEqual(moved, ["thread:ltm"]);
  }),
);
/* oxlint-enable t3code/no-mock-soup-in-tests */

it.effect("idle sweeps skip SQL until the next wake time or a relevant event", () =>
  Effect.gen(function* () {
    const startMs = Date.parse("2026-07-01T09:00:00.000Z");
    yield* TestClock.setTime(startMs);
    const startAt = DateTime.makeUnsafe(startMs);
    const queries = yield* Queue.unbounded<number>();
    const settings = {
      autoResumeLimitedThreads: true,
      snoozeLimitedThreads: false,
    };

    const databaseLayer = SqlitePersistence.layerMemory;
    const baseRuntime = ProviderReplayHarness.layerWithRegistry(
      { name: "usage-limit-recovery-worker" },
      ProviderAdapterRegistry.layerFromAdapters([]),
      { databaseLayer, runEffectWorker: false, settings },
    );
    const observedProjectionStore = Layer.effect(
      ProjectionStore.ProjectionStoreV2,
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        return ProjectionStore.ProjectionStoreV2.of({
          ...store,
          getLimitRecoveryCandidates: (now) =>
            Clock.currentTimeMillis.pipe(
              Effect.flatMap((nowMs) => Queue.offer(queries, nowMs - startMs)),
              Effect.andThen(store.getLimitRecoveryCandidates(now)),
            ),
        });
      }),
    ).pipe(Layer.provide(baseRuntime));

    const workerDeps = Layer.mergeAll(
      baseRuntime,
      observedProjectionStore,
      Scheduler.layer,
      ServerSettings.layerTest(settings),
    );

    const threadId = ThreadId.make("thread:limit-recovery-idle-sweep");
    const armedRunId = RunId.make("run:limit-recovery-armed");
    const failedRunId = RunId.make("run:limit-recovery-failed");

    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      // Seed one armed thread whose resetAt is 60s ahead so SQLite reports a 60s wake time.
      const thread = makeThread(threadId, startAt, {
        limitRecovery: {
          runId: armedRunId,
          resetAt: DateTime.formatIso(DateTime.makeUnsafe(startMs + 60_000)),
          autoResume: true,
        },
      });
      yield* sink.write({
        events: [
          threadCreatedEvent("event:limit-sweep:thread", thread, startAt),
          runEvent(
            "event:limit-sweep:armed-run",
            "run.created",
            makeRun(threadId, armedRunId, startAt, {
              status: "completed",
              completedAt: startAt,
            }),
            startAt,
          ),
        ],
      });

      // The fork's account pool reads the registry; an empty pool never asks it for anything.
      yield* Layer.build(
        UsageLimitRecoveryWorker.layer.pipe(Layer.provide(ProviderRegistry.layerEmpty)),
      );

      assert.equal(yield* Queue.take(queries), 0);
      // Eleven idle ticks before the recorded wake time, then the wake tick itself.
      yield* TestClock.adjust("60 seconds");
      assert.equal(yield* Queue.take(queries), 60_000);

      const streamingEvent: OrchestrationV2DomainEvent = turnItemUpdatedEvent(
        "event:limit-sweep:assistant-delta",
        {
          id: TurnItemId.make("item:limit-sweep:assistant"),
          threadId,
          runId: armedRunId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "running",
          title: null,
          startedAt: DateTime.makeUnsafe(startMs + 60_000),
          completedAt: null,
          updatedAt: DateTime.makeUnsafe(startMs + 60_000),
          type: "assistant_message",
          messageId: MessageId.make("message:limit-sweep:assistant"),
          text: "working",
          streaming: true,
        },
        DateTime.makeUnsafe(startMs + 60_000),
      );
      yield* sink.write({ events: [streamingEvent] });
      yield* TestClock.adjust("30 seconds");

      const failedAt = DateTime.makeUnsafe(startMs + 90_000);
      yield* sink.write({
        events: [
          runEvent(
            "event:limit-sweep:failed-run",
            "run.updated",
            makeRun(threadId, failedRunId, failedAt, {
              ordinal: 2,
              status: "failed",
              completedAt: failedAt,
            }),
            failedAt,
          ),
        ],
      });
      yield* TestClock.adjust("5 seconds");
      // A streaming item does not wake the worker; the failed run does on the 95s tick.
      assert.equal(yield* Queue.take(queries), 95_000);
    }).pipe(Effect.provide(workerDeps));
  }),
);

const HOUR_MS = 60 * 60 * 1000;
const nowMs = Date.parse("2026-10-19T12:00:00.000Z");

const failedThread = (failedAgoMs: number, resetAgoMs: number) => {
  const failedAt = DateTime.makeUnsafe(nowMs - failedAgoMs);
  const candidate: ProjectionStore.ProjectionLimitRecoveryCandidate = {
    id: ThreadId.make("thread:limited"),
    providerInstanceId: a,
    modelSelection,
    status: "failed",
    lastErrorClass: "usage_limit",
    usageLimitResetAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs - resetAgoMs)),
    latestRunId: RunId.make("run:limited"),
    latestRunCompletedAt: failedAt,
    updatedAt: failedAt,
    archivedAt: null,
    settledOverride: null,
    pendingRuntimeRequest: null,
    limitRecovery: null,
    snoozedUntil: null,
  };
  return candidate;
};

describe("limitRecoveryCommand arming", () => {
  it("does not freshly arm a failure whose reset passed days ago", () => {
    const thread = failedThread(5 * 24 * HOUR_MS, 4 * 24 * HOUR_MS);
    assert.isNull(limitRecoveryCommand(thread, true, nowMs));
    assert.isNull(limitRecoveryCommand(thread, true, nowMs, true));
  });

  it("still arms a failure whose reset only just passed", () => {
    const thread = failedThread(6 * HOUR_MS, HOUR_MS);
    const arm = limitRecoveryCommand(thread, true, nowMs);
    assert.equal(arm?.type, "thread.metadata.update");
  });

  it.effect.each([
    { cancel: "after its limit", cancelStatus: "failed", resumed: false },
    { cancel: "as its limit lands", cancelStatus: "cancel_requested", resumed: false },
    { cancel: "never", cancelStatus: null, resumed: true },
  ] as const)(
    "a delegated child whose task is cancelled $cancel resumes at the reset: $resumed",
    ({ cancel, cancelStatus, resumed }) =>
      Effect.gen(function* () {
        const driver = ProviderDriverKind.make("claudeAgent");
        const instanceId = ProviderInstanceId.make("claudeAgent");
        const modelSelection = { instanceId, model: "claude-test" };
        const cwd = yield* checkpointWorkspace("task-cancel-usage-limit");
        let limitInFlight: Effect.Effect<void> = Effect.void;
        const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
        const adapter = McpToolkitSupport.makeScriptedProviderAdapter({
          instanceId,
          driver,
          model: modelSelection.model,
          cwd,
          capabilities: ClaudeProviderCapabilities,
          turns,
          onInterrupt: () => Effect.suspend(() => limitInFlight),
        });
        const sweeps = new Map<string, Effect.Effect<void>>();
        const base = McpToolkitSupport.makeMcpTestBaseLayer({
          prefix: "t3-task-cancel-usage-limit-",
          name: "task-cancel-usage-limit",
          adapterRegistry: ProviderAdapterRegistry.layerSingle(adapter),
          settings: { autoResumeLimitedThreads: true },
          environmentDescriptor: descriptorOf(
            EnvironmentId.make("environment:task-cancel-limit"),
            "Task Cancel Limit",
          ),
        });
        const layerTest = Layer.merge(
          OrchestratorMcpService.layer,
          UsageLimitRecoveryWorker.layer.pipe(
            Layer.provide(
              Layer.succeed(Scheduler.Scheduler, {
                register: <E, R>(name: string, work: Effect.Effect<void, E, R>) =>
                  Effect.gen(function* () {
                    const context = yield* Effect.context<R>();
                    sweeps.set(name, work.pipe(Effect.provideContext(context), Effect.orDie));
                  }),
              }),
            ),
          ),
        ).pipe(Layer.provideMerge(base));

        yield* Effect.gen(function* () {
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const parentThreadId = ThreadId.make("thread:task-cancel-limit-parent");
          // Read the cursor before forking: `streamDomainEvents` reads it only once the fiber
          // runs, so an event committed in between would be missed and the join would hang.
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            eventSink
              .latestSequence()
              .pipe(
                Effect.flatMap((afterSequence) =>
                  orchestrator
                    .streamDomainEventsFrom(afterSequence)
                    .pipe(
                      Stream.filter(predicate),
                      Stream.take(1),
                      Stream.runDrain,
                      Effect.forkScoped,
                    ),
                ),
              );
          const turnRunning = () =>
            watch(
              (event) =>
                event.type === "provider-turn.updated" && event.payload.status === "running",
            );
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-parent"),
            threadId: parentThreadId,
            projectId: ProjectId.make("project:task-cancel-limit"),
            title: "Parent",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const parentRunning = yield* turnRunning();
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("start-parent"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:start-parent"),
            text: "Delegate a review",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          yield* Fiber.join(parentRunning);
          const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
          const childRunning = yield* turnRunning();
          const delegation = {
            type: "delegated_task.request",
            commandId: CommandId.make("delegate"),
            parentThreadId,
            parentRunId: parentRun.id,
            parentNodeId: parentRun.rootNodeId!,
            task: "Review the change",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "always",
            createdBy: "agent",
            creationSource: "mcp",
          } as const;
          yield* orchestrator.dispatch(delegation);
          yield* worker.drain();
          yield* Fiber.join(childRunning);
          const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents[0]!;
          const childThreadId = task.childThreadId!;
          const child = turns.find((entry) => entry.turn.threadId === childThreadId)!;
          const childTurn = (yield* orchestrator.getThreadProjection(childThreadId))
            .providerTurns[0]!;
          const sweep = Effect.andThen(
            Effect.suspend(() => sweeps.get("usage-limit-recovery")!),
            worker.drain(),
          );
          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:task-cancel-limit"),
            requestNamespace: "provider-session:task-cancel-limit",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:task-cancel-limit",
              providerInstanceId: instanceId,
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };
          const cancelTask = Effect.gen(function* () {
            const result = yield* service.cancelTask(scope, {
              taskId: task.id,
              clientRequestId: "cancel-task",
            });
            yield* worker.drain();
            return result.status;
          });
          const now = yield* DateTime.now;
          const childFailed = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === child.turn.runId &&
              event.payload.status === "failed",
          );
          const hitLimit = Effect.forEach(
            [
              {
                type: "provider_turn.updated",
                driver,
                providerTurn: { ...childTurn, status: "failed", completedAt: now },
              },
              {
                type: "turn.terminal",
                driver,
                providerThreadId: childTurn.providerThreadId,
                providerTurnId: childTurn.id,
                runOrdinal: child.turn.runOrdinal,
                failureItemOrdinal: 1,
                status: "failed",
                failure: {
                  class: "usage_limit",
                  message: "Claude usage limit reached.",
                  code: null,
                  retryable: null,
                  resetAt: DateTime.formatIso(DateTime.add(now, { minutes: 1 })),
                },
                threadDisposition: "reusable",
              },
            ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
            (event) => Queue.offer(child.events, event),
            { discard: true },
          );
          let cancelled: string | null = null;
          if (cancel === "as its limit lands") {
            limitInFlight = hitLimit;
            cancelled = yield* cancelTask;
          } else {
            yield* hitLimit;
          }
          yield* Fiber.join(childFailed);
          yield* worker.drain();
          yield* sweep;
          if (cancel === "after its limit") cancelled = yield* cancelTask;
          if (cancel === "never") {
            const sibling = { ...delegation, commandId: CommandId.make("waiting-sibling") };
            yield* orchestrator.dispatch(sibling);
            const siblings = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents;
            const parked = yield* Deferred.make<void>();
            const start = yield* worker
              .runOnce({
                launchSlot: { capacity: 1, release: Deferred.succeed(parked, undefined) },
              })
              .pipe(Effect.forkScoped);
            yield* Deferred.await(parked);
            yield* TestClock.adjust("59 seconds");
            yield* orchestrator.dispatch(sibling);
            assert.deepEqual(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.map(
                (item) => item.id,
              ),
              siblings.map((item) => item.id),
            );
            assert.lengthOf(turns, 2);
            yield* service.cancelTask(scope, {
              taskId: siblings.find((item) => item.id !== task.id)!.id,
              clientRequestId: "cancel-waiting",
            });
            yield* Fiber.join(start);
            yield* TestClock.adjust("1 second");
            assert.lengthOf(turns, 2);
          }
          assert.equal(cancelled, cancelStatus);
          if (cancel !== "never") yield* TestClock.adjust("1 minute");
          yield* sweep;
          const childAfter = yield* orchestrator.getThreadProjection(childThreadId);
          assert.deepEqual(
            childAfter.messages.flatMap((message) =>
              message.role === "user" ? [message.text] : [],
            ),
            resumed ? ["Review the change", "Continue where you left off."] : ["Review the change"],
          );
        }).pipe(Effect.provide(layerTest));
      }),
  );
});
