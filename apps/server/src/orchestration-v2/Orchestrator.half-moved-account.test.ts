import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ScheduledTaskId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2Command } from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderSessionManager from "./ProviderSessionManager.ts";

const a = ProviderInstanceId.make("account_a");
const b = ProviderInstanceId.make("account_b");
const driver = ProviderDriverKind.make("codex");
const model = "gpt-5.1-codex";
const capabilities = {
  ...CodexProviderCapabilities,
  sessions: {
    ...CodexProviderCapabilities.sessions,
    supportsMultipleProviderThreadsPerSession: false,
  },
};
// The fresh-session schedule's conversation; the main one never has work.
let working = false;

const adapterFor = (instanceId: ProviderInstanceId) =>
  ({
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(capabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
    openSession: (input: { readonly providerSessionId: ProviderSessionId }) =>
      Effect.map(DateTime.now, (now) => ({
        instanceId,
        driver,
        providerSessionId: input.providerSessionId,
        providerSession: {
          id: input.providerSessionId,
          driver,
          providerInstanceId: instanceId,
          status: "ready" as const,
          cwd: process.cwd(),
          model,
          capabilities,
          createdAt: now,
          updatedAt: now,
          lastError: null,
        },
        events: Stream.never,
        hasPendingBackgroundWork: Effect.sync(
          () => working && input.providerSessionId === "session:schedule",
        ),
      })),
  }) as unknown as ProviderAdapter.ProviderAdapter["Service"];

const layerTest = Layer.mergeAll(
  SqlitePersistence.layerMemory,
  ProjectionStore.layer.pipe(
    Layer.provide(NodeCrypto.layerDigest),
    Layer.provide(SqlitePersistence.layerMemory),
  ),
  ProviderReplayHarness.layerWithRegistry(
    { name: "half-moved-account" },
    ProviderAdapterRegistry.layerFromAdapters([adapterFor(a), adapterFor(b)], {
      continuationKeys: { [a]: "shared-history", [b]: "shared-history" },
    }),
    {
      databaseLayer: SqlitePersistence.layerMemory,
      runEffectWorker: false,
      settings: { accountPool: [a, b] },
    },
  ),
);

// The sports trader's thread on Dec 26: the main conversation idle on A, and beside it, also on A, the
// day's fresh-session schedule run with its background commands.
const twoConversations = Effect.fn(function* () {
  working = false;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const now = yield* DateTime.now;
  const threadId = ThreadId.make("thread:half-moved");
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create"),
    threadId,
    projectId: ProjectId.make("project:half-moved"),
    title: "Half moved",
    modelSelection: { instanceId: a, model },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  for (const name of ["schedule", "main"]) {
    const providerSessionId = ProviderSessionId.make(`session:${name}`);
    const live = yield* sessions.open({
      threadId,
      providerSessionId,
      modelSelection: { instanceId: a, model },
      runtimePolicy: { runtimeMode: "full-access", interactionMode: "default", cwd: process.cwd() },
    });
    yield* projections.apply({
      id: EventId.make(`session:${name}`),
      type: "provider-session.attached",
      threadId,
      occurredAt: now,
      payload: live.providerSession,
    });
    yield* projections.apply({
      id: EventId.make(`provider-thread:${name}`),
      type: "provider-thread.updated",
      threadId,
      occurredAt: now,
      payload: {
        id: ProviderThreadId.make(`provider-thread:${name}`),
        driver,
        providerInstanceId: a,
        providerSessionId,
        appThreadId: threadId,
        ownerNodeId: null,
        nativeThreadRef: { driver, nativeId: `native-${name}`, strength: "strong" },
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: null,
        lastRunOrdinal: null,
        handoffIds: [],
        forkedFrom: null,
        createdAt: now,
        updatedAt: now,
      },
    });
  }
  yield* projections.apply({
    id: EventId.make("active-provider-thread"),
    type: "thread.metadata-updated",
    threadId,
    occurredAt: now,
    payload: {
      ...(yield* projections.getThread(threadId)),
      activeProviderThreadId: ProviderThreadId.make("provider-thread:main"),
    },
  });
  const move = orchestrator.dispatch({
    type: "provider.switch",
    commandId: CommandId.make("account-move-switch:1"),
    threadId,
    modelSelection: { instanceId: b, model },
  });
  const send = (
    commandId: string,
    extra: Partial<Extract<OrchestrationV2Command, { type: "message.dispatch" }>> = {},
  ) =>
    orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(commandId),
      threadId,
      messageId: MessageId.make(`message:${commandId}`),
      text: "check the engine",
      attachments: [],
      dispatchMode: { type: "start_immediately" },
      createdBy: "agent",
      creationSource: "mcp",
      ...extra,
    });
  const account = Effect.gen(function* () {
    const { runs } = yield* projections.getThreadRecords(threadId, ["runs"]);
    return {
      thread: (yield* projections.getThread(threadId)).providerInstanceId,
      runs: runs.map((run) => run.providerInstanceId),
    };
  });
  // The switch went through, then the schedule's conversation started a command before the move's message.
  const halfMove = move.pipe(
    Effect.andThen(
      Effect.sync(() => {
        working = true;
      }),
    ),
  );
  return { send, account, move, halfMove };
});

it.effect("an account switch waits for work in any of the thread's conversations", () =>
  Effect.gen(function* () {
    const { account, move } = yield* twoConversations();
    working = true;
    const refused = yield* move.pipe(Effect.flip);
    assert.include(String(refused.cause), "still running background agents or commands");
    assert.deepEqual(yield* account, { thread: a, runs: [] });
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("a scheduled task runs beside the background work that held up an account move", () =>
  Effect.gen(function* () {
    const { send, account, halfMove } = yield* twoConversations();
    yield* halfMove;
    // The move's own message must not run on the account it says the thread left.
    const refused = yield* send("account-move:1", { creationSource: "server" }).pipe(Effect.flip);
    assert.include(String(refused.cause), "still running background agents or commands");
    assert.deepEqual(yield* account, { thread: b, runs: [] });
    yield* send("scheduled-task:1", { scheduledTaskId: ScheduledTaskId.make("scheduled-task:1") });
    assert.deepEqual(yield* account, { thread: a, runs: [a] });
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("the phone's stored account pick doesn't strand its message either", () =>
  Effect.gen(function* () {
    const { send, account, halfMove } = yield* twoConversations();
    yield* halfMove;
    yield* send("phone", {
      creationSource: "mobile",
      createdBy: "user",
      modelSelection: { instanceId: b, model },
    });
    assert.deepEqual(yield* account, { thread: a, runs: [a] });
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("a send that picks the other account still waits for the work", () =>
  Effect.gen(function* () {
    const { send, halfMove } = yield* twoConversations();
    yield* halfMove;
    const refused = yield* send("web", {
      creationSource: "web",
      modelSelection: { instanceId: b, model },
    }).pipe(Effect.flip);
    assert.include(String(refused.cause), "still running background agents or commands");
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);

it.effect("once the work ends, the next send finishes the move", () =>
  Effect.gen(function* () {
    const { send, account, halfMove } = yield* twoConversations();
    yield* halfMove;
    working = false;
    yield* send("scheduled-task:2", { scheduledTaskId: ScheduledTaskId.make("scheduled-task:2") });
    assert.deepEqual(yield* account, { thread: b, runs: [b] });
  }).pipe(Effect.scoped, Effect.provide(layerTest)),
);
