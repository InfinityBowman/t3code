import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  ProjectId,
  ProviderSessionId,
  ProviderThreadId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";

const instanceId = ProviderInstanceId.make("codex");
const modelSelection = { instanceId, model: "gpt-5.1-codex" };
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("no provider process expected"),
} as ProviderAdapter.ProviderAdapter["Service"];
const layerTest = Layer.mergeAll(
  SqlitePersistence.layerMemory,
  ProjectionStore.layer.pipe(
    Layer.provide(NodeCrypto.layerDigest),
    Layer.provide(SqlitePersistence.layerMemory),
  ),
  ProviderReplayHarness.layerWithRegistry(
    { name: "detached-background" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    { databaseLayer: SqlitePersistence.layerMemory, runEffectWorker: false },
  ),
);

// A mode change detaches the session that can't switch in place, and its process dies with it.
it.effect("a detached session's running command ends; another session's keeps running", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sql = yield* SqlClient.SqlClient;
    const now = yield* DateTime.now;
    const threadId = ThreadId.make("thread:detached-background");
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create"),
      threadId,
      projectId: ProjectId.make("project:detached-background"),
      title: "Detached background",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    for (const [name, status, supportsMultipleProviderThreadsPerSession] of [
      ["detached", "ready", false],
      ["other", "stopped", false],
    ] as const) {
      const providerSessionId = ProviderSessionId.make(`session:${name}`);
      const providerThreadId = ProviderThreadId.make(`provider-thread:${name}`);
      yield* projections.apply({
        id: EventId.make(`${name}:session`),
        type: "provider-session.attached",
        threadId,
        occurredAt: now,
        payload: {
          id: providerSessionId,
          driver: adapter.driver,
          providerInstanceId: instanceId,
          status,
          cwd: process.cwd(),
          model: modelSelection.model,
          capabilities: {
            ...CodexProviderCapabilities,
            sessions: {
              ...CodexProviderCapabilities.sessions,
              supportsRuntimeModeSwitchInSession: false,
              supportsMultipleProviderThreadsPerSession,
            },
          },
          createdAt: now,
          updatedAt: now,
          lastError: null,
        },
      });
      yield* projections.apply({
        id: EventId.make(`${name}:provider-thread`),
        type: "provider-thread.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: providerThreadId,
          driver: adapter.driver,
          providerInstanceId: instanceId,
          providerSessionId,
          appThreadId: threadId,
          ownerNodeId: null,
          nativeThreadRef: null,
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
      yield* projections.apply({
        id: EventId.make(`${name}:command`),
        type: "turn-item.updated",
        threadId,
        occurredAt: now,
        payload: {
          id: TurnItemId.make(`command:${name}`),
          type: "command_execution",
          threadId,
          runId: null,
          nodeId: null,
          providerThreadId,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: name === "detached" ? 1 : 2,
          status: "running",
          title: "background command",
          startedAt: now,
          completedAt: null,
          updatedAt: now,
          input: "sleep 600",
        },
      });
    }
    // Reading every run would decode this row and fail.
    yield* sql`INSERT INTO orchestration_v2_projection_runs
        (run_id, thread_id, ordinal, provider, status, requested_at, completed_at, payload_json)
        VALUES ('obsolete-run', ${threadId}, 0, 'codex', 'completed', '2026-01-01T00:00:00.000Z',
          '2026-01-01T00:00:00.000Z', '{"obsolete":true}')`;

    yield* orchestrator.dispatch({
      type: "thread.runtime-mode.set",
      commandId: CommandId.make("mode"),
      threadId,
      runtimeMode: "approval-required",
    });

    const { turnItems } = yield* projections.getThreadRecords(threadId, ["turnItems"]);
    assert.deepEqual(
      turnItems.map((item) => [item.id, item.status]),
      [
        ["command:detached", "interrupted"],
        ["command:other", "running"],
      ],
    );
  }).pipe(Effect.provide(layerTest)),
);
