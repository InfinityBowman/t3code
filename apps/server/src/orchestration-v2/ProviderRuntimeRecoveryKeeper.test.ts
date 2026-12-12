import { assert, it } from "@effect/vitest";

import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";

it("counts a turn that opened its session as the keeper process's, though ps dates the process later", () => {
  // Nov 18: the run started at .632, the keeper spawned its process at .785, and ps, counting whole seconds
  // back from shutdown, dated it as late as a second after that.
  const spawned = Date.parse("2026-11-18T00:48:24.785Z");
  const runStarted = Date.parse("2026-11-18T00:48:24.632Z");
  assert.isTrue(ProviderRuntimeRecovery.startedInKeptProcess(runStarted, spawned + 999));
  // Work from a process that ended well before this one started did not survive it.
  assert.isFalse(ProviderRuntimeRecovery.startedInKeptProcess(spawned - 60_000, spawned));
});
