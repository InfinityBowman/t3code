// oxlint-disable effecttsgo/node-builtin-import -- drives the keeper daemon over its socket, as the server does.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import type * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import type * as NodeStream from "node:stream";

import { expect, it } from "vite-plus/test";

import { listClaudeKeeperSessions, spawnThroughClaudeKeeper } from "./ClaudeKeeper.ts";

const KEEPER = NodePath.join(import.meta.dirname, "../../scripts/claude-keeper.ts");

const readLine = (stream: NodeStream.Readable) =>
  new Promise<string>((resolve) => {
    let text = "";
    const onData = (chunk: Buffer | string) => {
      text += String(chunk);
      const newline = text.indexOf("\n");
      if (newline < 0) return;
      stream.off("data", onData);
      resolve(text.slice(0, newline));
    };
    stream.on("data", onData);
  });

it("keeps a session's process through a dropped connection and stops it when closed", async () => {
  const socket = NodePath.join(
    NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "keeper-")),
    "k.sock",
  );
  const keeper = NodeChildProcess.spawn(process.execPath, [KEEPER, socket], {
    stdio: ["ignore", "pipe", "inherit"],
  });
  try {
    await new Promise<void>((resolve) =>
      keeper.stdout.on("data", (chunk) => String(chunk).includes("listening") && resolve()),
    );
    // Like a session busy with subagents, it keeps working after its stdin ends.
    const options = {
      command: "sh",
      args: ["-c", "cat; sleep 30"],
      env: process.env,
      cwd: NodeOS.tmpdir(),
      signal: new AbortController().signal,
    };

    const first = spawnThroughClaudeKeeper(socket, "session")(options);
    first.stdin.write("one\n");
    expect(await readLine(first.stdout)).toBe("one");
    // A server that dies sends nothing first.
    (first.stdout as NodeNet.Socket).destroy();
    const listed = await listClaudeKeeperSessions(socket);
    expect([...listed.keys()]).toEqual(["session"]);
    expect(listed.get("session")).toBeGreaterThan(0);

    const second = spawnThroughClaudeKeeper(socket, "session")(options);
    second.stdin.write("two\n");
    expect(await readLine(second.stdout)).toBe("two");

    const exited = new Promise((resolve) => second.once("exit", resolve));
    second.stdin.end();
    await exited;
    expect((await listClaudeKeeperSessions(socket)).size).toBe(0);
  } finally {
    keeper.kill();
  }
});

it("starts a session anew on another account rather than joining the old account's process", async () => {
  const socket = NodePath.join(
    NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "keeper-")),
    "k.sock",
  );
  const keeper = NodeChildProcess.spawn(process.execPath, [KEEPER, socket], {
    stdio: ["ignore", "pipe", "inherit"],
  });
  try {
    await new Promise<void>((resolve) =>
      keeper.stdout.on("data", (chunk) => String(chunk).includes("listening") && resolve()),
    );
    const on = (account: string) => ({
      command: "sh",
      args: ["-c", 'echo "$CLAUDE_CONFIG_DIR $$"; cat; sleep 30'],
      env: { ...process.env, CLAUDE_CONFIG_DIR: account },
      cwd: NodeOS.tmpdir(),
      signal: new AbortController().signal,
    });

    const first = spawnThroughClaudeKeeper(socket, "session")(on("/accounts/a"));
    const [firstAccount, firstPid] = (await readLine(first.stdout)).split(" ");
    expect(firstAccount).toBe("/accounts/a");
    (first.stdout as NodeNet.Socket).destroy();

    // The same account joins the live process, whose output is already read.
    const again = spawnThroughClaudeKeeper(socket, "session")(on("/accounts/a"));
    again.stdin.write("same\n");
    // A reattach may replay what the dropped connection had not taken.
    let line = await readLine(again.stdout);
    if (line !== "same") line = await readLine(again.stdout);
    expect(line).toBe("same");
    (again.stdout as NodeNet.Socket).destroy();

    const moved = spawnThroughClaudeKeeper(socket, "session")(on("/accounts/b"));
    const [movedAccount, movedPid] = (await readLine(moved.stdout)).split(" ");
    expect(movedAccount).toBe("/accounts/b");
    expect(movedPid).not.toBe(firstPid);
    expect(() => process.kill(Number(firstPid), 0)).toThrow();

    const exited = new Promise((resolve) => moved.once("exit", resolve));
    moved.stdin.end();
    await exited;
  } finally {
    keeper.kill();
  }
});
