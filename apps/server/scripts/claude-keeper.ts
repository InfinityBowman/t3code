// oxlint-disable effecttsgo/node-builtin-import -- a standalone daemon with no Effect runtime, kept small so it rarely restarts.
// oxlint-disable effecttsgo/global-date -- log timestamps only.
// oxlint-disable effecttsgo/global-console -- its log is launchd's stdout file.
/**
 * Keeps Claude CLI processes alive across T3 server restarts: `node claude-keeper.ts <socket path>`. A connection opens with one JSON line:
 * {op:"attach", key, command, args, cwd, env} joins or starts `key`'s process and carries its stdio; {op:"kill", key, signal}
 * signals its group; {op:"list"} answers [{key, pid}]. A connection that drops leaves its process running.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeNet from "node:net";

// Output waiting for a client past this is dropped; a restart takes seconds, so only a stuck server reaches it.
const MAX_PENDING_BYTES = 64 * 1024 * 1024;

interface Kept {
  readonly key: string;
  readonly child: NodeChildProcess.ChildProcess;
  socket: NodeNet.Socket | null;
  pending: Array<string>;
  pendingBytes: number;
  partial: string;
}

const socketPath = process.argv[2];
if (socketPath === undefined) throw new Error("usage: claude-keeper.ts <socket path>");
const kept = new Map<string, Kept>();
const log = (...parts: Array<unknown>) => console.log(new Date().toISOString(), ...parts);

function signalGroup(entry: Kept, signal: NodeJS.Signals) {
  try {
    process.kill(-(entry.child.pid ?? 0), signal);
  } catch {}
}

function start(key: string, header: Record<string, unknown>): Kept {
  // Its own group, so the MCP servers' children it leaves behind can be killed with it.
  const child = NodeChildProcess.spawn(String(header.command), header.args as Array<string>, {
    cwd: header.cwd as string | undefined,
    env: header.env as NodeJS.ProcessEnv,
    stdio: ["pipe", "pipe", "ignore"],
    detached: true,
  });
  const entry: Kept = { key, child, socket: null, pending: [], pendingBytes: 0, partial: "" };
  child.stdout!.setEncoding("utf8");
  // Whole lines only, so a client that attaches mid-stream never reads half a message.
  child.stdout!.on("data", (data: string) => {
    const text = entry.partial + data;
    const cut = text.lastIndexOf("\n");
    entry.partial = text.slice(cut + 1);
    if (cut < 0) return;
    const lines = text.slice(0, cut + 1);
    if (entry.socket !== null && !entry.socket.destroyed) {
      entry.socket.write(lines);
    } else if (entry.pendingBytes + lines.length <= MAX_PENDING_BYTES) {
      entry.pending.push(lines);
      entry.pendingBytes += lines.length;
    }
  });
  child.stdin!.on("error", () => {});
  child.once("exit", (code, signal) => {
    log("exited", key, child.pid, code ?? signal);
    if (kept.get(key) === entry) kept.delete(key);
    signalGroup(entry, "SIGKILL");
    entry.socket?.end();
  });
  child.once("error", (error) => {
    log("failed to start", key, error.message);
    if (kept.get(key) === entry) kept.delete(key);
    entry.socket?.destroy();
  });
  kept.set(key, entry);
  log("started", key, child.pid);
  return entry;
}

function attach(socket: NodeNet.Socket, header: Record<string, unknown>, rest: Buffer) {
  const key = String(header.key);
  const entry = kept.get(key) ?? start(key, header);
  if (entry.socket !== null && entry.socket !== socket) entry.socket.destroy();
  entry.socket = socket;
  if (entry.pending.length > 0)
    log("attached", key, entry.child.pid, "replaying", entry.pendingBytes, "bytes");
  for (const lines of entry.pending.splice(0)) socket.write(lines);
  entry.pendingBytes = 0;
  if (rest.length > 0) entry.child.stdin!.write(rest);
  socket.on("data", (chunk) => entry.child.stdin!.write(chunk));
  socket.on("close", () => {
    if (entry.socket === socket) entry.socket = null;
  });
}

function control(socket: NodeNet.Socket, header: Record<string, unknown>) {
  const entry = kept.get(String(header.key));
  if (header.op === "list") {
    socket.end(
      JSON.stringify(
        Array.from(kept.values(), (live) => ({ key: live.key, pid: live.child.pid })),
      ) + "\n",
    );
    return;
  }
  if (entry !== undefined && header.op === "kill") {
    // A later attach for this key starts a new process rather than joining the one that is ending.
    kept.delete(entry.key);
    signalGroup(entry, (header.signal as NodeJS.Signals | undefined) ?? "SIGTERM");
  }
  socket.end();
}

try {
  NodeFS.unlinkSync(socketPath);
} catch {}
NodeNet.createServer({ allowHalfOpen: true }, (socket) => {
  let header = Buffer.alloc(0);
  socket.on("error", () => {});
  const readHeader = (chunk: Buffer) => {
    header = Buffer.concat([header, chunk]);
    const newline = header.indexOf(10);
    if (newline < 0) return;
    socket.off("data", readHeader);
    let parsed: Record<string, unknown>;
    try {
      parsed = JSON.parse(header.subarray(0, newline).toString("utf8"));
    } catch {
      socket.destroy();
      return;
    }
    if (parsed.op === "attach") attach(socket, parsed, header.subarray(newline + 1));
    else control(socket, parsed);
  };
  socket.on("data", readHeader);
}).listen(socketPath, () => {
  NodeFS.chmodSync(socketPath, 0o600);
  log("listening", socketPath);
});
