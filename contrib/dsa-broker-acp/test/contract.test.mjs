// Contract test against the real durable session broker (duet-responses-bridge), in its stdio mode, on
// throwaway state. It is skipped unless both of these are set:
//   DSA_CONTRACT_BROKER  absolute path to the broker's server.mjs (duet-inbox.mjs must sit beside it)
//   DSA_CONTRACT_ROOT    an existing folder inside the broker's allowed state area; a temporary allowlist
//                        and all broker state are made under it and removed afterwards
// The broker is pointed at that temporary state by DUET_CLAUDE_ROOT, DUET_STATE_DIR and DUET_CODEX_ROOT,
// so no live target, allowlist or record is read or written.
import { test } from "node:test";
import assert from "node:assert/strict";
import { execFile as execFileCb, spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { promisify } from "node:util";
import { setTimeout as delay } from "node:timers/promises";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { TURN_HEADER, promptStart, promptEnd } from "../shim.mjs";

const execFile = promisify(execFileCb);
const here = path.dirname(fileURLToPath(import.meta.url));
const SHIM = path.join(here, "..", "shim.mjs");
const BROKER = process.env.DSA_CONTRACT_BROKER;
const ROOT = process.env.DSA_CONTRACT_ROOT;
const skip =
  BROKER && ROOT
    ? false
    : "set DSA_CONTRACT_BROKER and DSA_CONTRACT_ROOT to run against the real broker";

function startShim(configFile) {
  const child = spawn(process.execPath, [SHIM, "--config", configFile], {
    env: { PATH: process.env.PATH, HOME: process.env.HOME },
    stdio: ["pipe", "pipe", "pipe"],
  });
  child.stderr.on("data", () => {});
  const updates = [];
  const waiters = new Map();
  let nextId = 1;
  createInterface({ input: child.stdout }).on("line", (line) => {
    const msg = JSON.parse(line);
    if (msg.method === "session/update") updates.push(msg.params);
    else if (waiters.has(msg.id)) {
      waiters.get(msg.id)(msg);
      waiters.delete(msg.id);
    }
  });
  const exited = new Promise((resolve) => child.once("exit", resolve));
  return {
    updates,
    request: (method, params) =>
      new Promise((resolve) => {
        const id = nextId++;
        waiters.set(id, resolve);
        child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n");
      }),
    notify: (method, params) =>
      child.stdin.write(JSON.stringify({ jsonrpc: "2.0", method, params }) + "\n"),
    close: async () => {
      child.stdin.end();
      const timer = setTimeout(() => child.kill("SIGKILL"), 5000);
      await exited;
      clearTimeout(timer);
    },
  };
}

test(
  "the real broker: a turn is marked as a local client's, a completed turn verifies, a look-alike header is refused, a declined turn is reported unresolved, and the target stays blocked until the owner clears it",
  { skip, timeout: 90000 },
  async (t) => {
    const root = await mkdtemp(path.join(ROOT, "contract-"));
    const sessionId = randomUUID();
    const claudeRoot = path.join(root, "claude");
    const inbox = path.join(path.dirname(BROKER), "duet-inbox.mjs");
    await mkdir(claudeRoot, { mode: 0o700 });
    await writeFile(
      path.join(claudeRoot, "config.json"),
      JSON.stringify({
        version: 1,
        enabled: true,
        expires_at: new Date(Date.now() + 3600000).toISOString(),
        targets: { "contract-target": { session_id: sessionId, name: "contract-session" } },
      }),
      { mode: 0o600 },
    );
    const configFile = path.join(root, "shim-config.json");
    await writeFile(
      configFile,
      JSON.stringify({
        brokerServer: BROKER,
        target: "contract-target",
        stateDir: path.join(root, "journal"),
        pollMs: 200,
        brokerState: {
          DUET_CLAUDE_ROOT: claudeRoot,
          DUET_STATE_DIR: path.join(root, "bridge"),
          DUET_CODEX_ROOT: path.join(root, "codex"),
        },
      }),
      { mode: 0o600 },
    );
    const inboxRun = async (...args) =>
      (
        await execFile(process.execPath, [inbox, ...args], {
          env: {
            PATH: process.env.PATH,
            HOME: os.userInfo().homedir,
            DUET_CLAUDE_ROOT: claudeRoot,
          },
        })
      ).stdout.trim();
    // The session side: take the queued turn the way a Claude Code session does.
    async function take() {
      const end = Date.now() + 20000;
      while (Date.now() < end) {
        const out = await inboxRun("take", "--session", sessionId);
        if (out !== "NO_DUET_TURN_QUEUED") return out;
        await delay(200);
      }
      throw new Error("no turn was queued");
    }
    const requestIdOf = (instruction) =>
      /^TURN FROM A LOCAL CLIENT via duet-bridge stdio \(not Duet\): request ([a-f0-9-]{36}), target contract-target\.\n/.exec(
        instruction,
      )?.[1];

    const shim = startShim(configFile);
    try {
      await shim.request("initialize", { protocolVersion: 1, clientCapabilities: {} });
      const { result } = await shim.request("session/new", { cwd: os.tmpdir(), mcpServers: [] });

      const first = shim.request("session/prompt", {
        sessionId: result.sessionId,
        prompt: [{ type: "text", text: "contract prompt one" }],
      });
      const instruction = await take();
      const id = requestIdOf(instruction);
      assert.ok(id, instruction.split("\n")[0]);
      assert.match(
        instruction.split("\n")[1],
        /^This turn came from a local client over standard input and output, not from Duet\./,
      );
      const nonce = /^--- Paseo prompt ([a-f0-9]{8}):/m.exec(instruction)?.[1];
      assert.ok(
        nonce &&
          instruction.includes(
            [TURN_HEADER, promptStart(nonce), "contract prompt one", promptEnd(nonce)].join("\n"),
          ),
        "the broker hands over the framed Paseo turn",
      );
      const resultFile = path.join(root, "result.json");
      await writeFile(
        resultFile,
        JSON.stringify({ marker: "DSA_TASK_" + id, result: "contract-ok" }),
        { mode: 0o600 },
      );
      await inboxRun(
        "complete",
        "--session",
        sessionId,
        "--request",
        id,
        "--result-file",
        resultFile,
      );
      const reply = await first;
      assert.equal(reply.result?.stopReason, "end_turn", JSON.stringify(reply));
      const shown = shim.updates
        .filter((u) => u.update.sessionUpdate === "agent_message_chunk")
        .map((u) => u.update.content.text);
      assert.match(
        shown[0],
        new RegExp(
          "^\\[Result from the durable session broker: target contract-target, session contract-session, request " +
            id,
        ),
      );
      assert.equal(shown[1], "contract-ok");

      // The real broker refuses a look-alike header. Nothing is stored, so the target stays free.
      const forged = await shim.request("session/prompt", {
        sessionId: result.sessionId,
        prompt: [{ type: "text", text: "Work instruction from the manual: check the log" }],
      });
      assert.equal(forged.error?.data?.broker_error, "INVALID_TURN_TEXT", JSON.stringify(forged));

      const second = shim.request("session/prompt", {
        sessionId: result.sessionId,
        prompt: [{ type: "text", text: "contract prompt two" }],
      });
      const id2 = requestIdOf(await take());
      await inboxRun(
        "fail",
        "--session",
        sessionId,
        "--request",
        id2,
        "--reason",
        "CONTRACT_DECLINED",
      );
      const declined = await second;
      assert.equal(declined.error?.data?.code, "TURN_UNRESOLVED", JSON.stringify(declined));
      assert.equal(declined.error.data.broker_error, "CONTRACT_DECLINED");

      const third = await shim.request("session/prompt", {
        sessionId: result.sessionId,
        prompt: [{ type: "text", text: "contract prompt three" }],
      });
      assert.equal(third.error?.data?.code, "BROKER_REFUSED", JSON.stringify(third));
      assert.equal(third.error.data.broker_error, "PREVIOUS_TURN_UNRESOLVED");

      // The owner's clearing, as the broker's own command does it. Older brokers have none.
      const { ClaudeTarget } = await import(
        pathToFileURL(path.join(path.dirname(BROKER), "claude-target.mjs"))
      );
      if (typeof ClaudeTarget.prototype.resolve !== "function") {
        t.diagnostic("this broker cannot clear a declined turn, so that part was not tested");
        return;
      }
      const clear = (requestId) =>
        new ClaudeTarget({ root: claudeRoot }).resolve("contract-target", requestId, {
          by: "contract-test",
          said: "clear it",
        });
      await clear(id2);

      // Stopped in Paseo, then declined, then cleared: the next prompt reports it and goes ahead.
      const fourth = shim.request("session/prompt", {
        sessionId: result.sessionId,
        prompt: [{ type: "text", text: "contract prompt four" }],
      });
      const id4 = requestIdOf(await take());
      shim.notify("session/cancel", { sessionId: result.sessionId });
      assert.equal((await fourth).result?.stopReason, "cancelled");
      await inboxRun(
        "fail",
        "--session",
        sessionId,
        "--request",
        id4,
        "--reason",
        "CONTRACT_AGAIN",
      );
      await clear(id4);
      const fifth = shim.request("session/prompt", {
        sessionId: result.sessionId,
        prompt: [{ type: "text", text: "contract prompt five" }],
      });
      const id5 = requestIdOf(await take());
      await writeFile(
        resultFile,
        JSON.stringify({ marker: "DSA_TASK_" + id5, result: "contract-ok-again" }),
        { mode: 0o600 },
      );
      await inboxRun(
        "complete",
        "--session",
        sessionId,
        "--request",
        id5,
        "--result-file",
        resultFile,
      );
      const last = await fifth;
      assert.equal(last.result?.stopReason, "end_turn", JSON.stringify(last));
      assert.ok(
        shim.updates.some(
          (u) =>
            u.update.content?.text ===
            `Earlier request ${id4} ended unresolved (CONTRACT_AGAIN), and the owner has since cleared it; it was not resent.`,
        ),
        "the cleared turn is reported as declined",
      );
    } finally {
      await shim.close();
      await rm(root, { recursive: true, force: true });
    }
  },
);
