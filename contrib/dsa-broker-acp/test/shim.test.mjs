// End-to-end tests of the shim over real stdio: an ACP client here, the shim as a child process, and
// the fake broker (test/fake-broker.mjs) as the shim's broker child. Run: node --test test/
import { test } from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import { mkdtemp, readFile, readdir, rm, writeFile, mkdir } from "node:fs/promises";
import { existsSync } from "node:fs";
import { createHash } from "node:crypto";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { canonical } from "../shim.mjs";

const here = path.dirname(fileURLToPath(import.meta.url));
const SHIM = path.join(here, "..", "shim.mjs");
const FAKE = path.join(here, "fake-broker.mjs");
const SECRET_TEXT = "turn-text-that-must-not-be-logged-7f3a";

async function setup(script = {}, extraEnv = {}) {
  const root = await mkdtemp(path.join(os.tmpdir(), "dsa-acp-test-"));
  const brokerDir = path.join(root, "broker");
  await mkdir(brokerDir);
  await writeFile(path.join(brokerDir, "script.json"), JSON.stringify(script));
  const env = {
    PATH: process.env.PATH,
    HOME: process.env.HOME,
    DSA_BROKER_SERVER: FAKE,
    DSA_BROKER_TARGET: "claude-test",
    DSA_SHIM_STATE_DIR: path.join(root, "journal"),
    DSA_POLL_MS: "100",
    DUET_STATE_DIR: brokerDir,
    OPENAI_API_KEY: "sentinel-not-for-the-broker",
    ...extraEnv,
  };
  return { root, brokerDir, env };
}

function startShim(env) {
  const child = spawn(process.execPath, [SHIM], { env, stdio: ["pipe", "pipe", "pipe"] });
  let stderr = "";
  child.stderr.on("data", (d) => (stderr += d));
  const updates = [];
  const waiters = new Map();
  let nextId = 1;
  createInterface({ input: child.stdout }).on("line", (line) => {
    const msg = JSON.parse(line);
    if (msg.method === "session/update") updates.push(msg.params);
    else if (Object.hasOwn(msg, "id") && waiters.has(msg.id)) {
      waiters.get(msg.id)(msg);
      waiters.delete(msg.id);
    }
  });
  const request = (method, params) =>
    new Promise((resolve) => {
      const id = nextId++;
      waiters.set(id, resolve);
      child.stdin.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n");
    });
  const notify = (method, params) => child.stdin.write(JSON.stringify({ jsonrpc: "2.0", method, params }) + "\n");
  const close = () =>
    new Promise((resolve) => {
      child.once("exit", resolve);
      child.stdin.end();
      setTimeout(() => child.kill("SIGKILL"), 3000).unref();
    });
  return { request, notify, updates, close, stderr: () => stderr };
}

async function calls(brokerDir) {
  const file = path.join(brokerDir, "calls.jsonl");
  if (!existsSync(file)) return [];
  return (await readFile(file, "utf8")).trim().split("\n").filter(Boolean).map((l) => JSON.parse(l));
}
const sends = async (brokerDir) => (await calls(brokerDir)).filter((c) => c.name?.endsWith("_send_turn"));
async function journal(env) {
  const dir = env.DSA_SHIM_STATE_DIR;
  const names = (await readdir(dir)).filter((n) => n.endsWith(".json"));
  return Promise.all(names.map(async (n) => JSON.parse(await readFile(path.join(dir, n), "utf8"))));
}
const text = (s) => [{ type: "text", text: s }];
const messages = (updates) =>
  updates.filter((u) => u.update.sessionUpdate === "agent_message_chunk").map((u) => u.update.content.text).join("");

async function newSession(shim, cwd = os.tmpdir()) {
  const init = await shim.request("initialize", { protocolVersion: 1, clientCapabilities: {} });
  assert.equal(init.result.protocolVersion, 1);
  const created = await shim.request("session/new", { cwd, mcpServers: [] });
  assert.ok(created.result?.sessionId, JSON.stringify(created));
  return created.result.sessionId;
}

test("initialize and session/new start no broker", async () => {
  const { root, brokerDir, env } = await setup();
  const shim = startShim(env);
  try {
    await newSession(shim);
    assert.equal((await calls(brokerDir)).length, 0);
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a prompt completes through the broker: one send, verified result, provenance, journal", async () => {
  const { root, brokerDir, env } = await setup({ completeAfterReads: 2, result: "PASEO_SHIM_OK nonce-1" });
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const reply = await shim.request("session/prompt", { sessionId, prompt: text(SECRET_TEXT) });
    assert.equal(reply.result?.stopReason, "end_turn", JSON.stringify(reply));
    const shown = messages(shim.updates);
    assert.match(shown, /^PASEO_SHIM_OK nonce-1/);
    assert.match(shown, /Returned by the durable session broker/);
    const [record] = await journal(env);
    assert.equal(record.status, "completed");
    assert.match(shown, new RegExp(record.request_id));
    const expected = createHash("sha256").update(canonical({ marker: "DSA_TASK_" + record.request_id, result: "PASEO_SHIM_OK nonce-1" })).digest("hex");
    assert.equal(record.result_sha256, expected);
    assert.ok(!JSON.stringify(record).includes(SECRET_TEXT), "journal must not hold the turn text");
    assert.equal((await sends(brokerDir)).length, 1);
    const start = (await calls(brokerDir)).find((c) => c.event === "start");
    assert.ok(!start.env.includes("OPENAI_API_KEY"), "the broker child must not receive Paseo's environment");
    assert.ok(!shim.stderr().includes(SECRET_TEXT) && !shim.stderr().includes("nonce-1"), "stderr must not hold text or result");
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("the intent is journaled before the send", async () => {
  const { root, brokerDir, env } = await setup({ dieOnSend: "before-save" });
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const reply = await shim.request("session/prompt", { sessionId, prompt: text("x") });
    assert.equal(reply.error?.data?.code, "SEND_UNCERTAIN_NOT_FOUND", JSON.stringify(reply));
    const [record] = await journal(env);
    assert.equal(record.status, "not_sent");
    assert.equal(record.transport_error, "BROKER_EXITED");
    assert.equal((await sends(brokerDir)).length, 1, "never resent");
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a send whose broker died after saving is found by a read and polled to completion", async () => {
  const { root, brokerDir, env } = await setup({ dieOnSend: "after-save", completeAfterReads: 1 });
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const reply = await shim.request("session/prompt", { sessionId, prompt: text("x") });
    assert.equal(reply.result?.stopReason, "end_turn", JSON.stringify(reply));
    assert.equal((await sends(brokerDir)).length, 1, "never resent");
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a send with no answer in time is read, never resent", async () => {
  const { root, brokerDir, env } = await setup({ hangSend: true, completeAfterReads: 1 }, { DSA_SEND_TIMEOUT_MS: "1000" });
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const reply = await shim.request("session/prompt", { sessionId, prompt: text("x") });
    assert.equal(reply.result?.stopReason, "end_turn", JSON.stringify(reply));
    assert.equal((await sends(brokerDir)).length, 1);
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("an uncertain send stays open and blocks the next prompt until the broker shows it", async () => {
  const { root, brokerDir, env } = await setup({ hangSend: true, readNotFoundOnce: true, completeAfterReads: 99 }, { DSA_SEND_TIMEOUT_MS: "1000" });
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const first = await shim.request("session/prompt", { sessionId, prompt: text("x") });
    assert.equal(first.error?.data?.code, "SEND_UNCERTAIN", JSON.stringify(first));
    assert.equal((await journal(env))[0].status, "send_uncertain");
    const second = await shim.request("session/prompt", { sessionId, prompt: text("y") });
    assert.equal(second.error?.data?.code, "PREVIOUS_TURN_OPEN", JSON.stringify(second));
    assert.equal((await sends(brokerDir)).length, 1, "no new send while one is open");
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("non-text blocks are refused without a send", async () => {
  const { root, brokerDir, env } = await setup();
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const reply = await shim.request("session/prompt", { sessionId, prompt: [{ type: "image", data: "", mimeType: "image/png" }] });
    assert.equal(reply.error?.data?.code, "TEXT_ONLY");
    assert.equal((await sends(brokerDir)).length, 0);
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a broker refusal is passed through and journaled", async () => {
  const { root, env } = await setup({ refuse: "CLAUDE_TARGET_EXPIRED" });
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const reply = await shim.request("session/prompt", { sessionId, prompt: text("x") });
    assert.equal(reply.error?.data?.code, "BROKER_REFUSED");
    assert.equal(reply.error?.data?.broker_error, "CLAUDE_TARGET_EXPIRED");
    assert.equal((await journal(env))[0].status, "refused");
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("an unresolved turn is reported once and never resent", async () => {
  const { root, brokerDir, env } = await setup({ outcome: "unresolved", completeAfterReads: 1 });
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const reply = await shim.request("session/prompt", { sessionId, prompt: text("x") });
    assert.equal(reply.error?.data?.code, "TURN_UNRESOLVED", JSON.stringify(reply));
    assert.equal((await journal(env))[0].status, "unresolved");
    assert.equal((await sends(brokerDir)).length, 1);
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

for (const flaw of ["badSha", "wrongMarker"]) {
  test(`a completed receipt with ${flaw} fails verification`, async () => {
    const { root, env } = await setup({ [flaw]: true, completeAfterReads: 1 });
    const shim = startShim(env);
    try {
      const sessionId = await newSession(shim);
      const reply = await shim.request("session/prompt", { sessionId, prompt: text("x") });
      assert.equal(reply.error?.data?.code, "RESULT_VERIFICATION_FAILED", JSON.stringify(reply));
      assert.equal(messages(shim.updates), "", "no unverified result is shown");
      assert.equal((await journal(env))[0].status, "failed_verification");
    } finally {
      await shim.close();
      await rm(root, { recursive: true, force: true });
    }
  });
}

test("cancel stops waiting only; the turn stays open and blocks the next prompt", async () => {
  const { root, brokerDir, env } = await setup({ completeAfterReads: 1000 });
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const pending = shim.request("session/prompt", { sessionId, prompt: text("x") });
    await new Promise((r) => setTimeout(r, 400));
    shim.notify("session/cancel", { sessionId });
    const reply = await pending;
    assert.equal(reply.result?.stopReason, "cancelled", JSON.stringify(reply));
    assert.equal((await journal(env))[0].status, "open");
    const next = await shim.request("session/prompt", { sessionId, prompt: text("y") });
    assert.equal(next.error?.data?.code, "PREVIOUS_TURN_OPEN");
    assert.equal((await sends(brokerDir)).length, 1);
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("a second prompt while one runs is refused", async () => {
  const { root, brokerDir, env } = await setup({ completeAfterReads: 5 });
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const first = shim.request("session/prompt", { sessionId, prompt: text("x") });
    await new Promise((r) => setTimeout(r, 150));
    const second = await shim.request("session/prompt", { sessionId, prompt: text("y") });
    assert.equal(second.error?.data?.code, "PROMPT_ALREADY_ACTIVE");
    assert.equal((await first).result?.stopReason, "end_turn");
    assert.equal((await sends(brokerDir)).length, 1);
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("waiting past DSA_MAX_WAIT_MS reports STILL_OPEN without a resend", async () => {
  const { root, brokerDir, env } = await setup({ completeAfterReads: 1000 }, { DSA_MAX_WAIT_MS: "1000" });
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const reply = await shim.request("session/prompt", { sessionId, prompt: text("x") });
    assert.equal(reply.error?.data?.code, "STILL_OPEN", JSON.stringify(reply));
    assert.equal((await journal(env))[0].status, "open");
    assert.equal((await sends(brokerDir)).length, 1);
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("DSA_REQUIRED_CWD refuses any other working folder", async () => {
  const { root, env } = await setup({}, { DSA_REQUIRED_CWD: os.tmpdir() });
  const shim = startShim(env);
  try {
    await shim.request("initialize", { protocolVersion: 1, clientCapabilities: {} });
    const other = await shim.request("session/new", { cwd: root, mcpServers: [] });
    assert.equal(other.error?.data?.code, "CWD_NOT_ALLOWED");
    const same = await shim.request("session/new", { cwd: os.tmpdir(), mcpServers: [] });
    assert.ok(same.result?.sessionId);
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("the codex kind uses the codex tools", async () => {
  const { root, brokerDir, env } = await setup({ completeAfterReads: 1 }, { DSA_BROKER_KIND: "codex", DSA_BROKER_TARGET: "codex-test" });
  const shim = startShim(env);
  try {
    const sessionId = await newSession(shim);
    const reply = await shim.request("session/prompt", { sessionId, prompt: text("x") });
    assert.equal(reply.result?.stopReason, "end_turn", JSON.stringify(reply));
    const names = (await calls(brokerDir)).filter((c) => c.name).map((c) => c.name);
    assert.deepEqual([...new Set(names)].sort(), ["codex_read_result", "codex_send_turn"]);
  } finally {
    await shim.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("an unconfigured shim refuses sessions with SHIM_NOT_CONFIGURED", async () => {
  const shim = startShim({ PATH: process.env.PATH, HOME: process.env.HOME });
  try {
    await shim.request("initialize", { protocolVersion: 1, clientCapabilities: {} });
    const reply = await shim.request("session/new", { cwd: os.tmpdir(), mcpServers: [] });
    assert.equal(reply.error?.data?.code, "SHIM_NOT_CONFIGURED");
  } finally {
    await shim.close();
  }
});
