#!/usr/bin/env node
// dsa-broker-acp: an Agent Client Protocol (ACP) agent that Paseo spawns as a custom provider
// (`extends: "acp"`). Each prompt becomes one turn sent through the durable session broker
// (duet-bridge) to an owner-allowlisted Claude Code session or Codex thread; the reply Paseo shows
// is the result the broker stored and verified. The broker's rules are kept: a new request ID per
// prompt, saved before the send; a turn still running is polled, never resent; an unresolved turn is
// reported and never resent. See README.md.
import { createHash, randomUUID } from "node:crypto";
import { realpathSync } from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { JsonRpcPeer, RpcError, RPC, errorCode } from "./acp.mjs";
import { BrokerClient, BrokerTransportError, brokerEnv } from "./broker-client.mjs";
import { Journal } from "./journal.mjs";

export const VERSION = "0.1.0";
export const ACP_PROTOCOL_VERSION = 1;
export const TEXT_LIMIT_BYTES = 32768; // the broker's limit for a Claude turn's text
const TOOLS = {
  claude: { send: "claude_send_turn", read: "claude_read_result" },
  codex: { send: "codex_send_turn", read: "codex_read_result" },
};
const RUNNING = new Set(["queued", "claimed", "pending"]);
const FINISHED_BAD = new Set(["unresolved", "failed"]);
const LABEL = /^[a-z][a-z0-9-]{0,31}$/;
const READ_ATTEMPTS = 3;

// The broker's canonical JSON (turn-contract.mjs): object keys sorted, everything else JSON.stringify.
export function canonical(value) {
  if (Array.isArray(value)) return "[" + value.map(canonical).join(",") + "]";
  if (value !== null && typeof value === "object") {
    return "{" + Object.keys(value).sort().map((key) => JSON.stringify(key) + ":" + canonical(value[key])).join(",") + "}";
  }
  return JSON.stringify(value);
}
const sha256 = (text) => createHash("sha256").update(text).digest("hex");

function fail(code, message, extra = {}) {
  return new RpcError(RPC.APP, message, { code, ...extra });
}

export function readConfig(env) {
  const kind = env.DSA_BROKER_KIND || "claude";
  const problems = [];
  if (!TOOLS[kind]) problems.push("DSA_BROKER_KIND must be claude or codex");
  if (!env.DSA_BROKER_SERVER || !path.isAbsolute(env.DSA_BROKER_SERVER)) problems.push("DSA_BROKER_SERVER must be an absolute path");
  if (!LABEL.test(env.DSA_BROKER_TARGET ?? "")) problems.push("DSA_BROKER_TARGET must be a broker target label");
  if (!env.DSA_SHIM_STATE_DIR || !path.isAbsolute(env.DSA_SHIM_STATE_DIR)) problems.push("DSA_SHIM_STATE_DIR must be an absolute path");
  const int = (name, fallback, min) => {
    if (env[name] === undefined || env[name] === "") return fallback;
    const value = Number(env[name]);
    if (!Number.isInteger(value) || value < min) problems.push(`${name} must be an integer of at least ${min}`);
    return value;
  };
  const config = {
    kind,
    tools: TOOLS[kind],
    server: env.DSA_BROKER_SERVER,
    target: env.DSA_BROKER_TARGET,
    stateDir: env.DSA_SHIM_STATE_DIR,
    node: env.DSA_NODE || process.execPath,
    pollMs: int("DSA_POLL_MS", 5000, 100),
    maxWaitMs: int("DSA_MAX_WAIT_MS", 3600000, 1000),
    sendTimeoutMs: int("DSA_SEND_TIMEOUT_MS", 120000, 1000),
    readTimeoutMs: int("DSA_READ_TIMEOUT_MS", 30000, 1000),
    requiredCwd: env.DSA_REQUIRED_CWD || null,
  };
  return { config, problems };
}

export function createAgent({ env, peer, log, makeBroker, now = Date.now, sleep = delay }) {
  const { config, problems } = readConfig(env);
  const journal = new Journal(config.stateDir);
  const sessions = new Map();
  let broker = null;

  const thought = (sessionId, text) =>
    peer.notify("session/update", { sessionId, update: { sessionUpdate: "agent_thought_chunk", content: { type: "text", text } } });
  const say = (sessionId, text) =>
    peer.notify("session/update", { sessionId, update: { sessionUpdate: "agent_message_chunk", content: { type: "text", text } } });

  function requireConfig() {
    if (problems.length) throw fail("SHIM_NOT_CONFIGURED", "dsa-broker-acp is not configured: " + problems.join("; "));
  }

  async function brokerClient() {
    if (broker?.alive) return broker;
    broker?.close();
    broker = makeBroker(config);
    try {
      await broker.start();
    } catch (error) {
      broker.close();
      broker = null;
      log({ event: "broker_start_failed", code: errorCode(error) });
      throw fail("BROKER_UNAVAILABLE", "The durable session broker did not start");
    }
    return broker;
  }

  // Reads are side-effect free, so a read may be retried; a send never is.
  async function readTurn(requestId) {
    let lastError;
    for (let attempt = 0; attempt < READ_ATTEMPTS; attempt++) {
      try {
        const client = await brokerClient();
        return await client.callTool(config.tools.read, { target: config.target, request_id: requestId }, config.readTimeoutMs);
      } catch (error) {
        lastError = error;
        if (error instanceof RpcError) throw error;
        log({ event: "broker_read_retry", code: errorCode(error), request_id: requestId });
        await sleep(Math.min(config.pollMs, 2000));
      }
    }
    log({ event: "broker_read_failed", code: errorCode(lastError), request_id: requestId });
    throw fail("BROKER_UNAVAILABLE", `The broker did not answer a read for request ${requestId}; the turn may still be running`, {
      request_id: requestId,
    });
  }

  // Before any new send: every turn this shim left open for the target is read again. One that is still
  // running, or whose send is still uncertain, blocks the new prompt without a send.
  async function reattach() {
    for (const record of await journal.openFor(config.kind, config.target)) {
      const receipt = await readTurn(record.request_id);
      if (receipt.error === "REQUEST_NOT_FOUND") {
        // Intent was written but the broker has no such turn: the send never landed.
        await journal.update(record.request_id, { status: "not_sent", broker_error: "REQUEST_NOT_FOUND" }, now);
        log({ event: "reattach_not_sent", request_id: record.request_id });
        continue;
      }
      if (receipt.error) throw fail("BROKER_REFUSED", `The broker refused a read for open request ${record.request_id}: ${receipt.error}`, { broker_error: receipt.error, request_id: record.request_id });
      if (RUNNING.has(receipt.status)) {
        await journal.update(record.request_id, { status: "open", broker_status: receipt.status }, now);
        throw fail(
          "PREVIOUS_TURN_OPEN",
          `Request ${record.request_id} to ${config.target} is still ${receipt.status} in the broker; nothing was sent. It will not be resent.`,
          { request_id: record.request_id, broker_status: receipt.status },
        );
      }
      await journal.update(record.request_id, { status: receipt.status === "completed" ? "completed" : "unresolved", broker_status: receipt.status, broker_error: receipt.error ?? null }, now);
      log({ event: "reattach_finished", request_id: record.request_id, status: receipt.status });
    }
  }

  function verify(requestId, receipt) {
    const marker = "DSA_TASK_" + requestId;
    const result = receipt.result;
    const ok =
      receipt.request_id === requestId &&
      receipt.target === config.target &&
      result &&
      typeof result === "object" &&
      Object.keys(result).sort().join(",") === "marker,result" &&
      result.marker === marker &&
      typeof receipt.sha256 === "string" &&
      sha256(canonical({ marker: result.marker, result: result.result })) === receipt.sha256;
    return ok;
  }

  async function prompt(params) {
    requireConfig();
    const session = sessions.get(params.sessionId);
    if (!session) throw new RpcError(RPC.INVALID_PARAMS, "Unknown session");
    if (session.active) throw fail("PROMPT_ALREADY_ACTIVE", "A prompt is already running in this session");
    const blocks = params.prompt;
    if (!Array.isArray(blocks) || blocks.length === 0) throw new RpcError(RPC.INVALID_PARAMS, "prompt must be a non-empty array");
    if (!blocks.every((block) => block && block.type === "text" && typeof block.text === "string")) {
      throw fail("TEXT_ONLY", "dsa-broker-acp accepts text blocks only");
    }
    const text = blocks.map((block) => block.text).join("\n\n");
    if (!text.trim()) throw fail("EMPTY_PROMPT", "The prompt is empty");
    if (Buffer.byteLength(text) > TEXT_LIMIT_BYTES) throw fail("TEXT_TOO_LARGE", `The prompt is over ${TEXT_LIMIT_BYTES} bytes`);

    const active = { cancelled: false, wake: null };
    session.active = active;
    try {
      await journal.init();
      await reattach();
      // The broker is started before the intent is written, so a broker that never starts leaves no
      // uncertain record behind.
      const client = await brokerClient();
      const requestId = randomUUID();
      const stamp = new Date(now()).toISOString();
      await journal.write({
        version: 1,
        request_id: requestId,
        kind: config.kind,
        target: config.target,
        text_sha256: sha256(text),
        paseo_session: params.sessionId,
        status: "intent",
        created_at: stamp,
        updated_at: stamp,
      });
      log({ event: "send", request_id: requestId, kind: config.kind, target: config.target });
      thought(params.sessionId, `Sending through the durable session broker: ${config.kind} target ${config.target}, request ${requestId}.`);

      let receipt;
      try {
        receipt = await client.callTool(config.tools.send, { target: config.target, request_id: requestId, text }, config.sendTimeoutMs);
      } catch (error) {
        if (!(error instanceof BrokerTransportError)) throw error;
        // No answer to the send: it may or may not have landed. Read, never resend.
        await journal.update(requestId, { status: "send_uncertain", transport_error: error.code }, now);
        log({ event: "send_uncertain", request_id: requestId, code: error.code });
        receipt = await readTurn(requestId);
        if (receipt.error === "REQUEST_NOT_FOUND") {
          if (error.code === "BROKER_TIMEOUT") {
            // The broker process that took the send is still alive and may yet record it. The record
            // stays send_uncertain, so the next prompt reads it again before sending anything.
            throw fail("SEND_UNCERTAIN", `The broker did not answer the send in time and has no request ${requestId} yet. Nothing was resent; the next prompt checks it first.`, { request_id: requestId });
          }
          // The process that took the send is gone, so the send can no longer land.
          await journal.update(requestId, { status: "not_sent", broker_error: "REQUEST_NOT_FOUND" }, now);
          throw fail("SEND_UNCERTAIN_NOT_FOUND", `The broker gave no answer to the send, and has no request ${requestId}. Nothing was resent.`, { request_id: requestId });
        }
      }
      if (receipt.error) {
        await journal.update(requestId, { status: "refused", broker_error: receipt.error }, now);
        log({ event: "refused", request_id: requestId, code: receipt.error });
        throw fail("BROKER_REFUSED", `The broker refused the turn: ${receipt.error}`, { broker_error: receipt.error, request_id: requestId });
      }
      await journal.update(requestId, { status: "open", broker_status: receipt.status }, now);

      const started = now();
      let lastStatus = null;
      for (;;) {
        if (receipt.request_id !== requestId) throw fail("RESULT_VERIFICATION_FAILED", "The broker answered for another request", { request_id: requestId });
        if (receipt.status !== lastStatus) {
          lastStatus = receipt.status;
          log({ event: "status", request_id: requestId, status: receipt.status });
          if (RUNNING.has(receipt.status)) thought(params.sessionId, `Broker status for request ${requestId}: ${receipt.status}.`);
        }
        if (receipt.status === "completed") {
          if (!verify(requestId, receipt)) {
            await journal.update(requestId, { status: "failed_verification", broker_status: "completed" }, now);
            throw fail("RESULT_VERIFICATION_FAILED", `The broker's stored result for request ${requestId} did not verify`, { request_id: requestId });
          }
          await journal.update(requestId, { status: "completed", broker_status: "completed", result_sha256: receipt.sha256 }, now);
          const body = typeof receipt.result.result === "string" ? receipt.result.result : JSON.stringify(receipt.result.result, null, 2);
          say(params.sessionId, body);
          say(
            params.sessionId,
            `\n\n— Returned by the durable session broker (duet-bridge): ${config.kind} target ${config.target}, ` +
              `session ${receipt.session_name ?? receipt.thread_id ?? "unknown"}, request ${requestId}, ` +
              `result sha256 ${receipt.sha256} (verified).`,
          );
          log({ event: "completed", request_id: requestId });
          return { stopReason: "end_turn" };
        }
        if (FINISHED_BAD.has(receipt.status)) {
          await journal.update(requestId, { status: "unresolved", broker_status: receipt.status, broker_error: receipt.error ?? null }, now);
          throw fail(
            "TURN_UNRESOLVED",
            `Request ${requestId} ended ${receipt.status}${receipt.error ? " (" + receipt.error + ")" : ""}. It will not be resent.`,
            { request_id: requestId, broker_error: receipt.error ?? null },
          );
        }
        if (!RUNNING.has(receipt.status)) throw fail("UNEXPECTED_STATUS", `The broker reported an unknown status for request ${requestId}`, { request_id: requestId });
        if (active.cancelled) {
          await journal.update(requestId, { status: "open", broker_status: receipt.status, cancelled_at: new Date(now()).toISOString() }, now);
          thought(params.sessionId, `Stopped waiting. Request ${requestId} is still ${receipt.status} in the broker and will not be resent.`);
          log({ event: "cancelled", request_id: requestId });
          return { stopReason: "cancelled" };
        }
        if (now() - started >= config.maxWaitMs) {
          await journal.update(requestId, { status: "open", broker_status: receipt.status }, now);
          throw fail("STILL_OPEN", `Stopped waiting after ${config.maxWaitMs} ms. Request ${requestId} is still ${receipt.status} and will not be resent.`, {
            request_id: requestId,
          });
        }
        await new Promise((resolve) => {
          const ac = new AbortController();
          active.wake = () => ac.abort();
          sleep(config.pollMs, undefined, { signal: ac.signal }).then(resolve, resolve);
        });
        active.wake = null;
        if (active.cancelled) continue; // report the status already known, without another read
        receipt = await readTurn(requestId);
        if (receipt.error) throw fail("BROKER_REFUSED", `The broker refused a read for request ${requestId}: ${receipt.error}`, { broker_error: receipt.error, request_id: requestId });
      }
    } finally {
      session.active = null;
    }
  }

  async function onRequest(method, params) {
    switch (method) {
      case "initialize":
        return {
          protocolVersion: ACP_PROTOCOL_VERSION,
          agentCapabilities: {
            loadSession: false,
            promptCapabilities: { image: false, audio: false, embeddedContext: false },
            mcpCapabilities: { http: false, sse: false },
          },
          authMethods: [],
          agentInfo: { name: "dsa-broker-acp", title: "Durable session broker", version: VERSION },
        };
      case "session/new": {
        requireConfig();
        if (typeof params.cwd !== "string" || !path.isAbsolute(params.cwd)) throw new RpcError(RPC.INVALID_PARAMS, "cwd must be an absolute path");
        if (config.requiredCwd) {
          let actual = null;
          let wanted = null;
          try {
            actual = realpathSync(params.cwd);
            wanted = realpathSync(config.requiredCwd);
          } catch {}
          if (!actual || actual !== wanted) throw fail("CWD_NOT_ALLOWED", "This provider runs only in its pinned working folder");
        }
        const sessionId = randomUUID();
        sessions.set(sessionId, { active: null });
        return { sessionId };
      }
      case "session/prompt":
        return prompt(params);
      case "session/close": {
        const session = sessions.get(params.sessionId);
        if (session?.active) {
          session.active.cancelled = true;
          session.active.wake?.();
        }
        sessions.delete(params.sessionId);
        return {};
      }
      case "session/set_mode":
      case "session/set_model":
        return {};
      default:
        throw new RpcError(RPC.METHOD_NOT_FOUND, "Method not found");
    }
  }

  async function onNotification(method, params) {
    if (method !== "session/cancel") return;
    const session = sessions.get(params.sessionId);
    if (session?.active) {
      session.active.cancelled = true;
      session.active.wake?.();
    }
  }

  return { onRequest, onNotification, close: () => broker?.close(), config, problems };
}

export async function main({ input = process.stdin, output = process.stdout, env = process.env } = {}) {
  const log = (record) => process.stderr.write(JSON.stringify({ ...record, at: new Date().toISOString() }) + "\n");
  let agent;
  const peer = new JsonRpcPeer({
    input,
    output,
    log,
    onRequest: (method, params) => agent.onRequest(method, params),
    onNotification: (method, params) => agent.onNotification(method, params),
  });
  agent = createAgent({
    env,
    peer,
    log,
    makeBroker: (config) => new BrokerClient({ node: config.node, server: config.server, env: brokerEnv(env), log }),
  });
  if (agent.problems.length) log({ event: "not_configured", problems: agent.problems.length });
  const stop = () => {
    agent.close();
    process.exit(0);
  };
  process.once("SIGTERM", stop);
  process.once("SIGINT", stop);
  await peer.run();
  agent.close();
}

if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  main().catch(() => {
    process.exitCode = 1;
  });
}
