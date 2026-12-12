// A stand-in for the durable session broker's stdio MCP server, for tests. It keeps the parts of the real
// broker's contract the shim depends on:
// - one request line at a time, in order: a slow call holds back every call behind it;
// - a tool answer is a receipt (always a string status; an unresolved receipt also carries an error code,
//   and keeps structuredContent with isError true) or a refusal ({error}, text content only, isError true);
// - one open turn per target, where unresolved counts as open, and a replayed request ID returns the
//   stored receipt, or REQUEST_ID_CONFLICT when the text differs;
// - a stored result that no longer matches its sha256 is refused on read with STORED_RESULT_MISMATCH.
// Its folder is DUET_STATE_DIR. Turns are kept in state.json there (so a restarted child sees the same
// records), every call is appended to calls.jsonl, and script.json, read again on every call, holds:
//   completeAfterReads: reads of a turn before it finishes (default 1)
//   outcome: "completed" | "unresolved" (default completed)
//   result: the result string the session returns
//   refuse: an error code every send returns
//   dieOnSend: "before-save" | "after-save" (exit the process during the send)
//   hangSendMs: hold the send this long after saving it, then answer (the loop is blocked meanwhile)
//   hangThenRefuse: with hangSendMs, refuse with this code instead of saving
//   startDelayMs: hold the answer to initialize this long
//   cleared: a request ID; that turn reads as declined and since cleared by the owner (status "resolved"), and
//     no longer holds the target
//   storedMismatch: refuse every read of a completed turn with STORED_RESULT_MISMATCH
//   corrupt: "marker" | "extraKey" | "target" | "resultType" (a self-consistent but wrong receipt), or
//     "sha" | "requestId" (a receipt whose sha256 or request ID does not match)
//   channel: the channel recorded on new turns (default "local-stdio"; null leaves the field out, as an older
//     broker does)
//   readDelayMs: hold every read this long before answering
//   alerts: add claude_alerts to every answer: true for a turn not yet taken, with the waiting minutes rising
//     on each one, or "declined" for a declined turn
//   journalDir: the shim's journal folder; each send records the journal status it found for its ID
// At start it also records the names of the environment variables it received.
import { createInterface } from "node:readline";
import { createHash } from "node:crypto";
import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import { setTimeout as delay } from "node:timers/promises";
import path from "node:path";

const dir = process.env.DUET_STATE_DIR;
const scriptFile = path.join(dir, "script.json");
const script = () => (existsSync(scriptFile) ? JSON.parse(readFileSync(scriptFile, "utf8")) : {});
const stateFile = path.join(dir, "state.json");
const callsFile = path.join(dir, "calls.jsonl");
const logCall = (record) => appendFileSync(callsFile, JSON.stringify(record) + "\n");
logCall({ event: "start", env: Object.keys(process.env).sort() });
function canonical(v) {
  if (Array.isArray(v)) return "[" + v.map(canonical).join(",") + "]";
  if (v === null || typeof v !== "object") return JSON.stringify(v);
  const members = Object.keys(v)
    .sort()
    .map((k) => JSON.stringify(k) + ":" + canonical(v[k]));
  return "{" + members.join(",") + "}";
}
const sha = (t) => createHash("sha256").update(t).digest("hex");
const load = () =>
  existsSync(stateFile) ? JSON.parse(readFileSync(stateFile, "utf8")) : { turns: {} };
const save = (s) => writeFileSync(stateFile, JSON.stringify(s));
const OPEN = new Set(["queued", "claimed", "unresolved"]);

function receipt(t, s) {
  const r = {
    target: t.target,
    request_id: t.request_id,
    status: t.status,
    session_name: "fake-session",
    result: t.result ?? null,
    sha256: t.sha256 ?? null,
    error: t.error ?? null,
    ...(t.channel ? { channel: t.channel } : {}),
    ...(t.status === "resolved" ? { note: "Cleared only to free the target." } : {}),
  };
  if (t.status === "completed" && s.corrupt) {
    if (s.corrupt === "target") r.target = "claude-other";
    else if (s.corrupt === "requestId") r.request_id = "00000000-0000-0000-0000-000000000000";
    else if (s.corrupt === "sha") r.sha256 = sha("another result");
    else {
      let result = { marker: t.result.marker, result: 42 };
      if (s.corrupt === "marker")
        result = {
          marker: "DSA_TASK_00000000-0000-0000-0000-000000000000",
          result: t.result.result,
        };
      else if (s.corrupt === "extraKey") result = { ...t.result, extra: "x" };
      // The sha256 covers what the shim hashes ({marker, result}), so each corruption fails only its own check.
      Object.assign(r, {
        result,
        sha256: sha(canonical({ marker: result.marker, result: result.result })),
      });
    }
  }
  return r;
}

// oxlint-disable-next-line complexity -- one branch per scripted broker behaviour
async function call(name, args) {
  const s = script();
  const state = load();
  const key = args.target + "/" + args.request_id;
  if (name === "claude_send_turn") {
    let journalAtSend = null;
    if (s.journalDir) {
      try {
        journalAtSend = JSON.parse(
          readFileSync(path.join(s.journalDir, args.request_id + ".json"), "utf8"),
        ).status;
      } catch {}
    }
    logCall({
      name,
      args: { target: args.target, request_id: args.request_id },
      journal_at_send: journalAtSend,
    });
    if (s.refuse) return { error: s.refuse };
    const textSha = sha(String(args.text));
    const previous = state.turns[key];
    if (previous)
      return previous.text_sha256 === textSha
        ? receipt(previous, s)
        : { error: "REQUEST_ID_CONFLICT" };
    // The real broker refuses a line that starts like one of its own hand-over headers.
    if (/^work instruction from /im.test(String(args.text))) return { error: "INVALID_TURN_TEXT" };
    if (Object.values(state.turns).some((t) => t.target === args.target && OPEN.has(t.status)))
      return { error: "PREVIOUS_TURN_UNRESOLVED" };
    if (s.dieOnSend === "before-save") process.exit(3);
    if (s.hangThenRefuse) {
      await delay(s.hangSendMs ?? 0);
      return { error: s.hangThenRefuse };
    }
    state.turns[key] = {
      target: args.target,
      request_id: args.request_id,
      text: args.text,
      text_sha256: textSha,
      status: "queued",
      reads: 0,
      channel: s.channel === undefined ? "local-stdio" : s.channel,
    };
    save(state);
    if (s.dieOnSend === "after-save") process.exit(3);
    if (s.hangSendMs) await delay(s.hangSendMs);
    return receipt(state.turns[key], s);
  }
  if (name === "claude_read_result") {
    logCall({ name, args: { target: args.target, request_id: args.request_id } });
    if (s.readDelayMs) await delay(s.readDelayMs);
    const t = state.turns[key];
    if (!t) return { error: "REQUEST_NOT_FOUND" };
    t.reads += 1;
    if (t.request_id === s.cleared)
      Object.assign(t, { status: "resolved", error: "DECLINED_OR_FAILED" });
    else if (
      (t.status === "queued" || t.status === "claimed") &&
      t.reads >= (s.completeAfterReads ?? 1)
    ) {
      if ((s.outcome ?? "completed") === "completed") {
        const result = { marker: "DSA_TASK_" + t.request_id, result: s.result ?? "fake result" };
        Object.assign(t, { status: "completed", result, sha256: sha(canonical(result)) });
      } else Object.assign(t, { status: "unresolved", error: "DECLINED_OR_FAILED" });
    } else if (t.status === "queued") t.status = "claimed";
    save(state);
    if (t.status === "completed" && s.storedMismatch) return { error: "STORED_RESULT_MISMATCH" };
    return receipt(t, s);
  }
  logCall({ name });
  return { error: "UNKNOWN_TOOL" };
}

let initialized = false;
let alertMinutes = 12;
const out = (message) => process.stdout.write(JSON.stringify(message) + "\n");
for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
  let msg;
  try {
    if (Buffer.byteLength(line) > 65536) throw new Error("too large");
    msg = JSON.parse(line);
  } catch {
    out({ jsonrpc: "2.0", id: null, error: { code: -32700, message: "Invalid JSON request" } });
    continue;
  }
  if (!Object.hasOwn(msg, "id")) continue;
  if (msg.method === "initialize") {
    const wait = script().startDelayMs;
    if (wait) await delay(wait);
    initialized = true;
    out({
      jsonrpc: "2.0",
      id: msg.id,
      result: { protocolVersion: "2025-06-18", capabilities: { tools: {} } },
    });
    continue;
  }
  if (!initialized) {
    out({ jsonrpc: "2.0", id: msg.id, error: { code: -32002, message: "Initialize first" } });
    continue;
  }
  if (msg.method !== "tools/call") {
    out({ jsonrpc: "2.0", id: msg.id, error: { code: -32601, message: "Method not found" } });
    continue;
  }
  let data = await call(msg.params?.name, msg.params?.arguments ?? {});
  const { alerts } = script();
  if (alerts) {
    const declined = alerts === "declined";
    const alert = (target, request_id) => ({
      target,
      request_id,
      session_name: "fake-session",
      created_at: "2026-01-01T00:00:00.000Z",
      queued_minutes: declined ? null : alertMinutes,
      reason: declined ? "declined" : "ok",
      ...(declined ? { detail: "NEEDS_OWNER" } : {}),
      action: declined
        ? "Only the owner can clear it."
        : "The session has not taken it. If it is closed, resume that same session.",
      channel: "local-stdio",
    });
    data = { ...data, claude_alerts: [alert("claude-test", "x"), alert("claude-other", "y")] };
    alertMinutes += 1;
  }
  const result =
    typeof data.status === "string"
      ? {
          content: [{ type: "text", text: JSON.stringify(data) }],
          structuredContent: data,
          isError: ["unresolved", "failed"].includes(data.status),
        }
      : { content: [{ type: "text", text: JSON.stringify(data) }], isError: true };
  out({ jsonrpc: "2.0", id: msg.id, result });
}
