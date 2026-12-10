// A stand-in for the durable session broker's stdio MCP server, for tests. It keeps the broker's
// contract for the four tools the shim uses. Its folder is DUET_STATE_DIR, one of the few variables the
// shim passes to the broker: turns are stored in state.json there (so a restarted child sees the same
// records), every call is appended to calls.jsonl, and script.json holds the script:
//   completeAfterReads: reads of a turn before it completes (default 1)
//   outcome: "completed" | "unresolved" (default completed)
//   result: the result string the session returns
//   refuse: an error code every send returns
//   dieOnSend: "before-save" | "after-save" (exit the process during the send)
//   hangSend: true (never answer the send, after saving it)
//   badSha / wrongMarker: corrupt the completed receipt
//   readNotFoundOnce: the first read of each request answers REQUEST_NOT_FOUND
// At start it also records the names of the environment variables it received.
import { createInterface } from "node:readline";
import { createHash } from "node:crypto";
import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";

const dir = process.env.DUET_STATE_DIR;
const scriptFile = path.join(dir, "script.json");
const script = existsSync(scriptFile) ? JSON.parse(readFileSync(scriptFile, "utf8")) : {};
const stateFile = path.join(dir, "state.json");
const callsFile = path.join(dir, "calls.jsonl");
appendFileSync(callsFile, JSON.stringify({ event: "start", env: Object.keys(process.env).sort() }) + "\n");
const canonical = (v) =>
  Array.isArray(v)
    ? "[" + v.map(canonical).join(",") + "]"
    : v !== null && typeof v === "object"
      ? "{" + Object.keys(v).sort().map((k) => JSON.stringify(k) + ":" + canonical(v[k])).join(",") + "}"
      : JSON.stringify(v);
const sha = (t) => createHash("sha256").update(t).digest("hex");
const load = () => (existsSync(stateFile) ? JSON.parse(readFileSync(stateFile, "utf8")) : { turns: {} });
const save = (s) => writeFileSync(stateFile, JSON.stringify(s));
const OPEN = ["queued", "claimed", "unresolved", "pending"];

function receipt(t) {
  const r = { target: t.target, request_id: t.request_id, status: t.status, session_name: "fake-session", result: t.result ?? null, sha256: t.sha256 ?? null, error: t.error ?? null };
  if (t.status === "completed" && script.wrongMarker) r.result = { ...r.result, marker: "DSA_TASK_00000000-0000-0000-0000-000000000000" };
  if (t.status === "completed" && script.badSha) r.sha256 = "0".repeat(64);
  return r;
}

function call(name, args) {
  if (callsFile) appendFileSync(callsFile, JSON.stringify({ name, args: { target: args.target, request_id: args.request_id } }) + "\n");
  const state = load();
  if (name.endsWith("_send_turn")) {
    if (script.refuse) return { error: script.refuse };
    const key = args.target + "/" + args.request_id;
    const previous = state.turns[key];
    if (previous) return receipt(previous);
    if (Object.values(state.turns).some((t) => t.target === args.target && OPEN.includes(t.status))) return { error: "PREVIOUS_TURN_UNRESOLVED" };
    if (script.dieOnSend === "before-save") process.exit(3);
    state.turns[key] = { target: args.target, request_id: args.request_id, text: args.text, status: name.startsWith("codex") ? "pending" : "queued", reads: 0 };
    save(state);
    if (script.dieOnSend === "after-save") process.exit(3);
    if (script.hangSend) return undefined;
    return receipt(state.turns[key]);
  }
  if (name.endsWith("_read_result")) {
    const key = args.target + "/" + args.request_id;
    const t = state.turns[key];
    if (script.readNotFoundOnce && t && !t.notFoundShown) {
      t.notFoundShown = true;
      save(state);
      return { error: "REQUEST_NOT_FOUND" };
    }
    if (!t) return { error: "REQUEST_NOT_FOUND" };
    t.reads += 1;
    if (OPEN.includes(t.status) && t.status !== "unresolved" && t.reads >= (script.completeAfterReads ?? 1)) {
      if ((script.outcome ?? "completed") === "completed") {
        const result = { marker: "DSA_TASK_" + t.request_id, result: script.result ?? "fake result" };
        Object.assign(t, { status: "completed", result, sha256: sha(canonical(result)) });
      } else Object.assign(t, { status: "unresolved", error: "DECLINED_OR_FAILED" });
    } else if (t.status === "queued") t.status = "claimed";
    save(state);
    return receipt(t);
  }
  return { error: "UNKNOWN_TOOL" };
}

let initialized = false;
for await (const line of createInterface({ input: process.stdin, crlfDelay: Infinity })) {
  const msg = JSON.parse(line);
  if (!Object.hasOwn(msg, "id")) continue;
  if (msg.method === "initialize") {
    initialized = true;
    process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { protocolVersion: "2025-06-18", capabilities: { tools: {} } } }) + "\n");
    continue;
  }
  if (!initialized || msg.method !== "tools/call") {
    process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: msg.id, error: { code: -32601, message: "no" } }) + "\n");
    continue;
  }
  const data = call(msg.params.name, msg.params.arguments ?? {});
  if (data === undefined) continue;
  const result = data.error
    ? { content: [{ type: "text", text: JSON.stringify(data) }], isError: true }
    : { content: [{ type: "text", text: JSON.stringify(data) }], structuredContent: data, isError: ["unresolved", "failed"].includes(data.status) };
  process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result }) + "\n");
}
