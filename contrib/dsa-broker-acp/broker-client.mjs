// A Model Context Protocol (MCP) client for the durable session broker (duet-bridge) in its stdio mode.
// The broker is started as `node <server.mjs>` with no `--http`, which serves MCP over stdio for a local
// client and needs no OAuth. It works on the same durable state and kernel locks as the live HTTP instance.
import { spawn } from "node:child_process";
import { createInterface } from "node:readline";
import path from "node:path";

// Only these environment variables reach the broker child. Paseo's own environment (which may hold
// provider keys) is never passed through.
const PASSED_ENV = ["PATH", "HOME", "TMPDIR", "LANG", "LC_ALL", "TZ"];
const BROKER_STATE_ENV = ["DUET_CLAUDE_ROOT", "DUET_CODEX_ROOT", "DUET_STATE_DIR"];

export class BrokerTransportError extends Error {
  // code: BROKER_EXITED (the child is gone; nothing more will arrive), BROKER_TIMEOUT (no reply in time;
  // the child may still finish the call), BROKER_PROTOCOL (an unreadable reply).
  constructor(code) {
    super(code);
    this.code = code;
  }
}

export function brokerEnv(source) {
  const env = {};
  for (const name of [...PASSED_ENV, ...BROKER_STATE_ENV]) {
    if (typeof source[name] === "string" && source[name] !== "") env[name] = source[name];
  }
  return env;
}

export class BrokerClient {
  constructor({ node, server, env, log = () => {}, spawnImpl = spawn, initTimeoutMs = 15000 }) {
    this.node = node;
    this.server = server;
    this.env = env;
    this.log = log;
    this.spawnImpl = spawnImpl;
    this.initTimeoutMs = initTimeoutMs;
    this.child = null;
    this.nextId = 1;
    this.waiters = new Map();
    this.exited = false;
  }

  get alive() {
    return Boolean(this.child) && !this.exited;
  }

  async start() {
    const child = this.spawnImpl(this.node, [this.server], {
      cwd: path.dirname(this.server),
      env: this.env,
      stdio: ["pipe", "pipe", "pipe"],
    });
    this.child = child;
    this.exited = false;
    // The broker's stderr is drained and dropped: it is not ours to log.
    child.stderr.on("data", () => {});
    child.stdin.on("error", () => {});
    const fail = () => {
      if (this.exited) return;
      this.exited = true;
      for (const waiter of this.waiters.values()) waiter.reject(new BrokerTransportError("BROKER_EXITED"));
      this.waiters.clear();
    };
    child.on("error", fail);
    child.on("exit", fail);
    const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
    lines.on("line", (line) => this.onLine(line));
    await this.request(
      "initialize",
      { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "dsa-broker-acp", version: "0.1.0" } },
      this.initTimeoutMs,
    );
    this.send({ jsonrpc: "2.0", method: "notifications/initialized" });
  }

  onLine(line) {
    let message;
    try {
      message = JSON.parse(line);
    } catch {
      this.log({ event: "broker_unreadable_line" });
      return;
    }
    const waiter = this.waiters.get(message?.id);
    if (!waiter) return; // A late reply to a call that already timed out.
    this.waiters.delete(message.id);
    waiter.resolve(message);
  }

  send(message) {
    if (!this.alive) throw new BrokerTransportError("BROKER_EXITED");
    this.child.stdin.write(JSON.stringify(message) + "\n");
  }

  request(method, params, timeoutMs) {
    if (!this.alive) return Promise.reject(new BrokerTransportError("BROKER_EXITED"));
    const id = this.nextId++;
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.waiters.delete(id);
        reject(new BrokerTransportError("BROKER_TIMEOUT"));
      }, timeoutMs);
      this.waiters.set(id, {
        resolve: (message) => {
          clearTimeout(timer);
          if (message.error) reject(new BrokerTransportError("BROKER_PROTOCOL"));
          else resolve(message.result);
        },
        reject: (error) => {
          clearTimeout(timer);
          reject(error);
        },
      });
      try {
        this.send({ jsonrpc: "2.0", id, method, params });
      } catch (error) {
        clearTimeout(timer);
        this.waiters.delete(id);
        reject(error);
      }
    });
  }

  // Returns {data} on an answer the broker gave (a receipt, or {error:"<CODE>"} for a refusal).
  // Throws BrokerTransportError when no answer arrived.
  async callTool(name, args, timeoutMs) {
    const result = await this.request("tools/call", { name, arguments: args }, timeoutMs);
    let data = result?.structuredContent;
    if (!data || typeof data !== "object") {
      try {
        data = JSON.parse(result?.content?.[0]?.text ?? "");
      } catch {
        throw new BrokerTransportError("BROKER_PROTOCOL");
      }
    }
    if (!data || typeof data !== "object" || Array.isArray(data)) throw new BrokerTransportError("BROKER_PROTOCOL");
    return data;
  }

  // Ends the broker's stdin so its stdio loop finishes on its own. It is never killed: a broker that is
  // still running a Codex turn would otherwise record that turn as unresolved.
  close() {
    if (!this.child) return;
    try {
      this.child.stdin.end();
    } catch {}
    this.child.unref?.();
  }
}
