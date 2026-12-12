// Newline-delimited JSON-RPC 2.0 over stdio: the agent side of the Agent Client Protocol (ACP).
// Paseo spawns the agent and speaks ACP on its stdin/stdout; one JSON message per line.
import { createInterface } from "node:readline";

export const RPC = {
  PARSE_ERROR: -32700,
  INVALID_REQUEST: -32600,
  METHOD_NOT_FOUND: -32601,
  INVALID_PARAMS: -32602,
  INTERNAL: -32603,
  // Application errors (the broker refused, a turn did not finish, and so on) use -32000.
  APP: -32000,
};

export class RpcError extends Error {
  constructor(code, message, data) {
    super(message);
    this.rpcCode = code;
    this.data = data;
  }
}

export class JsonRpcPeer {
  constructor({ input, output, onRequest, onNotification, onInputEnd = () => {}, log = () => {} }) {
    this.input = input;
    this.output = output;
    this.onRequest = onRequest;
    this.onNotification = onNotification;
    this.onInputEnd = onInputEnd;
    this.log = log;
    this.closed = false;
  }

  write(message) {
    if (this.closed) return;
    this.output.write(JSON.stringify(message) + "\n");
  }

  notify(method, params) {
    this.write({ jsonrpc: "2.0", method, params });
  }

  // Resolves when the input ends and every request already read has been answered. When the input ends,
  // onInputEnd runs first, so a prompt still waiting on the broker can stop waiting at once.
  async run() {
    const lines = createInterface({ input: this.input, crlfDelay: Infinity });
    const pending = new Set();
    for await (const line of lines) {
      if (!line.trim()) continue;
      const task = this.handleLine(line);
      pending.add(task);
      task.finally(() => pending.delete(task));
    }
    this.closed = true;
    try {
      this.onInputEnd();
    } catch {}
    await Promise.allSettled([...pending]);
  }

  async handleLine(line) {
    let message;
    try {
      // No size cap here: the line is already in memory, and a refusal without the request's id would leave
      // Paseo waiting for ever. An oversized or image prompt is refused by its id in the prompt handler.
      message = JSON.parse(line);
    } catch {
      this.write({
        jsonrpc: "2.0",
        id: null,
        error: { code: RPC.PARSE_ERROR, message: "Parse error" },
      });
      return;
    }
    if (
      !message ||
      typeof message !== "object" ||
      Array.isArray(message) ||
      message.jsonrpc !== "2.0"
    ) {
      this.write({
        jsonrpc: "2.0",
        id: null,
        error: { code: RPC.INVALID_REQUEST, message: "Invalid request" },
      });
      return;
    }
    const hasId = Object.hasOwn(message, "id");
    if (typeof message.method !== "string") {
      // A response to a request we sent. This agent sends none, so there is nothing to match.
      return;
    }
    if (!hasId) {
      try {
        await this.onNotification(message.method, message.params ?? {});
      } catch (error) {
        this.log({ event: "notification_failed", method: message.method, code: errorCode(error) });
      }
      return;
    }
    try {
      const result = await this.onRequest(message.method, message.params ?? {});
      this.write({ jsonrpc: "2.0", id: message.id, result: result ?? {} });
    } catch (error) {
      if (error instanceof RpcError) {
        const body = { code: error.rpcCode, message: error.message };
        if (error.data !== undefined) body.data = error.data;
        this.write({ jsonrpc: "2.0", id: message.id, error: body });
      } else {
        // A local failure with a known code (the journal folder, the target lock) is reported by its code;
        // anything else is an internal error. No message text from the failure is passed on.
        const code = errorCode(error);
        this.log({ event: "request_failed", method: message.method, code });
        const body =
          code === "INTERNAL"
            ? { code: RPC.INTERNAL, message: "Internal error" }
            : { code: RPC.APP, message: "Local failure: " + code, data: { code } };
        this.write({ jsonrpc: "2.0", id: message.id, error: body });
      }
    }
  }
}

export function errorCode(error) {
  if (error && typeof error.code === "string" && /^[A-Z][A-Z0-9_]{0,63}$/.test(error.code))
    return error.code;
  return "INTERNAL";
}
