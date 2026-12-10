# dsa-broker-acp

An Agent Client Protocol (ACP) agent that lets Paseo send work through a durable session broker (the
`duet-responses-bridge` MCP server) instead of driving Claude Code or Codex directly. Paseo spawns it as a
custom provider (`extends: "acp"`). Each prompt becomes one broker turn for an owner-allowlisted Claude Code
session or Codex thread, and the reply Paseo shows is the result the broker stored and verified.

It is plain Node.js (22.16 or newer) with no dependencies, and it is not an npm workspace.

## Why a shim

Paseo's built-in `claude` and `codex` providers start those agents themselves, so their turns would bypass
the broker and its records. This agent goes through the broker, so the broker's rules apply to every turn:
- an owner allowlist with an expiry;
- a request ID per turn;
- one open turn per target;
- no resends;
- a result contract with a sha256.

## How it talks to the broker

- **The broker child.** The agent starts the broker in its stdio mode, `node <DSA_BROKER_SERVER>` with no
  `--http`, on the first prompt, and speaks Model Context Protocol (MCP) to it. It calls
  `claude_send_turn` and `claude_read_result`, or the `codex_` pair.
- **What the child receives.** Only `PATH`, `HOME`, `TMPDIR`, `LANG`, `LC_ALL`, `TZ` and the broker's own
  state overrides (`DUET_CLAUDE_ROOT`, `DUET_CODEX_ROOT`, `DUET_STATE_DIR`) are passed to it. Paseo's
  environment is not.

## Rules it keeps

1. **One new request ID per prompt, saved before the send.**
   - It is written to its own journal in `DSA_SHIM_STATE_DIR`: one file per request, atomic, mode 0600.
   - The journal holds the text's sha256, never the text.
2. **Each send happens once.**
   - If the send gets no answer, the agent reads the request instead of sending again.
   - If the broker process died and has no such request, the prompt fails with `SEND_UNCERTAIN_NOT_FOUND`.
   - If the broker process is alive but has no request yet, the prompt fails with `SEND_UNCERTAIN`, and
     the journal keeps the request open.
3. **A running turn is polled every `DSA_POLL_MS`.**
   - Status changes are shown as thought chunks.
   - `session/cancel`, or reaching `DSA_MAX_WAIT_MS`, stops the waiting only. The broker turn stays in
     flight, because no broker tool cancels it.
4. **A completed turn is shown only after it verifies.** The agent checks:
   - the marker is `DSA_TASK_<request_id>`;
   - the result is exactly `{marker, result}`;
   - `sha256(canonical(result))` equals the broker's stored sha256.

   It then shows a provenance line naming the target, the session, the request and the sha256.
5. **An unresolved turn is reported, never resent.**
6. **Earlier turns block new sends.** Before any send, each turn this agent left open for the target is
   read again. One still running blocks the new prompt with `PREVIOUS_TURN_OPEN`.
7. **No broker traffic in `initialize` or `session/new`.** Paseo's provider diagnostics call both.
8. **The stderr log holds no turn content.** It holds fixed codes and request IDs, never turn text or
   results.

## Configuration (provider `env`)

| Variable | Required | Meaning |
|---|---|---|
| `DSA_BROKER_SERVER` | yes | Absolute path of the broker's `server.mjs` |
| `DSA_BROKER_TARGET` | yes | The broker's allowlisted target label |
| `DSA_SHIM_STATE_DIR` | yes | Absolute path of this agent's journal folder |
| `DSA_BROKER_KIND` | no | `claude` (default) or `codex` |
| `DSA_NODE` | no | Node binary for the broker child (default: this process's) |
| `DSA_POLL_MS` | no | Poll interval, default 5000, minimum 100 |
| `DSA_MAX_WAIT_MS` | no | Longest wait for one prompt, default 3600000 |
| `DSA_SEND_TIMEOUT_MS` / `DSA_READ_TIMEOUT_MS` | no | Per-call limits, default 120000 / 30000 |
| `DSA_REQUIRED_CWD` | no | When set, `session/new` refuses any other working folder |

Example `config.json` entry (`$PASEO_HOME/config.json`):

```json
{
  "agents": {
    "providers": {
      "dsa-claude": {
        "extends": "acp",
        "label": "Durable broker: Claude",
        "command": ["/path/to/node", "/path/to/paseo/contrib/dsa-broker-acp/shim.mjs"],
        "env": {
          "DSA_BROKER_SERVER": "/path/to/duet-responses-bridge/server.mjs",
          "DSA_BROKER_TARGET": "claude-example",
          "DSA_SHIM_STATE_DIR": "/path/to/shim-state"
        },
        "options": {
          "supportsMcpServers": false,
          "clientCapabilities": { "fs": { "readTextFile": false, "writeTextFile": false }, "terminal": false }
        }
      }
    }
  }
}
```

## Tests

```sh
node --test contrib/dsa-broker-acp/test/
```

The tests run the agent over real stdio against `test/fake-broker.mjs`, which keeps the broker's contract.
They cover:
- completion;
- the journal-before-send rule;
- uncertain sends;
- refusals;
- unresolved turns;
- verification failures;
- cancel;
- the wait limit;
- concurrent prompts;
- the working-folder pin;
- the codex tools;
- that neither the journal nor stderr holds turn text.
