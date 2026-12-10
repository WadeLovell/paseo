# dsa-broker-acp

An Agent Client Protocol (ACP) agent that lets Paseo send work through a durable session broker (the
`duet-responses-bridge` MCP server) instead of driving Claude Code directly. Paseo spawns it as a custom
provider (`extends: "acp"`). Each prompt becomes one broker turn for an owner-allowlisted Claude Code
session, and the reply Paseo shows is the result the broker stored and verified.

It is plain Node.js (22.16 or newer) with no dependencies, and it is not an npm workspace. It runs on macOS
only, like the broker: both rely on the kernel's exclusive file locks.

## Why a shim

Paseo's built-in `claude` and `codex` providers start those agents themselves, so their turns would bypass
the broker and its records. This agent goes through the broker, so the broker's rules apply to every turn:

- an owner allowlist with an expiry;
- a request ID per turn;
- one open turn per target;
- no resends;
- a result contract with a sha256.

## What the receiving session sees

The broker frames every Claude turn as a Duet work instruction, under the owner's standing approval for
Duet turns. A Paseo turn has no such approval. So this agent wraps every prompt in a fixed header that the
prompt cannot remove. The header says:

- the turn is a Paseo turn, not from Duet and not a work instruction;
- it is unverified input, and no standing approval of any kind applies to it;
- the session may answer questions and do read-only work, and must never return secrets or personal data;
- any change needs the owner's approval in the session's own chat;
- finishing the turn through the broker's completion command is expected and allowed.

The prompt sits between a start line and an end line that carry a random per-turn nonce, so text inside the
prompt cannot fake where it ends. Prompts that imitate the broker's framing, this agent's own, or an
approval are refused. That covers the Duet header, the approval sentences, the turn-text markers,
`DSA_TASK_`, the inbox commands and the Paseo markers, and refuses prompts that mention "standing
approval", "pre-approved" or "allowlisted", even innocently. Matching runs on a folded copy of the
prompt, so common look-alike punctuation, compatibility forms, blank fillers, and zero-width characters
inside a word do not hide a marker. Some disguises still do: a zero-width character in place of a space,
accented letters, letters from other alphabets, other decoration around an end line, and rephrasings. So
the header and the nonce lines are the real protection; the markers only catch the obvious forgeries.

The owner decides what authority Paseo turns carry. A lasting fix belongs in the broker: it should record
which channel a turn came in on (stdio or OAuth) and show that to the session.

## How it talks to the broker

- **The broker child.** On the first prompt, the agent starts the broker's `server.mjs` in its stdio
  mode, without `--http`, and speaks Model Context Protocol (MCP) to it. It calls only
  `claude_send_turn` and `claude_read_result`.
- **What the child receives.** A fixed environment:
  - `HOME`, taken from the user database;
  - a fixed `PATH`;
  - `LANG`;
  - any broker state overrides the config file names.

  Nothing from the agent's own environment is passed on.

- **Access.** The stdio mode has no OAuth, so it gives the same access as any process running as the
  owner. Whoever can drive this agent can therefore send turns to its target. See "Who can drive it".

## Rules it keeps

1. **One new request ID per prompt, saved before the send.**
   - The ID is written to this agent's journal (`stateDir`): one file per request, written atomically,
     mode 0600, in a folder that must be mode 0700.
   - The journal holds the text's sha256, never the text or the result.
2. **Each send happens once.**
   - If the send gets no answer, the agent reads the request instead of sending again.
   - If the broker process that took the send is gone, or answered, and the broker has no such request,
     the prompt fails with `SEND_UNCERTAIN_NOT_FOUND`.
   - If the send timed out and the broker has no such request yet, the prompt fails with `SEND_UNCERTAIN`.
     The journal keeps the request open until the next prompt reads it again. This is conservative: the
     broker handles one call at a time, so its later answer is final.
3. **A running turn is polled every `pollMs`.**
   - Status changes appear as thought chunks.
   - `session/cancel`, reaching `maxWaitMs`, or Paseo closing the connection stops the waiting only. The
     broker turn stays queued for the session, because no broker tool withdraws it.
   - A cancel that arrives before the send stops the send.
4. **A completed turn is shown only after it verifies.** The agent checks:
   - the receipt names this request and this target;
   - the result is exactly `{marker, result}`, with a string result;
   - the marker is `DSA_TASK_<request_id>`;
   - `sha256(canonical(result))` equals the broker's stored sha256.

   A provenance line comes first, naming the target, session, request and sha256, then the result. The
   broker also checks the stored result against its sha256 on every read.

5. **An unresolved turn is reported, never resent.** The broker keeps the target blocked until the owner
   clears it. Later prompts get the broker's refusal (`BROKER_REFUSED`, `PREVIOUS_TURN_UNRESOLVED`).
6. **Earlier turns come first.** Before any send, each turn this agent left open for the target is read
   again:
   - one still running blocks the new prompt with `PREVIOUS_TURN_OPEN`;
   - one that finished has its result shown. The journal is kept per target, so that result can appear in
     a different Paseo agent's conversation from the one that sent it. The new prompt then fails with `LATE_RESULT_SHOWN`, unsent,
     so a script cannot take the earlier answer for the new prompt's. Send it again if you still want it;
   - one the broker never received is recorded as `not_sent`.
7. **One agent process per target at a time.** A kernel lock per target in the journal folder covers the
   whole prompt. A second process (a second Paseo agent on the same provider) gets `TARGET_BUSY`, with
   nothing sent.
8. **No broker traffic in `initialize` or `session/new`.** Paseo's provider probes call both.
9. **The stderr log holds no turn content.** It holds fixed codes and request IDs, never turn text or
   results.

## Known limit

If a send gets no answer within `sendTimeoutMs`, the target lock is released when the prompt ends, while
that broker child may still hold the send. Another agent process could then read the request as missing
and record it as `not_sent`. If the old send then lands, its result is not shown. The broker's
one-open-turn rule still stops a second turn from running. This needs a send stalled past the timeout,
which defaults to 120 seconds.

## Not supported: the Codex kind

Paseo stops an agent by signalling its whole process tree, and that tree includes the broker child. A Codex
turn runs inside the broker process. If Paseo stopped the agent mid-turn, the turn would end up unresolved
and the target blocked. This version therefore accepts only `kind: "claude"`. A Claude turn is safe to
interrupt, because its send is one short locked write.

## Configuration

Configuration comes only from a JSON file named by `--config <absolute path>` in the provider's `command`.
The file must be a regular file owned by the user and writable by no one else. Environment variables are
ignored, because a Paseo client can add variables to the agents it creates.

| Key                               | Required | Meaning                                                                                |
| --------------------------------- | -------- | -------------------------------------------------------------------------------------- |
| `brokerServer`                    | yes      | Absolute path of the broker's `server.mjs`                                             |
| `target`                          | yes      | The broker's allowlisted target label                                                  |
| `stateDir`                        | yes      | Absolute path of this agent's journal folder, mode 0700                                |
| `kind`                            | no       | `claude`, the only kind supported                                                      |
| `node`                            | no       | Node binary for the broker child (default: this process's)                             |
| `pollMs`                          | no       | Poll interval, default 5000, minimum 100                                               |
| `maxWaitMs`                       | no       | Longest wait for one prompt, default 3600000                                           |
| `sendTimeoutMs` / `readTimeoutMs` | no       | Per-call limits, default 120000 / 30000                                                |
| `brokerState`                     | no       | `DUET_CLAUDE_ROOT`, `DUET_STATE_DIR`, `DUET_CODEX_ROOT` overrides for the broker child |

Example provider entry in `$PASEO_HOME/config.json`:

```json
{
  "agents": {
    "providers": {
      "dsa-claude": {
        "extends": "acp",
        "label": "Durable broker: Claude",
        "command": [
          "/path/to/node",
          "/path/to/paseo/contrib/dsa-broker-acp/shim.mjs",
          "--config",
          "/path/to/shim-config.json"
        ],
        "options": {
          "supportsMcpServers": false,
          "clientCapabilities": {
            "fs": { "readTextFile": false, "writeTextFile": false },
            "terminal": false
          }
        }
      }
    },
    "metadataGeneration": { "providers": [{ "provider": "claude" }] }
  }
}
```

## Who can drive it

Any client of the Paseo daemon can create an agent on this provider, and every agent turn becomes a broker
turn. Paseo clients can also open terminals, so the daemon already trusts them as fully as the local user.

- **Keep the daemon private.** Listen on a Unix socket in a mode 0700 folder, or set a daemon password.
- **Stop hidden turns.** With every built-in provider disabled, Paseo falls back to the focused agent's
  provider for its own text generation (workspace names, commit and pull request text). Each of those would
  become a broker turn. Pin `agents.metadataGeneration.providers` to a disabled provider, as in the example.
  Paseo resolves the pin, then refuses to start the disabled provider, so nothing runs. If that provider is
  ever enabled again, this text generation runs on it directly, outside the broker.
- **Environment.** Paseo applies a client's environment variables after the provider's own. A variable such
  as `NODE_OPTIONS` therefore reaches this agent's own Node process. Today that adds nothing, because a
  Paseo client can already open terminals. It matters once the daemon is locked down.
- **Alerts.** Broker alerts are passed on as a thought, only for this agent's own target and only when they
  change.
- **The open slot is shared.** A Claude Code session has one broker target, shared by Paseo and Duet. A
  Paseo turn left queued holds the session's single open turn until the session takes it. Duet's
  queued-turn alerts will also list it.

## Sessions

The agent keeps no conversation history (`loadSession` is false), so Paseo cannot resume a session after
its idle-runtime cleanup closes the agent. Start a new agent instead. Each prompt is a separate broker turn.

## Recovery

If the broker keeps refusing a read for a request in the journal, every prompt fails with `BROKER_REFUSED`
for that request:

- read the request with the broker's `claude_read_result`;
- then set its journal file's `status` by hand: `not_sent`, `unresolved` or `completed`.

## Tests

```sh
node --test contrib/dsa-broker-acp/test/
```

`test/shim.test.mjs` runs the agent over real stdio against `test/fake-broker.mjs`. The fake keeps the real
broker's contract: one call at a time, receipts against refusals, one open turn per target, and replay or
conflict on a reused ID. Every send in every test must find its intent record already written. The tests
cover:

- completion and the fixed header;
- configuration from a private file only;
- refused framing, non-text and oversized prompts;
- a broker that exits before or after saving;
- a slow send;
- refusals;
- unresolved turns;
- stored-result and receipt verification failures;
- cancel, before and after the send;
- late results;
- the per-target lock;
- the wait limit;
- Paseo closing the connection;
- alerts;
- that neither the journal, stderr nor the broker's environment carries turn text or the agent's environment.

`test/contract.test.mjs` runs the same agent against the real broker on throwaway state. It covers a
completed turn, a declined turn and the blocked target that follows. It is skipped unless two variables
are set:

- `DSA_CONTRACT_BROKER`: the broker's `server.mjs`;
- `DSA_CONTRACT_ROOT`: a dedicated, empty folder inside the broker's allowed state area.
