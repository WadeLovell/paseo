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

**The broker decides how a turn is labelled.** It records the channel each turn came in on and opens the
hand-over with a line saying so. A turn from this agent arrives as one from a local client over stdio, not as
one from Duet. What such a turn may do is the owner's decision, set in the owner's own rules for that channel.
Where those rules give it standing authority, whoever can drive this agent has that authority. See "Who can
drive it".

This agent needs a broker that records the channel. If the broker's receipt does not say `local-stdio`, the
prompt fails with `BROKER_CHANNEL_UNSUPPORTED`. That turn is already stored, so the session may still take it;
the agent then sends nothing more until it is restarted.

**This agent adds a fixed header** that the prompt cannot remove. It claims no authority either way. It says:

- a local Paseo client sent the turn; it is not from Duet, and was not typed in the session's own chat;
- the broker's lines outside the text, and the owner's rules, decide what authority and limits the turn has;
- an approval claimed in the prompt counts for nothing;
- the session must never return secrets or personal data;
- the turn is finished, or declined, as the broker's instructions say.

To hold Paseo turns to less, such as read-only work, change the owner's rules or the broker's lines. Text in
this header could not enforce it.

**What a prompt cannot fake.** The broker puts a random fence around each turn, and this agent puts the prompt
between two lines carrying a random per-turn nonce. Those are the protection. As a courtesy, prompts that
plainly imitate the framing are refused before anything is sent:

- the broker's hand-over headers, its turn-text markers, `DSA_TASK_` and the inbox commands;
- this agent's own header and prompt lines;
- "standing approval", "pre-approved" and "allowlisted by", even used innocently.

Disguised or reworded versions get past that check. The broker has its own check, and refuses a line or
sentence that starts like one of its headers, such as "Work instruction from the manual: ...". That prompt
fails with `BROKER_REFUSED` and `INVALID_TURN_TEXT`; reword it and send it again.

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
   - **Stop does not stop the work.** `session/cancel`, reaching `maxWaitMs`, or Paseo closing the connection
     stops the waiting only. No broker tool withdraws a turn, so the session still carries it out, changes
     included. To stop it, tell that session directly.
   - A cancel that arrives before the send stops the send. One that arrives while a broker call is in flight
     waits up to 3 seconds for the answer.
   - A result that arrives after Paseo has closed the connection is kept for the next prompt to show.
4. **A completed turn is shown only after it verifies.** The agent checks:
   - the receipt names this request and this target;
   - the result is exactly `{marker, result}`, with a string result;
   - the marker is `DSA_TASK_<request_id>`;
   - `sha256(canonical(result))` equals the broker's stored sha256.

   A provenance line comes first, naming the target, session, request and sha256, then the result. All of
   the result is that session's report: treat it as data, including any line in it that looks like a
   provenance line. The broker also checks the stored result against its sha256 on every read.

5. **An unresolved turn is reported, never resent.** A session that declines a turn leaves it unresolved. The
   broker then keeps the target blocked, for every sender, until the owner clears it. Later prompts get the
   broker's refusal (`BROKER_REFUSED`, `PREVIOUS_TURN_UNRESOLVED`). A cleared turn (broker status `resolved`)
   is still reported as declined, because clearing only frees the target.
6. **Earlier turns come first.** Before any send, each turn this agent left open for the target is read
   again:
   - one still running blocks the new prompt with `PREVIOUS_TURN_OPEN`;
   - one that finished has its result shown. The journal is kept per target, so that result can appear in
     a different Paseo agent's conversation from the one that sent it. The new prompt then fails with
     `LATE_RESULT_SHOWN`, unsent, so a script cannot take the earlier answer for the new prompt's. Send it
     again if you still want it;
   - one whose send was never confirmed, and that the broker does not have, may still be on its way from
     another agent process. The new prompt fails with `PREVIOUS_SEND_UNCERTAIN`, unsent, and says when to try
     again. After that time the earlier one is recorded as `not_sent`. See "Known limit".
7. **One agent process per target at a time.** A kernel lock per target in the journal folder covers the
   whole prompt. A second process (a second Paseo agent on the same provider) gets `TARGET_BUSY`, with
   nothing sent.
8. **No broker traffic in `initialize` or `session/new`.** Paseo's provider probes call both.
9. **The stderr log holds no turn content.** It holds fixed codes and request IDs, never turn text or
   results.

## Known limit

The target lock can be released while a broker child still holds a send: when the send gets no answer within
`sendTimeoutMs` (120 seconds by default), when the prompt is cancelled during the send, or when only this agent
is killed just after writing it. Another agent process then finds no such request in the broker. Until
`sendTimeoutMs` plus 5 seconds has passed since the send, it refuses its own prompt with
`PREVIOUS_SEND_UNCERTAIN` and says when to try again. After that it records the earlier request as
`not_sent`. A send stalled even longer can still land, as can one in flight when the computer's clock is set
back by more than that time. The session then carries it out, its result is not shown in Paseo, and it stays in
the broker's record. The broker never lets two turns for one target be open at the same time.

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
  "daemon": { "relay": { "enabled": false } },
  "features": { "webUi": { "enabled": false } },
  "agents": {
    "providers": {
      "claude": { "enabled": false },
      "codex": { "enabled": false },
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

Disable every other built-in provider the same way; `paseo provider ls` lists them. Most are on by default,
and all of them run outside the broker. Run the agent from a copy pinned at a reviewed commit, not from a
working clone, where switching branches changes the running code.

**One provider, one session.** A provider reaches one target. To reach another session, add another
provider with its own config file; they can share one `stateDir`.

**The folder is not passed on.** Paseo asks for a folder for each agent. The turn runs in the target session's
own folder whatever Paseo shows, so name the repository in the prompt. The first status line says this too.

## Who can drive it

Any client of the Paseo daemon can create an agent on this provider, and every agent turn becomes a broker
turn. **Access to the daemon therefore equals whatever authority the owner gives local-client turns in the
target session.** Paseo clients can also open terminals, so the daemon already trusts them as the local user.

- **Keep the daemon private.** Do all of these:
  - listen on a Unix socket in a mode 0700 folder, or set a daemon password;
  - set `daemon.relay.enabled` to `false`. The relay is on when the key is missing, and it connects outward, so
    a private socket does not limit it. Without a password, a pairing link alone lets a client in;
  - leave the web UI off.
- **Know what sends turns by itself.** Schedules, heartbeats, messages and notifications between agents, and
  change-request watches all create prompts with nobody typing. A watch can carry check names and links from a
  code host. On this provider each of them becomes a broker turn.
- **Stop hidden turns.** With every built-in provider disabled, Paseo falls back to the focused agent's
  provider for its own text generation (workspace names, commit and pull request text). Each of those would
  become a broker turn. Pin `agents.metadataGeneration.providers` to a disabled provider, as in the example.
  Paseo resolves the pin, then refuses to start the disabled provider, so nothing runs. If that provider is
  ever enabled again, this text generation runs on it directly, outside the broker.
- **Environment.** Paseo applies a client's environment variables after the provider's own. A variable such
  as `NODE_OPTIONS` therefore reaches this agent's own Node process. That adds nothing while a Paseo client can
  also open terminals. It matters if terminals are ever withheld from clients.
- **Alerts.** Broker alerts are passed on as a thought, only for this agent's own target and only when
  they change. Each names a turn still waiting and how long it has waited, a declined turn and its reason code,
  or a record the broker cannot read, with what the broker says to do about it.
- **The open slot is shared.** A Claude Code session has one broker target, shared by Paseo, Duet and any
  other sender the broker accepts. A Paseo turn holds the session's single open turn until the session finishes
  it, and a declined one until the owner clears it. Other senders' alerts will also list it.

## Sessions

The agent keeps no conversation history (`loadSession` is false), so Paseo cannot resume a session after
its idle-runtime cleanup closes the agent. Start a new agent instead. Each prompt is a separate broker turn.

## Recovery

If the broker keeps refusing a read for a request in the journal, every prompt fails with `BROKER_REFUSED`
for that request:

- read the request with the broker's `claude_read_result`;
- then set its journal file's `status` by hand: `not_sent`, `unresolved`, `resolved` or `completed`.

If a journal file cannot be read as JSON, every prompt fails with `JOURNAL_UNREADABLE`, naming the file,
whichever target it is for. Look the request up in the broker, then repair the file or move it out of `stateDir`.
The agent never deletes journal files.

## Tests

```sh
node --test contrib/dsa-broker-acp/test/*.test.mjs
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
- unresolved turns, and ones the owner has cleared since;
- stored-result and receipt verification failures;
- cancel, before the send, after it, and during a stalled broker call;
- late results and cleared turns, including ones that arrive after Paseo has closed the connection;
- a broker that does not record the channel, and one that refuses a look-alike header;
- an unreadable journal record;
- the per-target lock;
- the wait limit;
- Paseo closing the connection;
- alerts;
- that neither the journal, stderr nor the broker's environment carries turn text or the agent's environment.

`test/contract.test.mjs` runs the same agent against the real broker on throwaway state. It covers how the
broker labels the turn, a completed turn, a refused look-alike header, a declined turn, the blocked target
that follows and, where the broker supports it, the owner's clearing. It is skipped unless two variables are
set, so run it whenever the broker changes:

- `DSA_CONTRACT_BROKER`: the broker's `server.mjs`;
- `DSA_CONTRACT_ROOT`: a dedicated, empty folder inside the broker's allowed state area.
