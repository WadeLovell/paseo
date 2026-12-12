// The shim's own durable record of every request it makes, written before the broker is called.
// One file per request ID, replaced atomically (temporary file, fsync, rename), mode 0600 in a 0700 folder.
// It holds the turn text's sha256, never the text or the result.
import { mkdir, open, readFile, readdir, rename, lstat } from "node:fs/promises";
import { constants as FS } from "node:fs";
import { randomUUID } from "node:crypto";
import path from "node:path";

export const UUID = /^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
// Statuses that may still have a broker turn in flight, or a result not yet shown.
export const OPEN_STATUSES = new Set(["intent", "send_uncertain", "open"]);

const journalError = (code) => Object.assign(new Error(code), { code });

export class Journal {
  constructor(dir) {
    this.dir = path.resolve(dir);
  }

  async init() {
    await mkdir(this.dir, { recursive: true, mode: 0o700 });
    const stat = await lstat(this.dir);
    if (!stat.isDirectory() || stat.isSymbolicLink()) throw journalError("INVALID_STATE_DIR");
    if (stat.mode & 0o077) throw journalError("STATE_DIR_NOT_PRIVATE");
  }

  file(requestId) {
    if (!UUID.test(requestId)) throw journalError("INVALID_REQUEST_ID");
    return path.join(this.dir, requestId + ".json");
  }

  async write(record) {
    const target = this.file(record.request_id);
    const temp = target + "." + randomUUID() + ".tmp";
    const handle = await open(temp, "wx", 0o600);
    try {
      await handle.writeFile(JSON.stringify(record, null, 2) + "\n");
      await handle.sync();
    } finally {
      await handle.close();
    }
    await rename(temp, target);
    return record;
  }

  async update(requestId, changes, now) {
    const current = await this.read(requestId);
    return this.write({ ...current, ...changes, updated_at: new Date(now()).toISOString() });
  }

  async read(requestId) {
    try {
      return JSON.parse(await readFile(this.file(requestId), "utf8"));
    } catch (error) {
      if (error?.code === "INVALID_REQUEST_ID") throw error;
      throw Object.assign(journalError("JOURNAL_UNREADABLE"), { requestId });
    }
  }

  // Records for one target that may still have a broker turn in flight, oldest first.
  async open(target) {
    const names = (await readdir(this.dir)).filter((name) => /^[a-f0-9-]{36}\.json$/.test(name));
    const out = [];
    for (const name of names) {
      const record = await this.read(name.slice(0, -5));
      if (record.target === target && OPEN_STATUSES.has(record.status)) out.push(record);
    }
    return out.sort((a, b) => {
      if (a.created_at < b.created_at) return -1;
      return a.created_at > b.created_at ? 1 : 0;
    });
  }
}

// macOS open(2) flag for an exclusive kernel lock; Node does not export it by name. The kernel drops the
// lock the moment the holding process exits, however it exits, so a killed shim never leaves it held.
const O_EXLOCK = 0x20;
const BUSY = new Set(["EAGAIN", "EWOULDBLOCK"]);

// One lock per target in the journal folder, held from the first read of earlier requests through the end
// of the prompt. Two shim processes (two Paseo agents on the same provider) therefore never interleave
// their reads, intent records and sends for one target. The lock file is never removed: only the kernel
// lock on it means "held".
export const TargetLock = {
  async acquire(dir, target) {
    if (process.platform !== "darwin") throw journalError("UNSUPPORTED_PLATFORM");
    const file = path.join(path.resolve(dir), target + ".lock");
    let handle;
    try {
      handle = await open(
        file,
        FS.O_RDWR | FS.O_CREAT | FS.O_NOFOLLOW | FS.O_NONBLOCK | O_EXLOCK,
        0o600,
      );
    } catch (error) {
      if (BUSY.has(error?.code)) return null;
      throw journalError("TARGET_LOCK_FAILED");
    }
    return {
      async release() {
        await handle.close().catch(() => {});
      },
    };
  },
};
