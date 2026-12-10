// The shim's own durable record of every request it makes, written before the broker is called.
// One file per request ID, replaced atomically (temporary file, fsync, rename), mode 0600 in a 0700 folder.
// It holds the turn text's sha256, never the text or the result.
import { mkdir, open, readFile, readdir, rename, lstat } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import path from "node:path";

export const UUID = /^[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
// Statuses that may still have a broker turn in flight.
export const OPEN_STATUSES = new Set(["intent", "send_uncertain", "open"]);

export class Journal {
  constructor(dir) {
    this.dir = path.resolve(dir);
  }

  async init() {
    await mkdir(this.dir, { recursive: true, mode: 0o700 });
    const stat = await lstat(this.dir);
    if (!stat.isDirectory() || stat.isSymbolicLink()) throw Object.assign(new Error("journal"), { code: "INVALID_STATE_DIR" });
  }

  file(requestId) {
    if (!UUID.test(requestId)) throw Object.assign(new Error("id"), { code: "INVALID_REQUEST_ID" });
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
    return JSON.parse(await readFile(this.file(requestId), "utf8"));
  }

  // Records for one kind and target that may still have a broker turn in flight, oldest first.
  async openFor(kind, target) {
    const names = (await readdir(this.dir)).filter((name) => /^[a-f0-9-]{36}\.json$/.test(name));
    const out = [];
    for (const name of names) {
      let record;
      try {
        record = await this.read(name.slice(0, -5));
      } catch {
        throw Object.assign(new Error("journal record"), { code: "JOURNAL_UNREADABLE" });
      }
      if (record.kind === kind && record.target === target && OPEN_STATUSES.has(record.status)) out.push(record);
    }
    return out.sort((a, b) => (a.created_at < b.created_at ? -1 : a.created_at > b.created_at ? 1 : 0));
  }
}
