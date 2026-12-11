import { existsSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { afterEach, describe, expect, test } from "vitest";

import { createTestPaseoDaemon } from "./test-utils/paseo-daemon.js";

// An in-process daemon built without loadConfig loads config.json before it opens paseo.db,
// as real starts do, so it cannot write a default config into a home that has lost its own.
describe("in-process daemon start and a missing config.json", () => {
  const roots: string[] = [];

  afterEach(() => {
    for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
  });

  // The helper puts the home at <root>/.paseo. A static directory under the same root means a
  // start that fails before the helper's cleanup leaves nothing behind once the root is removed.
  function createRoot(): { root: string; home: string; staticDir: string } {
    const root = mkdtempSync(path.join(tmpdir(), "paseo-config-guard-"));
    roots.push(root);
    const staticDir = path.join(root, "static");
    mkdirSync(staticDir);
    return { root, home: path.join(root, ".paseo"), staticDir };
  }

  test("creates config.json on a fresh home", async () => {
    const { root, home, staticDir } = createRoot();
    const daemon = await createTestPaseoDaemon({ paseoHomeRoot: root, staticDir });
    try {
      expect(existsSync(path.join(home, "config.json"))).toBe(true);
      expect(existsSync(path.join(home, "paseo.db"))).toBe(true);
    } finally {
      await daemon.close();
    }
  }, 60_000);

  test("refuses to start on a home that holds paseo.db without config.json", async () => {
    const { root, home, staticDir } = createRoot();
    mkdirSync(home, { recursive: true });
    writeFileSync(path.join(home, "paseo.db"), "");

    await expect(createTestPaseoDaemon({ paseoHomeRoot: root, staticDir })).rejects.toThrow(
      /already holds daemon data \(paseo\.db\)/,
    );
    expect(existsSync(path.join(home, "config.json"))).toBe(false);
  }, 60_000);
});
