import { execFileSync } from "node:child_process";
import { mkdtemp, mkdir, rm, stat, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { afterEach, expect, test } from "vitest";
import { compilePlugin } from "../compiler.js";
import { readPluginManifest } from "../manifest.js";
import { DaemonClient } from "../../test-utils/daemon-client.js";
import { createTestPaseoDaemon } from "../../test-utils/paseo-daemon.js";
import { BuiltinPluginLoader, builtinPlugins, resolveBuiltinPluginsRoot } from "./index.js";

const roots: string[] = [];
afterEach(async () => {
  await Promise.all(roots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
});

async function fixture(root: string, id: string, client = false): Promise<string> {
  const directory = path.join(root, id);
  await mkdir(directory, { recursive: true });
  await writeFile(
    path.join(directory, "paseo-plugin.json"),
    JSON.stringify({ id, requirements: { paseo: ">=0.9.2" } }),
  );
  await writeFile(
    path.join(directory, "index.server.ts"),
    "export default function contribute() { return () => {}; }",
  );
  if (client) {
    await writeFile(
      path.join(directory, "index.client.tsx"),
      "export default function contribute() { const marker = 'builtin-client-marker'; void marker; return () => {}; }",
    );
  }
  return directory;
}

test("listed built-ins resolve to matching manifests and compile", async () => {
  const root = resolveBuiltinPluginsRoot();
  for (const id of builtinPlugins) {
    const directory = path.join(root, id);
    expect((await readPluginManifest(directory)).id).toBe(id);
    const findEntry = async (names: string[]) => {
      for (const name of names) {
        const entry = path.join(directory, name);
        if ((await stat(entry).catch(() => null))?.isFile()) return entry;
      }
      return null;
    };
    const bundles = await compilePlugin({
      server: await findEntry(["index.server.ts", "index.server.tsx"]),
      client: await findEntry(["index.client.ts", "index.client.tsx"]),
    });
    expect(bundles.serverBundle).toBeTruthy();
  }
});

test("listed client bundle is published while plugins are disabled; unlisted directory is inert", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "paseo-builtin-fixture-"));
  roots.push(root);
  await fixture(root, "listed", true);
  await fixture(root, "unlisted", true);
  const daemon = await createTestPaseoDaemon({
    daemonVersion: "0.9.2",
    pluginsEnabled: false,
    builtinPlugins: new BuiltinPluginLoader(root, ["listed"]),
  });
  const client = new DaemonClient({ url: `ws://127.0.0.1:${daemon.port}/ws`, appVersion: "0.9.2" });
  try {
    await client.connect();
    expect(await client.listPlugins()).toEqual([]);
    const catalog = await client.getPluginCatalog();
    expect(catalog.map(({ id }) => id)).toEqual(["listed"]);
    expect(catalog[0]?.clientBundle).toContain("builtin-client-marker");
  } finally {
    await client.close();
    await daemon.close();
  }
}, 60_000);

test("a repeated catalog fetch leaves out the client bundle the client already holds", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "paseo-builtin-catalog-cache-"));
  roots.push(root);
  const directory = await fixture(root, "large", true);
  // About the size of a real plugin client bundle.
  await writeFile(
    path.join(directory, "index.client.tsx"),
    `const payload = ${JSON.stringify("x".repeat(1_000_000))};
export default function contribute() { void payload; return () => {}; }`,
  );
  const daemon = await createTestPaseoDaemon({
    daemonVersion: "0.9.2",
    pluginsEnabled: false,
    builtinPlugins: new BuiltinPluginLoader(root, ["large"]),
  });
  const client = new DaemonClient({ url: `ws://127.0.0.1:${daemon.port}/ws`, appVersion: "0.9.2" });
  const responseBytes: number[] = [];
  const unsubscribe = client.subscribeRawMessages((message) => {
    if (message.type === "plugin.catalog.get.response") {
      responseBytes.push(JSON.stringify(message).length);
    }
  });
  try {
    await client.connect();
    const first = await client.getPluginCatalog();
    const second = await client.getPluginCatalog();

    expect(second).toEqual(first);
    expect(second[0]?.clientBundle).toContain("x".repeat(1_000_000));
    expect(responseBytes).toHaveLength(2);
    expect(responseBytes[0]).toBeGreaterThan(1_000_000);
    expect(responseBytes[1]).toBeLessThan(500);
  } finally {
    unsubscribe();
    await client.close();
    await daemon.close();
  }
}, 60_000);

test("directory, Git, and npm installs reject a reserved ID", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "paseo-builtin-install-"));
  roots.push(root);
  const directory = await fixture(root, "reserved");
  const gitDirectory = await fixture(root, "git-source");
  await writeFile(
    path.join(gitDirectory, "paseo-plugin.json"),
    JSON.stringify({ id: "reserved", requirements: { paseo: ">=0.9.2" } }),
  );
  execFileSync("git", ["init", "-q", gitDirectory]);
  execFileSync("git", [
    "-C",
    gitDirectory,
    "-c",
    "user.name=Paseo Tests",
    "-c",
    "user.email=paseo@example.test",
    "add",
    ".",
  ]);
  execFileSync("git", [
    "-C",
    gitDirectory,
    "-c",
    "user.name=Paseo Tests",
    "-c",
    "user.email=paseo@example.test",
    "commit",
    "-qm",
    "fixture",
  ]);
  const daemon = await createTestPaseoDaemon({
    daemonVersion: "0.9.2",
    pluginsEnabled: false,
    builtinPlugins: new BuiltinPluginLoader(root, ["reserved"]),
  });
  const client = new DaemonClient({ url: `ws://127.0.0.1:${daemon.port}/ws`, appVersion: "0.9.2" });
  try {
    await client.connect();
    await expect(client.installDirectoryPlugin(directory)).rejects.toThrow(
      /reserved for a built-in/,
    );
    await expect(
      client.installPluginSource({ source: pathToFileURL(gitDirectory).href }),
    ).rejects.toThrow(/reserved for a built-in/);
    await expect(
      client.installPluginSource({ source: "npm:unused-fixture", id: "reserved" }),
    ).rejects.toThrow(/reserved for a built-in/);
    // "paseo/<panel>" names Paseo's own panels, so no plugin can take the id.
    await expect(client.installDirectoryPlugin(gitDirectory, "paseo")).rejects.toThrow(
      /reserved for Paseo/,
    );
    await expect(
      client.installPluginSource({ source: "npm:unused-fixture", id: "paseo" }),
    ).rejects.toThrow(/reserved for Paseo/);
    expect(await client.listPlugins()).toEqual([]);
  } finally {
    await client.close();
    await daemon.close();
  }
}, 60_000);

test("an allow list starts only the listed built-ins it names and keeps every ID reserved", async () => {
  const started = async (loader: BuiltinPluginLoader) => {
    const ids: string[] = [];
    await loader.load(async ({ id }) => {
      ids.push(id);
    });
    return ids;
  };
  const all = new BuiltinPluginLoader("/unused", ["first", "second", "third"]);

  expect(await started(all)).toEqual(["first", "second", "third"]);
  expect(all.withAllow(undefined)).toBe(all);
  expect(all.skipped).toEqual([]);
  expect(all.unknown).toEqual([]);

  const none = all.withAllow([]);
  expect(await started(none)).toEqual([]);
  expect([...none.ids]).toEqual(["first", "second", "third"]);
  expect(none.skipped).toEqual(["first", "second", "third"]);

  const one = all.withAllow(["second", "missing"]);
  expect(await started(one)).toEqual(["second"]);
  expect([...one.ids]).toEqual(["first", "second", "third"]);
  expect(one.skipped).toEqual(["first", "third"]);
  expect(one.unknown).toEqual(["missing"]);
  // A second allow list only narrows the first.
  expect(await started(one.withAllow(["first", "second"]))).toEqual(["second"]);
  expect(await started(none.withAllow(["first"]))).toEqual([]);
});

test("the daemon's allow list keeps unlisted built-ins out while their IDs stay reserved", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "paseo-builtin-allow-"));
  roots.push(root);
  await fixture(root, "listed", true);
  await fixture(root, "skipped", true);
  const directory = await fixture(path.join(root, "install"), "skipped");

  const allowOne = await createTestPaseoDaemon({
    daemonVersion: "0.9.2",
    pluginsEnabled: false,
    builtinPlugins: new BuiltinPluginLoader(root, ["listed", "skipped"]),
    builtinPluginsAllow: ["listed"],
  });
  const client = new DaemonClient({
    url: `ws://127.0.0.1:${allowOne.port}/ws`,
    appVersion: "0.9.2",
  });
  try {
    await client.connect();
    expect((await client.getPluginCatalog()).map(({ id }) => id)).toEqual(["listed"]);
    await expect(client.installDirectoryPlugin(directory)).rejects.toThrow(
      /reserved for a built-in/,
    );
    expect(await client.listPlugins()).toEqual([]);
  } finally {
    await client.close();
    await allowOne.close();
  }

  const allowNone = await createTestPaseoDaemon({
    daemonVersion: "0.9.2",
    pluginsEnabled: false,
    builtinPlugins: new BuiltinPluginLoader(root, ["listed", "skipped"]),
    builtinPluginsAllow: [],
  });
  const noneClient = new DaemonClient({
    url: `ws://127.0.0.1:${allowNone.port}/ws`,
    appVersion: "0.9.2",
  });
  try {
    await noneClient.connect();
    expect(await noneClient.getPluginCatalog()).toEqual([]);
  } finally {
    await noneClient.close();
    await allowNone.close();
  }

  // A configured entry under a skipped built-in's ID must not start in its place.
  const configured = await createTestPaseoDaemon({
    daemonVersion: "0.9.2",
    pluginsEnabled: true,
    plugins: { skipped: { source: "directory", path: directory, enabled: true } },
    builtinPlugins: new BuiltinPluginLoader(root, ["listed", "skipped"]),
    builtinPluginsAllow: ["listed"],
  });
  const configuredClient = new DaemonClient({
    url: `ws://127.0.0.1:${configured.port}/ws`,
    appVersion: "0.9.2",
  });
  try {
    await configuredClient.connect();
    expect((await configuredClient.getPluginCatalog()).map(({ id }) => id)).toEqual(["listed"]);
    const [entry] = await configuredClient.listPlugins();
    expect(entry).toMatchObject({ id: "skipped", status: "failed" });
    expect(entry?.error).toMatch(/reserved for a built-in/);
  } finally {
    await configuredClient.close();
    await configured.close();
  }
}, 90_000);
