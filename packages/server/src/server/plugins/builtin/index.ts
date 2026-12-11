import { existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

export const builtinPlugins = [
  "antigravity-provider",
  "claude-usage-source",
  "cloudflared-tunnel",
  "codex-usage-source",
  "copilot-usage-source",
  "cursor-usage-source",
  "fx-provider",
  "goose-provider",
  "grok-usage-source",
  "hermes-provider",
  "hoplite-provider",
  "kimi-usage-source",
  "minimax-usage-source",
  "muse-provider",
  "omp-usage-source",
  "opencode-go-usage-source",
  "openrouter-host-usage-source",
  "tailscale-funnel",
  "worktree-include",
  "zai-usage-source",
] as const;

export function resolveBuiltinPluginsRoot(moduleUrl: string | URL = import.meta.url): string {
  const moduleDir = path.dirname(fileURLToPath(moduleUrl));
  const archiveSegment = `${path.sep}app.asar${path.sep}`;
  const archiveIndex = moduleDir.indexOf(archiveSegment);
  if (archiveIndex !== -1) {
    // esbuild runs outside Electron's filesystem shim and cannot read archive entries.
    return path.join(moduleDir.slice(0, archiveIndex), "builtin-plugins");
  }
  const candidates = [
    path.resolve(moduleDir, "..", "..", "..", "builtin-plugins"),
    path.resolve(moduleDir, "..", "..", "..", "..", "..", "..", "plugins"),
  ];
  return candidates.find((candidate) => existsSync(candidate)) ?? candidates[0]!;
}

export interface BuiltinPlugin {
  id: string;
  directory: string;
}

export class BuiltinPluginLoader {
  /** Every listed built-in ID. All stay reserved, including the ones `allow` keeps from loading. */
  readonly ids: ReadonlySet<string>;
  /** Names allowed to load; null loads every listed built-in. Set only through `withAllow`. */
  private allowed: ReadonlySet<string> | null = null;

  constructor(
    private readonly root = resolveBuiltinPluginsRoot(),
    private readonly list: readonly string[] = builtinPlugins,
  ) {
    this.ids = new Set(list);
  }

  /**
   * Returns a loader that starts only the listed built-ins named in `allow`, within any
   * allow list this loader already has (lists only narrow). Without `allow` it returns
   * this loader unchanged.
   */
  withAllow(allow: readonly string[] | undefined): BuiltinPluginLoader {
    if (allow === undefined) return this;
    const current = this.allowed;
    const next = new BuiltinPluginLoader(this.root, this.list);
    next.allowed = new Set(current ? allow.filter((id) => current.has(id)) : allow);
    return next;
  }

  /** Listed built-ins that `allow` keeps from loading. */
  get skipped(): string[] {
    const allowed = this.allowed;
    return allowed ? this.list.filter((id) => !allowed.has(id)) : [];
  }

  /** Names in `allow` that match no listed built-in. They allow nothing. */
  get unknown(): string[] {
    return this.allowed ? [...this.allowed].filter((id) => !this.ids.has(id)) : [];
  }

  async load(start: (plugin: BuiltinPlugin) => Promise<void>): Promise<void> {
    for (const id of this.list) {
      if (this.allowed && !this.allowed.has(id)) continue;
      await start({ id, directory: path.join(this.root, id) });
    }
  }
}
