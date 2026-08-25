import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, expect, it } from "vitest";

const ROOT = join(process.cwd());
const BIN = join(ROOT, "dist", "bin", "tasks-axi.js");

function run(file: string, args: string[]) {
  return spawnSync(process.execPath, [BIN, ...args, "--file", file], {
    cwd: ROOT,
    encoding: "utf8",
  });
}

describe("built CLI conditional contract", () => {
  it("round-trips atomic hold create, versioned update, and conflict", () => {
    const dir = mkdtempSync(join(tmpdir(), "tasks-axi-cli-"));
    const file = join(dir, "backlog.md");
    writeFileSync(file, "# Backlog\n\n## Queued\n\n## Done\n", "utf8");
    try {
      const added = run(file, [
        "add",
        "coo-q1",
        "unverified work",
        "--hold-reason",
        "verification pending",
        "--hold-kind",
        "external",
        "--json",
      ]);
      expect(added.status).toBe(0);
      const shown = run(file, ["show", "coo-q1", "--json"]);
      expect(shown.status).toBe(0);
      const snapshot = JSON.parse(shown.stdout) as {
        version: string;
        task: { body: string | null; hold: { reason: string } | null };
      };
      expect(snapshot.task.hold?.reason).toBe("verification pending");
      expect(snapshot.version).toMatch(/^[a-f0-9]{64}$/);

      const updated = run(file, [
        "update",
        "coo-q1",
        "--body",
        "downgraded",
        "--clear-hold",
        "--if-version",
        snapshot.version,
        "--json",
      ]);
      expect(updated.status).toBe(0);
      expect(JSON.parse(updated.stdout).task).toMatchObject({
        body: "downgraded",
        hold: null,
      });

      const stale = run(file, [
        "update",
        "coo-q1",
        "--body",
        "must-not-land",
        "--if-version",
        snapshot.version,
        "--json",
      ]);
      expect(stale.status).not.toBe(0);
      expect(readFileSync(file, "utf8")).not.toContain("must-not-land");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
