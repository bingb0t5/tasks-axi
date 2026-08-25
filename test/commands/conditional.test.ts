import { describe, expect, it } from "vitest";
import {
  addCommand,
  showCommand,
  updateCommand,
} from "../../src/commands/crud.js";
import { readyCommand } from "../../src/commands/state.js";
import { makeBacklog } from "../helpers.js";

function versionOf(output: string): string {
  return (JSON.parse(output) as { version: string }).version;
}

describe("conditional task mutations", () => {
  it("publishes a create-time hold atomically so ready never sees it", async () => {
    const b = makeBacklog();
    try {
      await addCommand(
        [
          "held-create-q1",
          "unverified intake",
          "--hold-reason",
          "verification pending",
          "--hold-kind",
          "external",
          "--json",
        ],
        b.ctx,
      );
      const ready = await readyCommand([], b.ctx);
      expect(ready).not.toContain("held-create-q1");
      expect((await b.store.get("held-create-q1"))?.hold).toEqual({
        reason: "verification pending",
        kind: "external",
      });
    } finally {
      b.cleanup();
    }
  });

  it("returns complete JSON and a stable block version", async () => {
    const b = makeBacklog();
    try {
      await addCommand(
        ["json-version-q1", "long task", "--body", "x".repeat(800)],
        b.ctx,
      );
      const output = await showCommand(["json-version-q1", "--json"], b.ctx);
      const parsed = JSON.parse(output) as {
        task: {
          body: string;
          version: string;
          updated: unknown;
          meta: unknown;
        };
        version: string;
      };
      expect(parsed.task.body).toHaveLength(800);
      expect(parsed.version).toBe(parsed.task.version);
      expect(parsed.version).toMatch(/^[a-f0-9]{64}$/);
      expect(parsed.task).toHaveProperty("updated");
      expect(parsed.task).toHaveProperty("meta");
    } finally {
      b.cleanup();
    }
  });

  it("updates content and hold in one conditional publication", async () => {
    const b = makeBacklog();
    try {
      const before = versionOf(
        await showCommand(["cert-cleanup", "--json"], b.ctx),
      );
      const output = await updateCommand(
        [
          "cert-cleanup",
          "--body",
          "downgraded",
          "--hold-reason",
          "verification failed",
          "--hold-kind",
          "external",
          "--if-version",
          before,
          "--json",
        ],
        b.ctx,
      );
      expect(JSON.parse(output)).toMatchObject({
        ok: true,
        changed: ["body", "hold"],
        task: {
          body: "downgraded",
          hold: { reason: "verification failed", kind: "external" },
        },
      });
      expect((await b.store.get("cert-cleanup"))?.hold?.reason).toBe(
        "verification failed",
      );
    } finally {
      b.cleanup();
    }
  });

  it("refuses a stale version without writing and preserves a competing hold", async () => {
    const b = makeBacklog();
    try {
      const before = versionOf(
        await showCommand(["cert-cleanup", "--json"], b.ctx),
      );
      await b.store.update("cert-cleanup", {
        hold: { reason: "captain replacement", kind: "captain" },
      });
      const source = b.read();
      await expect(
        updateCommand(
          ["cert-cleanup", "--clear-hold", "--if-version", before, "--json"],
          b.ctx,
        ),
      ).rejects.toMatchObject({ code: "CONFLICT" });
      expect(b.read()).toBe(source);
      expect((await b.store.get("cert-cleanup"))?.hold).toEqual({
        reason: "captain replacement",
        kind: "captain",
      });
    } finally {
      b.cleanup();
    }
  });

  it("changes when each persisted task field or section changes", async () => {
    const b = makeBacklog();
    try {
      let previous = versionOf(
        await showCommand(["cert-cleanup", "--json"], b.ctx),
      );
      const assertChanged = async (mutation: () => Promise<unknown>) => {
        await mutation();
        const current = (await b.store.getSnapshot("cert-cleanup"))?.version;
        expect(current).toBeDefined();
        expect(current).not.toBe(previous);
        previous = current as string;
      };
      await assertChanged(() =>
        b.store.update("cert-cleanup", { title: "new title" }),
      );
      await assertChanged(() =>
        b.store.update("cert-cleanup", { body: "new body" }),
      );
      await assertChanged(() =>
        b.store.update("cert-cleanup", { repo: "new-repo" }),
      );
      await assertChanged(() =>
        b.store.update("cert-cleanup", { kind: "ship" }),
      );
      await assertChanged(() =>
        b.store.update("cert-cleanup", { priority: 3 }),
      );
      await assertChanged(() =>
        b.store.update("cert-cleanup", {
          addLinks: [{ kind: "doc", url: "https://example.com/notes" }],
        }),
      );
      await assertChanged(() =>
        b.store.update("cert-cleanup", {
          hold: { reason: "waiting", kind: "external" },
        }),
      );
      await assertChanged(() =>
        b.store.addDep("cert-cleanup", {
          type: "blocked-by",
          id: "owns-widget-h7",
        }),
      );
      await assertChanged(() =>
        b.store.transition("cert-cleanup", "in_flight"),
      );
    } finally {
      b.cleanup();
    }
  });

  it("does not change an unrelated task version", async () => {
    const b = makeBacklog();
    try {
      const before = versionOf(
        await showCommand(["cert-cleanup", "--json"], b.ctx),
      );
      await updateCommand(["owns-widget-h7", "--body", "unrelated"], b.ctx);
      const after = versionOf(
        await showCommand(["cert-cleanup", "--json"], b.ctx),
      );
      expect(after).toBe(before);
    } finally {
      b.cleanup();
    }
  });

  it("rejects mutually exclusive hold modes before touching the backlog", async () => {
    const b = makeBacklog();
    try {
      const source = b.read();
      await expect(
        updateCommand(
          ["cert-cleanup", "--clear-hold", "--hold-reason", "nope"],
          b.ctx,
        ),
      ).rejects.toMatchObject({ code: "VALIDATION_ERROR" });
      expect(b.read()).toBe(source);
    } finally {
      b.cleanup();
    }
  });

  it("keeps duplicate create idempotent even when hold flags are supplied", async () => {
    const b = makeBacklog();
    try {
      await addCommand(
        ["duplicate-held-q1", "first", "--hold-reason", "wait"],
        b.ctx,
      );
      await addCommand(
        ["duplicate-held-q1", "second", "--hold-reason", "different"],
        b.ctx,
      );
      const tasks = (await b.store.list({})).items.filter(
        (task) => task.id === "duplicate-held-q1",
      );
      expect(tasks).toHaveLength(1);
      expect(tasks[0].title).toBe("first");
      expect(tasks[0].hold?.reason).toBe("wait");
    } finally {
      b.cleanup();
    }
  });
});
