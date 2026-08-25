import { spawn } from "node:child_process";
import { once } from "node:events";
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmSync,
  statSync,
  utimesSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, beforeEach, describe, expect, it } from "vitest";
import {
  atomicRemove,
  atomicWrite,
  isLocked,
  readFileSafe,
  withLock,
  withLocks,
} from "../../src/backends/lock.js";

let dir: string;

beforeEach(() => {
  dir = mkdtempSync(join(tmpdir(), "tasks-axi-lock-"));
});
afterEach(() => {
  rmSync(dir, { recursive: true, force: true });
});

describe("lock + atomic write", () => {
  it("readFileSafe returns undefined for a missing file", () => {
    expect(readFileSafe(join(dir, "nope.md"))).toBeUndefined();
  });

  it("atomicWrite writes content and leaves no temp file behind", async () => {
    const path = join(dir, "out.md");
    await withLock(path, () => atomicWrite(path, "hello world"));
    expect(readFileSync(path, "utf8")).toBe("hello world");
    const tmps = readdirSync(dir).filter((f) => f.includes(".publish-"));
    expect(tmps).toHaveLength(0);
  });

  it("atomicRemove removes through a generation quarantine", async () => {
    const path = join(dir, "remove.md");
    writeFileSync(path, "remove me", "utf8");
    await withLock(path, () => atomicRemove(path));
    expect(existsSync(path)).toBe(false);
    expect(readdirSync(dir).some((name) => name.includes(".remove-"))).toBe(
      false,
    );
  });

  it("withLock runs the function and releases the lock", async () => {
    const path = join(dir, "b.md");
    const result = await withLock(path, () => {
      expect(isLocked(path)).toBe(true);
      return 42;
    });
    expect(result).toBe(42);
    expect(isLocked(path)).toBe(false);
  });

  it("releases the lock even when the function throws", async () => {
    const path = join(dir, "b.md");
    await expect(
      withLock(path, () => {
        throw new Error("boom");
      }),
    ).rejects.toThrow("boom");
    expect(isLocked(path)).toBe(false);
  });

  it("fails closed when a held lock remains past the timeout", async () => {
    const path = join(dir, "b.md");
    const lockPath = `${path}.lock`;
    mkdirSync(lockPath);
    writeFileSync(join(lockPath, "owner-other-holder"), "other-holder");
    writeFileSync(join(lockPath, "heartbeat-other-holder"), "other-holder");
    writeFileSync(
      join(lockPath, "manifest-other-holder"),
      JSON.stringify([resolve(path)]),
    );

    await expect(
      withLock(path, () => "never", { timeoutMs: 20, retryMs: 5 }),
    ).rejects.toMatchObject({ code: "LOCKED" });
    expect(
      readFileSync(join(lockPath, "heartbeat-other-holder"), "utf8"),
    ).toBe("other-holder");
  });

  it("reclaims a stale lease without consulting PID liveness", async () => {
    const path = join(dir, "b.md");
    const lockPath = `${path}.lock`;
    mkdirSync(lockPath);
    writeFileSync(
      join(lockPath, "owner-unrelated-pid"),
      "a live unrelated PID is irrelevant",
    );
    writeFileSync(join(lockPath, "heartbeat-unrelated-pid"), "lease");
    const old = new Date(Date.now() - 120_000);
    utimesSync(join(lockPath, "heartbeat-unrelated-pid"), old, old);

    await expect(
      withLock(path, () => "reclaimed", {
        staleMs: 30_000,
        timeoutMs: 2_000,
        retryMs: 5,
      }),
    ).resolves.toBe("reclaimed");
    expect(existsSync(lockPath)).toBe(false);
  });

  it("does not release a different holder token", async () => {
    const path = join(dir, "b.md");
    const lockPath = `${path}.lock`;

    await withLock(path, () => {
      writeFileSync(join(lockPath, "owner-other-holder"), "other-holder");
    });

    expect(readFileSync(join(lockPath, "owner-other-holder"), "utf8")).toBe(
      "other-holder",
    );
    rmSync(lockPath, { recursive: true, force: true });
  });

  it("preserves a successor lease when an expired owner releases", async () => {
    const path = join(dir, "successor.md");
    const lockPath = `${path}.lock`;
    const expiredPath = `${lockPath}.expired`;

    await withLock(path, () => {
      renameSync(lockPath, expiredPath);
      mkdirSync(lockPath);
      writeFileSync(join(lockPath, "owner-successor-owner"), "successor-owner");
      writeFileSync(
        join(lockPath, "heartbeat-successor-owner"),
        "successor-owner",
      );
    });

    expect(readFileSync(join(lockPath, "owner-successor-owner"), "utf8")).toBe(
      "successor-owner",
    );
    rmSync(expiredPath, { recursive: true, force: true });
    rmSync(lockPath, { recursive: true, force: true });
  });

  it("waits on a non-stale lock until it is released", async () => {
    const path = join(dir, "b.md");
    let markFirstHolding!: () => void;
    let releaseFirst!: () => void;
    const firstHolding = new Promise<void>((resolve) => {
      markFirstHolding = resolve;
    });
    const firstRelease = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    let secondEntered = false;

    const first = withLock(path, async () => {
      markFirstHolding();
      await firstRelease;
    });
    await firstHolding;

    const second = withLock(path, () => {
      secondEntered = true;
      return "second";
    });

    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(secondEntered).toBe(false);
    releaseFirst();
    await first;
    await expect(second).resolves.toBe("second");
    expect(secondEntered).toBe(true);
  });

  it("reclaims a lease after its owner is killed", async () => {
    const path = join(dir, "killed.md");
    const moduleUrl = new URL("../../src/backends/lock.ts", import.meta.url)
      .href;
    const script = `
      const { withLock } = await import(${JSON.stringify(moduleUrl)});
      await withLock(${JSON.stringify(path)}, async () => {
        console.log("lease-ready");
        await new Promise(() => {});
      }, { staleMs: 50 });
    `;
    const child = spawn(
      process.execPath,
      ["--import", "tsx", "--input-type=module", "-e", script],
      { cwd: process.cwd(), stdio: ["ignore", "pipe", "ignore"] },
    );
    let output = "";
    child.stdout.on("data", (chunk: Buffer) => {
      output += chunk.toString();
    });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error("child did not acquire lease")),
        2_000,
      );
      child.stdout.on("data", () => {
        if (output.includes("lease-ready")) {
          clearTimeout(timer);
          resolve();
        }
      });
      child.once("error", reject);
    });
    child.kill("SIGKILL");
    await once(child, "exit");
    await new Promise((resolve) => setTimeout(resolve, 100));
    await expect(
      withLock(path, () => "reclaimed", { staleMs: 50, timeoutMs: 5_000 }),
    ).resolves.toBe("reclaimed");
  });

  it("cannot join a successor during private lease initialization", async () => {
    const path = join(dir, "initialization.md");
    const resumePath = join(dir, "resume-initialization");
    const moduleUrl = new URL("../../src/backends/lock.ts", import.meta.url)
      .href;
    const script = `
      import fs from "node:fs";
      import { syncBuiltinESMExports } from "node:module";
      const rename = fs.renameSync;
      const sleeper = new Int32Array(new SharedArrayBuffer(4));
      let paused = false;
      fs.renameSync = (...args) => {
        if (!paused && String(args[0]).includes(".lock.acquire-") && String(args[1]).endsWith(".lock")) {
          paused = true;
          console.log("lease-prepared");
          while (!fs.existsSync(${JSON.stringify(resumePath)})) {
            Atomics.wait(sleeper, 0, 0, 5);
          }
        }
        return rename(...args);
      };
      syncBuiltinESMExports();
      const { atomicWrite, withLock } = await import(${JSON.stringify(moduleUrl)});
      await withLock(${JSON.stringify(path)}, () => {
        atomicWrite(${JSON.stringify(path)}, "stale initializer");
      }, { staleMs: 50, timeoutMs: 20 });
    `;
    const child = spawn(
      process.execPath,
      ["--import", "tsx", "--input-type=module", "-e", script],
      { cwd: process.cwd(), stdio: ["ignore", "pipe", "ignore"] },
    );
    let output = "";
    child.stdout.on("data", (chunk: Buffer) => {
      output += chunk.toString();
    });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error("child did not prepare lease")),
        2_000,
      );
      child.stdout.on("data", () => {
        if (output.includes("lease-prepared")) {
          clearTimeout(timer);
          resolve();
        }
      });
      child.once("error", reject);
    });

    await withLock(
      path,
      async () => {
        atomicWrite(path, "successor publication");
        writeFileSync(resumePath, "resume", "utf8");
        const [code] = (await once(child, "exit")) as [number | null];
        expect(code).not.toBe(0);
      },
      { staleMs: 50, timeoutMs: 500 },
    );
    expect(readFileSync(path, "utf8")).toBe("successor publication");
  });

  it("prevents a reclaimed owner from publishing after it resumes", async () => {
    const path = join(dir, "fenced.md");
    const resumePath = join(dir, "resume-publication");
    const entryPath = join(dir, "resume-successor-entry");
    const moduleUrl = new URL("../../src/backends/lock.ts", import.meta.url)
      .href;
    const script = `
      import fs from "node:fs";
      import { syncBuiltinESMExports } from "node:module";
      import { dirname } from "node:path";
      const touch = fs.utimesSync;
      const rename = fs.renameSync;
      const sleeper = new Int32Array(new SharedArrayBuffer(4));
      let touches = 0;
      fs.renameSync = (...args) => {
        if (String(args[0]).includes(".publish-") &&
            dirname(String(args[0])) !== dirname(String(args[1]))) {
          throw new Error("publication temp is not beside its target");
        }
        return rename(...args);
      };
      fs.utimesSync = (...args) => {
        touch(...args);
        if (String(args[0]).includes("heartbeat-") && ++touches === 2) {
          console.log("publication-verified");
          while (!fs.existsSync(${JSON.stringify(resumePath)})) {
            Atomics.wait(sleeper, 0, 0, 5);
          }
        }
      };
      syncBuiltinESMExports();
      const { atomicWrite, withLock } = await import(${JSON.stringify(moduleUrl)});
      await withLock(${JSON.stringify(path)}, () => {
        atomicWrite(${JSON.stringify(path)}, "stale publication");
      }, { staleMs: 50 });
    `;
    const child = spawn(
      process.execPath,
      ["--import", "tsx", "--input-type=module", "-e", script],
      { cwd: process.cwd(), stdio: ["ignore", "pipe", "ignore"] },
    );
    let output = "";
    child.stdout.on("data", (chunk: Buffer) => {
      output += chunk.toString();
    });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error("child did not verify publication")),
        2_000,
      );
      child.stdout.on("data", () => {
        if (output.includes("publication-verified")) {
          clearTimeout(timer);
          resolve();
        }
      });
      child.once("error", reject);
    });

    await new Promise((resolve) => setTimeout(resolve, 100));
    const successorScript = `
      import fs from "node:fs";
      import { syncBuiltinESMExports } from "node:module";
      const unlink = fs.unlinkSync;
      const sleeper = new Int32Array(new SharedArrayBuffer(4));
      let paused = false;
      fs.unlinkSync = (...args) => {
        const result = unlink(...args);
        if (!paused && String(args[0]).includes(".publish-")) {
          paused = true;
          console.log("generation-drained");
          while (!fs.existsSync(${JSON.stringify(entryPath)})) {
            Atomics.wait(sleeper, 0, 0, 5);
          }
        }
        return result;
      };
      syncBuiltinESMExports();
      const { atomicWrite, withLock } = await import(${JSON.stringify(moduleUrl)});
      await withLock(${JSON.stringify(path)}, () => {
        atomicWrite(${JSON.stringify(path)}, "successor publication");
      }, { staleMs: 50, timeoutMs: 5_000 });
    `;
    const successor = spawn(
      process.execPath,
      ["--import", "tsx", "--input-type=module", "-e", successorScript],
      { cwd: process.cwd(), stdio: ["ignore", "pipe", "ignore"] },
    );
    let successorOutput = "";
    successor.stdout.on("data", (chunk: Buffer) => {
      successorOutput += chunk.toString();
    });
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(
        () => reject(new Error("successor did not drain stale generation")),
        2_000,
      );
      successor.stdout.on("data", () => {
        if (successorOutput.includes("generation-drained")) {
          clearTimeout(timer);
          resolve();
        }
      });
      successor.once("error", reject);
    });

    writeFileSync(resumePath, "resume", "utf8");
    const [code] = (await once(child, "exit")) as [number | null];
    writeFileSync(entryPath, "resume", "utf8");
    const [successorCode] = (await once(successor, "exit")) as [number | null];

    expect(code).not.toBe(0);
    expect(successorCode).toBe(0);
    expect(readFileSync(path, "utf8")).toBe("successor publication");
  }, 15_000);

  it("serializes reversed multi-lock acquisition orders", async () => {
    const a = join(dir, "a.md");
    const b = join(dir, "b.md");
    let active = 0;
    let maxActive = 0;
    const hold = async () => {
      active += 1;
      maxActive = Math.max(maxActive, active);
      await new Promise((resolve) => setTimeout(resolve, 20));
      active -= 1;
    };

    await Promise.all([
      withLocks([a, b], hold, { timeoutMs: 10_000 }),
      withLocks([b, a], hold, { timeoutMs: 10_000 }),
    ]);

    expect(maxActive).toBe(1);
    expect(isLocked(a)).toBe(false);
    expect(isLocked(b)).toBe(false);
  }, 15_000);

  it("requires ownership of the complete lock set", async () => {
    const a = join(dir, "whole-set-a.md");
    const b = join(dir, "whole-set-b.md");
    await withLocks([a, b], async () => {
      renameSync(`${a}.lock`, `${a}.lock.reclaim-test`);
      expect(() => atomicWrite(b, "must not publish")).toThrow(
        "backlog lock ownership was lost",
      );
    });
    expect(existsSync(b)).toBe(false);
  });

  it("stops all member heartbeats after lock-set revocation", async () => {
    const a = join(dir, "heartbeat-a.md");
    const b = join(dir, "heartbeat-b.md");
    await withLocks(
      [a, b],
      async () => {
        const heartbeat = join(
          `${b}.lock`,
          readdirSync(`${b}.lock`).find((name) =>
            name.startsWith("heartbeat-"),
          )!,
        );
        renameSync(`${a}.lock`, `${a}.lock.reclaim-test`);
        await new Promise((resolve) => setTimeout(resolve, 30));
        const stoppedAt = statSync(heartbeat).mtimeMs;
        await new Promise((resolve) => setTimeout(resolve, 50));
        expect(statSync(heartbeat).mtimeMs).toBe(stoppedAt);
      },
      { staleMs: 50 },
    );
  });

  it("serializes different backlogs that share an archive", async () => {
    const archive = join(dir, "archive.md");
    let active = 0;
    let maxActive = 0;
    const write = async () => {
      active += 1;
      maxActive = Math.max(maxActive, active);
      await new Promise((resolve) => setTimeout(resolve, 20));
      active -= 1;
    };

    await Promise.all([
      withLocks([join(dir, "a.md"), archive], write),
      withLocks([join(dir, "b.md"), archive], write),
    ]);

    expect(maxActive).toBe(1);
  });
});
