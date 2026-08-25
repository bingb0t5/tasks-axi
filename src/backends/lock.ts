import { AsyncLocalStorage } from "node:async_hooks";
import {
  existsSync,
  mkdirSync,
  readFileSync,
  renameSync,
  rmSync,
  statSync,
  unlinkSync,
  utimesSync,
  writeFileSync,
} from "node:fs";
import { dirname, resolve } from "node:path";
import { AxiError } from "../errors.js";

/**
 * Portable tasks-axi-owned lease. The lock path is a directory acquired with
 * mkdir (atomic on Linux, macOS, and Windows); its heartbeat is refreshed by
 * the owner. PID is deliberately only diagnostic metadata, never authority:
 * a dead process is reclaimed by lease age, even if its PID was reused.
 */
const LOCK_STALE_MS = 30_000;
const LOCK_TIMEOUT_MS = 2_500;
const LOCK_RETRY_MS = 25;
let lockTokenCounter = 0;

export interface LockHandle {
  release(): Promise<void>;
  path: string;
  token: string;
}

const heldLocks = new AsyncLocalStorage<Map<string, string>>();

export interface LockOptions {
  timeoutMs?: number;
  retryMs?: number;
  staleMs?: number;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function errno(error: unknown): string {
  return error && typeof error === "object" && "code" in error
    ? String((error as NodeJS.ErrnoException).code)
    : "UNKNOWN";
}

function randomNonce(): string {
  return `${Math.random().toString(36).slice(2)}${Math.random()
    .toString(36)
    .slice(2)}`;
}

function lockToken(): string {
  lockTokenCounter += 1;
  return `${randomNonce()}-${Date.now()}-${lockTokenCounter}`;
}

function heartbeatPath(lockPath: string): string {
  return `${lockPath}/heartbeat`;
}

function ownerPath(lockPath: string): string {
  return `${lockPath}/owner`;
}

function leaseAge(lockPath: string): number | undefined {
  try {
    const heartbeat = statSync(heartbeatPath(lockPath));
    return Date.now() - heartbeat.mtimeMs;
  } catch (error) {
    if (errno(error) !== "ENOENT" && errno(error) !== "ENOTDIR") throw error;
    try {
      return Date.now() - statSync(lockPath).mtimeMs;
    } catch (inner) {
      if (errno(inner) === "ENOENT") return undefined;
      throw inner;
    }
  }
}

function isStale(lockPath: string, staleMs: number): boolean {
  const age = leaseAge(lockPath);
  return age !== undefined && age > staleMs;
}

/** Reclaim by rename, so two waiters cannot both remove a new owner's lease. */
function reclaimStale(lockPath: string, staleMs: number): boolean {
  if (!isStale(lockPath, staleMs)) return false;
  const quarantine = `${lockPath}.reclaim-${process.pid}-${randomNonce()}`;
  try {
    renameSync(lockPath, quarantine);
  } catch (error) {
    if (errno(error) === "ENOENT") return false;
    // Another waiter may have won the rename. Keep waiting rather than
    // deleting a path that could now belong to a new owner.
    if (errno(error) === "EEXIST" || errno(error) === "EPERM") return false;
    throw error;
  }
  if (!isStale(quarantine, staleMs)) {
    try {
      renameSync(quarantine, lockPath);
    } catch (error) {
      if (errno(error) !== "EEXIST" && errno(error) !== "ENOENT") throw error;
    }
    return false;
  }
  try {
    rmSync(quarantine, { recursive: true, force: true });
  } catch {
    // The lease has already been removed from the authoritative path. The
    // quarantine is harmless and can be cleaned up by the next acquisition.
  }
  return true;
}

function sameOwner(lockPath: string, token: string): boolean {
  try {
    return readFileSync(ownerPath(lockPath), "utf8") === token;
  } catch {
    return false;
  }
}

async function withLeaseTransition<T>(
  lockPath: string,
  deadline: number,
  retryMs: number,
  fn: () => T,
): Promise<T> {
  const transitionPath = `${lockPath}.transition`;
  while (true) {
    try {
      mkdirSync(transitionPath);
      break;
    } catch (error) {
      if (errno(error) !== "EEXIST") throw error;
      const age = leaseAge(transitionPath);
      if (age !== undefined && age > LOCK_STALE_MS) {
        const quarantine = `${transitionPath}.stale-${process.pid}-${randomNonce()}`;
        try {
          renameSync(transitionPath, quarantine);
          rmSync(quarantine, { recursive: true, force: true });
          continue;
        } catch (inner) {
          if (errno(inner) !== "ENOENT" && errno(inner) !== "EEXIST") {
            throw inner;
          }
        }
      }
      const remaining = deadline - Date.now();
      if (remaining <= 0) {
        throw new AxiError("backlog lease transition is locked", "LOCKED", [
          "Wait a moment and retry",
        ]);
      }
      await sleep(Math.min(retryMs, remaining));
    }
  }
  try {
    return fn();
  } finally {
    rmSync(transitionPath, { recursive: true, force: true });
  }
}

async function releaseLock(
  lockPath: string,
  token: string,
  timer: NodeJS.Timeout,
) {
  clearInterval(timer);
  await withLeaseTransition(
    lockPath,
    Date.now() + LOCK_TIMEOUT_MS,
    LOCK_RETRY_MS,
    () => {
      if (!sameOwner(lockPath, token)) return;
      const quarantine = `${lockPath}.release-${process.pid}-${randomNonce()}`;
      try {
        renameSync(lockPath, quarantine);
      } catch (error) {
        if (errno(error) === "ENOENT") return;
        throw error;
      }
      if (!sameOwner(quarantine, token)) {
        renameSync(quarantine, lockPath);
        return;
      }
      rmSync(quarantine, { recursive: true, force: true });
    },
  );
}

function createLease(
  targetPath: string,
  lockPath: string,
  staleMs: number,
): LockHandle | undefined {
  try {
    mkdirSync(lockPath);
  } catch (error) {
    if (errno(error) !== "EEXIST") throw error;
    if (!reclaimStale(lockPath, staleMs)) return undefined;
    try {
      mkdirSync(lockPath);
    } catch (inner) {
      if (errno(inner) === "EEXIST") return undefined;
      throw inner;
    }
  }
  const token = lockToken();
  writeFileSync(ownerPath(lockPath), token, "utf8");
  writeFileSync(heartbeatPath(lockPath), token, "utf8");
  const heartbeatEvery = Math.max(10, Math.floor(staleMs / 3));
  const timer = setInterval(() => {
    try {
      if (!sameOwner(lockPath, token)) {
        clearInterval(timer);
        return;
      }
      const now = new Date();
      utimesSync(heartbeatPath(lockPath), now, now);
    } catch {
      clearInterval(timer);
    }
  }, heartbeatEvery);
  timer.unref();
  return {
    path: resolve(targetPath),
    token,
    release: () => releaseLock(lockPath, token, timer),
  };
}

export function assertLockOwned(path: string): void {
  const token = heldLocks.getStore()?.get(resolve(path));
  if (token === undefined) {
    throw new AxiError("backlog lock ownership is required", "LOCKED", [
      "Run the mutation under the shared tasks-axi lease",
    ]);
  }
  const lockPath = `${path}.lock`;
  if (!sameOwner(lockPath, token)) {
    throw new AxiError("backlog lock ownership was lost", "LOCKED", [
      "Retry the mutation against the latest backlog",
    ]);
  }
  const now = new Date();
  utimesSync(heartbeatPath(lockPath), now, now);
}

function lockedError(lockPath: string, staleMs: number): AxiError {
  if (isStale(lockPath, staleMs)) {
    return new AxiError(
      `backlog lock lease is stale: ${lockPath}`,
      "LOCKED",
      ["Retry so tasks-axi can reclaim the expired lease"],
    );
  }
  return new AxiError(
    "backlog is locked by another tasks-axi process",
    "LOCKED",
    ["Wait a moment and retry"],
  );
}

/** Read a file's UTF-8 contents, or undefined when it does not exist. */
export function readFileSafe(path: string): string | undefined {
  try {
    return readFileSync(path, "utf8");
  } catch (error) {
    if (errno(error) === "ENOENT") return undefined;
    throw error;
  }
}

/** Write content atomically: temp file in the same dir, then rename over. */
export function atomicWrite(path: string, content: string): void {
  assertLockOwned(path);
  mkdirSync(dirname(path), { recursive: true });
  const tmp = `${path}.tmp-${process.pid}-${Math.floor(
    performance.now() * 1000,
  )}-${randomNonce()}`;
  writeFileSync(tmp, content, "utf8");
  try {
    assertLockOwned(path);
    renameSync(tmp, path);
  } catch (error) {
    try {
      unlinkSync(tmp);
    } catch {
      // best effort cleanup
    }
    throw error;
  }
}

async function acquireLock(
  targetPath: string,
  options: LockOptions = {},
): Promise<LockHandle> {
  const lockPath = `${targetPath}.lock`;
  mkdirSync(dirname(targetPath), { recursive: true });
  const timeoutMs = options.timeoutMs ?? LOCK_TIMEOUT_MS;
  const retryMs = options.retryMs ?? LOCK_RETRY_MS;
  const staleMs = options.staleMs ?? LOCK_STALE_MS;
  const deadline = Date.now() + timeoutMs;

  while (true) {
    const handle = await withLeaseTransition(
      lockPath,
      deadline,
      retryMs,
      () => createLease(targetPath, lockPath, staleMs),
    );
    if (handle) return handle;
    const remaining = deadline - Date.now();
    if (remaining <= 0) break;
    await sleep(Math.min(retryMs, remaining));
  }

  throw lockedError(lockPath, staleMs);
}

/** Run fn while holding the advisory lease for path. */
export async function withLock<T>(
  path: string,
  fn: () => Promise<T> | T,
  options?: LockOptions,
): Promise<T> {
  const handle = await acquireLock(path, options);
  try {
    const locks = new Map(heldLocks.getStore());
    locks.set(handle.path, handle.token);
    return await heldLocks.run(locks, fn);
  } finally {
    await handle.release();
  }
}

export async function withLocks<T>(
  paths: string[],
  fn: () => Promise<T> | T,
  options?: LockOptions,
): Promise<T> {
  const byResolved = new Map<string, string>();
  for (const path of paths) byResolved.set(resolve(path), path);
  const ordered = [...byResolved.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([, path]) => path);
  const handles: LockHandle[] = [];
  try {
    for (const path of ordered) handles.push(await acquireLock(path, options));
    const locks = new Map(heldLocks.getStore());
    for (const handle of handles) locks.set(handle.path, handle.token);
    return await heldLocks.run(locks, fn);
  } finally {
    for (const handle of handles.reverse()) await handle.release();
  }
}

/** True when a lease directory currently exists for path. */
export function isLocked(path: string): boolean {
  return existsSync(`${path}.lock`);
}
