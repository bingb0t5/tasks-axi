import { AsyncLocalStorage } from "node:async_hooks";
import {
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  renameSync,
  rmdirSync,
  rmSync,
  statSync,
  unlinkSync,
  utimesSync,
  writeFileSync,
} from "node:fs";
import { basename, dirname, join, resolve } from "node:path";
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

interface LockSet {
  active: boolean;
  paths: string[];
  token: string;
}

const heldLocks = new AsyncLocalStorage<Map<string, LockSet>>();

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

function heartbeatPath(lockPath: string, token: string): string {
  return `${lockPath}/heartbeat-${token}`;
}

function ownerPath(lockPath: string, token: string): string {
  return `${lockPath}/owner-${token}`;
}

function manifestPath(lockPath: string, token: string): string {
  return `${lockPath}/manifest-${token}`;
}

function canonicalManifest(paths: string[]): string {
  return JSON.stringify([...paths].sort((a, b) => a.localeCompare(b)));
}

function readManifest(lockPath: string, token: string): string[] | undefined {
  try {
    const parsed: unknown = JSON.parse(
      readFileSync(manifestPath(lockPath, token), "utf8"),
    );
    if (
      !Array.isArray(parsed) ||
      parsed.some((path) => typeof path !== "string")
    ) {
      return undefined;
    }
    return [...parsed].sort((a, b) => a.localeCompare(b));
  } catch (error) {
    if (errno(error) === "ENOENT" || error instanceof SyntaxError) {
      return undefined;
    }
    throw error;
  }
}

function currentOwnerToken(lockPath: string): string | undefined {
  try {
    const owner = readdirSync(lockPath).find((name) =>
      name.startsWith("owner-"),
    );
    return owner?.slice("owner-".length);
  } catch (error) {
    if (errno(error) === "ENOENT" || errno(error) === "ENOTDIR") {
      return undefined;
    }
    throw error;
  }
}

function leaseAge(lockPath: string): number | undefined {
  const token = currentOwnerToken(lockPath);
  if (token !== undefined) {
    try {
      return Date.now() - statSync(heartbeatPath(lockPath, token)).mtimeMs;
    } catch (error) {
      if (errno(error) !== "ENOENT" && errno(error) !== "ENOTDIR") throw error;
    }
  }
  try {
    return Date.now() - statSync(lockPath).mtimeMs;
  } catch (error) {
    if (errno(error) === "ENOENT") return undefined;
    throw error;
  }
}

function isStale(lockPath: string, staleMs: number): boolean {
  const age = leaseAge(lockPath);
  return age !== undefined && age > staleMs;
}

/** Reclaim by rename, so two waiters cannot both remove a new owner's lease. */
function publicationTempPrefix(targetPath: string, token: string): string {
  return `${basename(targetPath)}.publish-${token}-`;
}

function removeGenerationArtifacts(targetPath: string, token: string): void {
  const directory = dirname(targetPath);
  const publicationPrefix = publicationTempPrefix(targetPath, token);
  const removalPrefix = `${basename(targetPath)}.remove-${token}-`;
  let names: string[];
  try {
    names = readdirSync(directory);
  } catch (error) {
    if (errno(error) === "ENOENT") return;
    throw error;
  }
  for (const name of names) {
    const artifact = join(directory, name);
    if (name.startsWith(publicationPrefix)) {
      try {
        unlinkSync(artifact);
      } catch (error) {
        if (errno(error) !== "ENOENT") throw error;
      }
    } else if (name.startsWith(removalPrefix)) {
      rmSync(artifact, { recursive: true, force: true });
    }
  }
}

function drainGeneration(paths: string[], token: string): void {
  for (const path of paths) removeGenerationArtifacts(path, token);
}

function drainOrphanQuarantines(targetPath: string): void {
  const directory = dirname(targetPath);
  const prefix = `${basename(targetPath)}.lock.reclaim-`;
  let names: string[];
  try {
    names = readdirSync(directory);
  } catch (error) {
    if (errno(error) === "ENOENT") return;
    throw error;
  }
  for (const name of names) {
    if (!name.startsWith(prefix)) continue;
    const quarantine = join(directory, name);
    const token = currentOwnerToken(quarantine);
    if (token !== undefined) {
      const manifest = readManifest(quarantine, token) ?? [resolve(targetPath)];
      drainGeneration(manifest, token);
    }
    rmSync(quarantine, { recursive: true, force: true });
  }
}

function reclaimStale(
  targetPath: string,
  lockPath: string,
  staleMs: number,
): boolean {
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
  const quarantinedToken = currentOwnerToken(quarantine);
  if (quarantinedToken !== undefined) {
    const manifest = readManifest(quarantine, quarantinedToken) ?? [
      resolve(targetPath),
    ];
    drainGeneration(manifest, quarantinedToken);
  }
  rmSync(quarantine, { recursive: true, force: true });
  return true;
}

function sameOwner(lockPath: string, token: string): boolean {
  return existsSync(ownerPath(lockPath, token));
}

function ownsCompleteLockSet(lockSet: LockSet): boolean {
  const expectedManifest = canonicalManifest(lockSet.paths);
  return lockSet.paths.every((path) => {
    const lockPath = `${path}.lock`;
    return (
      sameOwner(lockPath, lockSet.token) &&
      canonicalManifest(readManifest(lockPath, lockSet.token) ?? []) ===
        expectedManifest
    );
  });
}

async function releaseLock(
  lockPath: string,
  token: string,
  timer: NodeJS.Timeout,
) {
  clearInterval(timer);
  for (const path of [
    heartbeatPath(lockPath, token),
    ownerPath(lockPath, token),
    manifestPath(lockPath, token),
  ]) {
    try {
      unlinkSync(path);
    } catch (error) {
      if (errno(error) !== "ENOENT") throw error;
    }
  }
  try {
    rmdirSync(lockPath);
  } catch (error) {
    if (errno(error) !== "ENOENT" && errno(error) !== "ENOTEMPTY") throw error;
  }
}

function createLease(
  targetPath: string,
  lockPath: string,
  staleMs: number,
  lockSet: LockSet,
): LockHandle | undefined {
  const { token } = lockSet;
  const candidate = `${lockPath}.acquire-${process.pid}-${token}`;
  mkdirSync(candidate);
  writeFileSync(ownerPath(candidate, token), token, "utf8");
  writeFileSync(heartbeatPath(candidate, token), token, "utf8");
  writeFileSync(
    manifestPath(candidate, token),
    canonicalManifest(lockSet.paths),
    "utf8",
  );
  try {
    renameSync(candidate, lockPath);
  } catch (error) {
    try {
      rmSync(candidate, { recursive: true, force: true });
    } catch {
      // The original acquisition error remains authoritative.
    }
    const code = errno(error);
    if (
      code !== "EEXIST" &&
      code !== "ENOTDIR" &&
      code !== "ENOTEMPTY" &&
      code !== "EPERM"
    ) {
      throw error;
    }
    reclaimStale(targetPath, lockPath, staleMs);
    return undefined;
  }
  const heartbeatEvery = Math.max(10, Math.floor(staleMs / 3));
  const timer = setInterval(() => {
    try {
      if (
        !sameOwner(lockPath, token) ||
        (lockSet.active && !ownsCompleteLockSet(lockSet))
      ) {
        clearInterval(timer);
        return;
      }
      const now = new Date();
      utimesSync(heartbeatPath(lockPath, token), now, now);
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

function ownedLock(path: string): { lockPath: string; token: string } {
  const resolvedPath = resolve(path);
  const lockSet = heldLocks.getStore()?.get(resolvedPath);
  if (lockSet === undefined) {
    throw new AxiError("backlog lock ownership is required", "LOCKED", [
      "Run the mutation under the shared tasks-axi lease",
    ]);
  }
  const { token } = lockSet;
  if (!ownsCompleteLockSet(lockSet)) {
    throw new AxiError("backlog lock ownership was lost", "LOCKED", [
      "Retry the mutation against the latest backlog",
    ]);
  }
  const lockPath = `${path}.lock`;
  return { lockPath, token };
}

export function assertLockOwned(path: string): void {
  const { lockPath, token } = ownedLock(path);
  const now = new Date();
  utimesSync(heartbeatPath(lockPath, token), now, now);
}

function lockedError(lockPath: string, staleMs: number): AxiError {
  if (isStale(lockPath, staleMs)) {
    return new AxiError(`backlog lock lease is stale: ${lockPath}`, "LOCKED", [
      "Retry so tasks-axi can reclaim the expired lease",
    ]);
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
  const { lockPath, token } = ownedLock(path);
  const now = new Date();
  utimesSync(heartbeatPath(lockPath, token), now, now);
  mkdirSync(dirname(path), { recursive: true });
  const tmp = `${path}.publish-${token}-${process.pid}-${Math.floor(
    performance.now() * 1000,
  )}-${randomNonce()}`;
  writeFileSync(tmp, content, "utf8");
  try {
    const current = ownedLock(path);
    const refreshed = new Date();
    utimesSync(
      heartbeatPath(current.lockPath, current.token),
      refreshed,
      refreshed,
    );
    renameSync(tmp, path);
  } catch (error) {
    try {
      unlinkSync(tmp);
    } catch (cleanupError) {
      if (errno(cleanupError) !== "ENOENT") {
        const publicationMessage =
          error instanceof Error ? error.message : String(error);
        const cleanupMessage =
          cleanupError instanceof Error
            ? cleanupError.message
            : String(cleanupError);
        throw new AxiError(
          "Publication failed and generation cleanup failed",
          "CONFLICT",
          [
            `Publication failed: ${publicationMessage}`,
            `Generation cleanup failed: ${cleanupMessage}`,
            "Inspect the target and generation artifact before retrying",
          ],
        );
      }
    }
    throw error;
  }
}

export function atomicRemove(path: string): void {
  const { lockPath, token } = ownedLock(path);
  const now = new Date();
  utimesSync(heartbeatPath(lockPath, token), now, now);
  const quarantine = `${path}.remove-${token}-${process.pid}-${randomNonce()}`;
  mkdirSync(quarantine);
  try {
    const current = ownedLock(path);
    const refreshed = new Date();
    utimesSync(
      heartbeatPath(current.lockPath, current.token),
      refreshed,
      refreshed,
    );
    renameSync(path, join(quarantine, basename(path)));
    rmSync(quarantine, { recursive: true });
  } catch (error) {
    try {
      rmSync(quarantine, { recursive: true, force: true });
    } catch (cleanupError) {
      const removalMessage =
        error instanceof Error ? error.message : String(error);
      const cleanupMessage =
        cleanupError instanceof Error
          ? cleanupError.message
          : String(cleanupError);
      throw new AxiError(
        "Removal failed and generation cleanup failed",
        "CONFLICT",
        [
          `Removal failed: ${removalMessage}`,
          `Generation cleanup failed: ${cleanupMessage}`,
          "Inspect the target and generation artifact before retrying",
        ],
      );
    }
    if (errno(error) !== "ENOENT") throw error;
  }
}

async function acquireLock(
  targetPath: string,
  lockSet: LockSet,
  options: LockOptions = {},
): Promise<LockHandle> {
  const lockPath = `${targetPath}.lock`;
  mkdirSync(dirname(targetPath), { recursive: true });
  const timeoutMs = options.timeoutMs ?? LOCK_TIMEOUT_MS;
  const retryMs = options.retryMs ?? LOCK_RETRY_MS;
  const staleMs = options.staleMs ?? LOCK_STALE_MS;
  const deadline = Date.now() + timeoutMs;

  while (true) {
    drainOrphanQuarantines(targetPath);
    const handle = createLease(targetPath, lockPath, staleMs, lockSet);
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
  const resolvedPath = resolve(path);
  const lockSet = {
    active: false,
    paths: [resolvedPath],
    token: lockToken(),
  };
  const handle = await acquireLock(path, lockSet, options);
  try {
    lockSet.active = true;
    const locks = new Map(heldLocks.getStore());
    locks.set(handle.path, lockSet);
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
  const lockSet = {
    active: false,
    paths: ordered.map((path) => resolve(path)),
    token: lockToken(),
  };
  const handles: LockHandle[] = [];
  try {
    for (const path of ordered) {
      handles.push(await acquireLock(path, lockSet, options));
    }
    lockSet.active = true;
    const locks = new Map(heldLocks.getStore());
    for (const handle of handles) locks.set(handle.path, lockSet);
    return await heldLocks.run(locks, fn);
  } finally {
    for (const handle of handles.reverse()) await handle.release();
  }
}

/** True when a lease directory currently exists for path. */
export function isLocked(path: string): boolean {
  return existsSync(`${path}.lock`);
}
