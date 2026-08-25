import { createHash } from "node:crypto";
import type { Task } from "./model.js";

/** The read-side identity used for conditional task mutations. */
export function taskVersion(
  state: string | undefined,
  raw: readonly string[],
  task: Task,
): string {
  return createHash("sha256")
    .update(
      stableJson({
        state: state ?? null,
        raw: [...raw].join("\n"),
        task: persistedTask(task),
      }),
      "utf8",
    )
    .digest("hex");
}

/**
 * JSON with sorted object keys. Arrays retain their semantic order (notably
 * dependency and link order), while equivalent object construction produces
 * the same ETag on every platform.
 */
function stableJson(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(stableJson).join(",")}]`;
  const object = value as Record<string, unknown>;
  return `{${Object.keys(object)
    .sort()
    .map((key) => `${JSON.stringify(key)}:${stableJson(object[key])}`)
    .join(",")}}`;
}

/** Fields represented by the current parsed task block. */
function persistedTask(task: Task): Record<string, unknown> {
  return {
    id: task.id,
    title: task.title,
    state: task.state,
    kind: task.kind ?? null,
    repo: task.repo ?? null,
    body: task.body ?? null,
    links: task.links,
    deps: task.deps,
    hold: task.hold ?? null,
    priority: task.priority ?? null,
    created: task.created ?? null,
    closed: task.closed ?? null,
    public_followup: task.public_followup ?? null,
    meta: task.meta ?? null,
  };
}
