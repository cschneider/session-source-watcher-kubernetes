// SPDX-License-Identifier: Apache-2.0
import { isDeepStrictEqual } from "node:util";
import { DNS_LABEL } from "./client.mjs";

export const MAX_CONDITIONS_BYTES = 16 * 1024;
const containerName = (name) => typeof name === "string" && DNS_LABEL.test(name);
const mountPath = (path) => typeof path === "string" && path.startsWith("/") && path.length <= 256 && !/[\x00-\x1f\x7f]/.test(path);

export function templateConditions(input) {
  if (!Array.isArray(input) || !input.length || input.length > 16) {
    throw new Error("Specify a JSON array of 1–16 template conditions.");
  }
  const conditions = new Map();
  for (const condition of input) {
    if (!condition || typeof condition !== "object" || Array.isArray(condition)) throw new Error("Invalid template condition.");
    const { type, containers, container, path, present } = condition;
    const keys = Object.keys(condition).length;
    if (type === "container-order" && keys === 2 && Array.isArray(containers) && containers.length > 0 && containers.length <= 32 &&
        containers.every(containerName) && new Set(containers).size === containers.length && !conditions.has(type)) {
      conditions.set(type, { type, containers });
    } else if (type === "volume-mount" && keys === 4 && containerName(container) && mountPath(path) && typeof present === "boolean") {
      const key = JSON.stringify([type, container, path]);
      if (conditions.has(key)) throw new Error("Specify each container and mount path at most once.");
      conditions.set(key, { type, container, path, present });
    } else {
      throw new Error("Use only container-order (containers) and volume-mount (container, path, present) conditions.");
    }
  }
  const result = [...conditions.keys()].sort().map((key) => conditions.get(key));
  // Leave space for the pinned target and kubeconfig path in a single target record.
  if (Buffer.byteLength(JSON.stringify(result)) > 8 * 1024) throw new Error("Template conditions exceed the selection size limit.");
  return result;
}

export function matchesTemplate(containers, conditions) {
  if (!Array.isArray(containers)) return false;
  return conditions.every((condition) => {
    if (condition.type === "container-order") {
      return isDeepStrictEqual(containers.map((container) => container?.name), condition.containers);
    }
    const container = containers.find((item) => item?.name === condition.container);
    if (!container) return false;
    const mounts = container.volumeMounts ?? [];
    return Array.isArray(mounts) && mounts.some((mount) => mount?.mountPath === condition.path) === condition.present;
  });
}
