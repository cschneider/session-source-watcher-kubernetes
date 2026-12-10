// SPDX-License-Identifier: Apache-2.0
import { isAbsolute, join } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { digest, KubernetesError, readPrivateJson } from "./profile.mjs";
import { pinTarget, prepareTarget, saveRecord, selection, targetRecord } from "./targets.mjs";

export const FLEET_TYPE = "k8s-fleet";
export const FLEET_UNIT = "fleet";
export const DEFAULT_TIMEOUT_S = 2 * 24 * 3600;
const MAX_TARGETS = 100;
const MAX_BYTES = 1024 * 1024;
const MAX_RECORD_BYTES = 4 * MAX_BYTES;
const AUTHORITY = "k8s-fleet://fleet";
const URL_PATTERN = /^k8s-fleet:\/\/fleet\/([0-9a-f]{64})$/;
const validId = (id) => typeof id === "string" && id.length === 64 && /^[0-9a-f]+$/.test(id);

export const fleetUrl = (id) => `${AUTHORITY}/${id}`;
export const fleetId = (url) => typeof url === "string" && url.length === AUTHORITY.length + 65 ? URL_PATTERN.exec(url)?.[1] : undefined;
export const fleetKey = (id) => `${FLEET_TYPE}:${id}`;

// Selectors with the same names on different API origins are different targets.
const identity = (target, budgetKey) => JSON.stringify([target.context, target.namespace, target.deployment, target.container, budgetKey]);

function checkTimeout(timeoutS) {
  if (!Number.isSafeInteger(timeoutS) || timeoutS < 60 || timeoutS > 6 * 24 * 3600) {
    throw new Error("Specify a fleet timeout in whole seconds (60–518400).");
  }
}

function checkName(name) {
  if (name !== undefined && (typeof name !== "string" || !name.trim() || name.length > 60 || /[\u0000-\u001f\u007f]/.test(name))) {
    throw new Error("Specify a fleet name of 1–60 printable characters.");
  }
}

export async function registerFleet(stateDir, path, image, timeoutS = DEFAULT_TIMEOUT_S, conditions, name) {
  checkTimeout(timeoutS);
  checkName(name);
  if (!path || !isAbsolute(path)) throw new Error("Specify an absolute path to the owner-only fleet targets JSON file.");
  const inputs = await readPrivateJson(path, MAX_BYTES);
  if (!Array.isArray(inputs) || !inputs.length || inputs.length > 4 * MAX_TARGETS) {
    throw new Error("Specify a nonempty JSON array of at most 400 explicit target entries.");
  }
  // Validate all explicit selections before making API calls. Only the fleet provides the intent.
  const fields = ["context", "namespace", "deployment", ...(conditions === undefined ? ["container"] : [])];
  const targets = inputs.map((input) => {
    if (!input || Object.keys(input).some((key) => key !== "kubeconfig" && key !== "minGeneration" && !fields.includes(key))) {
      throw new Error(`Each fleet entry must specify ${fields.join(", ")}, with an optional kubeconfig path and minGeneration.`);
    }
    return selection({ ...input, image, conditions });
  });
  const distinct = new Map();
  for (const target of targets) {
    const prepared = await prepareTarget(target);
    const key = identity(prepared.target, prepared.profile.budgetKey);
    const previous = distinct.get(key);
    if (previous && previous.profile.account !== prepared.profile.account) {
      throw new Error("Duplicate fleet target has conflicting kubeconfig selections.");
    }
    if (!previous || prepared.target.kubeconfig < previous.target.kubeconfig) distinct.set(key, prepared);
  }
  if (distinct.size > MAX_TARGETS) throw new Error(`A fleet may contain at most ${MAX_TARGETS} distinct targets.`);
  const pinned = [];
  for (const key of [...distinct.keys()].sort()) {
    const prepared = distinct.get(key);
    try { pinned.push(await pinTarget(prepared)); } catch (error) {
      if (!(error instanceof KubernetesError)) throw error;
      throw new KubernetesError(error.kind, `Could not pin fleet target ${targetName(prepared.target)}: ${error.message}`);
    }
  }
  return fleetUrl(await saveRecord(stateDir, "fleets", { timeoutS, ...(name !== undefined ? { name } : {}), targets: pinned }, loadFleet));
}

export async function loadFleet(stateDir, id) {
  if (!validId(id)) throw new Error("Invalid fleet ID.");
  const { timeoutS, name, targets } = await readPrivateJson(join(stateDir, "fleets", `${id}.json`), MAX_RECORD_BYTES);
  checkTimeout(timeoutS);
  checkName(name);
  if (!Array.isArray(targets) || !targets.length || targets.length > MAX_TARGETS) throw new Error("Invalid fleet targets.");
  const fleet = { timeoutS, ...(name !== undefined ? { name } : {}), targets: targets.map(targetRecord) };
  const first = fleet.targets[0];
  if (fleet.targets.some((target) => target.image !== first.image || !isDeepStrictEqual(target.conditions, first.conditions)) ||
      new Set(fleet.targets.map((target) => identity(target, target.budgetKey))).size !== targets.length ||
      digest(JSON.stringify(fleet)) !== id) throw new Error("Invalid fleet record.");
  return fleet;
}

export function targetName({ context, namespace, deployment, container }) {
  return `${context.replace(/[\u0000-\u001f\u007f]+/g, " ")}: ${namespace}/${deployment}${container ? ` (${container})` : ""}`;
}
