// SPDX-License-Identifier: Apache-2.0
import { randomUUID } from "node:crypto";
import { link, mkdir, unlink, writeFile } from "node:fs/promises";
import { delimiter, isAbsolute, join } from "node:path";
import { createClient, DNS_LABEL, DNS_NAME } from "./client.mjs";
import { defaultKubeconfig, originBudgetKey, resolveKubectl } from "./kubectl.mjs";
import { digest, KubernetesError, readPrivateJson } from "./profile.mjs";
import { templateConditions } from "./template-conditions.mjs";

export const TYPE = "k8s-rollout";
const AUTHORITY = "k8s-rollout://target";
const ID = /^[0-9a-f]{64}$/;
const IMAGE = /^(?:(?:[a-zA-Z0-9.-]+|\[[a-fA-F0-9:]+\])(?::[0-9]+)?\/)?[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*(?:\/[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*)*(?::[\w][\w.-]{0,127})?(?:@[a-zA-Z0-9]+(?:[+._-][a-zA-Z0-9]+)*:[a-fA-F0-9]{32,})?$/;
const IMAGE_VERSION = /(?::[\w][\w.-]{0,127}|@[a-zA-Z0-9+._-]+:[a-fA-F0-9]{32,})$/;

export const urlFor = (id) => `${AUTHORITY}/${id}`;
export const keyFor = (id) => `${TYPE}:${id}`;

export function idFromUrl(url) {
  if (typeof url !== "string" || !url.startsWith(`${AUTHORITY}/`)) return undefined;
  const id = url.slice(AUTHORITY.length + 1);
  return id.length === 64 && ID.test(id) ? id : undefined;
}

function absolutePath(value) {
  return typeof value === "string" && isAbsolute(value) && value.length <= 4096 && !value.includes("\0");
}

function pathList(value) {
  return typeof value === "string" && value.length <= 4096 && value.split(delimiter).every(absolutePath);
}

// Rebuild the record in a fixed order so identical verified intent gives identical locators.
export function selection(input) {
  const { kubeconfig, context, namespace, deployment, container, image, minGeneration = null } = input;
  if ((kubeconfig !== undefined && !absolutePath(kubeconfig)) ||
      typeof context !== "string" || !context || context.length > 256 || /[\u0000-\u001f\u007f]/.test(context) ||
      typeof namespace !== "string" || !DNS_LABEL.test(namespace) ||
      typeof deployment !== "string" || deployment.length > 253 || !DNS_NAME.test(deployment) ||
      (minGeneration !== null && (!Number.isSafeInteger(minGeneration) || minGeneration < 1))) {
    throw new Error("Specify a context, namespace, Deployment, and optionally an absolute kubeconfig path and positive minimum generation.");
  }
  if (input.conditions !== undefined) {
    if (image !== undefined || container !== undefined) throw new Error("Use template conditions or an exact image and container.");
    return { kubeconfig, context, namespace, deployment, conditions: templateConditions(input.conditions), minGeneration };
  }
  if (typeof container !== "string" || !DNS_LABEL.test(container) || typeof image !== "string" ||
      image.length > 1024 || /\s/.test(image) || !IMAGE.test(image) || !IMAGE_VERSION.test(image)) {
    throw new Error("Specify template conditions or a container and exact image with a tag or digest.");
  }
  return { kubeconfig, context, namespace, deployment, container, image, minGeneration };
}

export async function prepareTarget(input) {
  const target = selection(input);
  const kubectl = await resolveKubectl();
  const kubeconfigEnv = target.kubeconfig === undefined ? defaultKubeconfig() : undefined;
  if (kubeconfigEnv !== undefined && !pathList(kubeconfigEnv)) throw new Error("Invalid KUBECONFIG path list.");
  const profile = { kubectl, kubeconfig: target.kubeconfig, kubeconfigEnv, context: target.context, namespace: target.namespace };
  const budgetKey = await originBudgetKey(profile, { deadline: Date.now() + 5000 });
  // Use configuration location and explicit context as the watcher account. Credentials
  // can rotate through kubectl without changing it; the quota remains per API origin.
  const account = `k8s:${digest(JSON.stringify([target.kubeconfig, kubeconfigEnv, target.context, budgetKey]))}`;
  return { target, profile: { ...profile, budgetKey, account } };
}

export async function pinTarget({ target, profile }) {
  const client = createClient(profile, target.namespace, { deadline: Date.now() + 20_000, allowance: 1 });
  const deployment = await client.getDeployment(target.deployment);
  const containers = deployment.spec?.template?.spec?.containers;
  if (!target.conditions && (!Array.isArray(containers) || !containers.some((container) => container?.name === target.container))) {
    throw new KubernetesError("not-found", "The selected regular container is not in the Deployment template.");
  }
  return { ...target, uid: deployment.metadata.uid, account: profile.account, budgetKey: profile.budgetKey,
    kubectl: profile.kubectl, ...(profile.kubeconfigEnv !== undefined && { kubeconfigEnv: profile.kubeconfigEnv }) };
}

export function targetRecord(record) {
  const { uid, account, budgetKey, kubectl, kubeconfigEnv } = record;
  const target = { ...selection(record), uid, account, budgetKey };
  if (typeof uid !== "string" || !uid || uid.length > 128 ||
      !/^k8s:[0-9a-f]{64}$/.test(account ?? "") || !/^k8s:[0-9a-f]{64}$/.test(budgetKey ?? "")) {
    throw new Error("Invalid target record.");
  }
  if (kubectl === undefined && kubeconfigEnv === undefined && target.kubeconfig !== undefined) return target; // pre-kubectl locator
  if (!absolutePath(kubectl) || (target.kubeconfig === undefined ? !pathList(kubeconfigEnv) : kubeconfigEnv !== undefined)) {
    throw new Error("Invalid kubectl profile.");
  }
  target.kubectl = kubectl;
  if (kubeconfigEnv !== undefined) target.kubeconfigEnv = kubeconfigEnv;
  return target;
}

export async function register(stateDir, input) {
  return urlFor(await saveRecord(stateDir, "targets", await pinTarget(await prepareTarget(input)), loadTarget));
}

export async function saveRecord(stateDir, kind, record, load) {
  const id = digest(JSON.stringify(record));
  const dir = join(stateDir, kind);
  await mkdir(dir, { recursive: true, mode: 0o700 });
  const temporary = join(dir, `.register-${randomUUID()}`);
  await writeFile(temporary, JSON.stringify(record), { flag: "wx", mode: 0o600 });
  try {
    // Atomically publish without replacing an existing target, including concurrent registrations.
    await link(temporary, join(dir, `${id}.json`));
  } catch (error) {
    if (error.code !== "EEXIST") throw error;
    await load(stateDir, id);
  } finally {
    await unlink(temporary);
  }
  return id;
}

export async function loadTarget(stateDir, id) {
  if (typeof id !== "string" || id.length !== 64 || !ID.test(id)) throw new Error("Invalid target ID.");
  const record = await readPrivateJson(join(stateDir, "targets", `${id}.json`), 64 * 1024);
  const target = targetRecord(record);
  if (digest(JSON.stringify(target)) !== id) throw new Error("Invalid target record.");
  return target;
}

export async function pinnedProfile(target, options) {
  if (!target.kubectl) {
    throw new KubernetesError("profile-blocked", "Register this target again to select and pin kubectl.");
  }
  if (await originBudgetKey(target, options) !== target.budgetKey) {
    throw new KubernetesError("profile-blocked", "Kubernetes API origin changed; restore the registered context or register a new target.");
  }
  return target;
}
