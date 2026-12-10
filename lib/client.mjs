// SPDX-License-Identifier: Apache-2.0
import { readKubectl } from "./kubectl.mjs";
import { KubernetesError } from "./profile.mjs";

export const MAX_LIST_ITEMS = 500;
export const MAX_CALLS = 12;
export const DNS_LABEL = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;
export const DNS_NAME = /^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*$/;
const LABEL_VALUE = /^(?:[\w](?:[\w.-]{0,61}[\w])?)?$/;

function labelKey(value) {
  if (typeof value !== "string") return false;
  const parts = value.split("/");
  const name = parts.pop();
  return Boolean(name && LABEL_VALUE.test(name) &&
    (parts.length === 0 || (parts.length === 1 && parts[0].length <= 253 && DNS_NAME.test(parts[0]))));
}

function selectorFor(selector) {
  const labels = selector?.matchLabels ?? {};
  const expressions = selector?.matchExpressions ?? [];
  const invalid = () => new KubernetesError("server", "A valid, nonempty Deployment label selector is required.");
  if (!labels || typeof labels !== "object" || Array.isArray(labels) || !Array.isArray(expressions)) throw invalid();
  const terms = Object.entries(labels).map(([key, value]) => {
    if (!labelKey(key) || typeof value !== "string" || !LABEL_VALUE.test(value)) throw invalid();
    return `${key}=${value}`;
  });
  for (const expression of expressions) {
    const { key, operator, values = [] } = expression ?? {};
    if (!labelKey(key) || !Array.isArray(values) || !values.every((value) => typeof value === "string" && LABEL_VALUE.test(value))) throw invalid();
    if (operator === "Exists" && !values.length) terms.push(key);
    else if (operator === "DoesNotExist" && !values.length) terms.push(`!${key}`);
    else if (operator === "In" && values.length) terms.push(`${key} in (${values.join(",")})`);
    else if (operator === "NotIn" && values.length) terms.push(`${key} notin (${values.join(",")})`);
    else throw invalid();
  }
  const result = terms.join(",");
  if (!result || result.length > 4096) throw invalid();
  return result;
}

export function createClient(profile, namespace, { deadline, signal, allowance = MAX_CALLS, beforeRequest }) {
  if (typeof namespace !== "string" || !DNS_LABEL.test(namespace)) throw new Error("Invalid namespace");
  const timeLeft = Math.min(20_000, Math.max(0, deadline - Date.now()));
  const timeout = AbortSignal.timeout(timeLeft);
  const requestSignal = signal ? AbortSignal.any([signal, timeout]) : timeout;
  const budget = Math.min(allowance, MAX_CALLS);
  let calls = 0;

  async function read(resource, options) {
    if (requestSignal.aborted || Date.now() >= deadline) throw new KubernetesError("network", "Kubernetes request deadline reached.");
    await beforeRequest?.();
    if (requestSignal.aborted) throw new KubernetesError("network", "Kubernetes request deadline reached.");
    calls++;
    return readKubectl({ ...profile, namespace }, resource, { ...options, deadline, signal: requestSignal });
  }

  async function list(resource, kind, selector) {
    const labelSelector = selectorFor(selector);
    if (calls >= budget) return { complete: false, items: [] };
    const response = await read(resource, { selector: labelSelector });
    const generic = response?.kind === "List" && response.apiVersion === "v1";
    const typed = response?.kind === kind && response.apiVersion === (kind === "PodList" ? "v1" : "apps/v1");
    if ((!generic && !typed) || !response.metadata || !Array.isArray(response.items) ||
        (response.metadata.continue !== undefined && typeof response.metadata.continue !== "string")) {
      throw new KubernetesError("server", "kubectl returned an invalid resource list.");
    }
    if (response.metadata.continue || response.items.length > MAX_LIST_ITEMS) return { complete: false, items: [] };
    return { complete: true, items: response.items };
  }

  return {
    get calls() { return calls; },
    get remaining() { return budget - calls; },
    async getDeployment(name) {
      if (typeof name !== "string" || name.length > 253 || !DNS_NAME.test(name)) throw new Error("Invalid Deployment name");
      if (calls >= budget) throw new KubernetesError("server", "Kubernetes read call allowance exhausted.");
      const deployment = await read(`deployment/${name}`, { name });
      if (deployment?.apiVersion !== "apps/v1" || deployment.kind !== "Deployment" || deployment.metadata?.name !== name ||
          deployment.metadata.namespace !== namespace || typeof deployment.metadata.uid !== "string" || !deployment.metadata.uid ||
          deployment.metadata.uid.length > 128 ||
          !Number.isSafeInteger(deployment.metadata.generation) || deployment.metadata.generation < 1) {
        throw new KubernetesError("server", "Kubernetes returned an invalid Deployment response.");
      }
      return deployment;
    },
    listReplicaSets: (selector) => list("replicasets", "ReplicaSetList", selector),
    listPods: (selector) => list("pods", "PodList", selector),
  };
}
