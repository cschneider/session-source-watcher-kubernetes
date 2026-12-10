// SPDX-License-Identifier: Apache-2.0
import { get } from "node:https";
import { execLoginError, KubernetesError, profileCredential, rejectCredential } from "./profile.mjs";

export const MAX_PAGES = 5;
const PAGE_SIZE = 100;
const MAX_BYTES = 1024 * 1024;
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

function retryAfter(value) {
  if (typeof value !== "string") return undefined;
  const seconds = /^\d+$/.test(value) ? Number(value) : Math.ceil((Date.parse(value) - Date.now()) / 1000);
  return Number.isFinite(seconds) ? Math.min(3600, Math.max(1, seconds)) : undefined;
}

function responseError(status, headers, body, name) {
  if (status === 401) {
    const error = new KubernetesError("auth", "Kubernetes authentication failed or expired.");
    error.statusCode = status;
    return error;
  }
  if (status === 403) return new KubernetesError("server", "Kubernetes RBAC denied the requested read.");
  if (status === 404) {
    if (name && body?.kind === "Status" && body.reason === "NotFound" && body.details?.name === name) {
      return new KubernetesError("not-found", "The selected Deployment was not found.");
    }
    return new KubernetesError("server", "The required Kubernetes API endpoint is unavailable.");
  }
  if (status === 429) return new KubernetesError("rate-limit", "Kubernetes rate limited the read.", retryAfter(headers["retry-after"]));
  if (status === 410) return new KubernetesError("server", "Kubernetes expired the list continuation; retry from the first page.");
  if (status >= 300 && status < 400) return new KubernetesError("server", "Kubernetes API redirects are not allowed.");
  return new KubernetesError("server", `Kubernetes API returned HTTP ${status}.`);
}

function request(profile, credential, path, signal, name) {
  return new Promise((resolve, reject) => {
    const req = get(new URL(path, profile.endpoint), {
      ca: profile.ca,
      cert: credential.cert,
      key: credential.key,
      minVersion: "TLSv1.2",
      rejectUnauthorized: true,
      agent: false,
      signal,
      headers: { accept: "application/json", "accept-encoding": "identity",
        ...(credential.token && { authorization: `Bearer ${credential.token}` }) },
    }, (response) => {
      const { statusCode, headers } = response;
      if (statusCode !== 200 && statusCode !== 404) {
        reject(responseError(statusCode, headers));
        response.destroy();
        return;
      }
      const chunks = [];
      let bytes = 0;
      response.on("data", (chunk) => {
        bytes += chunk.length;
        if (bytes <= MAX_BYTES) chunks.push(chunk);
        else {
          reject(new KubernetesError("server", "Kubernetes response exceeds the byte limit."));
          response.destroy();
        }
      });
      response.on("error", () => reject(new KubernetesError("network", "Kubernetes API response was interrupted.")));
      response.on("end", () => {
        let body;
        try { body = JSON.parse(Buffer.concat(chunks).toString("utf8")); } catch { /* classified below */ }
        if (statusCode !== 200) reject(responseError(statusCode, headers, body, name));
        else if (!body || typeof body !== "object") reject(new KubernetesError("server", "Kubernetes API returned invalid JSON."));
        else resolve(body);
      });
    });
    req.on("error", (error) => {
      if (/ALERT_(BAD_CERTIFICATE|CERTIFICATE_EXPIRED|CERTIFICATE_REQUIRED|UNKNOWN_CA|CERTIFICATE_REVOKED)/.test(error.code ?? "")) {
        reject(new KubernetesError("auth", "Kubernetes rejected the client certificate."));
      } else {
        reject(new KubernetesError("network", "Kubernetes connection, TLS verification, or request deadline failed."));
      }
    });
  });
}

export function createClient(profile, namespace, { deadline, signal, allowance = MAX_CALLS, beforeRequest }) {
  if (typeof namespace !== "string" || !DNS_LABEL.test(namespace)) throw new Error("Invalid namespace");
  const timeLeft = Math.min(20_000, Math.max(0, deadline - Date.now()));
  const timeout = AbortSignal.timeout(timeLeft);
  const requestSignal = signal ? AbortSignal.any([signal, timeout]) : timeout;
  const budget = Math.min(allowance, MAX_CALLS);
  let calls = 0;

  async function read(path, name) {
    for (let attempt = 0; ; attempt++) {
      if (requestSignal.aborted || Date.now() >= deadline) throw new KubernetesError("network", "Kubernetes request deadline reached.");
      const credential = await profileCredential(profile, requestSignal);
      await beforeRequest?.();
      if (requestSignal.aborted) throw new KubernetesError("network", "Kubernetes request deadline reached.");
      calls++;
      try {
        return await request(profile, credential, path, requestSignal, name);
      } catch (error) {
        if (profile.exec && error.kind === "auth" && error.statusCode !== 401) {
          rejectCredential(profile, credential);
          throw execLoginError();
        }
        if (!profile.exec || error.statusCode !== 401) throw error;
        rejectCredential(profile, credential);
        if (attempt || calls >= budget) throw execLoginError();
      }
    }
  }

  async function list(path, kind, selector) {
    const labelSelector = selectorFor(selector);
    const items = [];
    const seen = new Set();
    let continuation = "";
    for (let page = 0; page < MAX_PAGES && calls < budget; page++) {
      const query = new URLSearchParams({ labelSelector, limit: String(PAGE_SIZE) });
      if (continuation) query.set("continue", continuation);
      const response = await read(`${path}?${query}`);
      continuation = response.metadata?.continue ?? "";
      if (response.kind !== kind || response.apiVersion !== (kind === "PodList" ? "v1" : "apps/v1") ||
          !response.metadata || !Array.isArray(response.items) || response.items.length > PAGE_SIZE ||
          typeof continuation !== "string" || continuation.length > 8192 || seen.has(continuation)) {
        throw new KubernetesError("server", "Kubernetes returned an invalid list page.");
      }
      items.push(...response.items);
      if (!continuation) return { complete: true, items };
      seen.add(continuation);
    }
    return { complete: false, items };
  }

  return {
    get calls() { return calls; },
    get remaining() { return budget - calls; },
    async getDeployment(name) {
      if (typeof name !== "string" || name.length > 253 || !DNS_NAME.test(name)) throw new Error("Invalid Deployment name");
      if (calls >= budget) throw new KubernetesError("server", "Kubernetes read call allowance exhausted.");
      const deployment = await read(`/apis/apps/v1/namespaces/${namespace}/deployments/${name}`, name);
      if (deployment.apiVersion !== "apps/v1" || deployment.kind !== "Deployment" || deployment.metadata?.name !== name ||
          deployment.metadata.namespace !== namespace || typeof deployment.metadata.uid !== "string" || !deployment.metadata.uid ||
          deployment.metadata.uid.length > 128 ||
          !Number.isSafeInteger(deployment.metadata.generation) || deployment.metadata.generation < 1) {
        throw new KubernetesError("server", "Kubernetes returned an invalid Deployment response.");
      }
      return deployment;
    },
    listReplicaSets: (selector) => list(`/apis/apps/v1/namespaces/${namespace}/replicasets`, "ReplicaSetList", selector),
    listPods: (selector) => list(`/api/v1/namespaces/${namespace}/pods`, "PodList", selector),
  };
}
