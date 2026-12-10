// SPDX-License-Identifier: Apache-2.0
import { createHash, createPrivateKey, X509Certificate } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { isAbsolute } from "node:path";
import { createSecureContext } from "node:tls";
import { isDeepStrictEqual } from "node:util";
import { execCredential, execOptions, resolveExec } from "./exec-credential.mjs";

export class KubernetesError extends Error {
  constructor(kind, message, retryAfterS) {
    super(message);
    this.kind = kind;
    this.retryAfterS = retryAfterS;
  }
}

export function digest(value) {
  return createHash("sha256").update(value).digest("hex");
}

export async function readPrivateJson(path, limit) {
  // Open nonblocking so even an accidentally selected FIFO cannot hang a read.
  const file = await open(path, constants.O_RDONLY | constants.O_NONBLOCK);
  try {
    const stat = await file.stat();
    if (!stat.isFile() || (stat.mode & 0o077) !== 0 || stat.uid !== process.getuid() || stat.size > limit) {
      throw new Error("Expected a bounded owner-only regular file");
    }
    const buffer = Buffer.alloc(limit + 1);
    let length = 0;
    while (length < buffer.length) {
      const { bytesRead } = await file.read(buffer, length, buffer.length - length, null);
      if (!bytesRead) break;
      length += bytesRead;
    }
    if (length > limit) throw new Error("File exceeds size limit");
    return JSON.parse(buffer.toString("utf8", 0, length));
  } finally {
    await file.close();
  }
}

function entry(entries, name, field) {
  if (typeof name !== "string" || !name || !Array.isArray(entries)) throw new Error("Invalid selection");
  const matches = entries.filter((item) => item?.name === name);
  if (matches.length !== 1 || !matches[0][field]) throw new Error("Missing or ambiguous entry");
  return matches[0][field];
}

function embedded(value) {
  if (typeof value !== "string" || !/^[A-Za-z0-9+/]+={0,2}$/.test(value) || value.length % 4 !== 0) {
    throw new Error("Invalid embedded credentials");
  }
  return Buffer.from(value, "base64");
}

function clientIdentity(ca, cert, key) {
  const identity = new X509Certificate(cert);
  createSecureContext({ ca, cert, key });
  const now = Date.now();
  if (now < Date.parse(identity.validFrom) || now >= Date.parse(identity.validTo)) {
    throw new KubernetesError("auth", "Kubernetes client certificate is not currently valid.");
  }
  if (!identity.checkPrivateKey(createPrivateKey(key)) || identity.ca ||
      (identity.keyUsage && !identity.keyUsage.includes("1.3.6.1.5.5.7.3.2"))) {
    throw new Error("Invalid client certificate or key");
  }
  return Date.parse(identity.validTo);
}

const execCache = new Map();
const MAX_CACHED_IDENTITIES = 128;
export const execLoginError = () => new KubernetesError("exec-blocked", "Login expired — run kubectl once to sign in again");
const execDrift = () => new KubernetesError("exec-blocked", "Kubernetes exec profile changed; restore the registered kubeconfig or register a new target.");

function removeCredential(account) {
  clearTimeout(execCache.get(account)?.timer);
  execCache.delete(account);
}

function cacheCredential(account, credential) {
  removeCredential(account);
  if (execCache.size >= MAX_CACHED_IDENTITIES) removeCredential(execCache.keys().next().value);
  const lifetime = credential.expiresAt - Date.now();
  const timer = Number.isFinite(lifetime) ? setTimeout(() => removeCredential(account), Math.min(lifetime, 2 ** 31 - 1)).unref() : undefined;
  execCache.set(account, { credential, timer });
}

export async function profileCredential(profile, signal) {
  if (!profile.exec) return profile;
  const cached = execCache.get(profile.account)?.credential;
  if (cached?.expiresAt > Date.now()) return cached;
  removeCredential(profile.account);
  try {
    const credential = await execCredential(profile.exec, profile.clusterInfo, signal);
    if (credential.cert) {
      credential.expiresAt = Math.min(credential.expiresAt, clientIdentity(profile.ca, credential.cert, credential.key));
    }
    if (signal.aborted) throw execLoginError();
    cacheCredential(profile.account, credential);
    return credential;
  } catch {
    // Neither helper output nor errors from parsing credentials may enter logs or RPC results.
    throw execLoginError();
  }
}

export function rejectCredential(profile, credential) {
  if (execCache.get(profile.account)?.credential === credential) removeCredential(profile.account);
}

export async function loadProfile(path, context, target) {
  try {
    if (!isAbsolute(path)) throw new Error("Expected an absolute kubeconfig path");
    const config = await readPrivateJson(path, 256 * 1024);
    if (config.apiVersion !== "v1" || config.kind !== "Config") throw new Error("Invalid kubeconfig");
    const selection = entry(config.contexts, context, "context");
    const cluster = entry(config.clusters, selection.cluster, "cluster");
    const user = entry(config.users, selection.user, "user");
    const endpoint = new URL(cluster.server);
    if (endpoint.protocol !== "https:" || endpoint.href !== `${endpoint.origin}/` ||
        cluster["insecure-skip-tls-verify"] || cluster["proxy-url"] || cluster["tls-server-name"]) {
      throw new Error("Expected a direct HTTPS API origin with hostname verification");
    }
    const ca = embedded(cluster["certificate-authority-data"]);
    const budgetKey = `k8s:${digest(endpoint.origin)}`;
    if (Object.hasOwn(user, "exec")) {
      if (target && !target.exec) throw execDrift();
      if (Object.keys(user).length !== 1) throw new Error("Mixed authentication configuration");
      const options = execOptions(user.exec);
      // The daemon must not resolve PATH or accept any execution options from a changed file.
      const exec = target?.exec ?? await resolveExec(options, path);
      const { executable, ...registered } = exec;
      if (!isDeepStrictEqual(options, registered)) throw execDrift();
      if (exec.interactiveMode === "Always") throw execLoginError();
      const clusterInfo = exec.provideClusterInfo ? {
        server: endpoint.origin,
        "certificate-authority-data": ca.toString("base64"),
        config: cluster.extensions?.find(({ name }) => name === "client.authentication.k8s.io/exec")?.extension,
      } : undefined;
      createSecureContext({ ca });
      const account = `k8s:${digest(JSON.stringify([endpoint.origin, digest(ca), selection.user, exec, clusterInfo]))}`;
      if (target && (account !== target.account || budgetKey !== target.budgetKey)) throw execDrift();
      return { endpoint, ca, exec, clusterInfo, account, budgetKey };
    }
    if (target?.exec) throw execDrift();
    if (Object.keys(user).some((key) => !["client-certificate-data", "client-key-data"].includes(key))) {
      throw new Error("Unsupported authentication configuration");
    }
    const cert = embedded(user["client-certificate-data"]);
    const key = embedded(user["client-key-data"]);
    clientIdentity(ca, cert, key);
    const account = `k8s:${digest(JSON.stringify([endpoint.origin, digest(ca), digest(cert)]))}`;
    return { endpoint, ca, cert, key, account, budgetKey };
  } catch (error) {
    if (error instanceof KubernetesError) throw error;
    if (target?.exec) throw execDrift();
    throw new KubernetesError("auth", "Kubernetes profile is unreadable or unsupported; check the explicit kubeconfig, context, TLS and authentication settings.");
  }
}
