// SPDX-License-Identifier: Apache-2.0
import { createHash, createPrivateKey, X509Certificate } from "node:crypto";
import { constants } from "node:fs";
import { open } from "node:fs/promises";
import { isAbsolute } from "node:path";
import { createSecureContext } from "node:tls";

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

export async function loadProfile(path, context) {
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
    if (Object.keys(user).some((key) => !["client-certificate-data", "client-key-data"].includes(key))) {
      throw new Error("Unsupported authentication configuration");
    }
    const ca = embedded(cluster["certificate-authority-data"]);
    const cert = embedded(user["client-certificate-data"]);
    const key = embedded(user["client-key-data"]);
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
    const account = `k8s:${digest(JSON.stringify([endpoint.origin, digest(ca), digest(cert)]))}`;
    return { endpoint, ca, cert, key, account, budgetKey: `k8s:${digest(endpoint.origin)}` };
  } catch (error) {
    if (error instanceof KubernetesError) throw error;
    throw new KubernetesError("auth", "Kubernetes profile is unreadable or unsupported; check the explicit kubeconfig, context, TLS and client certificate settings.");
  }
}
