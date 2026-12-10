// SPDX-License-Identifier: Apache-2.0
import { spawn } from "node:child_process";
import { constants } from "node:fs";
import { access, realpath, stat } from "node:fs/promises";
import { homedir } from "node:os";
import { delimiter, isAbsolute, resolve } from "node:path";
import { digest, KubernetesError } from "./profile.mjs";

const MAX_STDOUT = 1024 * 1024;
const MAX_STDERR = 16 * 1024;
const MAX_COMMAND_MS = 5_000;
const LOGIN_ERRORS = [
  /\bUnauthorized\b|asked for the client to provide credentials|you must be logged in|authentication required/i,
  /getting credentials:.*\bexec\b|exec plugin|interactive.?mode|requires.*(?:interactive|tty)/i,
  /device (?:code|login)|\bmicrosoft\.com\/devicelogin\b|to sign in,|(?:access|refresh|login) token.*expired/i,
  /remote error: tls: (?:expired certificate|bad certificate|certificate required)/i,
];
const deadlineError = () => new KubernetesError("network", "Kubernetes request deadline reached.");
const loginError = () => new KubernetesError("auth", "Login expired — run kubectl once to sign in again");
const unavailable = () => new KubernetesError("profile-blocked", "Kubernetes kubectl is unavailable; restore the registered binary or register a new target.");

export async function resolveKubectl() {
  for (const dir of (process.env.PATH ?? "").split(delimiter).filter(isAbsolute)) {
    try {
      const path = await realpath(resolve(dir, "kubectl"));
      if (!(await stat(path)).isFile()) continue;
      await access(path, constants.X_OK);
      return path;
    } catch { /* try the next PATH entry */ }
  }
  throw new KubernetesError("profile-blocked", "Install kubectl and put it on PATH before registering a target.");
}

export function defaultKubeconfig() {
  // Capture the same merged files kubectl would load in the registration environment.
  const paths = process.env.KUBECONFIG?.split(delimiter).filter(Boolean) ?? [];
  return paths.length ? paths.map((path) => resolve(path)).join(delimiter) : resolve(homedir(), ".kube", "config");
}

function commandError(stderr, name) {
  if (LOGIN_ERRORS.some((pattern) => pattern.test(stderr))) return loginError();
  if (/\bForbidden\b|\b403 Forbidden\b/i.test(stderr)) return new KubernetesError("server", "Kubernetes RBAC denied the requested read.");
  if (/\bTooManyRequests\b|too many requests|\b429\b.*(?:request|throttl)/i.test(stderr)) {
    const seconds = Number(/retry.after[^\d]*(\d{1,5})/i.exec(stderr)?.[1]);
    return new KubernetesError("rate-limit", "Kubernetes rate limited the read.", seconds > 0 ? Math.min(seconds, 3600) : undefined);
  }
  if (name && stderr.includes(`"${name}"`) && /\bNotFound\b[^\n]*\bdeployments(?:\.apps)?\b[^\n]*not found/i.test(stderr)) {
    return new KubernetesError("not-found", "The selected Deployment was not found.");
  }
  if (/does(?:n't| not) have a resource type|could not find the requested resource|no matches for kind|\bNotFound\b/i.test(stderr)) {
    return new KubernetesError("server", "The required Kubernetes API endpoint is unavailable.");
  }
  if (/unable to connect|connection refused|connection reset|network is unreachable|no such host|i\/o timeout|deadline exceeded|TLS|x509:|dial tcp|unexpected EOF/i.test(stderr)) {
    return new KubernetesError("network", "Kubernetes connection, TLS verification, or request deadline failed.");
  }
  return new KubernetesError("server", "kubectl could not read the selected Kubernetes resource.");
}

function run(profile, args, { deadline, signal, name, maxBytes = MAX_STDOUT }) {
  const timeLeft = Math.min(MAX_COMMAND_MS, deadline - Date.now());
  if (timeLeft <= 0 || signal?.aborted) throw deadlineError();
  const bounded = AbortSignal.timeout(timeLeft);
  const stopSignal = signal ? AbortSignal.any([signal, bounded]) : bounded;
  const { kubectl, kubeconfig, kubeconfigEnv, context, namespace } = profile;
  const flags = ["--context", context, "-n", namespace, `--request-timeout=${timeLeft}ms`];
  if (kubeconfig !== undefined) flags.push(`--kubeconfig=${kubeconfig}`);
  const env = { ...process.env, KUBECTL_KUBERC: "false" };
  if (kubeconfigEnv !== undefined) env.KUBECONFIG = kubeconfigEnv;
  return new Promise((resolve, reject) => {
    // A distinct process group allows cancellation to kill credential helpers as well.
    const child = spawn(kubectl, [...flags, ...args], { detached: true, shell: false, stdio: ["ignore", "pipe", "pipe"], env });
    const stdout = [];
    let bytes = 0;
    const stderr = Buffer.alloc(MAX_STDERR);
    let errorBytes = 0;
    let stopped = false;
    const classify = () => commandError(stderr.toString("utf8", 0, errorBytes), name);
    const abort = () => {
      const error = classify();
      stop(error.kind === "auth" || error.kind === "rate-limit" ? error : deadlineError());
    };
    function stop(error) {
      if (stopped) return;
      stopped = true;
      stopSignal.removeEventListener("abort", abort);
      if (child.pid !== undefined) {
        try { process.kill(-child.pid, "SIGKILL"); } catch { /* already exited */ }
      }
      child.stdout.destroy();
      child.stderr.destroy();
      reject(error);
    }
    stopSignal.addEventListener("abort", abort, { once: true });
    child.stdout.on("data", (chunk) => {
      bytes += chunk.length;
      if (bytes > maxBytes) stop(new KubernetesError("server", "kubectl output exceeds the byte limit."));
      else stdout.push(chunk);
    });
    child.stderr.on("data", (chunk) => {
      errorBytes += chunk.copy(stderr, errorBytes, 0, Math.min(chunk.length, MAX_STDERR - errorBytes));
    });
    child.on("error", () => stop(unavailable()));
    child.on("close", (code) => {
      stopSignal.removeEventListener("abort", abort);
      if (stopped) return;
      if (code !== 0) reject(classify());
      else resolve(Buffer.concat(stdout).toString("utf8"));
    });
  });
}

export async function originBudgetKey(profile, options) {
  // Local config read only. Never request credentials, context defaults, or the full config.
  try {
    const server = await run(profile, ["config", "view", "--minify", "-o", "jsonpath={.clusters[0].cluster.server}"], { ...options, maxBytes: 4096 });
    const url = new URL(server.trim());
    if (!["https:", "http:"].includes(url.protocol) || url.username || url.password) throw new Error();
    return `k8s:${digest(url.origin)}`;
  } catch (error) {
    if (error instanceof KubernetesError && error.kind !== "server") throw error;
    throw new KubernetesError("profile-blocked", "kubectl could not resolve the API origin for the registered context.");
  }
}

export async function readKubectl(profile, resource, { deadline, signal, name, selector }) {
  const args = ["get", resource, "-o", "json"];
  // Kubectl would follow nonzero chunks internally without exposing page count to
  // the caller. Disable that so a charged get is one list; the client bounds items and bytes.
  if (selector !== undefined) args.push("-l", selector, "--chunk-size=0");
  const output = await run(profile, args, { deadline, signal, name });
  try {
    return JSON.parse(output);
  } catch {
    throw new KubernetesError("server", "kubectl returned invalid JSON.");
  }
}
