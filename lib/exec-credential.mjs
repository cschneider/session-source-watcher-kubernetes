// SPDX-License-Identifier: Apache-2.0
import { spawn } from "node:child_process";
import { constants } from "node:fs";
import { access, realpath, stat } from "node:fs/promises";
import { delimiter, dirname, isAbsolute, resolve } from "node:path";

const V1 = "client.authentication.k8s.io/v1";
const V1_BETA1 = "client.authentication.k8s.io/v1beta1";
const TIMEOUT_MS = 5_000;
const MAX_OUTPUT = 64 * 1024;
const MAX_PIN_BYTES = 16 * 1024;
const text = (value) => typeof value === "string" && !value.includes("\0");
const invalid = () => new Error("Invalid exec credential configuration");

export function execOptions(input) {
  if (!input || typeof input !== "object" || Array.isArray(input)) throw invalid();
  const { command, apiVersion, provideClusterInfo = false,
    interactiveMode = apiVersion === V1_BETA1 ? "IfAvailable" : undefined } = input;
  // kubectl can serialize an unset slice as null in a JSON kubeconfig.
  const args = input.args ?? [];
  const env = input.env ?? [];
  if (!text(command) || !command || ![V1, V1_BETA1].includes(apiVersion) ||
      !Array.isArray(args) || !args.every(text) || !Array.isArray(env) ||
      !["Never", "IfAvailable", "Always"].includes(interactiveMode) || typeof provideClusterInfo !== "boolean") throw invalid();
  const variables = env.map((entry) => {
    if (!text(entry?.name) || !entry.name || entry.name.includes("=") || entry.name === "KUBERNETES_EXEC_INFO" || !text(entry.value)) {
      throw invalid();
    }
    return { name: entry.name, value: entry.value };
  });
  const options = { command, apiVersion, args, env: variables, interactiveMode, provideClusterInfo };
  if (new Set(variables.map(({ name }) => name)).size !== variables.length || JSON.stringify(options).length > MAX_PIN_BYTES) throw invalid();
  return options;
}

export function execPin(input) {
  const options = execOptions(input);
  const { executable } = input;
  const pin = { ...options, executable };
  if (!text(executable) || !isAbsolute(executable) || Buffer.byteLength(JSON.stringify(pin)) > MAX_PIN_BYTES) throw invalid();
  return pin;
}

export async function resolveExec(options, kubeconfig) {
  const { command } = options;
  const candidates = command.includes("/") ? [resolve(dirname(kubeconfig), command)] :
    (process.env.PATH ?? "").split(delimiter).filter(isAbsolute).map((dir) => resolve(dir, command));
  for (const candidate of candidates) {
    try {
      const executable = await realpath(candidate);
      if (!(await stat(executable)).isFile()) continue;
      await access(executable, constants.X_OK);
      return execPin({ ...options, executable });
    } catch { /* try the next PATH entry */ }
  }
  throw invalid();
}

function runHelper(pin, clusterInfo, signal) {
  const { executable, args, env, apiVersion, interactiveMode } = pin;
  if (interactiveMode === "Always" || signal.aborted) throw invalid();
  const spec = { interactive: false, ...(clusterInfo && { cluster: clusterInfo }) };
  const info = JSON.stringify({ apiVersion, kind: "ExecCredential", spec });
  return new Promise((resolve, reject) => {
    const child = spawn(executable, args, {
      detached: true, // Isolate from the controlling terminal and terminate the process group on failure.
      stdio: ["ignore", "pipe", "pipe"],
      env: { ...process.env, ...Object.fromEntries(env.map(({ name, value }) => [name, value])), KUBERNETES_EXEC_INFO: info },
    });
    const chunks = [];
    let bytes = 0;
    function stop() {
      if (child.pid !== undefined) {
        try { process.kill(-child.pid, "SIGKILL"); } catch { /* already exited */ }
      }
      child.stdout.destroy();
      child.stderr.destroy();
      clearTimeout(timer);
      signal.removeEventListener("abort", stop);
      reject(invalid());
    }
    const timer = setTimeout(stop, TIMEOUT_MS);
    signal.addEventListener("abort", stop, { once: true });
    function count(chunk) {
      bytes += chunk.length;
      if (bytes > MAX_OUTPUT) stop();
    }
    child.stdout.on("data", (chunk) => {
      count(chunk);
      if (bytes <= MAX_OUTPUT) chunks.push(chunk);
    });
    child.stderr.on("data", count);
    child.on("error", stop);
    child.on("close", (code) => {
      clearTimeout(timer);
      signal.removeEventListener("abort", stop);
      if (code !== 0) reject(invalid());
      else resolve(Buffer.concat(chunks).toString("utf8"));
    });
  });
}

export async function execCredential(pin, clusterInfo, signal) {
  const result = JSON.parse(await runHelper(pin, clusterInfo, signal));
  if (result?.kind !== "ExecCredential" || result.apiVersion !== pin.apiVersion || !result.status) throw invalid();
  const { token, clientCertificateData: cert, clientKeyData: key, expirationTimestamp } = result.status;
  let expiresAt = Infinity;
  if (expirationTimestamp !== undefined) {
    if (typeof expirationTimestamp !== "string" ||
        !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)$/.test(expirationTimestamp)) throw invalid();
    expiresAt = Date.parse(expirationTimestamp);
    if (!Number.isFinite(expiresAt) || expiresAt <= Date.now()) throw invalid();
  }
  if ((token !== undefined && (typeof token !== "string" || !/^[\x21-\x7e]+$/.test(token))) ||
      ((cert !== undefined || key !== undefined) && (!cert || !key || !text(cert) || !text(key))) || (!token && !cert)) throw invalid();
  return { token, cert, key, expiresAt };
}
