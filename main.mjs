// SPDX-License-Identifier: Apache-2.0
import { parseArgs } from "node:util";
import { createInterface } from "node:readline";
import { createClient } from "./lib/client.mjs";
import { KubernetesError } from "./lib/profile.mjs";
import { interruptedSample, observeRollout, rolloutStatus } from "./lib/rollout.mjs";
import { idFromUrl, keyFor, loadTarget, pinnedProfile, register, TYPE, urlFor } from "./lib/targets.mjs";
import manifest from "./plugin.json" with { type: "json" };

const stateDir = process.env.SSW_PLUGIN_STATE_DIR;
if (!stateDir) {
  console.error("SSW_PLUGIN_STATE_DIR is required; run through ssw plugin.");
  process.exit(2);
}

class RpcError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

async function targetFor(type, id) {
  if (type !== TYPE) throw new RpcError(-32602, "Unsupported source type.");
  try { return await loadTarget(stateDir, id); } catch {
    throw new RpcError(-32602, "Use a locally registered Kubernetes target URL.");
  }
}

async function read(params, signal) {
  const { type, locator, key, dueUnits, account, deadline, callAllowance, cache = {}, final = false } = params;
  const target = await targetFor(type, locator?.id);
  if (key !== keyFor(locator.id) || !Array.isArray(dueUnits) || dueUnits.some((unit) => unit !== "deployment") ||
      !Number.isSafeInteger(deadline) || (callAllowance !== undefined && (!Number.isSafeInteger(callAllowance) || callAllowance < 0))) {
    throw new RpcError(-32602, "Invalid Kubernetes read parameters.");
  }
  if (!dueUnits.length) return { units: {}, cache: {}, calls: 0 };
  let client;
  try {
    if (account !== target.account) throw new KubernetesError("auth", "Read account does not match the Kubernetes target.");
    const profile = await pinnedProfile(target);
    if (callAllowance === 0) return {
      units: { deployment: { outcome: "partial", items: [] } }, cache: interruptedSample(cache), calls: 0,
    };
    client = createClient(profile, target.namespace, { deadline, signal, allowance: callAllowance });
    const result = await observeRollout(client, target, cache, final);
    const status = rolloutStatus(target, result.state, result.detail, result.alreadyMatching);
    return {
      units: { deployment: { outcome: result.outcome, items: [] } },
      cache: result.cache,
      calls: client.calls,
      status,
      ...(result.state === "verifying" ? { nextDueS: { deployment: 30 } } : {}),
      ...(result.terminal ? { terminal: result.terminal } : {}),
      ...(result.state === "verified" ? { terminalEvent: { category: "state", summary: {
        what: status.label,
        detail: `${target.namespace}/${target.deployment} · ${target.container}: ${target.image}`,
        url: urlFor(locator.id),
      } } } : {}),
    };
  } catch (error) {
    if (signal.aborted) throw new RpcError(-32800, "Request cancelled.");
    if (!(error instanceof KubernetesError)) throw error;
    return {
      units: { deployment: { outcome: "failed", error: error.message } },
      error: { kind: error.kind, message: error.message, ...(error.retryAfterS && { retryAfterS: error.retryAfterS }) },
      cache: interruptedSample(cache),
      calls: client?.calls ?? 0,
    };
  }
}

const handlers = new Map(Object.entries({
  initialize({ daemonVersion }) {
    // The watcher builds directly from source as "dev". Use only a dev build containing its final-sweep contract.
    const version = /^(\d+)\.(\d+)\.(\d+)$/.exec(daemonVersion);
    const [, major, minor, patch] = version?.map(Number) ?? [];
    if (daemonVersion !== "dev" && !(major > 0 || (major === 0 && (minor > 6 || (minor === 6 && patch >= 15))))) {
      throw new RpcError(-32000, "Kubernetes rollout verification requires Session Source Watcher 0.6.15 or later.");
    }
    return { name: manifest.name, version: manifest.version, sources: [TYPE] };
  },
  async canonicalize({ type, url }) {
    const id = idFromUrl(url);
    await targetFor(type, id);
    return { key: keyFor(id), locator: { id }, url: urlFor(id) };
  },
  async resolveAccount({ type, locator }) {
    const target = await targetFor(type, locator?.id);
    try { await pinnedProfile(target); } catch (error) { throw new RpcError(-32010, error.message); }
    return { account: target.account, budgetKey: target.budgetKey };
  },
  read,
}));

function daemon() {
  const input = createInterface({ input: process.stdin });
  const pending = new Map();
  const send = (message) => process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`);
  const stop = () => {
    for (const controller of pending.values()) controller.abort();
    // Flush the shutdown reply and abandon anything still running.
    process.stdout.write("", () => process.exit(0));
  };
  input.on("close", stop);
  input.on("line", async (line) => {
    let message;
    try { message = JSON.parse(line); } catch { return; }
    if (message?.jsonrpc !== "2.0") return;
    const { id, method, params = {} } = message;
    if (id === undefined) {
      if (method === "cancel") pending.get(params.requestId)?.abort();
      return;
    }
    if (typeof id !== "string" || pending.has(id)) return;
    if (method === "shutdown") {
      send({ id, result: {} });
      input.close();
      return;
    }
    const controller = new AbortController();
    try {
      const handler = handlers.get(method);
      if (!handler) throw new RpcError(-32601, "Unknown method.");
      if (pending.size >= manifest.concurrency) throw new RpcError(-32000, "Plugin concurrency limit reached.");
      pending.set(id, controller);
      const result = await handler(params, controller.signal);
      if (controller.signal.aborted) throw new RpcError(-32800, "Request cancelled.");
      send({ id, result });
    } catch (error) {
      const cancelled = controller.signal.aborted;
      send({ id, error: {
        code: cancelled ? -32800 : error instanceof RpcError ? error.code : -32000,
        message: cancelled ? "Request cancelled." : error instanceof RpcError ? error.message : "Kubernetes plugin request failed.",
      } });
    } finally {
      pending.delete(id);
    }
  });
}

async function interactive([command, ...args]) {
  const usage = "register --kubeconfig <absolute JSON path> --context <context> --namespace <namespace> --deployment <name> --container <name> --image <reference> [--min-generation <number>]";
  if (command !== "register") throw new Error(`Usage: ${usage}`);
  const options = Object.fromEntries(["kubeconfig", "context", "namespace", "deployment", "container", "image", "min-generation"]
    .map((key) => [key, { type: "string", multiple: true }]));
  let values;
  try {
    ({ values } = parseArgs({ args, options }));
    if (Object.values(values).some((value) => value.length !== 1)) throw new Error();
  } catch {
    throw new Error(`Usage: ${usage}`);
  }
  const input = Object.fromEntries(Object.entries(values).map(([key, value]) => [key, value[0]]));
  const minimum = input["min-generation"];
  if (minimum !== undefined && !/^[1-9][0-9]*$/.test(minimum)) throw new Error(`Usage: ${usage}`);
  let url;
  try {
    url = await register(stateDir, { ...input, minGeneration: minimum === undefined ? null : Number(minimum) });
  } catch (error) {
    if (error instanceof KubernetesError) throw error;
    throw new Error(`Could not persist or validate the target. Usage: ${usage}`);
  }
  console.log(url);
}

if (process.env.SSW_PLUGIN_MODE === "interactive") {
  try { await interactive(process.argv.slice(2)); } catch (error) {
    console.error(error.message);
    process.exitCode = 1;
  }
} else {
  daemon();
}
