// SPDX-License-Identifier: Apache-2.0
import { parseArgs } from "node:util";
import { createInterface } from "node:readline";
import { isAbsolute } from "node:path";
import { createClient } from "./lib/client.mjs";
import { endpointBudget } from "./lib/endpoint-budget.mjs";
import { readFleet } from "./lib/fleet.mjs";
import { FLEET_TYPE, FLEET_UNIT, fleetId, fleetKey, fleetUrl, loadFleet, registerFleet, targetName } from "./lib/fleet-registration.mjs";
import { KubernetesError, readPrivateJson } from "./lib/profile.mjs";
import { phaseOf } from "./lib/view.mjs";
import { interruptedSample, observeRollout, rolloutStatus } from "./lib/rollout.mjs";
import { idFromUrl, keyFor, loadTarget, pinnedProfile, register, TYPE, urlFor } from "./lib/targets.mjs";
import { MAX_CONDITIONS_BYTES } from "./lib/template-conditions.mjs";
import manifest from "./plugin.json" with { type: "json" };

const stateDir = process.env.SSW_PLUGIN_STATE_DIR;
if (!stateDir) {
  console.error("SSW_PLUGIN_STATE_DIR is required; run through ssw plugin.");
  process.exit(2);
}
const budget = endpointBudget(stateDir);

class RpcError extends Error {
  constructor(code, message) {
    super(message);
    this.code = code;
  }
}

async function targetFor(type, id) {
  if (type !== TYPE && type !== FLEET_TYPE) throw new RpcError(-32602, "Unsupported source type.");
  try { return await (type === FLEET_TYPE ? loadFleet : loadTarget)(stateDir, id); } catch {
    throw new RpcError(-32602, "Use a locally registered Kubernetes target URL.");
  }
}

async function read(params, signal) {
  const { type, locator, key, dueUnits, account, deadline, callAllowance, cache = {}, final = false } = params;
  const target = await targetFor(type, locator?.id);
  const fleet = type === FLEET_TYPE;
  const expectedKey = (fleet ? fleetKey : keyFor)(locator.id);
  if (key !== expectedKey || !Array.isArray(dueUnits) || dueUnits.length > 1 || dueUnits.some((unit) => unit !== (fleet ? FLEET_UNIT : "deployment")) ||
      !Number.isSafeInteger(deadline) || (callAllowance !== undefined && (!Number.isSafeInteger(callAllowance) || callAllowance < 0))) {
    throw new RpcError(-32602, "Invalid Kubernetes read parameters.");
  }
  if (!dueUnits.length) return { units: {}, cache: {}, calls: 0 };
  if (fleet) {
    if (account !== expectedKey || !Number.isSafeInteger(params.now) || !Number.isSafeInteger(params.startedAt) || params.startedAt > params.now) {
      throw new RpcError(-32602, "Invalid fleet account or read time.");
    }
    return readFleet(target, params, budget, signal, fleetUrl(locator.id));
  }
  let client;
  try {
    if (account !== target.account) throw new KubernetesError("auth", "Read account does not match the Kubernetes target.");
    if (callAllowance === 0) return {
      units: { deployment: { outcome: "partial", items: [] } }, cache: interruptedSample(cache), calls: 0,
    };
    const requestSignal = AbortSignal.any([signal, AbortSignal.timeout(Math.max(0, Math.min(20_000, deadline - Date.now())))]);
    const result = await budget.run(target.budgetKey, requestSignal, async (beforeRequest) => {
      const profile = await pinnedProfile(target, { deadline, signal: requestSignal });
      client = createClient(profile, target.namespace, { deadline, signal: requestSignal, allowance: callAllowance, beforeRequest });
      return observeRollout(client, target, cache, final);
    });
    // Time in phase: keep the start of the current phase across reads.
    const phase = phaseOf(result.state, result.facts);
    const since = cache.phase === phase && Number(cache.phaseSince) > 0 ? Number(cache.phaseSince) : Date.now();
    result.cache = { ...result.cache, phase, phaseSince: String(since) };
    const status = rolloutStatus(target, result.state, result.detail, result.alreadyMatching, result.facts, since);
    return {
      units: { deployment: { outcome: result.outcome, items: [] } },
      cache: result.cache,
      calls: client.calls,
      // Refresh the label within the verification phase on the final sweep.
      // The terminal event below is the sole verified transition.
      status: result.state === "verified" ? { ...status, state: "verifying" } : status,
      ...(result.state === "verifying" ? { nextDueS: { deployment: 30 } } : {}),
      ...(result.terminal ? { terminal: result.terminal } : {}),
      ...(result.state === "verified" ? { terminalEvent: { category: "state", summary: {
        what: status.label,
        detail: `${target.namespace}/${target.deployment} · ${target.conditions ? "Ready Pods from the matching template" : `${target.container}: ${target.image}`}`,
        url: urlFor(locator.id),
      } } } : {}),
    };
  } catch (error) {
    if (signal.aborted) throw new RpcError(-32800, "Request cancelled.");
    if (!(error instanceof KubernetesError)) throw error;
    if (error.kind === "auth" || error.kind === "profile-blocked") {
      // The watcher latches protocol auth failures until manual plugin sign-in.
      // This is a complete blocker observation, without rollout proof or a terminal state.
      return {
        units: { deployment: { outcome: "full", items: [] } },
        status: rolloutStatus(target, "blocked-stale", error.message, false, { unreachable: true }),
        cache: interruptedSample(cache),
        calls: client?.calls ?? 0,
      };
    }
    return {
      units: { deployment: { outcome: "failed", error: error.message } },
      error: { kind: error.kind, message: error.message, ...(error.retryAfterS && { retryAfterS: error.retryAfterS }) },
      cache: interruptedSample(cache),
      calls: client?.calls ?? 0,
    };
  }
}

let richStatus = false;
const handlers = new Map(Object.entries({
  initialize({ daemonVersion }) {
    // The watcher builds directly from source as "dev". Use only a dev build containing its final-sweep contract.
    const version = /^(\d+)\.(\d+)\.(\d+)$/.exec(daemonVersion);
    const [, major, minor, patch] = version?.map(Number) ?? [];
    if (daemonVersion !== "dev" && !(major > 0 || (major === 0 && (minor > 6 || (minor === 6 && patch >= 15))))) {
      throw new RpcError(-32000, "Kubernetes rollout verification requires Session Source Watcher 0.6.15 or later.");
    }
    // Status title, detail and progress need a watcher whose schema accepts them (0.6.18 or later); "dev" builds may predate them.
    richStatus = daemonVersion !== "dev" && (major > 0 || minor > 6 || (minor === 6 && patch >= 18));
    return { name: manifest.name, version: manifest.version, sources: manifest.sources.map(({ type }) => type) };
  },
  async canonicalize({ type, url }) {
    const fleet = type === FLEET_TYPE;
    const id = (fleet ? fleetId : idFromUrl)(url);
    await targetFor(type, id);
    return { key: (fleet ? fleetKey : keyFor)(id), locator: { id }, url: (fleet ? fleetUrl : urlFor)(id) };
  },
  async resolveAccount({ type, locator }) {
    const target = await targetFor(type, locator?.id);
    if (type === FLEET_TYPE) {
      // The daemon can reserve against only one key per read. Charge the real origins
      // in the plugin, sharing the ledger with every fleet and single-target read.
      const key = fleetKey(locator.id);
      return { account: key, budgetKey: key };
    }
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
      if (!richStatus && result?.status) {
        // Older watchers show no title, so the summary names what is watched.
        const { title, detail, progress, nameForSummary, ...status } = result.status;
        if (nameForSummary && status.summary) status.summary = `${nameForSummary}: ${status.summary}`.slice(0, 120);
        result.status = status;
      } else if (result?.status?.nameForSummary) {
        const { nameForSummary, ...status } = result.status;
        result.status = status;
      }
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

async function readConditions(path) {
  if (path === undefined) return undefined;
  if (!isAbsolute(path)) throw new Error("Specify an absolute path to the owner-only template conditions JSON file.");
  return readPrivateJson(path, MAX_CONDITIONS_BYTES);
}

async function interactive([command, ...args]) {
  const intent = "(--image <reference> | --template-conditions <absolute JSON path>)";
  if (command === "register-fleet") {
    const { values } = parseArgs({ args, options: {
      targets: { type: "string", multiple: true }, image: { type: "string", multiple: true },
      "template-conditions": { type: "string", multiple: true }, "timeout-s": { type: "string", multiple: true },
      name: { type: "string", multiple: true },
    } });
    if (!values.targets || Boolean(values.image) === Boolean(values["template-conditions"]) || Object.values(values).some((value) => value.length !== 1) ||
        (values["timeout-s"] && !/^[1-9][0-9]*$/.test(values["timeout-s"][0]))) {
      throw new Error(`Usage: register-fleet --targets <absolute JSON path> ${intent} [--timeout-s <seconds>] [--name <label>]`);
    }
    const timeout = values["timeout-s"]?.[0];
    const conditions = await readConditions(values["template-conditions"]?.[0]);
    console.log(await registerFleet(stateDir, values.targets[0], values.image?.[0], timeout === undefined ? undefined : Number(timeout), conditions, values.name?.[0]));
    return;
  }
  if (command === "fleet-targets") {
    if (args.length !== 1) throw new Error("Usage: fleet-targets <k8s-fleet URL>");
    const { targets } = await targetFor(FLEET_TYPE, fleetId(args[0]));
    for (const [index, target] of targets.entries()) console.log(`#${index + 1} ${targetName(target)}`);
    return;
  }
  const usage = "register [--kubeconfig <absolute path>] --context <context> --namespace <namespace> --deployment <name> (--container <name> --image <reference> | --template-conditions <absolute JSON path>) [--min-generation <number>]";
  if (command !== "register") throw new Error(`Usage: ${usage}`);
  const options = Object.fromEntries(["kubeconfig", "context", "namespace", "deployment", "container", "image", "template-conditions", "min-generation"]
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
  const conditions = await readConditions(input["template-conditions"]);
  let url;
  try {
    url = await register(stateDir, { ...input, conditions, minGeneration: minimum === undefined ? null : Number(minimum) });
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
