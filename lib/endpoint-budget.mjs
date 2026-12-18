// SPDX-License-Identifier: Apache-2.0
import { randomUUID } from "node:crypto";
import { mkdir, rename, unlink, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { KubernetesError, readPrivateJson } from "./profile.mjs";

export const CALLS_PER_ENDPOINT_HOUR = 600;
export const MAX_ACTIVE_SAMPLES = 10;
const HOUR = 3_600_000;

// The watcher runs one plugin process for its state directory. Serialize samples of the
// same origin in arrival order; different credentials and namespaces share this queue.
// Persist charged calls before sending them so a process restart cannot reset the quota.
export function endpointBudget(stateDir, { now = Date.now, limit = CALLS_PER_ENDPOINT_HOUR } = {}) {
  const queues = new Map();
  const activeSamples = new Set();
  const directory = join(stateDir, "endpoint-budgets");

  async function run(key, signal, sample, { startSignal } = {}) {
    const tail = queues.get(key) ?? Promise.resolve();
    let active = false;
    const work = tail.then(async () => {
      // Take a process-wide slot only after reaching the head of the origin queue.
      // Waiting samples on a busy origin do not occupy slots on independent origins.
      while (activeSamples.size >= MAX_ACTIVE_SAMPLES && !signal.aborted && !startSignal?.aborted) {
        await Promise.race(activeSamples);
      }
      if (signal.aborted) throw deadlineError();
      if (startSignal?.aborted) return;
      active = true;
      const slot = Promise.withResolvers();
      activeSamples.add(slot.promise);
      try {
        return await readSample(key, signal, sample);
      } finally {
        activeSamples.delete(slot.promise);
        slot.resolve();
      }
    });
    const settled = work.then(() => {}, () => {});
    queues.set(key, settled);
    void settled.then(() => { if (queues.get(key) === settled) queues.delete(key); });
    // Let a cancelled waiter return without making the next sample bypass the queue.
    return new Promise((resolve, reject) => {
      const abort = () => { if (!active) reject(deadlineError()); };
      const defer = () => { if (!active) resolve(); };
      if (signal.aborted) abort();
      else signal.addEventListener("abort", abort, { once: true });
      if (startSignal?.aborted) defer();
      else startSignal?.addEventListener("abort", defer, { once: true });
      void work.then(resolve, reject).finally(() => {
        signal.removeEventListener("abort", abort);
        startSignal?.removeEventListener("abort", defer);
      });
    });
  }

  async function readSample(key, signal, sample) {
    const path = join(directory, `${key.slice(4)}.json`);
    let ledger;
    try {
      ledger = await readPrivateJson(path, 16 * 1024);
      if (!Array.isArray(ledger.calls) || !ledger.calls.every(Number.isSafeInteger) ||
          !Number.isSafeInteger(ledger.cooldown)) throw new Error("Invalid ledger");
    } catch (error) {
      if (error.code !== "ENOENT") throw ledgerError();
      ledger = { calls: [], cooldown: 0 };
    }

    async function save() {
      const temporary = join(directory, `.${randomUUID()}`);
      try {
        await mkdir(directory, { recursive: true, mode: 0o700 });
        await writeFile(temporary, JSON.stringify(ledger), { mode: 0o600, flag: "wx" });
        await rename(temporary, path);
      } catch {
        throw ledgerError();
      } finally {
        await unlink(temporary).catch(() => {});
      }
    }

    function check() {
      if (signal.aborted) throw deadlineError();
      const time = now();
      ledger.calls = ledger.calls.filter((call) => call > time - HOUR);
      if (ledger.cooldown > time) throw limited("Kubernetes API origin is cooling down after throttling.", ledger.cooldown - time);
      if (ledger.calls.length >= limit) {
        const next = Math.min(...ledger.calls) + HOUR;
        throw limited("Kubernetes API origin reached its hourly read budget.", next - time);
      }
      return time;
    }

    try {
      check();
      return await sample(async () => {
        const time = check();
        ledger.calls.push(time);
        await save();
      });
    } catch (error) {
      // Only a server response starts a new cooldown, not the existing local limit.
      if (error.kind === "rate-limit" && !error.localBudget) {
        ledger.cooldown = now() + (error.retryAfterS ?? 60) * 1000;
        await save();
      }
      throw error;
    }
  }
  return { run, isBusy: (key) => queues.has(key) };
}

function limited(message, remainingMs) {
  return Object.assign(new KubernetesError("rate-limit", message, Math.max(1, Math.ceil(remainingMs / 1000))), { localBudget: true });
}

function ledgerError() {
  return new KubernetesError("server", "Could not read or persist the Kubernetes API origin's call budget.");
}

function deadlineError() {
  return new KubernetesError("network", "Kubernetes request deadline reached.");
}
