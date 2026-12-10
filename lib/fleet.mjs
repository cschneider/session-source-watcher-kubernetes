// SPDX-License-Identifier: Apache-2.0
import { randomUUID } from "node:crypto";
import { createClient, MAX_CALLS } from "./client.mjs";
import { FLEET_UNIT, targetName } from "./fleet-registration.mjs";
import { KubernetesError } from "./profile.mjs";
import { imageTag, interruptedSample, observeRollout } from "./rollout.mjs";
import { pinnedProfile } from "./targets.mjs";
import { duration } from "./view.mjs";

export const FRESHNESS_MS = 30 * 60_000;
const STALL_MS = 20 * 60_000;
const SAMPLE_MS = 5_000;
const BATCH_SIZE = 3;
const MIN_SAMPLE_CALLS = 4; // Deployment, ReplicaSets, Pods, Deployment.
const BLOCKED = new Set(["paused", "blocked-stale", "superseded"]);

function parse(value) {
  try { return value ? JSON.parse(value) : undefined; } catch { return undefined; }
}

function isFresh(entry, time) {
  return entry.observedAt <= time && time - entry.observedAt <= FRESHNESS_MS;
}

function bucket(entry, time, startedAt) {
  if (BLOCKED.has(entry.state) || (entry.observedAt !== undefined && !isFresh(entry, time)) ||
      (entry.observedAt === undefined && time - startedAt >= FRESHNESS_MS)) return "blocked";
  if (entry.state === "verified") return "verified";
  if (entry.state === "progressing" || entry.state === "verifying") return "rolling";
  return "waiting";
}

function alert(entry, state, time, startedAt) {
  if (state === "blocked") {
    if (BLOCKED.has(entry.state)) return [entry.state, entry.detail];
    const last = entry.observedAt === undefined ? "No complete observation yet." : `Last complete observation: ${new Date(entry.observedAt).toISOString()}.`;
    return ["stale", `No complete target observation within 30 minutes. ${last}`];
  }
  if (state !== "verified" && time - (entry.changedAt ?? startedAt) >= STALL_MS) {
    return ["stalled", "No rollout progress for 20 minutes."];
  }
  return [];
}

function targetRanges(numbers) {
  const ranges = [];
  for (let index = 0; index < numbers.length;) {
    const first = numbers[index++];
    let last = first;
    while (numbers[index] === last + 1) last = numbers[index++];
    ranges.push(last === first ? String(first) : `${first}–${last}`);
  }
  return ranges.join(",");
}

export async function readFleet(fleet, params, budget, signal, url) {
  const { cache = {}, deadline, startedAt, now, final = false } = params;
  const start = performance.now();
  const time = () => now + Math.floor(performance.now() - start);
  const expiresAt = startedAt + fleet.timeoutS * 1000;
  const continuing = cache.startedAt === String(startedAt);
  const entries = fleet.targets.map((_, index) => continuing ? parse(cache[`t${index}`]) ?? {} : {});
  const cooldowns = new Map(fleet.targets.map(({ budgetKey }) => [budgetKey, continuing ? Number(cache[`cooldown:${budgetKey}`]) : 0]));
  let sweep = continuing ? cache.sweep : undefined;
  let repairing = continuing && cache.repairing === "true";
  let sweepFailed = false;
  const limit = Math.min(params.callAllowance ?? MAX_CALLS, MAX_CALLS);
  let calls = 0;
  let attempted = 0;
  let refreshedOldest = false;

  // Ordinary collection rotates even on failure. After every target has a candidate,
  // independently recheck the whole fleet, oldest evidence first, across bounded batches.
  // The terminal RPC checks the oldest evidence once more before accepting the sweep.
  const order = entries.map((_, index) => index).filter((index) => {
    const entry = entries[index];
    if (final) return true;
    if (sweep) return entry.sweep !== sweep;
    if (!isFresh(entry, now)) return true;
    if (repairing && entry.rollout?.nominated === "true") return false;
    return entry.state !== "verified" || now - entry.observedAt >= FRESHNESS_MS / 2;
  }).sort((a, b) => {
    const field = final || sweep ? "observedAt" : "attemptedAt";
    return (entries[a][field] ?? -1) - (entries[b][field] ?? -1);
  });
  for (const index of order) {
    if (signal.aborted || time() >= expiresAt || deadline - Date.now() < 500 ||
        attempted >= BATCH_SIZE || limit - calls < MIN_SAMPLE_CALLS) break;
    const target = fleet.targets[index];
    if (cooldowns.get(target.budgetKey) > time()) {
      if (final && index === order[0]) break;
      continue;
    }
    attempted++;
    const previous = entries[index];
    const attemptedAt = time();
    const history = previous.rollout ?? {};
    const sample = isFresh(previous, attemptedAt) ? history : interruptedSample(history);
    const sampleDeadline = Math.min(deadline - 250, Date.now() + SAMPLE_MS);
    const sampleSignal = AbortSignal.any([signal, AbortSignal.timeout(Math.max(0, sampleDeadline - Date.now()))]);
    let client;
    let read;
    try {
      read = await budget.run(target.budgetKey, sampleSignal, async (beforeRequest) => {
        const profile = await pinnedProfile(target, { deadline: sampleDeadline, signal: sampleSignal });
        client = createClient(profile, target.namespace, { deadline: sampleDeadline, signal: sampleSignal, allowance: limit - calls, beforeRequest });
        return observeRollout(client, target, sample, sample.nominated === "true");
      });
    } catch (error) {
      if (!(error instanceof KubernetesError)) throw error;
      if (error.kind === "rate-limit") cooldowns.set(target.budgetKey, time() + (error.retryAfterS ?? 60) * 1000);
      read = { state: "blocked-stale", detail: error.message, cache: interruptedSample(history), outcome: "failed" };
    }
    calls += client?.calls ?? 0;
    const { state, detail } = read;
    const changed = state !== previous.state || detail !== previous.detail ||
      read.cache.matchedGeneration !== history.matchedGeneration ||
      (read.cache.sample && read.cache.sample !== history.sample) || (read.cache.nominated && !history.nominated);
    entries[index] = {
      ...previous,
      attemptedAt,
      // Timestamp the beginning of the sample: its oldest input is no newer than this.
      observedAt: read.outcome === "full" ? attemptedAt : previous.observedAt,
      changedAt: changed ? attemptedAt : previous.changedAt,
      state,
      detail,
      problem: read.facts?.problem,
      rollout: state === "verified" ? { ...sample, ...read.cache } : read.cache,
    };
    if (sweep && !final) {
      entries[index].sweep = state === "verified" ? sweep : undefined;
      if (state !== "verified") sweepFailed = true;
    }
    if (final && index === order[0]) refreshedOldest = state === "verified";
  }

  const finishedAt = time();
  const counts = { verified: 0, rolling: 0, waiting: 0, blocked: 0 };
  const remaining = [];
  const items = [];
  const nextCache = { startedAt: String(startedAt) };
  for (const [index, entry] of entries.entries()) {
    const state = bucket(entry, finishedAt, startedAt);
    counts[state]++;
    if (state !== "verified") remaining.push(index + 1);
    const [problem, detail] = alert(entry, state, finishedAt, startedAt);
    const reason = problem === "blocked-stale" ? detail : problem;
    if (problem && continuing && entry.notice?.problem !== reason) {
      entry.notice = { problem: reason, since: finishedAt };
      items.push({
        key: `target-${index + 1}`, category: "state", projection: entry.notice, transitionFields: ["problem", "since"],
        summary: { what: problem === "stalled" ? "Fleet target stalled" : "Fleet target blocked",
          detail: `#${index + 1} ${targetName(fleet.targets[index])}`, quote: detail, url },
      });
    } else if (!problem) delete entry.notice;
    if (Object.keys(entry).length) nextCache[`t${index}`] = JSON.stringify(entry);
  }
  for (const [key, until] of cooldowns) {
    if (until > finishedAt) nextCache[`cooldown:${key}`] = String(until);
  }

  const candidatesFresh = entries.every((entry) => entry.rollout?.nominated === "true" && isFresh(entry, finishedAt));
  if (sweep && (sweepFailed || !candidatesFresh)) {
    sweep = undefined;
    repairing = true;
  } else if (candidatesFresh && !sweep && !final) {
    sweep = randomUUID();
    repairing = false;
  }
  if (sweep) nextCache.sweep = sweep;
  if (repairing) nextCache.repairing = "true";
  const expired = finishedAt >= expiresAt;
  const verified = !remaining.length && sweep && entries.every((entry) => entry.sweep === sweep);
  const terminal = expired ? "fleet-expired" : verified && (!final || refreshedOldest) ? "verified" : undefined;
  const confirmed = final && terminal && terminal === cache.nominated;
  const template = Boolean(fleet.targets[0].conditions);
  const total = fleet.targets.length;
  const summary = `${counts.verified}/${total} verified · ${counts.rolling} updating · ${counts.waiting} not applied yet · ${counts.blocked} stuck`;
  const label = confirmed && expired ? "Fleet expired" : confirmed ? "Fleet verified"
    : counts.blocked ? `${counts.blocked} stuck` : counts.waiting === total ? "Not applied yet" : "Rolling out";
  // Name the targets that need a person, with the reason, before the routine counts.
  const attention = entries.map((entry, index) => ({ entry, index, state: bucket(entry, finishedAt, startedAt) }))
    .filter(({ entry, state }) => state === "blocked" || (state !== "verified" && finishedAt - (entry.changedAt ?? startedAt) >= STALL_MS))
    .slice(0, 5)
    .map(({ entry, index, state }) => {
      const reason = entry.problem ?? (state === "blocked" ? alert(entry, state, finishedAt, startedAt)[1] : "no progress")?.replace(/\.$/, "");
      return `${fleet.targets[index].context} (${reason}, ${duration(finishedAt - (entry.changedAt ?? startedAt))})`;
    });
  const elapsed = finishedAt - startedAt;
  const left = counts.verified >= 3 && counts.verified < total ? ` · ~${duration(elapsed / counts.verified * (total - counts.verified))} left` : "";
  const fleetDetail = (attention.length ? `Needs attention: ${attention.join("; ")}`
    : `${fleet.targets[0].namespace} · ${duration(elapsed)} so far${left}`).slice(0, 200);
  const result = {
    units: { [FLEET_UNIT]: { outcome: "delta", cursor: String(finishedAt), items } }, cache: nextCache, calls,
    nextDueS: { [FLEET_UNIT]: 10 },
    status: { state: "fleet-rollout", label, summary, turn: "none", urgency: "passive",
      title: fleetTitle(fleet),
      detail: fleetDetail,
      progress: { done: counts.verified, total, segments: [
        { label: "verified", count: counts.verified, tone: "done" },
        { label: "updating", count: counts.rolling, tone: "active" },
        { label: "not applied yet", count: counts.waiting, tone: "draft" },
        { label: "stuck", count: counts.blocked, tone: "attention" },
      ] },
      tone: expired || counts.blocked ? "attention" : confirmed ? "done" : "active", icon: [] },
  };
  if (terminal && (!final || confirmed)) result.terminal = terminal;
  if (terminal && !final) nextCache.nominated = terminal;
  if (confirmed) {
    const detail = expired
      ? `${counts.verified}/${fleet.targets.length} verified · final confirmation incomplete`
      : `${counts.verified}/${fleet.targets.length} verified · all evidence within 30 minutes`;
    // Chat renders only 64 characters of detail. Keep the complete target list in the quote.
    const alreadyMatching = entries.filter(({ rollout }) => rollout?.templateInitiallyMatching === "true").length;
    const quote = expired
      ? remaining.length ? `Still unverified (fleet target numbers): ${targetRanges(remaining)}.` : "Timed out before the final confirmation."
      : template ? `Ready Pods from every matching template. Already matching throughout observation: ${alreadyMatching}/${fleet.targets.length}.`
        : `Image: ${fleet.targets[0].image}`;
    result.terminalEvent = { category: "state", summary: { what: label, detail, quote, url } };
  }
  return result;
}

function fleetTitle(fleet) {
  const [first] = fleet.targets;
  const what = first.conditions ? "template" : `:${imageTag(first.image)}`;
  return `${first.deployment} ${what} · ${fleet.name ?? `${fleet.targets.length} targets`}`.slice(0, 100);
}
