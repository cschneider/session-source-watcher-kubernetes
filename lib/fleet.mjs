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
const SAMPLE_MS = 9_000;
const RESULT_RESERVE_MS = 250;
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
  if (!isFresh(entry, time) || observationFailed(entry)) return "observing";
  if (BLOCKED.has(entry.state)) return "blocked";
  if (entry.state === "verified") return "verified";
  if (entry.state === "verifying") return "ready";
  if (entry.state === "progressing") return "rolling";
  return "waiting";
}

function observationFailed(entry) {
  // Older caches used this state for both failed reads and real blockers. Re-read
  // before making a workload claim from an ambiguous cached entry.
  return entry.outcome === "failed" || entry.outcome === "partial" ||
    (entry.outcome === undefined && entry.state === "blocked-stale");
}

function evidenceAge(entry, time) {
  return entry.observedAt === undefined ? "no complete sample" : `last complete sample ${duration(time - entry.observedAt)} ago`;
}

function alert(entry, state, time, startedAt) {
  if (state === "blocked") return [entry.state, "Fleet target blocked", entry.detail];
  if (state === "observing") {
    if (observationFailed(entry)) return [`observation:${entry.detail}`, "Fleet observation incomplete", entry.detail];
    if (time - (entry.observedAt ?? startedAt) >= FRESHNESS_MS) {
      return ["stale", "Fleet observation incomplete", "No fresh target observation within 30 minutes."];
    }
  }
  if ((state === "rolling" || state === "waiting") && time - (entry.changedAt ?? startedAt) >= STALL_MS) {
    return ["stalled", "Fleet target stalled", "No rollout progress for 20 minutes."];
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
  const latestStart = deadline - SAMPLE_MS - RESULT_RESERVE_MS;
  const startSignal = AbortSignal.timeout(Math.max(0, Math.min(20_000, latestStart - Date.now())));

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
    // Defer rather than converting a truncated slot into a failed observation.
    if (signal.aborted || time() >= expiresAt || Date.now() >= latestStart ||
        attempted >= BATCH_SIZE || limit - calls < MIN_SAMPLE_CALLS) break;
    const target = fleet.targets[index];
    if (cooldowns.get(target.budgetKey) > time()) {
      if (final && index === order[0]) break;
      continue;
    }
    attempted++;
    const previous = entries[index];
    let attemptedAt = time();
    const history = previous.rollout ?? {};
    let sample;
    let client;
    let read;
    try {
      read = await budget.run(target.budgetKey, signal, async (beforeRequest) => {
        const wallTime = Date.now();
        attemptedAt = time();
        if (wallTime >= latestStart || attemptedAt >= expiresAt) return;
        sample = isFresh(previous, attemptedAt) ? history : interruptedSample(history);
        const sampleDeadline = wallTime + SAMPLE_MS;
        const sampleSignal = AbortSignal.any([signal, AbortSignal.timeout(SAMPLE_MS)]);
        const profile = await pinnedProfile(target, { deadline: sampleDeadline, signal: sampleSignal });
        client = createClient(profile, target.namespace, { deadline: sampleDeadline, signal: sampleSignal, allowance: limit - calls, beforeRequest });
        const observation = await observeRollout(client, target, sample, sample.nominated === "true");
        if (sampleSignal.aborted || Date.now() >= sampleDeadline) {
          throw new KubernetesError("network", "Kubernetes sample deadline reached.");
        }
        return observation;
      }, { startSignal });
      // The origin was still busy at the admission cutoff. Leave the target in its
      // collection/sweep order (and never skip the oldest target in a final read).
      if (!read) break;
    } catch (error) {
      if (!(error instanceof KubernetesError)) throw error;
      if (error.kind === "rate-limit") cooldowns.set(target.budgetKey, time() + (error.retryAfterS ?? 60) * 1000);
      read = { state: "blocked-stale", detail: error.message, cache: interruptedSample(history), outcome: "failed" };
    }
    calls += client?.calls ?? 0;
    const { state, detail } = read;
    const changed = state !== previous.state || read.outcome !== previous.outcome || detail !== previous.detail ||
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
      outcome: read.outcome,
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
  const counts = { verified: 0, ready: 0, rolling: 0, waiting: 0, blocked: 0, observing: 0 };
  const remaining = [];
  const attention = [];
  const items = [];
  const nextCache = { startedAt: String(startedAt) };
  for (const [index, entry] of entries.entries()) {
    const state = bucket(entry, finishedAt);
    counts[state]++;
    if (state !== "verified") remaining.push(index + 1);
    const [problem, what, detail] = alert(entry, state, finishedAt, startedAt);
    const reason = problem === "blocked-stale" ? detail : problem;
    const cooldown = cooldowns.get(fleet.targets[index].budgetKey);
    const retry = finishedAt >= expiresAt ? "fleet timed out"
      : cooldown > finishedAt ? `retry in ${duration(cooldown - finishedAt)}` : "retry pending";
    const coverage = `${retry}; ${evidenceAge(entry, finishedAt)}`;
    if (problem) {
      const context = fleet.targets[index].context.slice(0, 40);
      attention.push(state === "observing" ? `#${index + 1} ${context} (${coverage}: ${detail})`
        : `${context} (${entry.problem ?? detail}, ${duration(finishedAt - (entry.changedAt ?? startedAt))})`);
    }
    if (problem && continuing && entry.notice?.problem !== reason) {
      entry.notice = { problem: reason, since: finishedAt };
      items.push({
        key: `target-${index + 1}`, category: "state", projection: entry.notice, transitionFields: ["problem", "since"],
        summary: { what, detail: `#${index + 1} ${targetName(fleet.targets[index])}`,
          quote: state === "observing" ? `${detail} ${coverage}.` : detail, url },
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
  const summary = `${counts.verified}/${total} verified · ${counts.ready} ready, awaiting confirmation · ${counts.rolling} updating · ${counts.waiting} not applied yet · ${counts.blocked} stuck · ${counts.observing} observing`;
  const label = confirmed && expired ? "Fleet expired" : confirmed ? "Fleet verified"
    : counts.blocked ? `${counts.blocked} stuck` : counts.waiting === total ? "Not applied yet"
    : counts.observing === total ? "Observing fleet" : counts.ready + counts.verified === total ? "Confirming fleet" : "Rolling out";
  const elapsed = finishedAt - startedAt;
  const left = counts.verified >= 3 && counts.verified < total ? ` · ~${duration(elapsed / counts.verified * (total - counts.verified))} left` : "";
  const fleetDetail = (attention.length ? `Needs attention: ${attention.slice(0, 5).join("; ")}`
    : `${fleet.targets[0].namespace} · ${duration(elapsed)} so far${left}`).slice(0, 200);
  const result = {
    units: { [FLEET_UNIT]: { outcome: "delta", cursor: String(finishedAt), items } }, cache: nextCache, calls,
    nextDueS: { [FLEET_UNIT]: 10 },
    status: { state: "fleet-rollout", label, summary, turn: "none", urgency: "passive",
      title: fleetTitle(fleet),
      detail: fleetDetail,
      progress: { done: counts.verified, total, segments: [
        { label: "verified", count: counts.verified, tone: "done" },
        { label: "ready to confirm", count: counts.ready, tone: "active" },
        { label: "updating", count: counts.rolling, tone: "active" },
        { label: "not applied yet", count: counts.waiting, tone: "draft" },
        { label: "stuck", count: counts.blocked, tone: "attention" },
        { label: "observing", count: counts.observing, tone: "draft" },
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
