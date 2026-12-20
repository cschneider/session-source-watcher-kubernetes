// SPDX-License-Identifier: Apache-2.0
import { randomUUID } from "node:crypto";
import { createClient, MAX_CALLS } from "./client.mjs";
import { FLEET_UNIT, targetName } from "./fleet-registration.mjs";
import { KubernetesError } from "./profile.mjs";
import { MAX_ACTIVE_SAMPLES } from "./endpoint-budget.mjs";
import { imageTag, interruptedSample, observeDeployment, observeRollout } from "./rollout.mjs";
import { pinnedProfile } from "./targets.mjs";
import { duration } from "./view.mjs";

export const FRESHNESS_MS = 30 * 60_000;
const REFRESH_MS = FRESHNESS_MS / 2;
const STALL_MS = 20 * 60_000;
const SAMPLE_MS = 9_000;
const RESULT_RESERVE_MS = 250;
const BATCH_SIZE = 3;
const MIN_SAMPLE_CALLS = 4; // Deployment, ReplicaSets, Pods, Deployment.
const POLL_S = 10;
const MAX_RETRY_S = 120;
const BLOCKED = new Set(["paused", "blocked-stale", "superseded"]);

function parse(value) {
  try { return value ? JSON.parse(value) : undefined; } catch { return undefined; }
}

function isFresh(entry, time) {
  return entry.observedAt <= time && time - entry.observedAt <= FRESHNESS_MS;
}

function bucket(entry, time) {
  if (!isFresh(entry, time) || observationFailed(entry)) return "observing";
  if (BLOCKED.has(entry.state)) return "blocked";
  if (entry.state === "verified") return "verified";
  if (entry.state === "verifying") return "ready";
  if (entry.state === "progressing") return "rolling";
  return "waiting";
}

function collectionPriority(entry, now) {
  if (now - (entry.attemptedAt ?? -Infinity) >= REFRESH_MS) return 0;
  return isFresh(entry, now) && now - entry.observedAt < REFRESH_MS ? 2 : 1;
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

// Prefer one candidate per origin before spending more of the allowance on that
// origin. Within an origin, keep the evidence order and let the ledger serialize.
function deploymentBatch(pending, targets, eligible, budget, limit) {
  const counts = new Map();
  return pending.filter(eligible).map((index) => {
    const key = targets[index].budgetKey;
    const place = counts.get(key) ?? 0;
    counts.set(key, place + 1);
    return { index, place, busy: budget.isBusy(key) };
  }).sort((a, b) => a.place - b.place || a.busy - b.busy)
    .slice(0, Math.min(MAX_ACTIVE_SAMPLES, limit)).map(({ index }) => index);
}

export async function readFleet(fleet, params, budget, signal, url) {
  const { cache = {}, deadline, startedAt, now, final = false } = params;
  const start = performance.now();
  // The host's timestamp precedes slot admission. Include that queue delay when
  // checking freshness, and keep elapsed time monotonic within the read.
  const admittedAt = Math.max(now, Date.now());
  const time = () => admittedAt + Math.floor(performance.now() - start);
  const expiresAt = startedAt + fleet.timeoutS * 1000;
  const continuing = cache.startedAt === String(startedAt);
  const template = Boolean(fleet.targets[0].conditions);
  const sameEvidence = continuing && (template || cache.evidence === "deployment-v1");
  const entries = fleet.targets.map((_, index) => sameEvidence ? parse(cache[`t${index}`]) ?? {} : {});
  const cooldowns = new Map(fleet.targets.map(({ budgetKey }) => [budgetKey, continuing ? Number(cache[`cooldown:${budgetKey}`]) : 0]));
  let sweep = sameEvidence ? cache.sweep : undefined;
  let sweepFailed = false;
  const limit = Math.min(params.callAllowance ?? MAX_CALLS, MAX_CALLS);
  let calls = 0;
  let refreshedOldest = false;
  const latestStart = deadline - SAMPLE_MS - RESULT_RESERVE_MS;
  const startSignal = AbortSignal.timeout(Math.max(0, Math.min(20_000, latestStart - Date.now())));

  // A nominated member can sit out ordinary collection until it needs refreshing.
  // Every member is still read again in the sweep; the terminal RPC must start
  // with the oldest evidence, even when its origin is busy.
  const pending = entries.map((_, index) => index).filter((index) => {
    const entry = entries[index];
    if (final) return true;
    if (sweep) return entry.sweep !== sweep;
    return entry.rollout?.nominated !== "true" || !isFresh(entry, admittedAt) || admittedAt - entry.observedAt >= REFRESH_MS;
  }).sort((a, b) => final || sweep
    ? (entries[a].observedAt ?? -1) - (entries[b].observedAt ?? -1)
    : collectionPriority(entries[a], admittedAt) - collectionPriority(entries[b], admittedAt) ||
      (entries[a].attemptedAt ?? -1) - (entries[b].attemptedAt ?? -1));
  const oldest = pending[0];
  const canStart = () => !signal.aborted && time() < expiresAt && Date.now() < latestStart;
  const eligible = (index, currentTime = time()) =>
    !(cooldowns.get(fleet.targets[index].budgetKey) > currentTime || entries[index].retryAt > currentTime);
  async function sampleTarget(index, allowance) {
    const target = fleet.targets[index];
    const previous = entries[index];
    let attemptedAt = time();
    const history = previous.rollout ?? {};
    let sample;
    let client;
    let read;
    let rateLimited = false;
    try {
      read = await budget.run(target.budgetKey, signal, async (beforeRequest) => {
        const wallTime = Date.now();
        attemptedAt = time();
        if (wallTime >= latestStart || attemptedAt >= expiresAt) return;
        sample = isFresh(previous, attemptedAt) ? history : interruptedSample(history);
        const sampleDeadline = wallTime + SAMPLE_MS;
        const sampleSignal = AbortSignal.any([signal, AbortSignal.timeout(SAMPLE_MS)]);
        const profile = await pinnedProfile(target, { deadline: sampleDeadline, signal: sampleSignal });
        client = createClient(profile, target.namespace, { deadline: sampleDeadline, signal: sampleSignal, allowance, beforeRequest });
        const observe = template ? observeRollout : observeDeployment;
        const observation = await observe(client, target, sample, sample.nominated === "true");
        if (sampleSignal.aborted || Date.now() >= sampleDeadline) {
          throw new KubernetesError("network", "Kubernetes sample deadline reached.");
        }
        return observation;
      }, { startSignal });
      // An admission cutoff leaves unobserved evidence unchanged.
      if (!read) return false;
    } catch (error) {
      if (!(error instanceof KubernetesError)) throw error;
      rateLimited = error.kind === "rate-limit";
      if (rateLimited) cooldowns.set(target.budgetKey, Math.max(cooldowns.get(target.budgetKey) || 0,
        time() + (error.retryAfterS ?? 60) * 1000));
      read = { state: "blocked-stale", detail: error.message, cache: interruptedSample(history), outcome: "failed" };
    }
    calls += client?.calls ?? 0;
    const { state, detail } = read;
    // Rate limits already have an origin-wide retry time. Other incomplete samples
    // back off individually, so a failed Deployment cannot throttle its neighbors.
    const retryS = read.outcome === "full" || rateLimited ? undefined
      : Math.min(MAX_RETRY_S, (previous.retryS ?? POLL_S / 2) * 2);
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
      retryS,
      retryAt: retryS === undefined ? undefined : attemptedAt + retryS * 1000,
      problem: read.facts?.problem,
      rollout: state === "verified" ? { ...sample, ...read.cache } : read.cache,
    };
    if (sweep && !final) {
      entries[index].sweep = state === "verified" ? sweep : undefined;
      if (state !== "verified") sweepFailed = true;
    }
    if (final && index === oldest) refreshedOldest = state === "verified";
    return true;
  }

  if (!template && canStart() && limit >= 1) {
    const batch = final ? (oldest !== undefined && eligible(oldest) ? [oldest] : [])
      : deploymentBatch(pending, fleet.targets, (index) => eligible(index, admittedAt), budget, limit);
    // Reserve one call per target up front. Wait for every admitted target even
    // on an unexpected error, so no work can outlive the returned accounting.
    const results = await Promise.allSettled(batch.map((index) => sampleTarget(index, 1)));
    const failure = results.find(({ status }) => status === "rejected");
    if (failure) throw failure.reason;
  } else if (template) {
    let attempted = 0;
    while (pending.length && canStart() && attempted < BATCH_SIZE && limit - calls >= MIN_SAMPLE_CALLS) {
      const currentTime = time();
      const allowed = (index) => eligible(index, currentTime);
      const first = final ? pending[0] : pending.find(allowed);
      if (first === undefined) break;
      if (!allowed(first)) {
        if (first === oldest) break;
        pending.shift();
        continue;
      }
      const waitedLong = currentTime - (entries[first].attemptedAt ?? startedAt) >= REFRESH_MS;
      const index = final || (attempted > 0 && waitedLong) ? first
        : pending.find((i) => allowed(i) && !budget.isBusy(fleet.targets[i].budgetKey)) ?? first;
      pending.splice(pending.indexOf(index), 1);
      attempted++;
      if (!await sampleTarget(index, limit - calls)) break;
    }
  }

  const finishedAt = time();
  const counts = { verified: 0, ready: 0, rolling: 0, waiting: 0, blocked: 0, observing: 0 };
  const remaining = [];
  const ready = [];
  const attention = [];
  const items = [];
  const nextCache = { startedAt: String(startedAt), ...(!template && { evidence: "deployment-v1" }) };
  for (const [index, entry] of entries.entries()) {
    const state = bucket(entry, finishedAt);
    counts[state]++;
    if (state !== "verified") remaining.push(index + 1);
    if (state === "ready") ready.push(index + 1);
    const [problem, what, detail] = alert(entry, state, finishedAt, startedAt);
    const reason = problem === "blocked-stale" ? detail : problem;
    const cooldown = Math.max(cooldowns.get(fleet.targets[index].budgetKey) || 0, entry.retryAt ?? 0);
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
  } else if (candidatesFresh && !sweep && !final) {
    sweep = randomUUID();
  }
  if (sweep) nextCache.sweep = sweep;
  const expired = finishedAt >= expiresAt;
  const verified = !remaining.length && sweep && entries.every((entry) => entry.sweep === sweep);
  const terminal = expired ? "fleet-expired" : verified && (!final || refreshedOldest) ? "verified" : undefined;
  const confirmed = final && terminal && terminal === cache.nominated;
  const total = fleet.targets.length;
  const readyTotal = counts.ready + counts.verified;
  const summary = template
    ? `${counts.verified}/${total} verified · ${counts.ready} ready, awaiting confirmation · ${counts.rolling} updating · ${counts.waiting} not applied yet · ${counts.blocked} stuck · ${counts.observing} observing`
    : `Deployment-level · ${counts.verified}/${total} verified · ${counts.ready} ready · ${counts.rolling} updating · ${counts.waiting} waiting · ${counts.blocked} stuck · ${counts.observing} observing`;
  const label = confirmed && expired ? "Fleet expired" : confirmed ? (template ? "Fleet verified" : "Fleet verified (Deployment-level)")
    : counts.blocked ? `${counts.blocked} stuck` : counts.waiting === total ? "Not applied yet"
    : counts.observing === total ? "Observing fleet" : readyTotal === total ? "Confirming fleet" : "Rolling out";
  const elapsed = finishedAt - startedAt;
  const left = counts.verified >= 3 && counts.verified < total ? ` · ~${duration(elapsed / counts.verified * (total - counts.verified))} left` : "";
  const fleetDetail = (attention.length ? `Needs attention: ${attention.slice(0, 5).join("; ")}`
    : `${fleet.targets[0].namespace} · ${duration(elapsed)} so far${left}`).slice(0, 200);
  const result = {
    units: { [FLEET_UNIT]: { outcome: "delta", cursor: String(finishedAt), items } }, cache: nextCache, calls,
    nextDueS: { [FLEET_UNIT]: POLL_S },
    status: { state: "fleet-rollout", label, summary, turn: "none", urgency: "passive",
      title: fleetTitle(fleet),
      detail: fleetDetail,
       progress: { done: readyTotal, total, segments: [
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
    const unfinished = remaining.length ? `Still unverified (fleet target numbers): ${targetRanges(remaining)}.`
      : "Timed out before the final confirmation.";
    const quote = expired
      ? unfinished + (ready.length ? ` Ready, awaiting confirmation: ${targetRanges(ready)}.` : "")
      : template ? `Ready Pods from every matching template. Already matching throughout observation: ${alreadyMatching}/${fleet.targets.length}.`
        : `Deployment convergence only; running Pod images were not inspected. Desired image: ${fleet.targets[0].image}`;
    result.terminalEvent = { category: "state", summary: { what: label, detail, quote, url } };
  }
  return result;
}

function fleetTitle(fleet) {
  const [first] = fleet.targets;
  const what = first.conditions ? "template" : `:${imageTag(first.image)}`;
  return `${first.deployment} ${what} · ${fleet.name ?? `${fleet.targets.length} targets`}`.slice(0, 100);
}
