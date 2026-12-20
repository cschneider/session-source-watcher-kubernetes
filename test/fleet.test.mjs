// SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import test from "node:test";
import { endpointBudget, MAX_ACTIVE_SAMPLES } from "../lib/endpoint-budget.mjs";
import { FRESHNESS_MS, readFleet } from "../lib/fleet.mjs";
import { fleetId, loadFleet, registerFleet } from "../lib/fleet-registration.mjs";
import { KubernetesError } from "../lib/profile.mjs";
import { fakeApi } from "./fake-api.mjs";
import { fleetMembers } from "./fleet-fixture.mjs";
import { conditions, setTemplate } from "./template-fixture.mjs";

const signal = new AbortController().signal;

function assertCounts(result, total, expected) {
  const { progress, summary } = result.status;
  const counts = progress.segments.map(({ count }) => count);
  const [verified, ready, updating, waiting, stuck, observing] = counts;
  assert.equal(progress.total, total);
  assert.equal(progress.done, ready + verified);
  assert.equal(counts.reduce((sum, count) => sum + count, 0), total);
  assert.equal(summary, result.cache.evidence === "deployment-v1"
    ? `Deployment-level · ${verified}/${total} verified · ${ready} ready · ${updating} updating · ${waiting} waiting · ${stuck} stuck · ${observing} observing`
    : `${verified}/${total} verified · ${ready} ready, awaiting confirmation · ${updating} updating · ${waiting} not applied yet · ${stuck} stuck · ${observing} observing`);
  if (expected) assert.deepEqual(counts, expected);
}

async function enroll(api, targets, timeout) {
  const file = join(api.dir, "fleet.json");
  await writeFile(file, JSON.stringify(targets), { mode: 0o600 });
  const url = await registerFleet(api.state, file, api.target.image, timeout);
  return { url, fleet: await loadFleet(api.state, fleetId(url)), cache: {} };
}

test("an image fleet reads only the Deployment, with strict convergence and fresh evidence after upgrade", async (t) => {
  const api = await fakeApi();
  t.after(api.close);
  const [member] = fleetMembers(api, 1).values();
  const original = structuredClone(member.current);
  const { fleet, url } = await enroll(api, [member.target]);
  const budget = endpointBudget(api.state);
  const startedAt = Date.now();
  const read = (cache = {}, final = false) => {
    const now = Date.now();
    return readFleet(fleet, { cache, final, startedAt, now, deadline: now + 20_000, callAllowance: 1 }, budget, signal, url);
  };
  api.calls.length = 0;
  for (const field of ["observedGeneration", "replicas", "updatedReplicas", "readyReplicas", "availableReplicas"]) {
    for (const value of [undefined, 1, 3]) {
      member.current.status = { ...original.status, [field]: value };
      const result = await read();
      assert.equal(result.calls, 1);
      assert.equal(JSON.parse(result.cache.t0).state, "progressing", `${field} = ${value}`);
    }
  }
  member.current = structuredClone(original);
  member.current.spec.template.spec.containers[0].image = `${original.spec.template.spec.containers[0].image}-different`;
  assert.equal(JSON.parse((await read()).cache.t0).state, "waiting-for-image");
  member.current = original;
  const first = await read();
  assertCounts(first, 1, [0, 1, 0, 0, 0, 0]);
  assert.equal(first.status.label, "Confirming fleet");
  assert.equal(first.terminal, undefined);
  const second = await read(first.cache);
  assert.ok(second.cache.sweep);
  const swept = await read(second.cache);
  assert.equal(swept.terminal, "verified");
  const { evidence, ...legacyCache } = swept.cache;
  const upgrade = await read(legacyCache, true);
  assert.equal(upgrade.terminalEvent, undefined);
  assert.equal(upgrade.cache.sweep, undefined);
  assert.equal(JSON.parse(upgrade.cache.t0).rollout.nominated, undefined);
  const confirmed = await read(swept.cache, true);
  assert.equal(confirmed.calls, 1);
  assert.match(confirmed.terminalEvent.summary.what, /Deployment-level/);
  assert.match(confirmed.terminalEvent.summary.quote, /running Pod images were not inspected/);
  assert.ok(api.calls.every(({ path }) => path.endsWith(`/deployments/${member.target.deployment}`)));
});

test("the concurrency ceiling is shared across origins and waiting checks release their slots", async (t) => {
  const api = await fakeApi();
  t.after(api.close);
  const budget = endpointBudget(api.state);
  const full = Promise.withResolvers();
  const release = Promise.withResolvers();
  let running = 0;
  let peak = 0;
  const checks = Array.from({ length: 14 }, (_, index) => budget.run(`k8s:${String(index).padStart(64, "0")}`, signal, async () => {
    peak = Math.max(peak, ++running);
    if (running === MAX_ACTIVE_SAMPLES) full.resolve();
    await release.promise;
    running--;
  }));
  await full.promise;
  const cutoff = new AbortController();
  const deferred = budget.run(`k8s:${"f".repeat(64)}`, signal, () => assert.fail("cancelled slot waiter ran"), { startSignal: cutoff.signal });
  cutoff.abort();
  assert.equal(await deferred, undefined);
  release.resolve();
  await Promise.all(checks);
  assert.equal(peak, 10);
  assert.equal(running, 0);
});

test("79 fixed targets, duplicate inputs, concurrent fleets, cooldown and reversion in the final pass", async (t) => {
  const first = await fakeApi();
  t.after(() => first.close());
  const second = await fakeApi();
  t.after(() => second.close());
  const a = fleetMembers(first, 40);
  const b = fleetMembers(second, 39, 40);
  const members = [...a.values(), ...b.values()];
  const input = members.map(({ target }) => target);
  const big = await enroll(first, [...input, input[0], input[50]]);
  assert.equal(first.calls.length + second.calls.length, 79, "duplicates cost no registration calls");
  assert.equal((await enroll(first, input.toReversed())).url, big.url, "order and duplicates do not change the immutable locator");
  const small = await enroll(first, [input[4], input[8], input[9], input[44], input[48]]);
  assert.equal(big.fleet.targets.length, 79);
  assert.equal(new Set(big.fleet.targets.map(({ namespace }) => namespace)).size, 4);
  assert.equal(new Set(big.fleet.targets.map(({ budgetKey }) => budgetKey)).size, 2);

  let now = Date.now();
  const startedAt = now;
  let budget = endpointBudget(first.state, { now: () => now });
  const read = async (watch, final = false, allowance = 12) => {
    // An immediate final RPC still starts after the preceding batch finishes.
    const readAt = Math.max(now, watch.finishedAt ?? startedAt);
    const result = await readFleet(watch.fleet, { cache: watch.cache, startedAt, now: readAt, final, deadline: Date.now() + 20_000,
      callAllowance: allowance }, budget, signal, watch.url);
    watch.cache = result.cache;
    watch.finishedAt = Number(result.units.fleet.cursor);
    assert.ok(result.calls <= allowance);
    assertCounts(result, watch.fleet.targets.length);
    return result;
  };
  for (const member of a.values()) member.error = { status: 429, headers: { "retry-after": "60" }, body: {}, delay: 80 };
  first.calls.length = second.calls.length = 0;
  const firstResults = await Promise.all([read(big), read(small)]);
  assert.equal(first.calls.length, 1, "same-origin requests from both fleets respect Retry-After");
  assert.ok(second.calls.length > 0, "an unrelated origin keeps making progress");
  assert.equal(firstResults.reduce((sum, result) => sum + result.calls, 0), first.calls.length + second.calls.length);
  budget = endpointBudget(first.state, { now: () => now }); // restart the plugin scheduler and its queues
  for (const member of a.values()) member.error = undefined;
  now += 10_000;
  const afterRestart = await read(big);
  assert.equal(first.calls.length, 1, "throttling survives restart");
  assert.ok(afterRestart.units.fleet.items.some(({ summary }) => /rate limited|cooling down/.test(summary.quote)));
  assert.doesNotMatch(afterRestart.status.summary, /79\/79 verified/);
  now += 60_000;

  let completeSmall = false;
  for (let round = 0; round < 90 && !big.cache.sweep; round++) {
    const results = await Promise.all([read(big), ...(!completeSmall ? [read(small)] : [])]);
    assert.equal(results[0].terminal, undefined, "no completion before the entire fleet has a candidate");
    if (results[1]?.terminal) {
      const final = await read(small, true);
      assert.equal(final.terminal, "verified");
      assert.match(final.terminalEvent.summary.detail, /5\/5 verified/);
      completeSmall = true;
    }
    now += 10_000;
  }
  assert.ok(completeSmall && big.cache.sweep, "the small fleet completes without waiting for the big fleet");
  const oldSweep = big.cache.sweep;
  const order = big.fleet.targets.map((_, index) => index).sort((x, y) =>
    JSON.parse(big.cache[`t${x}`]).observedAt - JSON.parse(big.cache[`t${y}`]).observedAt);
  const early = order[0];
  await read(big);
  assert.equal(JSON.parse(big.cache[`t${early}`]).sweep, oldSweep, "oldest eligible evidence is refreshed first");
  const regressingIndex = order.find((index) => JSON.parse(big.cache[`t${index}`]).sweep !== oldSweep);
  const regressing = big.fleet.targets[regressingIndex];
  const member = (a.get(regressing.deployment) ?? b.get(regressing.deployment));
  const before = structuredClone(member.current);
  member.current.metadata.generation++;
  member.current.spec.template.spec.containers[0].image = "example.invalid/web:reverted";
  for (let round = 0; round < 30 && big.cache.sweep === oldSweep; round++) {
    now += 10_000;
    const result = await read(big);
    assert.equal(result.terminal, undefined, "a fleet pass may not finish with a reverting member");
  }
  assert.notEqual(big.cache.sweep, oldSweep);
  assert.equal(JSON.parse(big.cache[`t${regressingIndex}`]).state, "superseded");

  member.current = before;
  let result;
  for (let round = 0; round < 180 && !result?.terminal; round++) {
    now += 10_000;
    result = await read(big);
  }
  assert.equal(result?.terminal, "verified");
  assert.equal(result.terminalEvent, undefined);
  const denied = await read(big, true, 0);
  assert.equal(denied.terminalEvent, undefined, "cached success cannot replace reads in terminal RPC");
  const renominated = await read(big);
  assert.equal(renominated.terminal, "verified", "a normal read must nominate the fleet again after a denied final read");
  const confirmed = await read(big, true);
  assert.equal(confirmed.terminal, "verified");
  assert.match(confirmed.terminalEvent?.summary.detail ?? "", /79\/79 verified/);
  const index = big.fleet.targets.findIndex(({ deployment }) => deployment === regressing.deployment);
  assert.equal(JSON.parse(big.cache[`t${index}`]).state, "verified");
  for (const api of [first, second]) {
    assert.ok(api.calls.length <= 600, "per-origin quota covers all namespaces and both fleets");
    assert.ok(api.calls.every(({ method }) => method === "GET"));
    assert.equal(api.peakRequests, 1, "concurrent fleet reads serialize kubectl requests to the same API origin");
  }
});

test("endpoint quotas are shared fairly, remain charged on restart, and do not limit other origins", async (t) => {
  const api = await fakeApi();
  t.after(() => api.close());
  let now = Date.now();
  const options = { now: () => now, limit: 3 };
  const budget = endpointBudget(api.state, options);
  const endpoint = "k8s:" + "a".repeat(64);
  const other = "k8s:" + "b".repeat(64);
  const order = [];
  const read = (ledger, key, name) => ledger.run(key, signal, async (charge) => {
    await charge();
    order.push(name);
  });
  await Promise.all([read(budget, endpoint, "a1"), read(budget, endpoint, "b1"), read(budget, endpoint, "a2")]);
  assert.deepEqual(order, ["a1", "b1", "a2"]);
  const restarted = endpointBudget(api.state, options);
  await assert.rejects(read(restarted, endpoint, "b2"), { kind: "rate-limit", retryAfterS: 3600 });
  await read(restarted, other, "other");
  now += 3_600_000;
  await assert.rejects(restarted.run(endpoint, signal, async (charge) => {
    await charge();
    throw new KubernetesError("rate-limit", "Throttled", 33);
  }), { kind: "rate-limit", retryAfterS: 33 });
  const afterThrottle = endpointBudget(api.state, options);
  await assert.rejects(read(afterThrottle, endpoint, "again"), { kind: "rate-limit", retryAfterS: 33 });
  now += 33_000;
  await read(afterThrottle, endpoint, "b2");
});

test("throttling during optional Pod diagnosis also cools down the origin", async (t) => {
  const api = await fakeApi();
  t.after(api.close);
  const members = fleetMembers(api, 2);
  const [rolling] = members.values();
  rolling.current.status.availableReplicas = 1;
  const respond = api.respond;
  api.respond = (call) => call.path.endsWith("/pods") ? { status: 429, headers: { "retry-after": "60" } } : respond(call);
  for (const member of members.values()) setTemplate(member);
  const path = join(api.dir, "template-fleet.json");
  await writeFile(path, JSON.stringify([...members.values()].map(({ target: { kubeconfig, context, namespace, deployment } }) =>
    ({ kubeconfig, context, namespace, deployment }))), { mode: 0o600 });
  const url = await registerFleet(api.state, path, undefined, undefined, conditions);
  const fleet = await loadFleet(api.state, fleetId(url));
  api.calls.length = 0;
  const now = Date.now();
  const result = await readFleet(fleet, { startedAt: now, now, deadline: now + 20_000 }, endpointBudget(api.state), signal, url);
  assert.equal(result.calls, 2);
  assert.equal(api.calls.length, 2, "the second target is not queried after Retry-After");
  assert.equal(result.terminal, undefined);
});

test("an origin queue cutoff defers a waiting sample without interrupting active work", async (t) => {
  const api = await fakeApi();
  t.after(api.close);
  const budget = endpointBudget(api.state);
  const key = "k8s:" + "a".repeat(64);
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const active = budget.run(key, signal, async (charge) => {
    started.resolve();
    await release.promise;
    await charge();
    return "complete";
  });
  await started.promise;
  const admission = new AbortController();
  const deferred = budget.run(key, signal, () => assert.fail("deferred work must not start"), { startSignal: admission.signal });
  let nextStarted = false;
  const next = budget.run(key, signal, () => { nextStarted = true; });
  admission.abort();
  assert.equal(await deferred, undefined);
  assert.equal(nextStarted, false, "deferral does not let the next sample bypass the active one");
  release.resolve();
  assert.equal(await active, "complete");
  await next;
  assert.equal(nextStarted, true);
});

test("a busy first origin cannot spend the admission window of an independent target", async (t) => {
  const first = await fakeApi();
  const second = await fakeApi();
  t.after(first.close);
  t.after(second.close);
  const [a] = fleetMembers(first, 1).values();
  const [b] = fleetMembers(second, 1, 1).values();
  const { fleet, url } = await enroll(first, [a.target, b.target]);
  const blocked = fleet.targets[0];
  assert.equal(blocked.deployment, a.target.deployment);
  const budget = endpointBudget(first.state);
  const entered = Promise.withResolvers();
  const released = Promise.withResolvers();
  const active = budget.run(blocked.budgetKey, signal, async () => {
    entered.resolve();
    await released.promise;
  });
  await entered.promise;
  try {
    const now = Date.now();
    const result = await readFleet(fleet, { startedAt: now, now, deadline: now + 10_750 }, budget, signal, url);
    assert.equal(result.calls, 1);
    assert.equal(result.cache.t0, undefined, "admission deferral does not record an attempted sample");
    assert.equal(JSON.parse(result.cache.t1).state, "verifying");
    assert.equal(result.terminal, undefined);
  } finally {
    released.resolve();
    await active;
  }

  const startedAt = Date.now();
  let cache = {};
  const read = async (final = false, windowMs = 20_000) => {
    const now = Date.now();
    const result = await readFleet(fleet, { cache, startedAt, now, final, deadline: now + windowMs }, budget, signal, url);
    cache = result.cache;
    return result;
  };
  await read();
  await read();
  assert.equal((await read()).terminal, "verified");
  const oldest = JSON.parse(cache.t0).observedAt <= JSON.parse(cache.t1).observedAt ? 0 : 1;
  const finalEntered = Promise.withResolvers();
  const finalReleased = Promise.withResolvers();
  const held = budget.run(fleet.targets[oldest].budgetKey, signal, async () => {
    finalEntered.resolve();
    await finalReleased.promise;
  });
  await finalEntered.promise;
  try {
    const deferred = await read(true, 9_750);
    assert.equal(deferred.calls, 0, "an independent target cannot substitute for the oldest in the terminal read");
    assert.equal(deferred.terminalEvent, undefined);
  } finally {
    finalReleased.resolve();
    await held;
  }
  assert.equal((await read()).terminal, "verified");
  assert.equal((await read(true)).terminal, "verified");
});

test("ordinary collection favors expiring evidence and gives long-waiting members a turn", async (t) => {
  const api = await fakeApi();
  t.after(api.close);
  const members = fleetMembers(api, 4);
  const { fleet, url } = await enroll(api, [...members.values()].map(({ target }) => target));
  const now = Date.now();
  const startedAt = now - FRESHNESS_MS;
  const budget = endpointBudget(api.state);
  const cache = { startedAt: String(startedAt), evidence: "deployment-v1" };
  const set = (index, attemptedAgo, observedAgo) => {
    cache[`t${index}`] = JSON.stringify({ state: "progressing", attemptedAt: now - attemptedAgo, observedAt: now - observedAgo });
  };
  set(0, 60_000, 60_000);
  set(1, 10_000, FRESHNESS_MS - 1000);
  set(2, 20_000, 20_000);
  set(3, 10_000, 10_000);
  const read = () => readFleet(fleet, { cache, startedAt, now, deadline: Date.now() + 20_000, callAllowance: 1 }, budget, signal, url);
  const urgent = await read();
  assert.equal(urgent.calls, 1);
  assert.equal(JSON.parse(urgent.cache.t1).state, "verifying");
  set(0, FRESHNESS_MS / 2 + 1000, 60_000);
  const fairness = await read();
  assert.equal(fairness.calls, 1);
  assert.equal(JSON.parse(fairness.cache.t0).state, "verifying");
});

test("stale and unreadable targets remain in the denominator; expiry lists the unfinished targets", async (t) => {
  const api = await fakeApi();
  t.after(() => api.close());
  const members = fleetMembers(api, 2);
  const watch = await enroll(api, [...members.values()].map(({ target }) => target), 3600);
  const startedAt = Date.now();
  let now = startedAt;
  const budget = endpointBudget(api.state, { now: () => now });
  const read = async (final = false, callAllowance = 12) => {
    const result = await readFleet(watch.fleet, { cache: watch.cache, startedAt, now, final, callAllowance,
      deadline: Date.now() + 20_000 }, budget, signal, watch.url);
    watch.cache = result.cache;
    return result;
  };
  const failing = members.get("web-001");
  failing.current.spec.template.spec.containers[0].image = "example.invalid/web:before";
  await read();
  now = Math.max(JSON.parse(watch.cache.t0).changedAt, JSON.parse(watch.cache.t1).changedAt) + 20 * 60_000;
  const stalled = await read();
  assertCounts(stalled, 2, [0, 1, 0, 1, 0, 0]);
  assert.equal(stalled.units.fleet.items.filter(({ summary }) => summary.what === "Fleet target stalled").length, 1);
  now += 10_000;
  failing.error = { status: 403, body: {} };
  const unreadable = await read();
  assertCounts(unreadable, 2, [0, 1, 0, 0, 0, 1]);
  assert.equal(unreadable.units.fleet.items[0].summary.what, "Fleet observation incomplete");
  assert.match(unreadable.units.fleet.items[0].summary.quote, /RBAC denied.*retry in .*; last complete sample/);
  const firstRetry = JSON.parse(watch.cache.t1).retryAt;
  const afterFailure = api.calls.length;
  now = firstRetry - 5000;
  assert.equal((await read()).calls, 0, "the failure is not retried before its backoff");
  assert.equal(api.calls.length, afterFailure);
  now = firstRetry + 500;
  assert.equal((await read()).units.fleet.items.length, 0, "a persistent read failure is not repeated");
  const retried = JSON.parse(watch.cache.t1);
  assert.equal(retried.retryAt - retried.attemptedAt, 20_000);
  now = retried.retryAt + 500;
  failing.error = undefined;
  failing.current.status.conditions = [{ type: "Progressing", reason: "ProgressDeadlineExceeded" }];
  const blocked = await read();
  assertCounts(blocked, 2, [0, 1, 0, 0, 1, 0]);
  assert.equal(blocked.units.fleet.items[0].summary.what, "Fleet target blocked");
  assert.match(blocked.units.fleet.items[0].summary.quote, /exceeded its progress deadline/);
  now += FRESHNESS_MS + 1000;
  const stale = await read(false, 0);
  assertCounts(stale, 2, [0, 0, 0, 0, 0, 2]);
  assert.equal(stale.terminal, undefined);
  now = startedAt + 3_600_000;
  const nominated = await read();
  assert.equal(nominated.terminal, "fleet-expired");
  assert.equal(nominated.calls, 0);
  const expired = await read(true);
  assert.equal(expired.terminal, "fleet-expired");
  assert.match(expired.terminalEvent.summary.quote, /Still unverified \(fleet target numbers\): 1–2/);
});

test("an incomplete final sample loses confirmation and recovery requires consecutive matching samples", async (t) => {
  const api = await fakeApi();
  t.after(api.close);
  const [member] = fleetMembers(api, 1).values();
  const { fleet, url } = await enroll(api, [member.target]);
  const startedAt = Date.now();
  let now = startedAt;
  let cache = {};
  const budget = endpointBudget(api.state);
  async function read({ final = false, windowMs = 20_000 } = {}) {
    now += 60_000;
    const result = await readFleet(fleet, { cache, startedAt, now, final, deadline: Date.now() + windowMs }, budget, signal, url);
    cache = result.cache;
    return result;
  }
  const entry = () => JSON.parse(cache.t0);
  const respond = api.respond;
  api.respond = () => ({ status: 503 });
  const failed = await read();
  assertCounts(failed, 1, [0, 0, 0, 0, 0, 1]);
  assert.equal(entry().outcome, "failed");
  assert.equal(entry().observedAt, undefined);
  assert.match(failed.status.detail, /retry in .*; no complete sample/);

  api.respond = respond;
  assertCounts(await read(), 1, [0, 1, 0, 0, 0, 0]);
  const sample = entry();
  const deferred = await read({ windowMs: 8_500 });
  assert.equal(deferred.calls, 0);
  assert.deepEqual(entry(), sample, "deferral does not count as a failed or fresh sample");
  assert.equal((await read()).terminal, undefined, "two matching samples only start the fleet sweep");
  assert.equal((await read()).terminal, "verified", "the complete fleet sweep nominates terminal verification");

  const lastComplete = entry().observedAt;
  api.respond = () => undefined;
  const timedOut = await read({ final: true });
  assertCounts(timedOut, 1, [0, 0, 0, 0, 0, 1]);
  assert.equal(timedOut.calls, 1, "the final check only reads the Deployment");
  assert.equal(timedOut.terminal, undefined);
  assert.equal(timedOut.terminalEvent, undefined);
  assert.equal(cache.sweep, undefined);
  assert.equal(entry().observedAt, lastComplete);
  assert.equal(entry().rollout.sample, undefined);
  assert.match(timedOut.units.fleet.items[0].summary.quote, /deadline reached.*retry in .*; last complete sample 1 min ago/);

  api.respond = respond;
  const recovered = await read();
  assertCounts(recovered, 1, [0, 1, 0, 0, 0, 0]);
  assert.equal(cache.sweep, undefined, "one good sample after a timeout cannot re-use the old streak");
  assert.equal((await read()).terminal, undefined);
  assert.equal((await read()).terminal, "verified");
  const confirmed = await read({ final: true });
  assert.equal(confirmed.terminal, "verified");
  assert.match(confirmed.terminalEvent.summary.detail, /1\/1 verified/);
});

test("a nominated target sits out collection until it ages, but not the complete sweep", async (t) => {
  const api = await fakeApi();
  t.after(api.close);
  const members = fleetMembers(api, 2);
  const { fleet, url } = await enroll(api, [...members.values()].map(({ target }) => target));
  const delayed = members.get("web-001");
  const ready = delayed.current.spec.template.spec.containers[0].image;
  delayed.current.spec.template.spec.containers[0].image = "example.invalid/web:before";
  const startedAt = Date.now();
  let now = startedAt;
  let cache = {};
  const budget = endpointBudget(api.state);
  async function read() {
    now += 10_000;
    const result = await readFleet(fleet, { cache, startedAt, now, deadline: Date.now() + 20_000 }, budget, signal, url);
    cache = result.cache;
    return result;
  }
  await read();
  await read();
  const readySample = cache.t0;
  assert.equal(JSON.parse(readySample).rollout.nominated, "true");
  assert.equal((await read()).calls, 1, "only the behind target is polled");
  assert.equal(cache.t0, readySample);
  now += FRESHNESS_MS;
  delayed.current.spec.template.spec.containers[0].image = ready;
  assert.equal((await read()).terminal, undefined);
  assert.equal(JSON.parse(cache.t0).rollout.nominated, undefined, "expired evidence cannot supply a consecutive sample");
  assert.equal((await read()).terminal, undefined);
  assert.ok(cache.sweep);
  const swept = await read();
  assert.equal(swept.calls, 2);
  assert.equal(swept.terminal, "verified");
  assert.equal(swept.terminalEvent, undefined);
});

test("time waiting for the host slot counts against freshness", async (t) => {
  const api = await fakeApi();
  t.after(api.close);
  const [member] = fleetMembers(api, 1).values();
  const { fleet, url } = await enroll(api, [member.target]);
  const budget = endpointBudget(api.state);
  const startedAt = Date.now() - FRESHNESS_MS - 1000;
  const initial = await readFleet(fleet, { startedAt, now: startedAt, deadline: Date.now() + 20_000 }, budget, signal, url);
  const entry = JSON.parse(initial.cache.t0);
  assert.ok(entry.rollout.sample);
  // The host captured now before queuing the read. The evidence expires in that queue.
  entry.observedAt = startedAt;
  const now = startedAt + FRESHNESS_MS - 500;
  const result = await readFleet(fleet, { startedAt, now, deadline: now + 20_000,
    cache: { ...initial.cache, t0: JSON.stringify(entry) } }, budget, signal, url);
  assert.equal(JSON.parse(result.cache.t0).rollout.nominated, undefined);
  assert.equal(result.cache.sweep, undefined);
});

test("one template fleet tracks independently converging namespaces on the same origin", async (t) => {
  const api = await fakeApi();
  t.after(api.close);
  const members = [...fleetMembers(api, 3).values()];
  const [matching, wrong, partial] = members;
  setTemplate(matching);
  setTemplate(wrong, { mountedOn: "sidecar" });
  setTemplate(partial);
  partial.pods[1].status.conditions[0].status = "False";
  const path = join(api.dir, "fleet.json");
  const entries = members.map(({ target: { kubeconfig, context, namespace, deployment } }) => ({ kubeconfig, context, namespace, deployment }));
  await writeFile(path, JSON.stringify(entries), { mode: 0o600 });
  const url = await registerFleet(api.state, path, undefined, undefined, conditions);
  const fleet = await loadFleet(api.state, fleetId(url));
  assert.equal(new Set(fleet.targets.map(({ namespace }) => namespace)).size, 3);
  assert.equal(new Set(fleet.targets.map(({ budgetKey }) => budgetKey)).size, 1);
  const startedAt = Date.now();
  let now = startedAt;
  let cache = {};
  const budget = endpointBudget(api.state);
  const read = async (final = false) => {
    const result = await readFleet(fleet, { cache, startedAt, now, final, deadline: Date.now() + 20_000 }, budget, signal, url);
    now += 10_000;
    cache = result.cache;
    return result;
  };
  for (let round = 0; round < 4; round++) assert.equal((await read()).terminal, undefined);
  const rollout = await read();
  assert.equal(rollout.status.label, "Rolling out");
  assertCounts(rollout, 3, [0, 1, 1, 1, 0, 0]);
  const incomplete = await read(true);
  assert.equal(incomplete.terminalEvent, undefined);

  setTemplate(wrong, { generation: 4 });
  partial.pods[1].status.conditions[0].status = "True";
  let result;
  for (let round = 0; round < 10 && !result?.terminal; round++) result = await read();
  assert.equal(result?.terminal, "verified");
  assert.equal(result.terminalEvent, undefined);
  const final = await read(true);
  assert.equal(final.terminal, "verified");
  assert.match(final.terminalEvent.summary.detail, /3\/3 verified/);
  assert.match(final.terminalEvent.summary.quote, /Already matching throughout observation: 2\/3/);
  assert.ok(api.calls.every(({ method }) => method === "GET"));
});

test("fleet targets can require a minimum generation, and a fleet can be named", async (t) => {
  const api = await fakeApi();
  t.after(() => api.close());
  const [member] = fleetMembers(api, 1).values();
  const file = join(api.dir, "named.json");
  await writeFile(file, JSON.stringify([{ ...member.target, minGeneration: 99 }]), { mode: 0o600 });
  const url = await registerFleet(api.state, file, api.target.image, undefined, undefined, "Stage test");
  const fleet = await loadFleet(api.state, fleetId(url));
  assert.equal(fleet.name, "Stage test");
  assert.equal(fleet.targets[0].minGeneration, 99);
  const now = Date.now();
  const result = await readFleet(fleet, { cache: {}, startedAt: now, now, deadline: Date.now() + 20_000, callAllowance: 12 },
    endpointBudget(api.state, { now: () => now }), signal, url);
  assert.match(result.status.title, /· Stage test$/);
  assert.equal(result.status.label, "Not applied yet");
  assertCounts(result, 1, [0, 0, 0, 1, 0, 0]);
  await assert.rejects(registerFleet(api.state, file, api.target.image, undefined, undefined, "x".repeat(61)), /fleet name/);
});
