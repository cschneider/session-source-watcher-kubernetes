// SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import test from "node:test";
import { endpointBudget } from "../lib/endpoint-budget.mjs";
import { FRESHNESS_MS, readFleet } from "../lib/fleet.mjs";
import { fleetId, loadFleet, registerFleet } from "../lib/fleet-registration.mjs";
import { KubernetesError } from "../lib/profile.mjs";
import { fakeApi } from "./fake-api.mjs";
import { fleetMembers } from "./fleet-fixture.mjs";
import { conditions, setTemplate } from "./template-fixture.mjs";

const signal = new AbortController().signal;

async function enroll(api, targets, timeout) {
  const file = join(api.dir, "fleet.json");
  await writeFile(file, JSON.stringify(targets), { mode: 0o600 });
  const url = await registerFleet(api.state, file, api.target.image, timeout);
  return { url, fleet: await loadFleet(api.state, fleetId(url)), cache: {} };
}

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
    const result = await readFleet(watch.fleet, { cache: watch.cache, startedAt, now, final, deadline: Date.now() + 20_000,
      callAllowance: allowance }, budget, signal, watch.url);
    watch.cache = result.cache;
    assert.ok(result.calls <= allowance);
    const counts = result.status.summary.match(/^(\d+)\/(\d+) verified · (\d+) updating · (\d+) not applied yet · (\d+) stuck$/).slice(1).map(Number);
    assert.equal(counts[1], watch.fleet.targets.length);
    assert.equal(counts[0] + counts[2] + counts[3] + counts[4], counts[1]);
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
  const regressing = big.fleet.targets[order[8]];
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
  assert.equal(JSON.parse(big.cache[`t${order[8]}`]).state, "superseded");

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
  for (let round = 0; round < 4 && !result?.terminalEvent; round++) {
    now += 10_000;
    const candidate = await read(big);
    if (candidate.terminal === "verified") result = await read(big, true);
  }
  assert.equal(result?.terminal, "verified");
  assert.match(result.terminalEvent.summary.detail, /79\/79 verified/);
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
  assert.match(stalled.status.summary, /0\/2 verified · 1 updating · 1 not applied yet · 0 stuck/);
  assert.equal(stalled.units.fleet.items.filter(({ summary }) => summary.what === "Fleet target stalled").length, 1);
  now += 10_000;
  failing.error = { status: 403, body: {} };
  const blocked = await read();
  assert.match(blocked.status.summary, /1\/2 verified · 0 updating · 0 not applied yet · 1 stuck/);
  assert.match(blocked.units.fleet.items[0].summary.quote, /RBAC denied/);
  now += 10_000;
  assert.equal((await read()).units.fleet.items.length, 0, "a persistent blocker is not repeated");
  now += FRESHNESS_MS + 1000;
  const stale = await read(false, 0);
  assert.match(stale.status.summary, /0\/2 verified · 0 updating · 0 not applied yet · 2 stuck/);
  assert.equal(stale.terminal, undefined);
  now = startedAt + 3_600_000;
  const nominated = await read();
  assert.equal(nominated.terminal, "fleet-expired");
  assert.equal(nominated.calls, 0);
  const expired = await read(true);
  assert.equal(expired.terminal, "fleet-expired");
  assert.match(expired.terminalEvent.summary.quote, /Still unverified \(fleet target numbers\): 1–2/);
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
    const result = await readFleet(fleet, { cache, startedAt, now, final, deadline: Date.now() + 5000 }, budget, signal, url);
    now += 10_000;
    cache = result.cache;
    return result;
  };
  for (let round = 0; round < 4; round++) assert.equal((await read()).terminal, undefined);
  const rollout = await read();
  assert.equal(rollout.status.label, "Rolling out");
  assert.match(rollout.status.summary, /1\/3 verified · 1 updating · 1 not applied yet · 0 stuck/);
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
  assert.match(result.status.summary, /0\/1 verified · 0 updating · 1 not applied yet · 0 stuck/);
  await assert.rejects(registerFleet(api.state, file, api.target.image, undefined, undefined, "x".repeat(61)), /fleet name/);
});
