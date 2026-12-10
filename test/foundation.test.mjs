// SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { readFile, stat, writeFile } from "node:fs/promises";
import { delimiter, dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { createClient, MAX_LIST_ITEMS } from "../lib/client.mjs";
import { idFromUrl, keyFor, loadTarget, prepareTarget, register, saveRecord, TYPE } from "../lib/targets.mjs";
import { converged, deployment, deploymentPath, fakeApi, podsPath, replicaSetsPath } from "./fake-api.mjs";
import { conditions, setTemplate } from "./template-fixture.mjs";

const main = fileURLToPath(new URL("../main.mjs", import.meta.url));
const exec = promisify(execFile);

function rpc(t, fixture, env = {}) {
  const child = spawn(process.execPath, [main], {
    stdio: ["pipe", "pipe", "inherit"],
    env: { ...process.env, ...env, SSW_PLUGIN_MODE: "daemon", SSW_PLUGIN_STATE_DIR: fixture.state },
  });
  const closed = once(child, "close");
  const lines = createInterface({ input: child.stdout });
  const pending = new Map();
  let nextId = 0;
  lines.on("line", (line) => {
    const reply = JSON.parse(line);
    pending.get(reply.id)?.(reply);
    pending.delete(reply.id);
  });
  t.after(async () => {
    child.stdin.end();
    await closed;
  });
  const send = (method, params, id) => child.stdin.write(`${JSON.stringify({ jsonrpc: "2.0", method, params, id })}\n`);
  return {
    notify: send,
    async close() {
      child.stdin.end();
      await closed;
    },
    request(method, params, id = String(++nextId)) {
      return new Promise((resolve) => {
        pending.set(id, resolve);
        send(method, params, id);
      });
    },
  };
}

test("target registration and RPC reads", { timeout: 15_000 }, async (t) => {
  const fixture = await fakeApi();
  try {
    const { state, target, kubeconfig } = fixture;
    const concurrent = await Promise.all([register(state, target), register(state, target)]);
    const url = concurrent[0];
    assert.equal(concurrent[1], url);
    assert.notEqual(await register(state, { ...target, image: "example.invalid/web:v3" }), url);
    assert.notEqual(await register(state, { ...target, minGeneration: 2 }), url);
    await assert.rejects(register(state, { ...target, namespace: undefined }));
    await assert.rejects(register(state, { ...target, image: "example.invalid/web" }));
    await assert.rejects(register(state, { ...target, namespace: "../default\n" }));
    await assert.rejects(register(state, { ...target, container: "nonexistent" }), { kind: "not-found" });
    const cli = await exec(process.execPath, [main, "register", "--kubeconfig", kubeconfig, "--context", "test",
      "--namespace", "example", "--deployment", "web", "--container", "web", "--image", target.image], {
      env: { ...process.env, SSW_PLUGIN_MODE: "interactive", SSW_PLUGIN_STATE_DIR: state },
    });
    assert.equal(cli.stdout.trim(), url);
    assert.ok(fixture.calls.every(({ method, path }) => method === "GET" && path === deploymentPath));

    const id = idFromUrl(url);
    const record = join(state, "targets", `${id}.json`);
    assert.equal((await stat(record)).mode & 0o777, 0o600);
    assert.doesNotMatch(await readFile(record, "utf8"), /fake-kubeconfig-token/);
    const plugin = rpc(t, fixture);
    const { version } = JSON.parse(await readFile(new URL("../package.json", import.meta.url), "utf8"));
    assert.match((await plugin.request("initialize", { daemonVersion: "0.6.14" })).error.message, /requires.*0\.6\.15/);
    for (const daemonVersion of ["dev", "0.6.15", "0.7.0", "1.0.0"]) {
      assert.equal((await plugin.request("initialize", { daemonVersion })).result.version, version);
    }
    const locator = { id };
    const before = fixture.calls.length;
    assert.deepEqual((await plugin.request("canonicalize", { type: TYPE, url })).result, { key: keyFor(id), locator, url });
    for (const invalid of [`${url}?other=x`, `${url}\n`, url.replace("target/", "target:443/"), `k8s-rollout://target/${"0".repeat(64)}`]) {
      assert.equal((await plugin.request("canonicalize", { type: TYPE, url: invalid })).error.code, -32602);
    }
    const { result: { account } } = await plugin.request("resolveAccount", { type: TYPE, locator });
    assert.equal(fixture.calls.length, before, "canonicalization and account resolution are local");
    const params = { type: TYPE, locator, key: keyFor(id), account, dueUnits: ["deployment"], deadline: Date.now() + 10_000 };
    const first = (await plugin.request("read", params)).result;
    assert.equal(first.units.deployment.outcome, "full");
    assert.equal(first.status.state, "waiting-for-image");
    assert.equal(first.calls, 1);
    assert.ok(!("terminal" in first));
    const noBudget = (await plugin.request("read", { ...params, callAllowance: 0 })).result;
    assert.equal(noBudget.units.deployment.outcome, "partial");
    assert.equal(noBudget.calls, 0);

    const changed = await fixture.config();
    changed.clusters[0].cluster.server = "http://127.0.0.1:1";
    await fixture.writeConfig(changed);
    const beforeMismatch = fixture.calls.length;
    const mismatch = (await plugin.request("read", params)).result;
    assert.match(mismatch.status.summary, /API origin changed/);
    assert.equal(mismatch.calls, 0);
    assert.equal(fixture.calls.length, beforeMismatch, "never send a Deployment request to an unregistered API origin");
    await fixture.writeConfig(await fixture.config());

    fixture.respond = () => ({ body: { ...deployment, metadata: { ...deployment.metadata, uid: "replacement" } } });
    const replaced = (await plugin.request("read", params)).result;
    assert.equal(replaced.status.state, "superseded");
    assert.match(replaced.status.summary, /replaced/);
    assert.notEqual(await register(state, target), url);

    let requestArrived;
    const arrived = new Promise((resolve) => { requestArrived = resolve; });
    fixture.respond = () => { requestArrived(); };
    const slow = plugin.request("read", params, "slow");
    await arrived;
    plugin.notify("cancel", { requestId: "slow" });
    assert.equal((await slow).error.code, -32800);
  } finally {
    await fixture.close();
  }
});

test("kubectl and the normal kubeconfig selection are pinned at registration, and old locators request re-registration", async (t) => {
  const fixture = await fakeApi();
  t.after(() => fixture.close());
  const configList = [join(fixture.dir, "absent"), fixture.kubeconfig].join(delimiter);
  const { stdout } = await exec(process.execPath, [main, "register", "--context", "test",
    "--namespace", "example", "--deployment", "web", "--container", "web", "--image", fixture.target.image], {
    env: { ...process.env, KUBECONFIG: configList, SSW_PLUGIN_MODE: "interactive", SSW_PLUGIN_STATE_DIR: fixture.state },
  });
  const id = idFromUrl(stdout.trim());
  const target = await loadTarget(fixture.state, id);
  assert.equal(target.kubeconfigEnv, configList);
  assert.match(target.kubectl, /\/test\/bin\/kubectl$/);
  const plugin = rpc(t, fixture, { PATH: [dirname(process.execPath), "/usr/bin", "/bin"].join(delimiter),
    KUBECONFIG: "/does-not-exist" });
  const params = { type: TYPE, locator: { id }, key: keyFor(id), account: target.account, dueUnits: ["deployment"], deadline: Date.now() + 10_000 };
  assert.equal((await plugin.request("read", params)).result.status.state, "waiting-for-image");

  const { kubectl, kubeconfigEnv, ...base } = await loadTarget(fixture.state, idFromUrl(await register(fixture.state, fixture.target)));
  const old = await saveRecord(fixture.state, "targets", base, loadTarget);
  const before = fixture.calls.length;
  const legacy = (await plugin.request("read", { ...params, locator: { id: old }, key: keyFor(old), account: base.account })).result;
  assert.match(legacy.status.summary, /Register this target again/);
  assert.equal(legacy.terminal, undefined);
  assert.equal(fixture.calls.length, before);
  await plugin.close();
});

test("template watches separate same-image intent from ready Pods and report a preexisting match", { timeout: 15_000 }, async (t) => {
  const fixture = await fakeApi();
  t.after(fixture.close);
  const { kubeconfig, context, namespace, deployment, image } = fixture.target;
  const base = { kubeconfig, context, namespace, deployment };
  const wrong = converged(fixture);
  setTemplate(wrong, { mountedOn: "sidecar" });
  const reversed = converged(fixture);
  setTemplate(reversed, { reversed: true });
  const both = converged(fixture);
  setTemplate(both, { mountedOn: "both" });
  const intended = converged(fixture);
  setTemplate(intended, { generation: 4 });
  let observed = wrong;
  fixture.respond = ({ path }) => {
    if (path === deploymentPath) return { body: observed.current };
    if (path === replicaSetsPath) return { body: fixture.list("ReplicaSetList", observed.sets) };
    assert.equal(path, podsPath);
    return { body: fixture.list("PodList", observed.pods) };
  };
  const file = join(fixture.dir, "conditions.json");
  await writeFile(file, JSON.stringify(conditions), { mode: 0o600 });
  const { stdout } = await exec(process.execPath, [main, "register", "--kubeconfig", kubeconfig, "--context", context,
    "--namespace", namespace, "--deployment", deployment, "--template-conditions", file], {
    env: { ...process.env, SSW_PLUGIN_MODE: "interactive", SSW_PLUGIN_STATE_DIR: fixture.state },
  });
  const url = stdout.trim();
  assert.equal(await register(fixture.state, { ...base, conditions: conditions.toReversed() }), url);
  assert.notEqual(await register(fixture.state, { ...base, conditions: conditions.slice(1) }), url);
  const before = fixture.calls.length;
  for (const invalid of [[], [{ type: "jsonpath", expression: "$.spec" }], [{ ...conditions[0], script: "true" }],
    [{ type: "container-order", containers: ["web", "web"] }], [conditions[1], { ...conditions[1], present: false }],
    [{ ...conditions[1], path: "relative" }], [{ ...conditions[1], present: "false" }]]) {
    await assert.rejects(register(fixture.state, { ...base, conditions: invalid }));
  }
  await assert.rejects(register(fixture.state, { ...base, conditions, image, container: "web" }), /or an exact image/);
  assert.equal(fixture.calls.length, before, "invalid intent makes no network calls");

  const plugin = rpc(t, fixture);
  const locator = { id: idFromUrl(url) };
  const { result: { account } } = await plugin.request("resolveAccount", { type: TYPE, locator });
  const sample = async (cache = {}, final = false) => {
    const reply = await plugin.request("read", { type: TYPE, locator, key: keyFor(locator.id), account, dueUnits: ["deployment"],
      deadline: Date.now() + 5000, cache, final });
    assert.ok(reply.result, JSON.stringify(reply.error));
    return reply.result;
  };
  let result;
  for (observed of [wrong, reversed, both]) {
    result = await sample(result?.cache);
    assert.equal(result.status.state, "waiting-for-template");
    assert.equal(result.calls, 1);
  }

  observed = { ...intended, sets: wrong.sets, pods: wrong.pods };
  result = await sample(result.cache);
  assert.equal(result.status.label, "Template applied");
  assert.match(result.status.summary, /controller-owned ReplicaSet/);
  assert.equal(result.terminal, undefined);
  observed = { ...intended, pods: [intended.pods[0], wrong.pods[1]] };
  result = await sample(result.cache);
  assert.match(result.status.summary, /1\/2/);
  assert.equal(result.terminal, undefined);
  const withWrongMount = { ...intended.pods[1], spec: wrong.pods[1].spec };
  observed = { ...intended, pods: [intended.pods[0], withWrongMount] };
  result = await sample(result.cache);
  assert.match(result.status.summary, /1\/2/, "an owned, ready Pod with mutated mounts does not count");
  observed = intended;
  const nominate = async (cache) => {
    const verifying = await sample(cache);
    assert.equal(verifying.status.state, "verifying");
    assert.equal(verifying.terminal, undefined);
    const nominated = await sample(verifying.cache);
    assert.equal(nominated.terminal, "verified");
    assert.equal(nominated.terminalEvent, undefined);
    return nominated;
  };
  const nominated = await nominate(result.cache);
  const verified = await sample(nominated.cache, true);
  assert.equal(verified.status.label, "Rollout verified");
  assert.match(verified.terminalEvent.summary.detail, /Ready Pods from the matching template/);
  assert.ok([wrong, intended].every(({ current }) => current.spec.template.spec.containers.find(({ name }) => name === "web").image === image));

  const already = await nominate({});
  assert.equal(already.status.label, "Template already matching");
  assert.equal((await sample(already.cache, true)).status.label, "Rollout verified (already matching)");
  observed = structuredClone(wrong);
  observed.current.metadata.generation = 5;
  const reverted = await sample(already.cache, true);
  assert.equal(reverted.status.state, "superseded");
  assert.equal(reverted.terminalEvent, undefined);
});

test("exact image evidence is consecutive, sweep-fenced and independent of the plugin process", { timeout: 30_000 }, async (t) => {
  const fixture = await fakeApi();
  t.after(fixture.close);
  const id = idFromUrl(await register(fixture.state, { ...fixture.target, minGeneration: 2 }));
  let api = rpc(t, fixture);
  const locator = { id };
  const { result: { account } } = await api.request("resolveAccount", { type: TYPE, locator });
  async function sample(options) {
    const reply = await api.request("read", { type: TYPE, locator, key: keyFor(id), account, dueUnits: ["deployment"],
      deadline: Date.now() + 5000, ...options });
    assert.ok(reply.result, JSON.stringify(reply.error));
    return reply.result;
  }
  function serve({ current, sets, pods }, { reread = current, partial, apiError } = {}) {
    let deploymentReads = 0;
    fixture.respond = ({ path }) => {
      if (path === deploymentPath) return { body: (++deploymentReads % 2 ? current : reread) };
      if (apiError && path === podsPath) return { status: 503 };
      const continuation = path === partial ? "incomplete" : "";
      return { body: path === replicaSetsPath ? fixture.list("ReplicaSetList", sets, continuation) : fixture.list("PodList", pods, continuation) };
    };
  }

  const healthy = converged(fixture);
  serve(healthy);
  const first = await sample();
  assert.equal(first.status.state, "verifying");
  assert.equal(first.calls, 4);
  assert.equal(first.terminal, undefined);
  assert.equal((await sample({ cache: first.cache, final: true })).terminal, undefined, "a sweep cannot act as the second normal sample");
  const second = await sample({ cache: first.cache });
  assert.equal(second.terminal, "verified");
  assert.equal(second.terminalEvent, undefined);
  assert.equal(second.status.state, "verifying");
  await api.close();
  api = rpc(t, fixture);
  const confirmed = await sample({ cache: second.cache, final: true });
  assert.equal(confirmed.terminal, "verified");
  assert.equal(confirmed.status.label, "Rollout verified (already matching)");
  assert.equal(confirmed.terminalEvent.category, "state");
  assert.match(confirmed.terminalEvent.summary.detail, /example\/web.*example\.invalid\/web:v2/);
  assert.equal((await sample({ cache: confirmed.cache })).terminal, undefined, "a rerun needs fresh samples even with a shared cache");

  const mismatches = [
    ["generation below minimum", ({ current }) => { current.metadata.generation = 1; }, "waiting-for-image"],
    ["the exact image is absent", ({ current }) => { current.spec.template.spec.containers[0].image += "-next"; }, "waiting-for-image"],
    ["the named container is absent", ({ current }) => { current.spec.template.spec.containers[0].name = "other"; }, "waiting-for-image"],
    ["image changed in a newer generation", ({ current }) => {
      current.metadata.generation++;
      current.spec.template.spec.containers[0].image += "-next";
    }, "superseded"],
    ["UID replacement", ({ current }) => { current.metadata.uid = "replacement"; }, "superseded"],
    ["Deployment deleting", ({ current }) => { current.metadata.deletionTimestamp = "2026-01-01T00:00:00Z"; }, "superseded"],
    ["paused", ({ current }) => { current.spec.paused = true; }, "paused"],
    ["zero replicas", ({ current }) => { current.spec.replicas = 0; }, "blocked-stale"],
    ["progress deadline", ({ current }) => {
      current.status.conditions = [{ type: "Progressing", status: "False", reason: "ProgressDeadlineExceeded" }];
    }, "blocked-stale"],
    ...["observedGeneration", "updatedReplicas", "replicas", "availableReplicas"].map((field) =>
      [`lagging ${field}`, ({ current }) => { current.status[field] = 1; }, "progressing"]),
    ["extra replica", ({ current }) => { current.status.replicas = 3; }, "progressing"],
    ["ReplicaSet has a different template with the same image", ({ sets }) => { sets[0].spec.template.spec.serviceAccountName = "other"; }, "progressing"],
    ["ReplicaSet has another Deployment UID", ({ sets }) => { sets[0].metadata.ownerReferences[0].uid = "different-deploy"; }, "progressing"],
    ["ReplicaSet is not controller-owned", ({ sets }) => { sets[0].metadata.ownerReferences[0].controller = false; }, "progressing"],
    ["two matching ReplicaSets", ({ sets }) => {
      const another = structuredClone(sets[0]);
      another.metadata.uid = "another";
      sets.push(another);
    }, "blocked-stale"],
    ["Pod owned by old ReplicaSet with same image", ({ pods }) => { pods[0].metadata.ownerReferences[0].uid = "old-rs"; }, "progressing"],
    ["unrelated ready Pod with same image", ({ pods }) => { pods[0].metadata.ownerReferences = []; }, "progressing"],
    ["non-controller Pod owner", ({ pods }) => { pods[0].metadata.ownerReferences[0].controller = false; }, "progressing"],
    ["Pod in another namespace", ({ pods }) => { pods[0].metadata.namespace = "other"; }, "progressing"],
    ["Pod Pending", ({ pods }) => { pods[0].status.phase = "Pending"; }, "progressing"],
    ["Pod not Ready", ({ pods }) => { pods[0].status.conditions[0].status = "False"; }, "progressing"],
    ["Pod deleting", ({ pods }) => { pods[0].metadata.deletionTimestamp = "2026-01-01T00:00:00Z"; }, "progressing"],
    ["Pod spec image differs", ({ pods }) => { pods[0].spec.containers[0].image += "-other"; }, "progressing"],
    ["running container image differs", ({ pods }) => { pods[0].status.containerStatuses[0].image += "-other"; }, "progressing"],
    ["exact image belongs to a different container", ({ pods }) => { pods[0].status.containerStatuses[0].name = "other"; }, "progressing"],
    ["container not running", ({ pods }) => { pods[0].status.containerStatuses[0].state = { waiting: {} }; }, "progressing"],
    ["container not ready", ({ pods }) => { pods[0].status.containerStatuses[0].ready = false; }, "progressing"],
    ["duplicate Pod UID", ({ pods }) => { pods[1].metadata.uid = pods[0].metadata.uid; }, "progressing"],
  ];
  for (const [name, modify, state] of mismatches) await t.test(name, async () => {
    const model = converged(fixture);
    modify(model);
    serve(model);
    const result = await sample({ cache: second.cache, final: true });
    assert.equal(result.status.state, state);
    assert.equal(result.cache.sample, undefined);
    assert.equal(result.terminal, undefined);
    assert.equal(result.terminalEvent, undefined);
  });

  for (const [name, modify, state] of [
    ["generation changed after child reads", (current) => { current.metadata.generation++; }, "blocked-stale"],
    ["template changed without generation", (current) => { current.spec.template.spec.terminationGracePeriodSeconds = 10; }, "blocked-stale"],
    ["UID replacement during reads", (current) => { current.metadata.uid = "replacement"; }, "superseded"],
    ["status regressed after child reads", (current) => { current.status.availableReplicas = 1; }, "progressing"],
    ["pause after child reads", (current) => { current.spec.paused = true; }, "paused"],
  ]) await t.test(name, async () => {
    const reread = structuredClone(healthy.current);
    modify(reread);
    serve(healthy, { reread });
    const result = await sample({ cache: second.cache, final: true });
    assert.equal(result.calls, 4);
    assert.equal(result.status.state, state);
    assert.equal(result.terminal, undefined);
  });

  for (const path of [replicaSetsPath, podsPath]) {
    serve(healthy, { partial: path });
    const result = await sample({ cache: second.cache, final: true });
    assert.equal(result.units.deployment.outcome, "partial");
    assert.equal(result.terminal, undefined);
    assert.equal(result.cache.sample, undefined);
  }
  serve(healthy, { apiError: true });
  const failed = await sample({ cache: second.cache, final: true });
  assert.equal(failed.units.deployment.outcome, "failed");
  assert.equal(failed.cache.sample, undefined);
  assert.equal(failed.terminal, undefined);
  serve(healthy);
  for (const callAllowance of [0, 1, 2, 3]) {
    const result = await sample({ cache: second.cache, final: true, callAllowance });
    assert.equal(result.units.deployment.outcome, "partial");
    assert.equal(result.calls, callAllowance);
    assert.equal(result.terminal, undefined);
  }
  const newer = converged(fixture);
  newer.current.metadata.generation = newer.current.status.observedGeneration = 3;
  serve(newer);
  const race = await sample({ cache: second.cache, final: true });
  assert.equal(race.terminal, undefined, "a different complete generation does not confirm the nominated rollout");
  assert.equal(race.status.state, "verifying");
  const newSample = await sample({ cache: race.cache });
  assert.equal(newSample.terminal, undefined);
  const nominated = await sample({ cache: newSample.cache });
  assert.equal(nominated.terminal, "verified");
  assert.equal((await sample({ cache: nominated.cache, final: true })).status.label, "Rollout verified");
});

test("kubectl receives only scoped GETs, bounds output and maps errors without exposing stderr", { timeout: 15_000 }, async () => {
  const fixture = await fakeApi();
  try {
    const { calls, list } = fixture;
    const { profile } = await prepareTarget(fixture.target);
    const client = (options = {}) => createClient(profile, "example", { deadline: Date.now() + 5000, ...options });
    const selector = { matchLabels: { app: "web" }, matchExpressions: [{ key: "tier", operator: "In", values: ["public"] }] };
    await assert.rejects(client().getDeployment("../secrets"));
    assert.throws(() => createClient(profile, "../../secrets", {}));
    await assert.rejects(client().listReplicaSets({}));
    await assert.rejects(client().listPods({ matchLabels: { app: "web,all=yes" } }));
    await assert.rejects(register(fixture.state, { ...fixture.target, context: "test\0--all-namespaces" }));
    assert.equal(calls.length, 0);

    fixture.respond = ({ path }) => ({ body: list(path === podsPath ? "PodList" : "ReplicaSetList", [{ metadata: { uid: "first" } }]) });
    for (const [path, method, resource] of [[podsPath, "listPods", "pods"], [replicaSetsPath, "listReplicaSets", "replicasets"]]) {
      const result = await client()[method](selector);
      assert.equal(result.complete, true);
      assert.equal(result.items.length, 1);
      const call = calls.at(-1);
      assert.equal(call.method, "GET");
      assert.equal(call.path, path);
      assert.deepEqual(call.args.slice(6), ["get", resource, "-o", "json", "-l", "app=web,tier in (public)", "--chunk-size=0"]);
    }

    fixture.respond = () => ({ body: list("PodList", new Array(MAX_LIST_ITEMS + 1).fill({})) });
    const itemBound = client();
    assert.deepEqual(await itemBound.listPods(selector), { complete: false, items: [] });
    assert.equal(itemBound.calls, 1);
    const budget = client({ allowance: 1 });
    assert.equal((await budget.listPods(selector)).complete, false);
    await assert.rejects(budget.getDeployment("web"), /allowance/);
    assert.equal(budget.calls, 1);
    fixture.respond = () => ({ body: list("PodList", [], "continuation") });
    assert.equal((await client().listPods(selector)).complete, false);
    fixture.respond = () => ({ body: { kind: "Unexpected", apiVersion: "v1", items: [] } });
    await assert.rejects(client().listPods(selector), { kind: "server", message: /invalid resource list/ });

    for (const [status, kind, message, body, headers] of [
      [401, "auth", /expired/], [403, "server", /RBAC/],
      [404, "not-found", /not found/, { kind: "Status", reason: "NotFound", details: { name: "web" } }],
      [404, "server", /API endpoint/], [429, "rate-limit", /rate limited/, undefined, { "retry-after": "45" }],
      [503, "server", /could not read/],
      [500, "network", /TLS/, { fakeStderr: "Unable to connect to the server: x509: certificate has expired or is not yet valid" }],
      [500, "auth", /run kubectl once/, { fakeStderr: "error: getting credentials: exec: executable failed with exit code 1" }],
    ]) {
      const start = calls.length;
      fixture.respond = () => ({ status, body: { message: "synthetic private data", ...body }, headers });
      await assert.rejects(client().getDeployment("web"), (error) => {
        assert.equal(error.kind, kind);
        assert.match(error.message, message);
        assert.doesNotMatch(error.message, /private data|fake-kubectl-sensitive-stderr/);
        if (status === 429) assert.equal(error.retryAfterS, 45);
        return true;
      });
      assert.equal(calls.length - start, 1, "no retries or redirects");
    }
    fixture.respond = () => ({ body: { raw: "fake-kubectl-sensitive-stderr".repeat(100_000) } });
    await assert.rejects(client().getDeployment("web"), { kind: "server", message: /byte limit/ });
    fixture.respond = () => ({ body: { raw: "fake-kubectl-sensitive-stderr" } });
    await assert.rejects(client().getDeployment("web"), { kind: "server", message: "kubectl returned invalid JSON." });
    fixture.respond = () => ({ body: { ...deployment, metadata: { ...deployment.metadata, namespace: "different" } } });
    await assert.rejects(client().getDeployment("web"), { kind: "server", message: /invalid Deployment/ });
    fixture.respond = () => undefined;
    await assert.rejects(client({ deadline: Date.now() + 250 }).getDeployment("web"), { kind: "network", message: /deadline/ });
    fixture.respond = () => ({ body: { hang: true, fakeStderr: "To sign in, use a browser: fake-kubectl-sensitive-stderr" } });
    await assert.rejects(client({ deadline: Date.now() + 500 }).getDeployment("web"), {
      kind: "auth", message: "Login expired — run kubectl once to sign in again",
    });
  } finally {
    await fixture.close();
  }
});
