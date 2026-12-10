// SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { readFile, stat } from "node:fs/promises";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { createClient, MAX_PAGES } from "../lib/client.mjs";
import { loadProfile } from "../lib/profile.mjs";
import { idFromUrl, keyFor, register, TYPE } from "../lib/targets.mjs";
import { deployment, deploymentPath, fakeApi, podsPath, replicaSetsPath } from "./fake-api.mjs";

const main = fileURLToPath(new URL("../main.mjs", import.meta.url));
const exec = promisify(execFile);

function rpc(t, fixture) {
  const child = spawn(process.execPath, [main], {
    stdio: ["pipe", "pipe", "inherit"],
    env: { ...process.env, SSW_PLUGIN_MODE: "daemon", SSW_PLUGIN_STATE_DIR: fixture.state },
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
    assert.ok(fixture.calls.every(({ method, path, identity }) => method === "GET" && path === deploymentPath && identity === "alice"));

    const id = idFromUrl(url);
    const record = join(state, "targets", `${id}.json`);
    assert.equal((await stat(record)).mode & 0o777, 0o600);
    assert.doesNotMatch(await readFile(record, "utf8"), /client-key|client-certificate|certificate-authority/);
    const plugin = rpc(t, fixture);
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
    assert.deepEqual(first.units.deployment.items[0].projection, { generation: 1 });
    assert.equal(first.calls, 1);
    assert.ok(!("terminal" in first));
    const noBudget = (await plugin.request("read", { ...params, callAllowance: 0 })).result;
    assert.equal(noBudget.units.deployment.outcome, "partial");
    assert.equal(noBudget.calls, 0);

    await fixture.writeConfig(await fixture.config("bob"));
    const beforeMismatch = fixture.calls.length;
    const mismatch = (await plugin.request("read", params)).result;
    assert.equal(mismatch.error.kind, "auth");
    assert.equal(mismatch.calls, 0);
    assert.equal(fixture.calls.length, beforeMismatch, "never send a request using a different identity");
    assert.equal((await plugin.request("resolveAccount", { type: TYPE, locator })).error.code, -32010);
    await fixture.writeConfig(await fixture.config());

    fixture.respond = () => ({ body: { ...deployment, metadata: { ...deployment.metadata, uid: "replacement" } } });
    const replaced = (await plugin.request("read", params)).result;
    assert.equal(replaced.error.kind, "not-found");
    assert.match(replaced.error.message, /replaced/);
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

test("client allows only scoped GETs, bounds pagination and classifies failures", { timeout: 15_000 }, async () => {
  const fixture = await fakeApi();
  try {
    const { calls, list, kubeconfig } = fixture;
    const profile = await loadProfile(kubeconfig, "test");
    const client = (options = {}) => createClient(profile, "example", { deadline: Date.now() + 5000, ...options });
    const selector = { matchLabels: { app: "web" }, matchExpressions: [{ key: "tier", operator: "In", values: ["public"] }] };
    await assert.rejects(client().getDeployment("../secrets"));
    assert.throws(() => createClient(profile, "../../secrets", {}));
    await assert.rejects(client().listReplicaSets({}));
    await assert.rejects(client().listPods({ matchLabels: { app: "web,all=yes" } }));
    assert.equal(calls.length, 0);

    const token = "example&labelSelector=overridden/+/=\n";
    fixture.respond = ({ path, query }) => {
      const continuation = query.get("continue");
      return { body: list(path === podsPath ? "PodList" : "ReplicaSetList", [{ metadata: { uid: continuation ? "second" : "first" } }], continuation ? "" : token) };
    };
    for (const [path, method] of [[podsPath, "listPods"], [replicaSetsPath, "listReplicaSets"]]) {
      const start = calls.length;
      const result = await client()[method](selector);
      assert.equal(result.complete, true);
      assert.equal(result.items.length, 2);
      const pages = calls.slice(start);
      assert.equal(pages.length, 2);
      for (const page of pages) {
        assert.equal(page.method, "GET");
        assert.equal(page.path, path);
        assert.equal(page.query.get("labelSelector"), "app=web,tier in (public)");
        assert.equal(page.query.get("limit"), "100");
      }
      assert.equal(pages[1].query.get("continue"), token);
    }

    fixture.respond = ({ query }) => ({ body: list("PodList", [], String(Number(query.get("continue")) + 1)) });
    const pageBound = client();
    assert.equal((await pageBound.listPods(selector)).complete, false);
    assert.equal(pageBound.calls, MAX_PAGES);
    const budget = client({ allowance: 1 });
    assert.equal((await budget.listPods(selector)).complete, false);
    await assert.rejects(budget.getDeployment("web"), /allowance/);
    assert.equal(budget.calls, 1);
    fixture.respond = () => ({ body: list("PodList", [], "repeated") });
    await assert.rejects(client().listPods(selector), { kind: "server", message: /invalid list page/ });
    fixture.respond = () => ({ status: 410 });
    await assert.rejects(client().listPods(selector), { kind: "server", message: /continuation/ });

    for (const [status, kind, message, body, headers] of [
      [401, "auth", /expired/], [403, "server", /RBAC/],
      [404, "not-found", /not found/, { kind: "Status", reason: "NotFound", details: { name: "web" } }],
      [404, "server", /API endpoint/], [429, "rate-limit", /rate limited/, undefined, { "retry-after": "45" }],
      [503, "server", /HTTP 503/], [302, "server", /redirects/, undefined, { location: podsPath }],
    ]) {
      const start = calls.length;
      fixture.respond = () => ({ status, body: { message: "synthetic private data", ...body }, headers });
      await assert.rejects(client().getDeployment("web"), (error) => {
        assert.equal(error.kind, kind);
        assert.match(error.message, message);
        assert.doesNotMatch(error.message, /private data/);
        if (status === 429) assert.equal(error.retryAfterS, 45);
        return true;
      });
      assert.equal(calls.length - start, 1, "no retries or redirects");
    }
    fixture.respond = () => ({ body: { manifest: "x".repeat(1024 * 1024) } });
    await assert.rejects(client().getDeployment("web"), { kind: "server", message: /byte limit/ });
    fixture.respond = () => ({ body: { ...deployment, metadata: { ...deployment.metadata, namespace: "different" } } });
    await assert.rejects(client().getDeployment("web"), { kind: "server", message: /invalid Deployment/ });
    fixture.respond = () => undefined;
    await assert.rejects(client({ deadline: Date.now() + 150 }).getDeployment("web"), { kind: "network", message: /deadline/ });

    const wrongHost = await fixture.config();
    wrongHost.clusters[0].cluster.server = wrongHost.clusters[0].cluster.server.replace("127.0.0.1", "127.0.0.2");
    await fixture.writeConfig(wrongHost);
    const unknownEndpoint = await loadProfile(kubeconfig, "test");
    await assert.rejects(createClient(unknownEndpoint, "example", { deadline: Date.now() + 1000 }).getDeployment("web"), { kind: "network" });
    const untrusted = await fixture.config();
    untrusted.clusters[0].cluster["certificate-authority-data"] = (await readFile(join(fixture.dir, "alice.pem"))).toString("base64");
    await fixture.writeConfig(untrusted);
    const untrustedProfile = await loadProfile(kubeconfig, "test");
    const beforeTlsFailure = calls.length;
    await assert.rejects(createClient(untrustedProfile, "example", { deadline: Date.now() + 1000 }).getDeployment("web"), { kind: "network", message: /TLS/ });
    assert.equal(calls.length, beforeTlsFailure, "failed TLS verification never reaches HTTP");

    const execConfig = await fixture.config();
    execConfig.users[0].user.exec = { command: "must-not-run" };
    await fixture.writeConfig(execConfig);
    await assert.rejects(loadProfile(kubeconfig, "test"), { kind: "auth" });
    await assert.rejects(loadProfile(kubeconfig, "ignored"), { kind: "auth" });
    delete execConfig.users[0].user.exec;
    execConfig.clusters[0].cluster["insecure-skip-tls-verify"] = true;
    await fixture.writeConfig(execConfig);
    await assert.rejects(loadProfile(kubeconfig, "test"), { kind: "auth" });
  } finally {
    await fixture.close();
  }
});
