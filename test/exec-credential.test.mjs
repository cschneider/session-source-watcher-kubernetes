// SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { readFile, realpath, symlink, unlink } from "node:fs/promises";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { createClient } from "../lib/client.mjs";
import { idFromUrl, loadTarget, pinnedProfile, register } from "../lib/targets.mjs";
import { configureExec, helperMarker, persistedText, tokenPrefix } from "./exec-fixture.mjs";
import { deployment, deploymentPath, fakeApi } from "./fake-api.mjs";

const login = { kind: "exec-blocked", message: "Login expired — run kubectl once to sign in again" };

async function setup(t, options) {
  const fixture = await fakeApi({ allowToken: true });
  t.after(() => fixture.close());
  const helper = await configureExec(fixture, options);
  const registerProfile = async () => loadTarget(fixture.state, idFromUrl(await register(fixture.state, fixture.target)));
  const clientFor = async (target, allowance) => createClient(await pinnedProfile(target), target.namespace,
    { deadline: Date.now() + 10_000, allowance });
  return { fixture, helper, registerProfile, clientFor };
}

test("v1 uses a pinned absolute command and refreshes bearer tokens on expiry and HTTP 401", async (t) => {
  const { fixture, helper, registerProfile, clientFor } = await setup(t, { provideClusterInfo: true });
  const link = join(fixture.dir, "helper");
  await symlink(process.execPath, link);
  helper.exec.command = "./helper";
  await fixture.writeConfig(helper.config);
  const actualNow = Date.now;
  let timeShift = 0;
  t.mock.method(Date, "now", () => actualNow() + timeShift);
  await helper.set("token", { expirationTimestamp: new Date(Date.now() + 60_000).toISOString() });
  fixture.respond = ({ path, authorization }) => {
    assert.equal(path, deploymentPath);
    return authorization === `Bearer ${tokenPrefix}2` ? { status: 401 } : { body: deployment };
  };
  const target = await registerProfile();
  assert.deepEqual(target.exec, { ...helper.exec, executable: await realpath(process.execPath) });
  await unlink(link);
  await symlink("/nonexistent", link);
  await (await clientFor(target)).getDeployment("web");
  assert.equal(await helper.invocations(), 1, "reuse an unexpired credential");

  await helper.set("token");
  timeShift = 60_001;
  let charged = 0;
  const client = createClient(await pinnedProfile(target), target.namespace,
    { deadline: Date.now() + 10_000, allowance: 2, beforeRequest: () => { charged++; } });
  await client.getDeployment("web");
  assert.equal(client.calls, 2);
  assert.equal(charged, 2);
  assert.deepEqual(fixture.calls.map(({ authorization }) => authorization), [1, 1, 2, 3].map((n) => `Bearer ${tokenPrefix}${n}`));

  fixture.respond = () => ({ status: 401 });
  await assert.rejects((await clientFor(target, 1)).getDeployment("web"), login);
  assert.equal(await helper.invocations(), 3, "retry cannot exceed the API call allowance");
  await assert.rejects((await clientFor(target, 2)).getDeployment("web"), login);
  assert.equal(await helper.invocations(), 5, "a second 401 stops the retry and clears the credential");
  fixture.respond = () => ({ body: deployment });
  await (await clientFor(target)).getDeployment("web");
  assert.equal(await helper.invocations(), 6);
  assert.doesNotMatch(await persistedText(fixture.state), new RegExp(tokenPrefix));
});

test("v1beta1 permits a missing interactiveMode and uses returned PEM for mutual TLS", async (t) => {
  const { fixture, helper, registerProfile, clientFor } = await setup(t, { version: "v1beta1" });
  delete helper.exec.interactiveMode;
  await fixture.writeConfig(helper.config);
  await helper.set("cert");
  const target = await registerProfile();
  await (await clientFor(target)).getDeployment("web");
  assert.ok(fixture.calls.every(({ identity, authorization }) => identity === "alice" && authorization === undefined));
  assert.equal(await helper.invocations(), 1);
  assert.doesNotMatch(await persistedText(fixture.state), /BEGIN (?:CERTIFICATE|.*PRIVATE KEY)/);
});

test("rejects helper failures, malformed credentials and required interaction without leaking output", async (t) => {
  const { fixture, helper, registerProfile } = await setup(t);
  const { target } = fixture;
  const cli = promisify(execFile);
  const registerArgs = [fileURLToPath(new URL("../main.mjs", import.meta.url)), "register", "--kubeconfig", target.kubeconfig,
    "--context", target.context, "--namespace", target.namespace, "--deployment", target.deployment, "--container", target.container, "--image", target.image];
  await helper.set("nonzero");
  await assert.rejects(cli(process.execPath, registerArgs, { env: {
    ...process.env, SSW_PLUGIN_MODE: "interactive", SSW_PLUGIN_STATE_DIR: fixture.state,
  } }), (error) => error.stdout === "" && error.stderr.trim() === login.message);

  for (const mode of ["oversized", "oversized-stderr", "invalid", "wrong-version", "timeout"]) {
    await helper.set(mode);
    await assert.rejects(registerProfile(), login, mode);
  }
  for (const timestamp of ["not-a-time", new Date(Date.now() - 10_000).toISOString()]) {
    await helper.set("token", { expirationTimestamp: timestamp });
    await assert.rejects(registerProfile(), login);
  }
  helper.exec.interactiveMode = "Always";
  await fixture.writeConfig(helper.config);
  const runs = await readFile(helper.runs, "utf8");
  await assert.rejects(registerProfile(), login);
  assert.equal(await readFile(helper.runs, "utf8"), runs, "an interactive-required command was not started");
  assert.equal(fixture.calls.length, 0);
  assert.doesNotMatch(await persistedText(fixture.state), new RegExp(`${tokenPrefix}|${helperMarker}`));
});

test("invalid or changed exec configuration blocks existing watches before running any helper", async (t) => {
  const { fixture, helper, registerProfile, clientFor } = await setup(t);
  const target = await registerProfile();
  for (const change of [
    { command: "/bin/false" }, { args: [] }, { env: [] }, { apiVersion: "client.authentication.k8s.io/v1beta1" },
    { interactiveMode: "Always" }, { apiVersion: "unsupported" },
  ]) {
    const config = structuredClone(helper.config);
    Object.assign(config.users[0].user.exec, change);
    await fixture.writeConfig(config);
    await assert.rejects(pinnedProfile(target), { kind: "exec-blocked", message: /exec profile changed/ });
  }
  await fixture.writeConfig(await fixture.config());
  await assert.rejects(pinnedProfile(target), { kind: "exec-blocked", message: /exec profile changed/ });
  assert.equal(await helper.invocations(), 1);
  assert.equal(fixture.calls.length, 1);
  await fixture.writeConfig(helper.config);
  await (await clientFor(target)).getDeployment("web");
});
