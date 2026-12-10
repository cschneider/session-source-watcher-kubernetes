// SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { writeFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { idFromUrl } from "../lib/targets.mjs";
import { fleetId } from "../lib/fleet-registration.mjs";
import { fakeApi } from "./fake-api.mjs";
import { configureExec, tokenPrefix } from "./exec-fixture.mjs";

const root = process.env.SSW_PLUGIN_DIR ? resolve(process.env.SSW_PLUGIN_DIR) : dirname(dirname(fileURLToPath(import.meta.url)));
const fixture = await fakeApi({ allowToken: true });
try {
  const env = { ...process.env, SSW_STATE_DIR: join(fixture.dir, "watcher") };
  const cli = process.env.SSW_CLI;
  async function ssw(...args) {
    const options = { env, stdio: ["ignore", "pipe", "inherit"] };
    const child = cli ? spawn(process.execPath, [resolve(cli), ...args], options) : spawn("ssw", args, options);
    let output = "";
    child.stdout.on("data", (chunk) => { output += chunk; });
    const [code] = await once(child, "close");
    if (code !== 0) process.stdout.write(output);
    assert.equal(code, 0, `ssw ${args.slice(0, 2).join(" ")} must pass`);
    return output;
  }
  await ssw("plugin", "install", root);
  const { kubeconfig, context, namespace, deployment, container, image } = fixture.target;
  const registration = await ssw("plugin", "run", "kubernetes", "register", "--kubeconfig", kubeconfig,
    "--context", context, "--namespace", namespace, "--deployment", deployment, "--container", container, "--image", image);
  const url = registration.trim().split("\n")[0];
  assert.ok(idFromUrl(url), "registration returns an opaque locator");
  const targets = join(fixture.dir, "fleet.json");
  await writeFile(targets, JSON.stringify([{ kubeconfig, context, namespace, deployment, container }]), { mode: 0o600 });
  const fleet = (await ssw("plugin", "run", "kubernetes", "register-fleet", "--targets", targets, "--image", image)).trim();
  assert.ok(fleetId(fleet));
  const conditions = join(fixture.dir, "conditions.json");
  await writeFile(conditions, JSON.stringify([{ type: "container-order", containers: [container] }]), { mode: 0o600 });
  const template = (await ssw("plugin", "run", "kubernetes", "register", "--kubeconfig", kubeconfig,
    "--context", context, "--namespace", namespace, "--deployment", deployment, "--template-conditions", conditions)).trim();
  assert.ok(idFromUrl(template));
  await writeFile(targets, JSON.stringify([{ kubeconfig, context, namespace, deployment }]));
  const templateFleet = (await ssw("plugin", "run", "kubernetes", "register-fleet", "--targets", targets, "--template-conditions", conditions)).trim();
  assert.ok(fleetId(templateFleet));
  const output = await ssw("plugin", "check", root, "--url", url, "--url", fleet, "--url", template, "--url", templateFleet,
    "--state-dir", join(env.SSW_STATE_DIR, "plugin-state", "kubernetes"));
  process.stdout.write(output);
  assert.doesNotMatch(output, /\bSKIP\b/i, "fixture conformance must exercise reads, not skip them");
  assert.ok(fixture.calls.length >= 5, "conformance exercised the fake API, not only protocol schemas");

  await configureExec(fixture);
  const respond = fixture.respond;
  fixture.respond = (call) => call.authorization?.startsWith(`Bearer ${tokenPrefix}`) ? respond(call) : { status: 401 };
  const execUrl = (await ssw("plugin", "run", "kubernetes", "register", "--kubeconfig", kubeconfig,
    "--context", context, "--namespace", namespace, "--deployment", deployment, "--container", container, "--image", image)).trim();
  const execFleet = (await ssw("plugin", "run", "kubernetes", "register-fleet", "--targets", targets,
    "--template-conditions", conditions)).trim();
  assert.ok(idFromUrl(execUrl) && fleetId(execFleet));
  const execOutput = await ssw("plugin", "check", root, "--url", execUrl, "--url", execFleet,
    "--state-dir", join(env.SSW_STATE_DIR, "plugin-state", "kubernetes"));
  assert.doesNotMatch(execOutput, new RegExp(`\\bSKIP\\b|${tokenPrefix}`, "i"));
  process.stdout.write(execOutput);
} finally {
  await fixture.close();
}
