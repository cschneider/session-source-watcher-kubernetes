// SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { appendFileSync, readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { helperMarker, tokenPrefix } from "./exec-fixture.mjs";

const [control, runs, literal] = process.argv.slice(2);
const { mode, apiVersion, provideClusterInfo, nullEnv, expirationTimestamp } = JSON.parse(readFileSync(control, "utf8"));
appendFileSync(runs, "+");
const count = readFileSync(runs, "utf8").length;
const info = JSON.parse(process.env.KUBERNETES_EXEC_INFO);
assert.equal(info.kind, "ExecCredential");
assert.equal(info.apiVersion, apiVersion);
assert.equal(info.spec.interactive, false);
assert.ok(!process.stdin.isTTY && !process.stdout.isTTY && !process.stderr.isTTY);
assert.equal(literal, "literal $(exit 8) argument");
if (!nullEnv) assert.equal(process.env.FAKE_EXEC_SETTING, "pinned");
if (provideClusterInfo) {
  assert.match(info.spec.cluster.server, /^https:\/\/127\.0\.0\.1:/);
  assert.ok(info.spec.cluster["certificate-authority-data"]);
  assert.deepEqual(info.spec.cluster.config, { example: true });
} else {
  assert.equal(info.spec.cluster, undefined);
}

const dir = dirname(control);
const status = mode === "cert" ? {
  clientCertificateData: readFileSync(join(dir, "alice.pem"), "utf8"),
  clientKeyData: readFileSync(join(dir, "alice.key"), "utf8"),
} : { token: `${tokenPrefix}${count}` };
if (expirationTimestamp !== undefined) status.expirationTimestamp = expirationTimestamp;
switch (mode) {
  case "timeout":
    console.error(helperMarker);
    setInterval(() => {}, 30_000);
    break;
  case "oversized":
    console.log(helperMarker.repeat(10_000));
    break;
  case "oversized-stderr":
    console.error(helperMarker.repeat(10_000));
    break;
  case "invalid":
    console.log(helperMarker);
    break;
  case "nonzero":
    console.log(JSON.stringify({ kind: "ExecCredential", apiVersion, status }));
    console.error(helperMarker);
    process.exitCode = 1;
    break;
  case "wrong-version":
    console.log(JSON.stringify({ kind: "ExecCredential", apiVersion: "client.authentication.k8s.io/v2", status }));
    break;
  default:
    console.log(JSON.stringify({ kind: "ExecCredential", apiVersion, status }));
}
