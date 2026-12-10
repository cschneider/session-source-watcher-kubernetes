// SPDX-License-Identifier: Apache-2.0
import { readdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { fileURLToPath } from "node:url";

export const tokenPrefix = "fake-exec-token-";
export const helperMarker = "private-fake-helper-output";

export async function configureExec(fixture, { version = "v1", interactiveMode = "IfAvailable", provideClusterInfo = false, nullEnv = false } = {}) {
  const control = join(fixture.dir, "exec-control.json");
  const runs = join(fixture.dir, "exec-runs");
  const config = await fixture.config();
  const apiVersion = `client.authentication.k8s.io/${version}`;
  const cluster = config.clusters[0].cluster;
  if (provideClusterInfo) cluster.extensions = [{ name: "client.authentication.k8s.io/exec", extension: { example: true } }];
  const exec = {
    command: process.execPath,
    args: [fileURLToPath(new URL("fake-exec.mjs", import.meta.url)), control, runs, "literal $(exit 8) argument"],
    env: nullEnv ? null : [{ name: "FAKE_EXEC_SETTING", value: "pinned" }],
    apiVersion, interactiveMode, provideClusterInfo,
  };
  config.users[0].user = { exec };
  const set = (mode = "token", options) => writeFile(control, JSON.stringify({ mode, apiVersion, provideClusterInfo, nullEnv, ...options }));
  await set();
  await fixture.writeConfig(config);
  return { config, exec, set, runs, invocations: async () => (await readFile(runs, "utf8").catch(() => "")).length };
}

export async function persistedText(dir) {
  const entries = await readdir(dir, { recursive: true, withFileTypes: true });
  const contents = await Promise.all(entries.filter((entry) => entry.isFile()).map((entry) => readFile(join(entry.parentPath, entry.name), "utf8")));
  return contents.join("\n");
}
