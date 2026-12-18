// SPDX-License-Identifier: Apache-2.0
// Run with SSW_CLI pointing to a built watcher dist/cli/main.js.
import assert from "node:assert/strict";
import { cp, mkdir, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { registerFleet } from "../lib/fleet-registration.mjs";
import { fakeApi } from "./fake-api.mjs";
import { fleetMembers } from "./fleet-fixture.mjs";

assert.ok(process.env.SSW_CLI, "Set SSW_CLI to the built watcher's dist/cli/main.js");
const dist = resolve(process.env.SSW_CLI, "../..");
const fromWatcher = (name) => import(pathToFileURL(join(dist, name)));
const { Daemon } = await fromWatcher("daemon/daemon.js");
const { SourceRegistry } = await fromWatcher("daemon/registry.js");
const { resolvePaths } = await fromWatcher("protocol/paths.js");
const { connectDaemon } = await fromWatcher("protocol/client.js");
const { installPlugin, pluginStateDir } = await fromWatcher("plugin/install.js");
const source = process.env.SSW_PLUGIN_DIR ?? fileURLToPath(new URL("../", import.meta.url));

const scenario = process.argv[2] ?? "healthy";
assert.ok(["healthy", "disrupted", "shared"].includes(scenario));
const fullHorizonMs = 1_850_000;
const horizonMs = process.argv[3] === undefined ? fullHorizonMs : Number(process.argv[3]) * 1000;
assert.ok(Number.isSafeInteger(horizonMs) && horizonMs > 0);
const fixtures = [];
let daemon;
let connection;
try {
  for (let index = 0; index < (scenario === "shared" ? 1 : 6); index++) fixtures.push(await fakeApi());
  const { dir, target } = fixtures[0];
  const paths = resolvePaths({ SSW_STATE_DIR: join(dir, "w") });
  const plugin = join(dir, "candidate");
  await mkdir(plugin);
  for (const file of ["lib", "main.mjs", "plugin.json"]) await cp(join(source, file), join(plugin, file), { recursive: true });

  // Skip idle time between collector ticks only. The daemon and plugin share the
  // same epoch offset; real I/O, host queue time, RPC deadlines and ledgers run normally.
  const clockFile = join(dir, "offset");
  let offset = 0;
  await writeFile(clockFile, "0");
  await writeFile(join(plugin, "clock.mjs"), `import { readFileSync } from "node:fs";
const now = Date.now;
Date.now = () => now() + Number(readFileSync(${JSON.stringify(clockFile)}, "utf8"));
await import("./main.mjs");\n`);
  const clock = { now: () => Date.now() + offset };
  const manifestPath = join(plugin, "plugin.json");
  const manifest = JSON.parse(await readFile(manifestPath, "utf8"));
  manifest.command = ["node", "clock.mjs"];
  await writeFile(manifestPath, JSON.stringify(manifest));
  installPlugin(paths, plugin, []);
  const inputs = [[], []];
  const sharedTargets = scenario === "shared" ? [80] : [8, 24, 23, 24];
  const start = () => (startedAt === undefined ? 0 : clock.now() - startedAt);
  let startedAt;
  let observing = false;
  let retryAfterAt;
  const retries = [[], []];
  const firstApiMs = [];
  let peakRequests = 0;
  for (const [origin, api] of fixtures.entries()) {
    const routes = new Map();
    for (const fleet of [0, 1]) {
      const count = sharedTargets[origin] ?? Number(fleet === origin - sharedTargets.length);
      // Put the disrupted member first so the fault is exercised before recovery.
      const offset = scenario === "disrupted" && origin >= sharedTargets.length ? 0
        : sharedTargets.slice(0, origin).reduce((a, b) => a + b, scenario === "disrupted" ? 1 : 0);
      const members = fleetMembers(api, count, 100 * fleet + offset);
      // fleetMembers creates an origin's responder each time; keep both ranges.
      const respond = api.respond;
      for (const [name, member] of members) {
        routes.set(name, respond);
        inputs[fleet].push(member.target);
      }
    }
    api.respond = (call) => {
      const name = call.path.match(/\/(web-\d+)$/)?.[1] ?? call.query.get("labelSelector")?.slice(4);
      if (observing) {
        const fleet = Number(name.slice(4)) >= 100 ? 1 : 0;
        firstApiMs[fleet] ??= start();
        peakRequests = Math.max(peakRequests, fixtures.reduce((sum, { activeRequests }) => sum + activeRequests, 0));
        if (scenario === "disrupted" && origin === 4) {
          retries[0].push(start());
          if (retryAfterAt === undefined) {
            retryAfterAt = start();
            return { status: 429, headers: { "retry-after": "60" } };
          }
          if (start() < 90_000) return { status: 503 };
        }
        if (scenario === "disrupted" && origin === 5) {
          retries[1].push(start());
          return; // Hold open until the client's command timeout.
        }
      }
      return { ...routes.get(name)(call), delay: !observing ? 0 : origin === 0 && scenario !== "shared" ? 1600 : 35 };
    };
  }
  const urls = [];
  for (const [fleet, targets] of inputs.entries()) {
    assert.equal(targets.length, 80);
    const file = join(dir, `targets-${fleet}.json`);
    await writeFile(file, JSON.stringify(targets), { mode: 0o600 });
    urls.push(await registerFleet(pluginStateDir(paths, "kubernetes"), file, target.image, 1800));
  }
  for (const api of fixtures) api.calls.length = 0;
  daemon = new Daemon({ paths, sources: new SourceRegistry(), clock, manual: true, idleExitMs: 0 });
  await daemon.start();
  daemon.app.firstReadWaitMs = 0;
  ({ connection } = await connectDaemon({ paths, role: "adapter", client: "benchmark" }));
  await connection.request("session.bind", { harness: "fake", hostId: "benchmark", nativeSessionId: "fleet-benchmark", tier: "message" });
  await Promise.all(urls.map((url) => connection.request("watch.add", { source: url, reason: "Synthetic throughput measurement" })));
  startedAt = clock.now();
  observing = true;

  const outcomes = new Map();
  const batchTimes = [];
  const starts = new Map();
  const beforeRecovery = new Map();
  const coverage = new Map();
  const emptyReads = new Map();
  const rows = () => daemon.store.all("SELECT * FROM collection_groups ORDER BY id");
  while (start() < horizonMs) {
    const due = rows().filter(({ state, next_run_at }) => state !== "completed" && next_run_at <= clock.now());
    for (const { id } of due) {
      const times = starts.get(id) ?? [];
      times.push(start());
      starts.set(id, times);
    }
    if (due.length) {
      const tick = start();
      await daemon.collect();
      batchTimes.push(start() - tick);
    }
    for (const row of rows()) {
      const cache = JSON.parse(row.cache_json);
      const entries = Object.entries(cache).filter(([key]) => /^t\d+$/.test(key)).map(([, value]) => JSON.parse(value));
      const complete = entries.filter(({ observedAt }) => observedAt !== undefined).length;
      if (start() < 90_000) beforeRecovery.set(row.id, complete);
      coverage.set(row.id, Math.max(coverage.get(row.id) ?? 0, complete));
      if (due.some(({ id, cache_json }) => id === row.id && cache_json === row.cache_json)) {
        emptyReads.set(row.id, (emptyReads.get(row.id) ?? 0) + 1);
      }
      if (row.state === "completed" && !outcomes.has(row.id)) {
        const oldest = Math.min(...entries.filter(({ observedAt }) => observedAt !== undefined).map(({ observedAt }) => observedAt));
        outcomes.set(row.id, { terminal: row.terminal, elapsedMs: start(), oldestMs: clock.now() - oldest, complete });
      }
    }
    const active = rows().filter(({ state }) => state !== "completed");
    if (!active.length) break;
    const next = Math.min(...active.map(({ next_run_at }) => next_run_at));
    // Reproduce the one-second polling grid, including when a long tick crosses it.
    const elapsed = start();
    const tick = Math.max(Math.floor(elapsed / 1000) + 1, Math.ceil((next - startedAt) / 1000)) * 1000;
    offset += Math.max(0, tick - elapsed);
    await writeFile(clockFile, String(offset));
  }

  const p = (values, fraction) => values.toSorted((a, b) => a - b)[Math.ceil(values.length * fraction) - 1];
  const budgets = daemon.collector.budgets.snapshot(clock.now()).map(({ budgetKey, used, reserved }) => ({
    fleet: urls.findIndex((url) => url.endsWith(budgetKey.split(":").at(-1))) + 1, used, reserved,
  }));
  console.log(JSON.stringify({ scenario, horizonMs, version: manifest.version, concurrency: manifest.concurrency, firstApiMs, peakRequests,
    fleets: rows().map(({ id, last_error, state, source_url }) => {
      const times = starts.get(id) ?? [];
      const gaps = times.slice(1).map((time, index) => time - times[index]);
      return { fleet: urls.indexOf(source_url) + 1, state, last_error, reads: times.length, p50GapMs: p(gaps, 0.5), p95GapMs: p(gaps, 0.95),
        emptyReads: emptyReads.get(id) ?? 0, beforeRecovery: beforeRecovery.get(id), coverage: coverage.get(id), ...outcomes.get(id) };
    }), p95TickMs: p(batchTimes, 0.95), longestTickMs: Math.max(...batchTimes),
    callsByOrigin: fixtures.map(({ calls }) => calls.length), peakByOrigin: fixtures.map(({ peakRequests }) => peakRequests),
    budgets, retries,
  }, null, 2));
  if (!process.env.SSW_PLUGIN_DIR && horizonMs === fullHorizonMs) {
    const outcome = (fleet) => outcomes.get(rows().find(({ source_url }) => source_url === urls[fleet]).id);
    assert.equal(outcome(0)?.terminal, "verified");
    assert.ok(outcome(0).elapsedMs < 1_800_000 && outcome(0).oldestMs < 1_800_000);
    assert.equal(outcome(1)?.terminal, scenario === "disrupted" ? "fleet-expired" : "verified");
    assert.equal(outcome(1).complete, scenario === "disrupted" ? 79 : 80);
    assert.ok(fixtures.every(({ peakRequests, calls }) => peakRequests === 1 && calls.length <= 600));
    assert.ok(scenario === "shared" ? peakRequests === 1 : peakRequests > 2 && peakRequests <= 10);
    assert.ok(fixtures.every(({ calls }) => calls.every(({ path }) => /\/deployments\/web-\d+$/.test(path))));
    if (scenario !== "disrupted") {
      assert.deepEqual(budgets.map(({ used }) => used).sort(), [241, 241]);
    }
    assert.ok(budgets.every(({ reserved, used }) => reserved === 0 && used <= manifest.budget.callsPerHour));
    assert.equal(fixtures.reduce((sum, { calls }) => sum + calls.length, 0), budgets.reduce((sum, { used }) => sum + used, 0));
    if (scenario === "disrupted") {
      assert.ok(retries[0][1] - retries[0][0] >= 60_000, "honor Retry-After");
      assert.ok(retries[1].length > 1 && retries[1].length < 30, "retry the unreachable member with backoff");
    }
  }
} finally {
  connection?.close();
  await daemon?.stop();
  await Promise.all(fixtures.map((api) => api.close()));
}
