// SPDX-License-Identifier: Apache-2.0
// Real watcher daemon and packaged adapters; desktop host APIs are fixtures.
import assert from "node:assert/strict";
import { execFile, fork } from "node:child_process";
import { EventEmitter, on, once } from "node:events";
import { copyFile, mkdir, readdir, readFile, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { setTimeout } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { converged, deploymentPath, fakeApi, podsPath, replicaSetsPath } from "./fake-api.mjs";
import { fleetMembers } from "./fleet-fixture.mjs";

const args = ["SSW_CLI", "SSW_PLUGIN_DIR"].map((name) => {
  assert.ok(process.env[name], `Set ${name} to the built CLI or unpacked plugin.`);
  return resolve(process.env[name]);
});
const [cli, plugin] = args;
const dist = resolve(cli, "../..");
const fromWatcher = (path) => import(pathToFileURL(join(dist, path)));
const fixture = await fakeApi();
// Set before importing any adapter. These tests never use the default paths or spawn a fallback daemon.
process.env.SSW_STATE_DIR = join(fixture.dir, "w");
process.env.SSW_DAEMON_COMMAND = JSON.stringify([process.execPath, "-e", "process.exit(1)"]);
delete process.env.SSW_DEBUG_LOG;
const exec = promisify(execFile);
const ssw = async (...args) => (await exec(process.execPath, [cli, ...args], { timeout: 25_000 })).stdout.trim();

async function openChamber() {
  const { default: adapter } = await fromWatcher("openchamber-extension/plugin/index.js");
  const storage = new Map();
  const inbox = [];
  const events = new EventEmitter();
  const tools = new Map();
  const sessionID = "ses_kubernetes_smoke";
  const host = {
    storage: {
      get: (key) => storage.get(key), set: (key, value) => storage.set(key, value),
      scan: ({ prefix }) => ({ entries: [...storage.keys()].filter((key) => key.startsWith(prefix)).map((key) => ({ key })) }),
    },
    session: {
      hook: () => {}, get: () => ({ id: sessionID, time: {} }), context: () => inbox,
      synthetic(input) {
        const message = { ...input, type: "synthetic" };
        inbox.push(message);
        setImmediate(() => events.emit("inbox", { type: "session.inbox.delivered", data: { sessionID, inboxID: input.id } }));
        return message;
      },
    },
    event: {
      async *subscribe({ signal }) { for await (const [event] of on(events, "inbox", { signal })) yield event; },
    },
    tool: { transform: (edit) => edit({ add: (tool) => tools.set(tool.name, tool) }) },
  };
  let stop = await adapter.setup(host);
  return {
    name: "OpenChamber",
    async tool(name, args) {
      const { content } = await tools.get(`watch_${name}`).execute(args, { sessionID });
      const reply = JSON.parse(content);
      assert.ok(!reply.error, reply.error);
      return JSON.stringify(reply);
    },
    messages: () => inbox.map((message) => message.text),
    async reload() { stop(); stop = await adapter.setup(host); },
    close: () => stop(),
  };
}

async function copilot() {
  const ext = join(fixture.dir, "copilot");
  const sdk = join(ext, "node_modules/@github/copilot-sdk");
  await mkdir(sdk, { recursive: true });
  await copyFile(join(dist, "copilot-plugin/com.github.copilot/extensions/session-source-watcher/extension.mjs"), join(ext, "extension.mjs"));
  await writeFile(join(sdk, "package.json"), JSON.stringify({ type: "module", exports: { "./extension": "./extension.js" } }));
  await writeFile(join(sdk, "extension.js"), `
    import { appendFileSync, readFileSync } from "node:fs";
    const history = new URL("../../../history.jsonl", import.meta.url);
    export function createCanvas(options) { return { options }; }
    export async function joinSession(config) {
      const sessionId = "kubernetes-smoke";
      let observe;
      process.on("message", async ({ name, args }) => {
        const tool = config.tools.definitions.find((tool) => tool.name === "watch_" + name);
        process.send({ reply: await tool.handler(args, { sessionId }) });
      });
      process.send({ ready: true });
      return {
        sessionId, on(handler) { observe = handler; }, log() {},
        getEvents: async () => readFileSync(history, "utf8").trim().split("\\n").map(JSON.parse),
        send: async ({ prompt, clientTurnId }) => {
          const event = { type: "user.message", data: { clientTurnId } };
          appendFileSync(history, JSON.stringify(event) + "\\n");
          setImmediate(() => observe(event));
          process.send({ prompt });
          return clientTurnId;
        },
      };
    }
  `);
  const messages = [];
  let child;
  async function start() {
    child = fork(join(ext, "extension.mjs"));
    child.on("message", ({ prompt }) => { if (prompt) messages.push(prompt); });
    try {
      const [message] = await once(child, "message", { signal: AbortSignal.timeout(5000) });
      assert.equal(message.ready, true);
    } catch (error) {
      await close();
      throw error;
    }
  }
  async function close() {
    if (child.exitCode !== null || child.signalCode !== null) return;
    const exited = once(child, "exit");
    child.kill();
    await exited;
  }
  await start();
  return {
    name: "Copilot",
    async tool(name, args) {
      const signal = AbortSignal.timeout(10_000);
      const reply = once(child, "message", { signal });
      child.send({ name, args });
      let [message] = await reply;
      while (!message.reply) [message] = await once(child, "message", { signal });
      const result = message.reply;
      assert.equal(result.resultType, "success", result.textResultForLlm);
      return result.textResultForLlm;
    },
    messages: () => messages,
    async reload() { await close(); await start(); },
    close,
  };
}

const adapters = [];
let daemon;
try {
  const { Daemon } = await fromWatcher("daemon/daemon.js");
  const { SourceRegistry } = await fromWatcher("daemon/registry.js");
  const { FakeClock } = await fromWatcher("core/clock.js");
  const { resolvePaths } = await fromWatcher("protocol/paths.js");
  const { connectDaemon } = await fromWatcher("protocol/client.js");
  const clock = new FakeClock(Date.now());
  const paths = resolvePaths();
  async function startDaemon() {
    daemon = new Daemon({ paths, sources: new SourceRegistry(), clock, manual: true, idleExitMs: 0 });
    await daemon.start();
  }
  await ssw("plugin", "install", plugin);
  const { kubeconfig, context, namespace, deployment: name, container, image } = fixture.target;
  const url = await ssw("plugin", "run", "kubernetes", "register", "--kubeconfig", kubeconfig, "--context", context,
    "--namespace", namespace, "--deployment", name, "--container", container, "--image", image);
  await startDaemon();
  adapters.push(await openChamber());
  adapters.push(await copilot());
  const admin = async (method, params) => {
    const { connection } = await connectDaemon({ paths, role: "cli", client: "smoke" });
    try { return await connection.request(method, params); } finally { connection.close(); }
  };
  async function collect() {
    await daemon.collect();
    await daemon.deliver();
  }
  const views = async () => {
    const sessions = await admin("sessions.list", {});
    const lists = await Promise.all(sessions.map(({ id }) => admin("watch.list", { session: id })));
    return lists.flatMap(({ watches }) => watches);
  };
  const states = async () => (await views()).map(({ state }) => state);
  assert.deepEqual(await states(), [], "registration is not enrollment");
  const enroll = () => Promise.all(adapters.map((adapter) => adapter.tool("add", { source: url, reason: "Synthetic rollout" })));
  daemon.app.firstReadWaitMs = 3000;
  const enrolling = enroll();
  const enrollmentDeadline = Date.now() + 2000;
  while ((await states()).length !== 2) {
    assert.ok(Date.now() < enrollmentDeadline, "both adapters enrolled their watch");
    await setTimeout(10);
  }
  await collect();
  for (const added of await enrolling) {
    assert.match(added, /Not applied yet.*example\/web/);
    assert.match(added, /(?:"checkedAt":"|first read )\d{4}-\d{2}-\d{2}T/);
  }
  daemon.app.firstReadWaitMs = 0;
  for (const adapter of adapters) assert.match(await adapter.tool("list", {}), /Not applied yet.*example\/web/);
  const healthy = converged(fixture);
  let current = structuredClone(healthy.current);
  current.status.availableReplicas = 1;
  fixture.respond = ({ path }) => {
    if (path === deploymentPath) return { body: current };
    if (path === replicaSetsPath) return { body: fixture.list("ReplicaSetList", healthy.sets) };
    assert.equal(path, podsPath);
    return { body: fixture.list("PodList", healthy.pods) };
  };
  for (let i = 0; i < 2; i++) { clock.advance(300_000); await collect(); }
  for (const adapter of adapters) {
    assert.match(await adapter.tool("list", {}), /(Updating|Starting) pods.*example\/web/);
    assert.deepEqual(adapter.messages(), [], "progress did not reach the host");
  }
  current.spec.paused = true;
  for (let i = 0; i < 2; i++) { clock.advance(300_000); await collect(); }
  for (const adapter of adapters) assert.match(adapter.messages().at(-1), /Paused/);

  current = healthy.current;
  for (let i = 0; i < 2; i++) { clock.advance(300_000); await collect(); }
  assert.deepEqual(await states(), ["active", "active"], "nomination does not complete either watch");
  for (const adapter of adapters) assert.equal(adapter.messages().filter((text) => /Verified/.test(text)).length, 0);
  await daemon.stop();
  await startDaemon();
  await Promise.all(adapters.map((adapter) => adapter.reload()));
  await Promise.all(adapters.map((adapter) => adapter.tool("list", {})));
  await collect();
  assert.deepEqual(await states(), ["completed", "completed"]);
  assert.deepEqual((await views()).map(({ status }) => status.label), ["Verified", "Verified"]);
  for (const adapter of adapters) assert.equal(adapter.messages().filter((text) => /Verified/.test(text)).length, 1, adapter.name);

  await Promise.all(adapters.map((adapter) => adapter.reload()));
  await Promise.all(adapters.map((adapter) => adapter.tool("list", {})));
  await collect();
  for (const adapter of adapters) assert.equal(adapter.messages().filter((text) => /Verified/.test(text)).length, 1, "reload did not repeat delivery");

  clock.advance(1000);
  await enroll();
  assert.deepEqual(await states(), ["active", "active"], "rerun does not reuse old closure");
  await collect();
  assert.deepEqual(await states(), ["active", "active"], "rerun starts with a fresh sample");
  clock.advance(300_000);
  await collect();
  assert.deepEqual(await states(), ["active", "active"], "rerun waits for its own sweep");
  await collect();
  assert.deepEqual(await states(), ["completed", "completed"]);
  assert.deepEqual((await views()).map(({ status }) => status.label), ["Verified (already matching)", "Verified (already matching)"]);
  for (const adapter of adapters) {
    const verified = adapter.messages().filter((text) => /Verified/.test(text));
    assert.equal(verified.length, 2);
    assert.match(verified[1], /already matching/);
  }

  await enroll();
  for (const adapter of adapters) {
    const list = await adapter.tool("list", {});
    const match = list.match(/(w-[a-z0-9]{6})/);
    assert.ok(match, list);
    const watch = match[1];
    const revision = Number(list.match(/(?:"revision":|revision )(\d+)/)?.[1]);
    assert.ok(revision > 0, list);
    assert.match(await adapter.tool("pause", { watch, expectedRevision: revision }), /paused/i);
    assert.match(await adapter.tool("remove", { watch, expectedRevision: revision + 1 }), /removed/i);
  }
  assert.deepEqual(await states(), []);
  const before = fixture.calls.length;
  clock.advance(300_000);
  await collect();
  assert.equal(fixture.calls.length, before, "removed watches did not read the API");
  console.log("Packaged plugin passed both adapter-host fixtures: enrollment, labels, quiet progress, blocker delivery, restart, one completion per session, reload, rerun, pause and remove.");

  const members = fleetMembers(fixture, 5);
  const fleetTargets = join(fixture.dir, "fleet.json");
  await writeFile(fleetTargets, JSON.stringify([...members.values()].map(({ target }) => target)), { mode: 0o600 });
  const registerFleet = async (...args) => (await ssw("plugin", "run", "kubernetes", "register-fleet", "--targets", fleetTargets,
    "--image", image, ...args)).split("\n")[0];
  const fleet = await registerFleet();
  await Promise.all(adapters.map((adapter) => adapter.tool("add", { source: fleet, reason: "Synthetic fleet" })));
  assert.deepEqual(await states(), ["active", "active"], "one subscription per adapter, no hidden target watches");
  const messageCounts = adapters.map((adapter) => adapter.messages().length);
  const advance = async () => { clock.advance(10_000); await collect(); };
  await advance();
  for (const adapter of adapters) assert.match(await adapter.tool("list", {}), /Deployment-level · 0\/5 verified · 5 ready · 0 updating · 0 waiting · 0 stuck · 0 observing/);
  assert.deepEqual(adapters.map((adapter) => adapter.messages().length), messageCounts, "fleet progress is quiet");
  for (let i = 0; i < 2; i++) await advance();
  assert.deepEqual(await states(), ["active", "active"], "fleet is still active after the batched verification pass nominates success");
  for (const adapter of adapters) assert.match(await adapter.tool("list", {}), /5\/5 verified/);

  // The final read prioritizes the oldest member of the completed pass. Derive it
  // from the fixture's GETs rather than assuming it is first on the fixed target list.
  const mostRecent = new Map();
  for (const [i, { path }] of fixture.calls.entries()) {
    const name = path.match(/\/deployments\/(web-\d+)$/)?.[1];
    if (name) mostRecent.set(name, i);
  }
  const [[oldest]] = [...mostRecent].sort((a, b) => a[1] - b[1]);
  const revert = members.get(oldest);
  const original = structuredClone(revert.current);
  revert.current.metadata.generation++;
  revert.current.spec.template.spec.containers[0].image = "example.invalid/web:reverted";
  await daemon.stop();
  await startDaemon();
  await Promise.all(adapters.map((adapter) => adapter.reload()));
  await Promise.all(adapters.map((adapter) => adapter.tool("list", {})));
  clock.advance(10_000); // The restarted collector reads after all sweep samples finished.
  await collect();
  assert.deepEqual(await states(), ["active", "active"], "a final read after daemon restart rejects a reverted Deployment");
  for (const adapter of adapters) {
    assert.match(await adapter.tool("list", {}), /Deployment-level · 4\/5 verified · 0 ready · 0 updating · 0 waiting · 1 stuck · 0 observing/);
    assert.match(adapter.messages().join("\n"), /Fleet target blocked.*newer Deployment generation/s, adapter.name);
    assert.equal(adapter.messages().filter((text) => /Fleet verified/.test(text)).length, 0);
  }

  revert.current = original;
  for (let i = 0; i < 15 && (await states()).includes("active"); i++) await advance();
  assert.deepEqual(await states(), ["completed", "completed"]);
  await Promise.all(adapters.map((adapter) => adapter.reload()));
  await Promise.all(adapters.map((adapter) => adapter.tool("list", {})));
  await advance();
  for (const adapter of adapters) assert.equal(adapter.messages().filter((text) => /Fleet verified \(Deployment-level\)/.test(text)).length, 1);

  const expiry = await registerFleet("--timeout-s", "90");
  assert.match(await ssw("plugin", "run", "kubernetes", "fleet-targets", expiry), /#1 test: apps-0\/web-000/);
  members.get("web-000").error = { status: 403, body: {} };
  await adapters[0].tool("add", { source: expiry, reason: "Synthetic expiry" });
  for (let i = 0; i < 11; i++) await advance();
  assert.deepEqual(await states(), ["completed", "completed", "completed"]);
  const expiryMessages = adapters[0].messages().filter((text) => /Fleet expired/.test(text));
  assert.equal(expiryMessages.length, 1, adapters[0].messages().join("\n"));
  assert.match(expiryMessages[0], /Still unverified \(fleet target numbers\): 1–5\. Ready, awaiting confirmation: 2–5\./);
  console.log("Fleet smoke passed: fixed denominator, quiet progress, restart and rejected final sample, one success each, and a distinct expiry summary.");

  let signedIn = true;
  fixture.respond = () => signedIn ? { body: current } : { status: 401 };
  const loginUrl = (await ssw("plugin", "run", "kubernetes", "register", "--kubeconfig", kubeconfig, "--context", context,
    "--namespace", namespace, "--deployment", name, "--container", container, "--image", "example.invalid/web:v3")).split("\n")[0];
  signedIn = false;
  await Promise.all(adapters.map((adapter) => adapter.tool("add", { source: loginUrl, reason: "Synthetic login recovery" })));
  clock.advance(300_000);
  await collect();
  for (const adapter of adapters) assert.match(await adapter.tool("list", {}), /Login expired — run kubectl once to sign in again/);
  assert.equal((await states()).filter((state) => state === "active").length, 2);

  signedIn = true;
  for (let i = 0; i < 2; i++) { clock.advance(300_000); await collect(); }
  const privateData = /fake-kubectl-sensitive-stderr|fake-kubeconfig-token/;
  for (const adapter of adapters) {
    const list = await adapter.tool("list", {});
    assert.match(list, /Not applied yet.*example\/web/);
    assert.doesNotMatch(list, /Login expired/);
    assert.doesNotMatch(adapter.messages().join("\n"), privateData);
  }
  const entries = await readdir(process.env.SSW_STATE_DIR, { recursive: true, withFileTypes: true });
  for (const entry of entries.filter((entry) => entry.isFile())) {
    assert.doesNotMatch(await readFile(join(entry.parentPath, entry.name), "utf8"), privateData);
  }
  console.log("kubectl smoke passed: both adapters show the expired login, keep watches active and recover without exposing credentials or stderr.");
} finally {
  await Promise.allSettled(adapters.map((adapter) => adapter.close()));
  await daemon?.stop();
  await fixture.close();
}
