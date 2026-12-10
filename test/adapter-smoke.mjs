// SPDX-License-Identifier: Apache-2.0
// Real watcher daemon and packaged adapters; desktop host APIs are fixtures.
import assert from "node:assert/strict";
import { execFile, fork } from "node:child_process";
import { EventEmitter, on, once } from "node:events";
import { copyFile, mkdir, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";
import { setTimeout } from "node:timers/promises";
import { pathToFileURL } from "node:url";
import { promisify } from "node:util";
import { converged, deploymentPath, fakeApi, podsPath, replicaSetsPath } from "./fake-api.mjs";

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
  const states = async () => {
    const sessions = await admin("sessions.list", {});
    const lists = await Promise.all(sessions.map(({ id }) => admin("watch.list", { session: id })));
    return lists.flatMap(({ watches }) => watches.map(({ state }) => state));
  };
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
    assert.match(added, /Waiting for exact image.*example\/web/);
    assert.match(added, /(?:"checkedAt":"|first read )\d{4}-\d{2}-\d{2}T/);
  }
  daemon.app.firstReadWaitMs = 0;
  for (const adapter of adapters) assert.match(await adapter.tool("list", {}), /Waiting for exact image.*example\/web/);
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
    assert.match(await adapter.tool("list", {}), /Rollout progressing.*example\/web/);
    assert.deepEqual(adapter.messages(), [], "progress did not reach the host");
  }
  current.spec.paused = true;
  for (let i = 0; i < 2; i++) { clock.advance(300_000); await collect(); }
  for (const adapter of adapters) assert.match(adapter.messages().at(-1), /Deployment paused/);

  current = healthy.current;
  for (let i = 0; i < 2; i++) { clock.advance(300_000); await collect(); }
  assert.deepEqual(await states(), ["active", "active"], "nomination does not complete either watch");
  for (const adapter of adapters) assert.equal(adapter.messages().filter((text) => /Rollout verified/.test(text)).length, 0);
  await daemon.stop();
  await startDaemon();
  await Promise.all(adapters.map((adapter) => adapter.reload()));
  await Promise.all(adapters.map((adapter) => adapter.tool("list", {})));
  await collect();
  assert.deepEqual(await states(), ["completed", "completed"]);
  for (const adapter of adapters) assert.equal(adapter.messages().filter((text) => /Rollout verified/.test(text)).length, 1, adapter.name);

  await Promise.all(adapters.map((adapter) => adapter.reload()));
  await Promise.all(adapters.map((adapter) => adapter.tool("list", {})));
  await collect();
  for (const adapter of adapters) assert.equal(adapter.messages().filter((text) => /Rollout verified/.test(text)).length, 1, "reload did not repeat delivery");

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
  for (const adapter of adapters) {
    const verified = adapter.messages().filter((text) => /Rollout verified/.test(text));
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
} finally {
  await Promise.allSettled(adapters.map((adapter) => adapter.close()));
  await daemon?.stop();
  await fixture.close();
}
