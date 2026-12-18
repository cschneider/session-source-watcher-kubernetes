// SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { once } from "node:events";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { delimiter, join } from "node:path";
import { fileURLToPath } from "node:url";

const fakeBin = fileURLToPath(new URL("./bin", import.meta.url));
process.env.PATH = `${fakeBin}${delimiter}${process.env.PATH}`;

export const deploymentPath = "/apis/apps/v1/namespaces/example/deployments/web";
export const replicaSetsPath = "/apis/apps/v1/namespaces/example/replicasets";
export const podsPath = "/api/v1/namespaces/example/pods";
export const deployment = {
  apiVersion: "apps/v1", kind: "Deployment",
  metadata: { name: "web", namespace: "example", uid: "test-deployment-uid", generation: 1 },
  spec: { selector: { matchLabels: { app: "web" } }, template: { spec: { containers: [{ name: "web", image: "example.invalid/web:v1" }] } } },
};

export function converged(fixture) {
  const current = structuredClone(deployment);
  current.metadata.generation = 2;
  current.spec.replicas = 2;
  current.spec.template.metadata = { labels: { app: "web" } };
  current.spec.template.spec.containers[0].image = fixture.target.image;
  current.status = { observedGeneration: 2, updatedReplicas: 2, replicas: 2, readyReplicas: 2, availableReplicas: 2 };
  const owner = (kind, metadata) => ({ kind, apiVersion: "apps/v1", name: metadata.name, uid: metadata.uid, controller: true });
  const rs = {
    apiVersion: "apps/v1", kind: "ReplicaSet",
    metadata: { namespace: "example", name: "web-current", uid: "current-rs", ownerReferences: [owner("Deployment", current.metadata)] },
    spec: { template: structuredClone(current.spec.template) },
  };
  rs.spec.template.metadata.labels["pod-template-hash"] = "current";
  const pods = ["a", "b"].map((suffix) => ({
    apiVersion: "v1", kind: "Pod",
    metadata: { namespace: "example", name: `web-${suffix}`, uid: `pod-${suffix}`, ownerReferences: [owner("ReplicaSet", rs.metadata)] },
    spec: structuredClone(current.spec.template.spec),
    status: { phase: "Running", conditions: [{ type: "Ready", status: "True" }], containerStatuses: [
      { name: "web", image: fixture.target.image, ready: true, state: { running: {} } },
    ] },
  }));
  return { current, sets: [rs], pods };
}

export async function fakeApi() {
  const dir = await mkdtemp(join(tmpdir(), "ssw-kubernetes-"));
  let server;
  const close = async () => {
    if (server?.listening) await new Promise((resolve) => server.close(resolve));
    await rm(dir, { recursive: true, force: true });
  };
  try {
    const calls = [];
    const list = (kind, items = [], continuation = "") => ({
      apiVersion: kind === "PodList" ? "v1" : "apps/v1", kind, metadata: { continue: continuation }, items,
    });
    const fixture = {
      dir, calls, list, close, state: join(dir, "plugin"), kubeconfig: join(dir, "kubeconfig"), activeRequests: 0, peakRequests: 0,
      respond({ path }) {
        if (path === deploymentPath) return { body: deployment };
        if (path === replicaSetsPath) return { body: list("ReplicaSetList") };
        if (path === podsPath) return { body: list("PodList") };
        return { status: 404, body: { kind: "Status", reason: "NotFound" } };
      },
    };
    server = createServer((request, response) => {
      const { pathname: path, searchParams: query } = new URL(request.url, "https://example.invalid");
      const call = { method: request.method, path, query, args: JSON.parse(request.headers["x-fake-kubectl-args"]) };
      calls.push(call);
      fixture.activeRequests++;
      fixture.peakRequests = Math.max(fixture.peakRequests, fixture.activeRequests);
      response.on("close", () => { fixture.activeRequests--; });
      const reply = fixture.respond(call);
      if (!reply) return; // Hold the response open for deadline and cancellation cases.
      const { status = 200, headers = {}, body, delay = 0 } = reply;
      const send = () => {
        response.writeHead(status, { "content-type": "application/json", ...headers });
        response.end(JSON.stringify(body ?? {}));
      };
      if (delay) setTimeout(send, delay); else send();
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const origin = `http://127.0.0.1:${server.address().port}`;
    fixture.config = async () => ({
      apiVersion: "v1", kind: "Config", "current-context": "ignored",
      contexts: [{ name: "test", context: { cluster: "example", user: "watcher", namespace: "ignored" } }],
      clusters: [{ name: "example", cluster: { server: origin } }],
      users: [{ name: "watcher", user: { token: "fake-kubeconfig-token" } }],
    });
    fixture.writeConfig = (config) => writeFile(fixture.kubeconfig, JSON.stringify(config), { mode: 0o600 });
    fixture.target = { kubeconfig: fixture.kubeconfig, context: "test", namespace: "example", deployment: "web", container: "web", image: "example.invalid/web:v2" };
    await mkdir(fixture.state, { mode: 0o700 });
    await fixture.writeConfig(await fixture.config());
    assert.ok(server.listening);
    return fixture;
  } catch (error) {
    await close();
    throw error;
  }
}
