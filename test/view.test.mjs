// SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { test } from "node:test";
import { duration, phaseOf, podProblem, targetView } from "../lib/view.mjs";

const target = { context: "east", namespace: "web", deployment: "frontend", container: "app", image: "registry.example.invalid/web:v2", minGeneration: 27 };

test("names the most common pod problem with its restarts", () => {
  const crash = (restarts) => ({ status: { phase: "Running", containerStatuses: [{ state: { waiting: { reason: "CrashLoopBackOff" } }, restartCount: restarts }] } });
  const pending = { status: { phase: "Pending", conditions: [{ type: "PodScheduled", status: "False", reason: "Unschedulable" }] } };
  assert.equal(podProblem([crash(5), crash(2), pending]), "2 pods CrashLoopBackOff, 5 restarts");
  assert.equal(podProblem([pending]), "1 pod Unschedulable");
  assert.equal(podProblem([{ status: { phase: "Running" } }]), undefined);
  assert.equal(podProblem([{ metadata: { deletionTimestamp: "x" }, ...pending }]), undefined);
});

test("describes each phase with progress and time in phase", () => {
  const now = 10 * 60_000;
  const waiting = targetView(target, "waiting-for-image", { generation: 26 }, "", 0, now);
  assert.equal(waiting.label, "Not applied yet");
  assert.equal(waiting.summary, "Generation 26 deployed; waiting for 27 · 10 min");
  const image = targetView({ ...target, minGeneration: null }, "waiting-for-image", { generation: 30, deployedImage: "registry.example.invalid/web:v1" }, "", now, now);
  assert.equal(image.summary, "Running :v1; waiting for :v2 · <1 min");
  const updating = targetView(target, "progressing", { desired: 3, updated: 1, available: 2 }, "", 0, now);
  assert.equal(updating.label, "Updating pods");
  assert.deepEqual(updating.progress, { done: 2, total: 3 });
  const crashing = targetView(target, "progressing", { desired: 3, updated: 3, ready: 1, problem: "1 pod CrashLoopBackOff, 5 restarts" }, "", 0, now);
  assert.equal(crashing.label, "Starting pods");
  assert.equal(crashing.summary, "1 pod CrashLoopBackOff, 5 restarts · 1/3 new pods ready · 10 min");
  assert.equal(targetView(target, "verified", { desired: 3 }).summary, "3/3 new pods ready");
  assert.equal(targetView(target, "blocked-stale", { unreachable: true }, "Request deadline reached.").label, "Unreachable");
  assert.equal(targetView(target, "blocked-stale", {}, "The Deployment exceeded its progress deadline.").summary, "The Deployment exceeded its progress deadline");
  assert.equal(phaseOf("paused"), "paused");
  assert.equal(duration(125 * 60_000), "2 h 5 min");
});
