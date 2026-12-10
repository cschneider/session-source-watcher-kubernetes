// SPDX-License-Identifier: Apache-2.0
// What a person needs from a rollout watch: the stage, progress, problems and time in stage.
import { imageTag } from "./rollout.mjs";

const BAD_WAITING = new Set(["CrashLoopBackOff", "ImagePullBackOff", "ErrImagePull", "CreateContainerConfigError",
  "CreateContainerError", "InvalidImageName", "RunContainerError"]);

/** The most telling problem among the given Pods, such as "1 pod CrashLoopBackOff, 5 restarts". */
export function podProblem(pods) {
  const found = new Map();
  for (const pod of pods ?? []) {
    if (pod?.metadata?.deletionTimestamp != null) continue;
    let reason;
    let restarts = 0;
    for (const status of pod?.status?.containerStatuses ?? []) {
      const waiting = status?.state?.waiting?.reason;
      if (BAD_WAITING.has(waiting)) {
        reason = waiting;
        restarts = Math.max(restarts, Number(status.restartCount) || 0);
      }
    }
    if (!reason && pod?.status?.phase === "Pending") {
      const scheduled = (pod.status.conditions ?? []).find((condition) => condition?.type === "PodScheduled");
      if (scheduled?.status === "False" && scheduled.reason) reason = scheduled.reason;
    }
    if (!reason) continue;
    const entry = found.get(reason) ?? { count: 0, restarts: 0 };
    entry.count++;
    entry.restarts = Math.max(entry.restarts, restarts);
    found.set(reason, entry);
  }
  const [reason, entry] = [...found.entries()].sort((a, b) => b[1].count - a[1].count)[0] ?? [];
  if (!reason) return undefined;
  return `${entry.count} pod${entry.count === 1 ? "" : "s"} ${reason}${entry.restarts ? `, ${entry.restarts} restart${entry.restarts === 1 ? "" : "s"}` : ""}`;
}

export function duration(ms) {
  const minutes = Math.floor(Math.max(0, ms) / 60_000);
  if (minutes < 1) return "<1 min";
  if (minutes < 60) return `${minutes} min`;
  return `${Math.floor(minutes / 60)} h ${minutes % 60} min`;
}

const PHASES = {
  "not-applied": "Not applied yet",
  updating: "Updating pods",
  starting: "Starting pods",
  verifying: "Verifying",
  verified: "Verified",
  stuck: "Stuck",
  paused: "Paused",
  superseded: "Superseded",
  unreachable: "Unreachable",
};

/** The phase a person sees for a rollout read's state and facts. */
export function phaseOf(state, facts = {}) {
  if (state === "waiting-for-image" || state === "waiting-for-template") return "not-applied";
  if (state === "progressing") return facts.updated !== undefined && facts.desired !== undefined && facts.updated >= facts.desired ? "starting" : "updating";
  if (state === "blocked-stale") return facts.unreachable ? "unreachable" : "stuck";
  return PHASES[state] ? state : "stuck";
}

/** Label, summary and progress for one target. `since` is when it entered its phase. */
export function targetView(target, state, facts = {}, detail = "", since, now = Date.now()) {
  const phase = phaseOf(state, facts);
  const age = since === undefined ? "" : ` · ${duration(now - since)}`;
  const { generation, desired, updated, available, ready, problem, deployedImage } = facts;
  let summary;
  if (phase === "not-applied") {
    if (target.minGeneration && generation !== undefined && generation < target.minGeneration) {
      summary = `Generation ${generation} deployed; waiting for ${target.minGeneration}`;
    } else if (!target.conditions && deployedImage) {
      summary = `Running :${imageTag(deployedImage)}; waiting for :${imageTag(target.image)}`;
    } else summary = "Waiting for the new pod template";
  } else if (phase === "updating") {
    summary = desired !== undefined ? `${updated ?? 0}/${desired} pods updated, ${available ?? 0} available` : "Waiting for the controller";
  } else if (phase === "starting") {
    summary = `${ready ?? 0}/${desired} new pods ready`;
  } else if (phase === "verifying") {
    summary = `${desired}/${desired} new pods ready; confirming`;
  } else if (phase === "verified") {
    summary = `${desired}/${desired} new pods ready`;
  } else summary = detail.replace(/\.$/, "");
  if (problem && phase !== "verified") summary = `${problem} · ${summary}`;
  const total = desired > 0 ? desired : undefined;
  const done = phase === "verified" || phase === "verifying" ? total : phase === "starting" ? ready : phase === "updating" ? available : undefined;
  return {
    phase,
    label: PHASES[phase],
    summary: `${summary}${age}`.slice(0, 120),
    ...(total && done !== undefined ? { progress: { done: Math.min(done, total), total } } : {}),
  };
}
