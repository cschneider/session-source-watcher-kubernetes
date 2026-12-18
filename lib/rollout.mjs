// SPDX-License-Identifier: Apache-2.0
import { isDeepStrictEqual } from "node:util";
import { digest } from "./profile.mjs";
import { matchesTemplate } from "./template-conditions.mjs";
import { podProblem, phaseOf, targetView } from "./view.mjs";

export function imageTag(image) {
  const at = image.indexOf("@");
  if (at >= 0) return image.slice(at + 1, at + 20);
  const slash = image.lastIndexOf("/"), colon = image.lastIndexOf(":");
  return colon > slash ? image.slice(colon + 1) : "latest";
}

export function rolloutStatus(target, state, detail, alreadyMatching = false, facts = {}, since, now = Date.now()) {
  const blocked = ["paused", "blocked-stale", "superseded"].includes(state);
  const view = targetView(target, state, facts, detail, since, now);
  const label = alreadyMatching && (state === "verified" || state === "verifying") ? `${view.label} (already matching)` : view.label;
  return {
    state,
    label,
    summary: view.summary,
    title: `${target.deployment} @ ${target.context}`.slice(0, 100),
    nameForSummary: (() => { const name = `${target.namespace}/${target.deployment}`; return name.length > 32 ? `${name.slice(0, 31)}…` : name; })(),
    detail: [target.namespace, target.conditions ? "template conditions" : `${target.container} :${imageTag(target.image)}`,
      target.minGeneration ? `generation ≥${target.minGeneration}` : ""].filter(Boolean).join(" · ").slice(0, 200),
    ...(view.progress ? { progress: view.progress } : {}),
    turn: "none",
    urgency: blocked ? "immediate" : "passive",
    tone: blocked ? "attention" : state === "verified" ? "done" : "active",
    icon: [],
  };
}

function templateWithoutHash(template) {
  const labels = { ...template?.metadata?.labels };
  delete labels["pod-template-hash"];
  // PodTemplateSpec permits missing metadata and labels.
  return { ...template, metadata: { ...template?.metadata, labels } };
}

function imageOf(containers, name) {
  return Array.isArray(containers) ? containers.find((container) => container?.name === name)?.image : undefined;
}

function matchesIntent(containers, target) {
  return target.conditions ? matchesTemplate(containers, target.conditions) : imageOf(containers, target.container) === target.image;
}

function ownedBy(resource, target, kind, apiVersion, ownerKind, owner) {
  const metadata = resource?.metadata;
  if (resource?.kind !== kind || resource.apiVersion !== apiVersion || metadata?.namespace !== target.namespace ||
      typeof metadata.uid !== "string" || !metadata.uid || metadata.deletionTimestamp != null ||
      !Array.isArray(metadata.ownerReferences)) return false;
  const controllers = metadata.ownerReferences.filter((reference) => reference?.controller === true);
  return controllers.length === 1 && controllers[0].kind === ownerKind && controllers[0].apiVersion === "apps/v1" &&
    controllers[0].uid === owner.uid && controllers[0].name === owner.name;
}

function deploymentState(deployment, target, matchedGeneration, matching) {
  const { metadata, spec, status } = deployment;
  if (metadata.uid !== target.uid || metadata.deletionTimestamp != null) {
    return ["superseded", "The pinned Deployment is being deleted or was replaced. Register a replacement explicitly."];
  }
  if (spec?.paused === true) return ["paused", "The Deployment is paused."];
  if (spec?.replicas === 0) return ["blocked-stale", "The Deployment is scaled to zero."];
  if (status?.observedGeneration === metadata.generation && Array.isArray(status.conditions) &&
      status.conditions.some((condition) => condition?.type === "Progressing" && condition.reason === "ProgressDeadlineExceeded")) {
    return ["blocked-stale", "The Deployment exceeded its progress deadline."];
  }
  const waiting = target.conditions ? "waiting-for-template" : "waiting-for-image";
  if (metadata.generation < (target.minGeneration ?? 1)) return [waiting, "Waiting for the minimum Deployment generation."];
  if (!matching) {
    if (metadata.generation > Number(matchedGeneration)) return ["superseded", target.conditions
      ? "A newer Deployment generation no longer meets the template conditions."
      : "A newer Deployment generation specifies a different image."];
    return [waiting, target.conditions ? "The Deployment template does not meet the conditions." : "The named container does not specify the exact requested image."];
  }
  const desired = spec.replicas;
  if (!Number.isSafeInteger(desired) || desired < 1 || status?.observedGeneration !== metadata.generation ||
      ![status.updatedReplicas, status.replicas, status.availableReplicas].every((replicas) => replicas === desired)) {
    return ["progressing", "Waiting for the controller to observe this generation and update all desired replicas."];
  }
}

export async function observeDeployment(client, target, previous, final) {
  const deployment = await client.getDeployment(target.deployment);
  const { metadata, spec, status } = deployment;
  const cache = { ...interruptedSample(previous), seen: "true" };
  const matching = matchesIntent(spec?.template?.spec?.containers, target);
  if (matching && metadata.uid === target.uid && metadata.deletionTimestamp == null &&
      metadata.generation >= (target.minGeneration ?? 1)) cache.matchedGeneration = String(metadata.generation);
  const blocked = deploymentState(deployment, target, previous.matchedGeneration, matching);
  const [state, detail] = blocked ?? (status.readyReplicas === spec.replicas
    ? ["verifying", "The Deployment reports all desired replicas updated, ready and available."]
    : ["progressing", "Waiting for the Deployment to report all desired replicas ready."]);
  const result = { state, detail, cache, outcome: "full" };
  if (state !== "verifying") return result;

  const sample = digest(`${metadata.generation}\n${spec.replicas}\n${JSON.stringify(canonical(spec.template))}`);
  if (!final) {
    cache.sample = sample;
    if (previous.sample === sample) cache.nominated = "true";
  } else if (previous.sample === sample && previous.nominated === "true") {
    result.state = "verified";
    cache.confirmed = sample;
  }
  return result;
}

function readyPod(pod, target, rs) {
  if (!ownedBy(pod, target, "Pod", "v1", "ReplicaSet", rs.metadata) || pod.status?.phase !== "Running" ||
      !Array.isArray(pod.status.conditions) || !pod.status.conditions.some((condition) => condition?.type === "Ready" && condition.status === "True") ||
      !matchesIntent(pod.spec?.containers, target)) return false;
  if (target.conditions) return true;
  if (!Array.isArray(pod.status.containerStatuses)) return false;
  const container = pod.status.containerStatuses.find((status) => status?.name === target.container);
  return container?.image === target.image && container.ready === true && Boolean(container.state?.running);
}

export async function observeRollout(client, target, previous, final) {
  const deployment = await client.getDeployment(target.deployment);
  const { metadata: { generation }, spec } = deployment;
  const cache = interruptedSample(previous);
  const matching = matchesIntent(spec?.template?.spec?.containers, target);
  if (deployment.metadata.uid === target.uid && deployment.metadata.deletionTimestamp == null) {
    if (matching && generation >= (target.minGeneration ?? 1)) cache.matchedGeneration = String(generation);
    if (target.conditions && (!matching || cache.templateInitiallyMatching === undefined)) {
      cache.templateInitiallyMatching = String(matching);
    }
  }
  // Counters and the deployed image let the view say where the rollout is, not only why it is not done.
  const facts = {
    generation,
    desired: spec?.replicas,
    updated: deployment.status?.updatedReplicas ?? 0,
    available: deployment.status?.availableReplicas ?? 0,
    ...(!target.conditions ? { deployedImage: imageOf(spec?.template?.spec?.containers, target.container) } : {}),
  };
  const stop = (state, detail, outcome = "full") => ({
    state, detail, cache: outcome === "full" ? { ...cache, seen: "true" } : cache, outcome, facts,
    ...(target.conditions && { alreadyMatching: cache.templateInitiallyMatching === "true" }),
  });
  const incomplete = () => stop("blocked-stale", "The read limit prevented a complete rollout sample.", "partial");
  const initial = deploymentState(deployment, target, previous.matchedGeneration, matching);
  if (initial) {
    // While the controller replaces Pods, read them once to name a crash or scheduling problem.
    if (initial[0] === "progressing" && spec?.selector && client.remaining >= 2) {
      try {
        const pods = await client.listPods(spec.selector);
        if (pods.complete) facts.problem = podProblem(pods.items);
      } catch (error) {
        // The origin ledger still needs to see a server-mandated cooldown.
        if (error.kind === "rate-limit") throw error;
        // Diagnosis is optional; the rollout state stands without it.
      }
    }
    return stop(...initial);
  }

  const desiredTemplate = templateWithoutHash(spec.template);
  const sets = await client.listReplicaSets(spec.selector);
  if (!sets.complete) return incomplete();
  const matches = sets.items.filter((rs) => ownedBy(rs, target, "ReplicaSet", "apps/v1", "Deployment", deployment.metadata) &&
    isDeepStrictEqual(templateWithoutHash(rs.spec?.template), desiredTemplate));
  if (matches.length > 1) return stop("blocked-stale", "Multiple controller-owned ReplicaSets match the desired template.");
  if (!matches.length) return stop("progressing", "Waiting for the current controller-owned ReplicaSet.");

  const [rs] = matches;
  const pods = await client.listPods(spec.selector);
  if (!pods.complete || client.remaining === 0) return incomplete();
  const reread = await client.getDeployment(target.deployment);
  if (reread.metadata.uid !== target.uid || reread.metadata.deletionTimestamp != null) {
    return stop(...deploymentState(reread, target, previous.matchedGeneration, matching));
  }
  if (reread.metadata.generation !== generation || !isDeepStrictEqual(reread.spec?.template, spec.template) ||
      reread.spec?.replicas !== spec.replicas || !isDeepStrictEqual(reread.spec?.selector, spec.selector)) {
    return stop("blocked-stale", "The Deployment changed while its ReplicaSet and Pods were being read.", "partial");
  }
  const latest = deploymentState(reread, target, previous.matchedGeneration, matching);
  if (latest) return stop(...latest);
  const ready = new Set(pods.items.filter((pod) => readyPod(pod, target, rs)).map((pod) => pod.metadata.uid)).size;
  facts.ready = ready;
  facts.problem = podProblem(pods.items);
  const podEvidence = target.conditions ? "from the matching template" : "with the exact image";
  if (ready < spec.replicas) return stop("progressing", `Waiting for ready Pods ${podEvidence} (${ready}/${spec.replicas}).`);

  // The daemon persists this fingerprint and requests a separate final sweep.
  // Exclude the Pod roster: any fresh set of eligible Pods from this ReplicaSet is sufficient.
  const sample = digest(`${generation}\n${rs.metadata.uid}\n${JSON.stringify(canonical(spec.template))}`);
  const consecutive = previous.sample === sample;
  const alreadyMatching = target.conditions ? cache.templateInitiallyMatching === "true"
    : !previous.seen || previous.confirmed === sample || (consecutive && previous.alreadyMatching === "true");
  const result = stop("verifying", `The current ReplicaSet has enough running and ready Pods ${podEvidence}.`);
  if (!final) {
    result.cache.sample = sample;
    result.cache.alreadyMatching = String(alreadyMatching);
    if (consecutive) {
      result.terminal = "verified";
      result.cache.nominated = "true";
    }
  }
  if (final && consecutive && previous.nominated === "true") {
    result.state = "verified";
    result.terminal = "verified";
    result.alreadyMatching = alreadyMatching;
    result.cache.confirmed = sample;
  }
  return result;
}

// Retain intent history, never a candidate from before an incomplete read.
export function interruptedSample({ seen, matchedGeneration, templateInitiallyMatching, phase, phaseSince }) {
  return { ...(seen && { seen }), ...(matchedGeneration && { matchedGeneration }), ...(templateInitiallyMatching && { templateInitiallyMatching }),
    ...(phase && phaseSince && { phase, phaseSince }) };
}

function canonical(value) {
  if (Array.isArray(value)) return value.map(canonical);
  if (value === null || typeof value !== "object") return value;
  return Object.fromEntries(Object.keys(value).sort().map((key) => [key, canonical(value[key])]));
}
