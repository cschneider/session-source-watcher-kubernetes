// SPDX-License-Identifier: Apache-2.0
import assert from "node:assert/strict";
import { converged } from "./fake-api.mjs";

export function fleetMembers(api, size, offset = 0) {
  const members = new Map();
  const { kubeconfig, context, container } = api.target;
  for (let index = offset; index < offset + size; index++) {
    const namespace = `apps-${index % 4}`;
    const deployment = `web-${String(index).padStart(3, "0")}`;
    const { current, sets, pods } = converged(api);
    current.metadata = { ...current.metadata, name: deployment, namespace, uid: `deployment-${index}` };
    current.spec.selector.matchLabels.app = deployment;
    current.spec.template.metadata.labels.app = deployment;
    sets[0].metadata.namespace = namespace;
    sets[0].metadata.ownerReferences[0] = { ...sets[0].metadata.ownerReferences[0], name: deployment, uid: current.metadata.uid };
    sets[0].spec.template.metadata.labels.app = deployment;
    for (const pod of pods) pod.metadata.namespace = namespace;
    members.set(deployment, { target: { kubeconfig, context, namespace, deployment, container }, current, sets, pods });
  }
  api.respond = ({ path, query }) => {
    const [namespace, resource, name] = path.split("/namespaces/")[1]?.split("/") ?? [];
    const deployment = name ?? query.get("labelSelector")?.match(/^app=(web-\d+)$/)?.[1];
    const member = members.get(deployment);
    assert.ok(member && member.target.namespace === namespace, `unexpected fleet request ${path}?${query}`);
    if (member.error) return member.error;
    if (resource === "deployments") return { body: member.current };
    if (resource === "replicasets") return { body: api.list("ReplicaSetList", member.sets) };
    assert.equal(resource, "pods");
    return { body: api.list("PodList", member.pods) };
  };
  return members;
}
