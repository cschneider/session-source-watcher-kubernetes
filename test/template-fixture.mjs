// SPDX-License-Identifier: Apache-2.0
const path = "/var/run/example";
export const conditions = [
  { type: "container-order", containers: ["web", "sidecar"] },
  { type: "volume-mount", container: "web", path, present: true },
  { type: "volume-mount", container: "sidecar", path, present: false },
];

export function setTemplate(member, { reversed = false, mountedOn = "web", generation = 3 } = {}) {
  const { current, sets: [rs], pods } = member;
  const image = current.spec.template.spec.containers.find(({ name }) => name === "web").image;
  const containers = [{ name: "web", image }, { name: "sidecar", image: "example.invalid/sidecar:v1" }];
  for (const container of containers) {
    if (mountedOn === container.name || mountedOn === "both") container.volumeMounts = [{ name: "example", mountPath: path }];
  }
  if (reversed) containers.reverse();
  current.metadata.generation = current.status.observedGeneration = generation;
  current.spec.template.spec.containers = containers;
  current.spec.template.spec.volumes = [{ name: "example", emptyDir: {} }];
  rs.metadata.uid = `${current.metadata.uid}-rs-${generation}`;
  rs.spec.template.spec = structuredClone(current.spec.template.spec);
  for (const pod of pods) {
    pod.metadata.ownerReferences[0].uid = rs.metadata.uid;
    pod.spec = structuredClone(current.spec.template.spec);
  }
}
