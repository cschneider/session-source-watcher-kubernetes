# Release notes

## 1.0.0 (unreleased)

**Minimum compatible Session Source Watcher: 0.6.15.** Release is pending watcher 0.6.15, which provides first-read freshness and final-sweep confirmation. Protocol remains 1.

- Verify one explicitly registered Kubernetes Deployment against a named container and exact image reference. Verification requires a converged Deployment, its matching ReplicaSet and enough running, ready Pods with that image.
- Complete a default watch only after two qualifying samples and a confirming fresh sweep. Routine progress stays quiet; persistent blockers and a single confirmed completion are delivered. Already-matching targets get a distinct completion label.
- Registration and observation remain read-only and use the explicitly selected Kubernetes client-certificate profile. Re-enroll foundation watches to pick up the v1 terminal and notification defaults.
