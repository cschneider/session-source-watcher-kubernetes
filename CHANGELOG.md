# Release notes

## 1.5.1

- Fleet progress counts ready targets while they await confirmation, with separate segments for ready and verified targets.
- The README illustrates single-Deployment and fleet rollout watches with example screenshots.

## 1.5.0

- Image fleets verify Deployment convergence with one GET per sample and label the result Deployment-level. Standalone watches and template-condition fleets still verify Pod-level evidence. Active image fleets build a fresh evidence streak after upgrading.
- Process up to ten image-fleet targets per batch with a shared ten-check concurrency ceiling and one sample at a time per origin. Existing call budgets, the 30-minute freshness window, the complete sweep and the final oldest-evidence recheck remain in force.

## 1.4.2

- Let two polling reads run concurrently. Fleet batches take available API origins first and back off incomplete targets without pausing unrelated targets. Per-read and per-origin call limits are unchanged.
- Set aside fresh, provisionally ready targets during ordinary collection and prioritize missing or aging evidence. Fleet success still requires consecutive samples, a complete fresh confirmation sweep and a terminal reread of the oldest evidence.

## 1.4.1

- Fleet counts distinguish ready targets awaiting confirmation, workloads still updating, confirmed blockers, and incomplete or stale observations. Observation problems show retry state and evidence age.
- Give a fleet sample up to nine seconds after acquiring its API origin's slot, and defer late samples that cannot receive the full budget. Per-command and per-origin limits and final verification still apply.

## 1.4.0

**Minimum compatible Session Source Watcher: 0.6.15.** Titles and progress bars need 0.6.18 or later.

- Show where a rollout is: the status names the stage (Not applied yet, Updating pods, Starting pods, Verifying, Verified, Stuck, Paused, Unreachable), how long it has been in that stage, and new pods ready out of desired.
- Name the most common pod problem while pods are replaced, such as CrashLoopBackOff with its restart count, image pull errors or Pending pods that cannot be scheduled.
- Fleets show verified, updating, not applied and stuck counts, name up to five targets that need attention with their reason, and estimate the time left.
- Fleet entries accept `minGeneration`, so a rollout that keeps the same image can be one fleet watch. `register-fleet --name` titles the watch.

## 1.3.0

**Minimum compatible Session Source Watcher: 0.6.15.** Readable titles need 0.6.18 or later.

- Name each watch readably instead of by its opaque URL: a Deployment shows as `<deployment> @ <context>`, with `<namespace> · <container> :<tag> · generation ≥N` as a second line.
- Show fleet progress as a bar of verified, rolling, waiting and blocked targets, titled `<deployment> :<tag> · N targets`.
- Older watchers and unreleased `dev` builds receive the previous status without these fields.

## 1.2.0

**Minimum compatible Session Source Watcher: 0.6.15.** Requires `kubectl` on `PATH` when registering.

- Register a Deployment or fleet against a normal kubeconfig, including YAML and exec-based authentication. The plugin pins the `kubectl` path and uses the selected context and namespace for bounded read-only requests.
- Expired sign-ins block verification without closing the watch. Sign in with `kubectl` in your terminal; the watch resumes on successful reads.
- Targets registered before this version need to be registered and enrolled again to pin `kubectl`.

## 1.1.0

**Minimum compatible Session Source Watcher: 0.6.15.**

- Watch a fixed fleet for one exact image with a stable target count, bounded polling and a fresh final verification pass. Fleet completion and expiry summarize the remaining targets when applicable.
- Verify selected Pod template conditions on one Deployment or a fleet: exact regular-container order and named mount-path presence or absence. Completion still requires the live Pods to match the verified rollout.
- Show the verified title on a completed Deployment watch, including an already-matching rollout. The final sweep still emits exactly one completion update.

## 1.0.0

**Minimum compatible Session Source Watcher: 0.6.15.** This version provides first-read freshness and final-sweep confirmation. Protocol remains 1.

- Verify one explicitly registered Kubernetes Deployment against a named container and exact image reference. Verification requires a converged Deployment, its matching ReplicaSet and enough running, ready Pods with that image.
- Complete a default watch only after two qualifying samples and a confirming fresh sweep. Routine progress stays quiet; persistent blockers and a single confirmed completion are delivered. Already-matching targets get a distinct completion label.
- Registration and observation remain read-only and use the explicitly selected Kubernetes client-certificate profile. Re-enroll foundation watches to pick up the v1 terminal and notification defaults.
