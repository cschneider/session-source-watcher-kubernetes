# Agent guidance

This repository is a [protocol 1 source plugin](https://github.com/cschneider/session-source-watcher/blob/main/docs/plugin-api.md)
for Session Source Watcher. It verifies Kubernetes Deployment rollouts, one Deployment or a fixed
fleet, and reports them as watches. [README.md](README.md) is the reference for commands, the
verification predicate and limits; this file says how to apply it.

## Watching a rollout for a user

1. **Register, then enroll.** A cluster, namespace or Deployment name is not a watchable URL.
   Run `ssw plugin run kubernetes register …` (one Deployment) or `register-fleet --targets <file>`
   (a fleet), then pass the printed `k8s-rollout://` or `k8s-fleet://` URL to `watch_add`.
   Registration alone watches nothing.
2. **Use only identifiers the user or an authoritative inventory gave you.** Take the context,
   namespace, Deployment and container literally; never guess or pick the "closest" context from
   `kubectl config get-contexts`. Ask when any is ambiguous. A plausible wrong context returns a
   clean result for the wrong cluster.
3. **Use the literal image reference** as it appears in the workload, with its tag or digest. A
   tag does not prove a digest, and a runtime-rewritten reference does not match. For a rollout
   that keeps the image (configuration, annotations, mounts), use `--min-generation` /
   `minGeneration` or `--template-conditions` instead.
4. **Check sign-in first.** Run one `kubectl --context <ctx> -n <ns> get deployment/<name>` and
   confirm it returns without a login prompt. The plugin's reads cannot answer a prompt; an expired
   login prevents observation until the user signs in again in a terminal.
5. **Keep target files private.** Write fleet target lists with mode `0600` under the session's
   private storage, not in a repository.
6. **Report what the watch says.** `Verified` needs a final sweep; until then report the current
   stage (not applied yet, updating, ready awaiting confirmation, stuck, or observing), not success. `ssw plugin run kubernetes
   fleet-targets <k8s-fleet URL>` maps fleet target numbers in a status back to the target list.
7. **Register again** after the Deployment is replaced, the API origin changes or `kubectl` moves.
   Identical registrations return the same URL, so re-running is safe.

The plugin only reads. An image fleet sample reads the Deployment once for controller-reported
convergence. Standalone watches and template fleets confirm Pod readiness with label-selected
ReplicaSets and Pods bracketed by Deployment reads. The plugin never changes a cluster.

## Changing the plugin

- Follow the watcher's [plugin API](https://github.com/cschneider/session-source-watcher/blob/main/docs/plugin-api.md)
  and [adapter guide](https://github.com/cschneider/session-source-watcher/blob/main/docs/adapter-guide.md).
  The plugin reads and normalizes; the daemon compares and decides what changed.
- Keep reads read-only and bounded: fixed `kubectl` arguments, explicit `--context` and `-n`,
  label-selected lists, the read deadline and `callAllowance`. When in doubt, report `partial`.
- Display fields (`title`, `detail`, `progress`) need watcher 0.6.18; keep the plain `summary`
  meaningful for older watchers.
- Validate with `npm test` and `npm run test:conformance`; run `npm run test:adapter-smoke` for
  changes to status or delivery. Tests use a fake `kubectl` and fixture API, never a real cluster.
- This repository is public: no real cluster, context, namespace, registry or company names in
  code, tests, docs, commits or issues. Use `example` placeholders.
- Update `README.md` and `CHANGELOG.md` with behavior changes. Release only when asked, following
  README.md's Releasing section.
- Commit messages use Conventional Commits.
