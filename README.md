# Kubernetes source plugin for Session Source Watcher

An opt-in [protocol 1 source plugin](https://github.com/cschneider/session-source-watcher/blob/8a19f3f39654aeba6b8e13291598c91bcdf28de5/docs/plugin-api.md) for verifying exact-image or selected Pod template rollouts of individual namespaced `apps/v1` Deployments and fixed fleets. Register an explicit Deployment or fleet to get a local, opaque watcher URL. The URL is a locator; it never becomes a network destination. Registration does not enroll a watch.

Agents using or changing this plugin: read [AGENTS.md](AGENTS.md) first.

## Fleet rollout example

![OpenChamber Watches panel: East fleet has 4 of 8 targets ready; West fleet has all 8 targets ready and is confirming the rollout.](docs/assets/fleet-rollout.png)

*OpenChamber Watches panel with example data. The East fleet shows progress as targets become ready. The West fleet has a full bar and stays under **Confirming fleet** until final verification passes.*

## Install

Requires Session Source Watcher **0.6.15 or later** (0.6.18 or later for watch titles, detail lines and progress bars), Node.js 22.13 or later, and `kubectl` on macOS or Linux.

To follow published releases, add this repository to the watcher's [plugin list](https://github.com/cschneider/session-source-watcher/blob/main/docs/plugin-api.md#published-releases-and-plugin-lists):

```json
{ "plugins": [ { "repo": "github.com/cschneider/session-source-watcher-kubernetes" } ] }
```

The release file lives on the default `release` branch, so the entry needs no `ref`. Run `ssw plugin sync --list <file>` once, or set `pluginList` in the watcher's settings so the daemon syncs at start and every six hours. To install an unreleased version instead, run `ssw plugin install .` from a checkout, or `npm pack`, extract the archive and run `ssw plugin install ./package`. `ssw plugin list` shows the installed version.

Installing the plugin starts nothing: the daemon contacts a cluster only for targets you register and enroll.

## Register and watch a Deployment

Use the same trusted kubeconfig and authentication you use with `kubectl`. By default, registration records the kubeconfig paths from `KUBECONFIG` or `~/.kube/config`; pass `--kubeconfig /absolute/path/to/config` to select one file. YAML and JSON both work. Register the exact context and namespace:

```sh
ssw plugin run kubernetes register \
  --context example-context \
  --namespace example --deployment web --container web \
  --image registry.example.invalid/web:v2 --min-generation 12
```

Omit `--min-generation` if there is no minimum. Use an explicit tag or digest; a digest identifies an immutable artifact. Submit the printed URL through the watcher's normal `watch_add` when you want to observe it. Registration pins the resolved absolute `kubectl` path, selected kubeconfig paths, API origin and Deployment UID. Identical registrations reuse the same URL. Credentials can rotate within the selected kubeconfig. Register and enroll again if the Deployment is replaced, the intended API origin changes, or you move the `kubectl` binary. Targets registered before 1.2.0 must be registered and enrolled again to pin `kubectl`.

### Register and watch a fleet

Save an owner-only JSON file (mode `0600`) with an explicit target list. Each member needs the exact context, namespace, Deployment and regular container, with an optional absolute `kubeconfig` path and an optional `minGeneration`. Use `minGeneration` to follow a rollout that keeps the same image, such as a configuration or annotation change: a target counts as applied only from that Deployment generation. Contexts may refer to different API origins. Supply one exact image for the fleet:

```json
[
  { "context": "east", "namespace": "web", "deployment": "frontend", "container": "app" },
  { "context": "west", "namespace": "web", "deployment": "frontend", "container": "app" }
]
```

```sh
ssw plugin run kubernetes register-fleet --targets /absolute/path/to/fleet.json \
  --image registry.example.invalid/web:v2 [--name "Prod"]
```

`--name` (up to 60 characters) titles the watch, for example `frontend :v2 · Prod`; without it the title counts the targets.

Register at most 100 distinct targets. Repeat entries for the same context, API origin, namespace, Deployment and container collapse into one; conflicting kubeconfig selections for a duplicate are rejected. Registration pins every target with one Deployment GET each, in series. If any target cannot be pinned, registration fails without publishing a fleet URL. Identical selections, pins, image and timeout give the same URL regardless of list order. The plugin never reads Git, discovers extra targets, or changes the registered list.

Enroll the returned `k8s-fleet://fleet/<id>` URL with `watch_add`. This creates **one** watch. The counts always sum to the fixed list size, for example `10/79 verified · 8 ready, awaiting confirmation · 4 updating · 55 not applied yet · 1 stuck · 1 observing`.

- The progress bar counts targets that are ready or verified. **Ready, awaiting confirmation** means a complete sample saw the requested rollout ready, with more matching evidence needed. **Verified** counts individually confirmed targets. A full bar during **Confirming fleet** means all targets are ready; the watch finishes only after the checks below.
- **Stuck** means a fresh sample showed a rollout blocker, such as a paused Deployment or an exceeded progress deadline. **Observing** covers targets awaiting their first read, read failures (including timeouts), incomplete samples, and stale evidence. The detail for observation problems shows retry status and the age of the last complete sample, if any.
- The second line shows target details for blockers, observation problems, and workloads with no progress for 20 minutes; otherwise it shows elapsed time and, once three targets are verified, an estimate of time left. Progress is quiet in chat. New blockers, observation problems, and stalls are reported through the `state` category.

Image fleets use **Deployment-level** verification: one GET per target and sample. The named container's desired image must match exactly, the controller must have observed the current generation, and desired, total, updated, ready and available replica counts must match at a positive value. The plugin does not inspect ReplicaSets or running Pod images in this mode. Standalone watches and template-condition fleets still inspect ReplicaSets and Pods. An active image fleet starts a fresh evidence streak when switching to Deployment-level verification.

Once every target has two consecutive matching samples, the plugin rechecks the entire fleet in bounded batches. A failed, contradictory or stale observation prevents completion. The final watcher read must refresh the oldest confirmation and reports success only if every target passed the fleet sweep and its confirmation is still within **30 minutes**. This verifies a window of observations across the fleet; Kubernetes does not provide an atomic snapshot across clusters.

The fleet reports a timeout separately from success and lists the numbers of targets still unverified, identifying which of those were ready and awaiting confirmation. The default is 48 hours after enrollment; set `--timeout-s` at registration to change it (60 seconds to six days). Use `ssw plugin run kubernetes fleet-targets <k8s-fleet URL>` to resolve those numbers to the fixed list. Keep the watcher's own `policy.expiresAt`, if set, later than the fleet timeout so the plugin can deliver its expiry summary. If the watcher expires the subscription first, the panel retains the last reported counts. The default stop conditions are `verified` and `fleet-expired`.

### Watch selected Pod template fields

For a rollout that keeps the same images, use `--template-conditions` with an absolute path to an owner-only JSON file (mode `0600`). The file contains 1–16 conditions, all of which must match:

```json
[
  { "type": "container-order", "containers": ["app", "sidecar"] },
  { "type": "volume-mount", "container": "app", "path": "/var/run/example", "present": true },
  { "type": "volume-mount", "container": "sidecar", "path": "/var/run/example", "present": false }
]
```

`container-order` checks the complete order of regular containers (`spec.containers`, up to 32 names). `volume-mount` checks the literal mount path on the named regular container; the container must exist even when `present` is `false`. Neither condition inspects the image or mount source. Use both presence and absence when a mount must move from one container to another. Other fields, expressions and scripts are rejected.

```sh
ssw plugin run kubernetes register \
  --context example-context \
  --namespace example --deployment web --template-conditions /absolute/path/to/conditions.json

ssw plugin run kubernetes register-fleet --targets /absolute/path/to/fleet.json \
  --template-conditions /absolute/path/to/conditions.json
```

Omit `--image` and `--container` for template watches. Omit `container` from every fleet entry; the same conditions apply to each explicitly listed Deployment. Identical conditions reuse the same opaque URL regardless of clause order. `--min-generation` (single targets) and `minGeneration` (fleet entries) work with templates too.

The watch verifies separately that enough ready Pods come from the matching ReplicaSet once the Deployment meets the conditions. A template that already matched on the first observation still needs ready Pods and a final sweep. Completion reports whether the template was already matching (the count for fleets); matching state does not identify which change produced it.

## What the watch shows

![OpenChamber Watches panel: the frontend Deployment is starting pods, with 2 of 3 new pods ready.](docs/assets/deployment-rollout.png)

*Example single-Deployment rollout. The bar shows two of three new Pods ready.*

A single watch is titled `<deployment> @ <context>`, with `<namespace> · <container> :<tag> · generation ≥N` below it. Its status names the stage and how long it has been in it:

- **Not applied yet**: the Deployment does not have the requested image, template or generation, for example `Generation 26 deployed; waiting for 27 · 12 min`.
- **Updating pods** / **Starting pods**: the controller is replacing Pods, with counts such as `2/3 new pods ready`.
- **Verifying** and **Verified**: all new Pods are ready; verification confirms it on a second sample and a final sweep.
- **Stuck**, **Paused**, **Superseded** or **Unreachable**: the reason, such as `1 pod CrashLoopBackOff, 5 restarts` or a progress deadline.

While Pods are being replaced, the plugin reads them to name the most common problem: CrashLoopBackOff, image pull errors, container configuration errors, or Pending Pods that cannot be scheduled. Watchers older than 0.6.18 show no titles or bars; the status then starts with `<namespace>/<deployment>`.

## Verification and delivery

- The Deployment must be unpaused and observed at its current generation (and at or above the optional minimum). Desired replicas must be positive, and updated, total and available replicas must each equal desired. The controller must not report `ProgressDeadlineExceeded` for the current generation.
- One non-deleting ReplicaSet must be controller-owned by the pinned Deployment and match its desired template, ignoring the `pod-template-hash` label. The required number of distinct Pods must be controller-owned by that ReplicaSet, non-deleting, `Running` and `Ready`. With template conditions, the Pods must also match those conditions; for instance, an admission-injected regular container can prevent an exact-order match. With an exact image, the named regular container must be running and ready and carry the literal requested reference in both Pod spec and container status. A runtime-rewritten reference is not treated as an exact match; use the reference reported by both surfaces. A tag does not prove a specific digest.
- A second Deployment GET must confirm the same UID, generation, template and converged status after the child reads. Two consecutive complete samples of the same rollout nominate verification. A separate fresh final sweep must confirm it before the watch completes. Partial, failed, or contradictory reads break the streak. An already-matching rollout follows the same checks and gets an explicit completion label.
- Waiting, progressing and verifying statuses are quiet in chat. Persistent pause, stale/blocked rollout and supersession changes are delivered after the watcher's status debounce. Transport, authentication and coverage failures are reflected in watch health. Only `verified` ends a default watch. Include the `state` category (selected by default) for completion in chat. An explicit `until: []` keeps watching without a completion message. To use the v1 defaults on an older watch, enroll a new watch with the registered URL.

## Authentication, access and bounds

- The plugin invokes the pinned `kubectl` directly, using `--context` and `-n` every time. It relies on the selected kubeconfig for authentication and TLS, including any credential helpers configured there. Use only a kubeconfig and binary you trust. The plugin disables `kuberc` defaults so the user's separate preference file cannot modify the generated arguments.
- Workload commands are limited to namespaced `get deployment/<name>` and `get replicasets` / `get pods` with the Deployment's label selector. Only fixed flags and validated selection fields are passed. A local `kubectl config view` reads only the server address to check the pinned API origin and share its budget. Kubernetes RBAC grants LIST over the namespace; the plugin narrows each workload list with a label selector. No cluster-wide workload list or mutation is needed.
- Reads are capped at 12 workload commands (or the watcher's lower allowance), with a 1 MiB output limit per command, a maximum of 500 items per list, and a 20-second read deadline. The plugin uses `--chunk-size=0` so each selector-bounded list is one list request, without hidden pagination. Over-limit or incomplete lists cannot verify a rollout. Each `kubectl` process has at most five seconds and no terminal or stdin. The watcher can run two polling reads concurrently, leaving a third plugin slot for foreground requests. An image-fleet batch accepts up to ten targets, preferring different origins, with at most ten active checks across the plugin and one per API origin. Template fleets still admit up to three targets in series. A sample gets up to nine seconds after admission and is deferred if that budget plus 250 ms to return the result no longer fits. Fleet reads are spaced at least ten seconds apart except for the watcher's immediate final confirmation.
- The rolling budget is 600 workload commands per API origin per hour across all active fleet and individual watches. The watcher also reserves against its 6,000-command hourly budget for each fleet. `kubectl` may perform API discovery and authentication in addition to the counted commands. A batch prioritizes available origins; when none are available it joins an eligible origin's FIFO queue. Throttling pauses only that origin, and charged calls and cooldowns survive plugin restarts. Other incomplete samples back off per target, from ten seconds to two minutes.
- Ordinary collection prioritizes missing or aging evidence and rotates in long-waiting targets. A target with two consecutive matching samples sits out ordinary collection while its evidence is less than 15 minutes old; it remains **Ready, awaiting confirmation** until it passes the fleet sweep. The sweep reads every target independently and must leave all evidence within 30 minutes. The terminal read always rechecks the oldest confirmation first.
- Failures describe the category (credential, RBAC, missing Deployment or API, throttling, transport, or invalid response). The plugin does not emit raw command output or credentials. If the watch shows **Login expired — run kubectl once to sign in again**, run `kubectl --context example-context -n example get deployment/web` in your terminal, using the same kubeconfig. The watch stays open and resumes after successful polls. Credential helpers must be able to use that login without further interaction.

### Fleet timing and capacity

Run the throughput fixture against a built watcher to exercise the collector's one-second tick, plugin slot admission, deadlines and call reservations, including the 10-second delay after a regular read. The fixture skips idle time between ticks and retains real loopback I/O and subprocess time. It enrolls two 80-target fleets across four shared origins and one additional origin per fleet. A shared origin serving eight targets per fleet injects 1.6 seconds per command; the others inject 35 milliseconds. The disrupted case adds a 60-second `Retry-After`, transient service errors, and a separate permanently unresponsive origin.

```sh
SSW_CLI=/path/to/watcher/dist/cli/main.js node test/fleet-throughput.mjs healthy
SSW_CLI=/path/to/watcher/dist/cli/main.js node test/fleet-throughput.mjs disrupted
SSW_CLI=/path/to/watcher/dist/cli/main.js node test/fleet-throughput.mjs shared
```

Set `SSW_PLUGIN_DIR` to compare a different plugin checkout, or pass a second argument in seconds to stop the measurement early. The v1.4.1 healthy baseline completed in 20m 03s and 20m 31s against watcher v0.6.37. The second fleet waited 25.5 seconds for its first API call; both fleets had a 24-second p95 polling gap despite the 10-second delay configured after each read. The collector waited for both due reads, and the plugin host admitted them serially to preserve its foreground slot. In the first three minutes of the disrupted baseline, each faulted target was attempted once and only 38 and 30 targets had complete samples.

With two polling slots, both healthy fleets made their first API call within 0.14 seconds and verified after 20m 27s and 20m 05s. The oldest evidence at completion was 6m 23s and 6m 15s, respectively. Total completion time was similar to the baseline: the slow shared origin still serialized its samples and the collector still waited for due reads to finish. Median polling gaps were 12 seconds and p95 gaps were 24 and 28 seconds. Peak concurrency was two requests overall and one per origin; the busiest origin used 588 of its 600 calls. The watcher charged 968 and 972 calls, with no outstanding reservations.

In the disrupted run, the throttled target was first retried at 6m 33s, after both the 60-second `Retry-After` and the fixture's failure interval. Its fleet verified at 20m 17s with its oldest evidence just over six minutes old. The second fleet observed every reachable target, made 14 attempts on its unresponsive target, and expired without reporting verification. The retry windows are earliest eligible times; admission and other targets can delay the next attempt. The busiest origin used 576 calls, and all 1,926 calls were accounted for by the watcher.

With Deployment-level sampling, the shared-origin fixture (35 ms injected per command) verified both 80-target fleets in 4m 40s, with evidence at most 88 seconds old. Each fleet used 241 GETs: two matching samples and one sweep per target, plus the final oldest-evidence GET. The origin served 482 of its 600 hourly calls, with one active request at a time. Each fleet took 25 reads and had a 12-second p95 polling gap; the 10-second post-read delay, one-second collector tick and serial origin work drove elapsed time. The quota did not constrain this run; it leaves 118 calls for other activity or retries. Repeated rollouts and other watches share that headroom.

The distributed healthy fixture verified in 4m 53s and 4m 59s, with the oldest confirmation 93 seconds old. Both fleets still used 241 GETs each and took 25 reads. Peak concurrency was five, limited by which independent origins had work at the same time, and the busiest origin used 144 calls. The p95 poll gap was 16 seconds; slow-origin work can delay the next collector tick even while other origins are checked in parallel.

These are synthetic delays. Real authentication, API discovery, large responses and host scheduling can reduce throughput. If a fleet cannot finish a fresh sweep, it remains unverified.

## Test against fixtures

Tests put a fake `kubectl` on `PATH`. It checks the generated arguments and uses a loopback fixture API, without a real cluster or existing kubeconfig. The conformance command installs, registers, and checks the plugin inside a disposable watcher state directory.

```sh
npm test
npm run test:conformance             # runs ssw plugin check with an isolated state directory
# Or use the CLI from a built watcher checkout:
SSW_CLI=/path/to/watcher/dist/cli/main.js npm run test:conformance
```

CI runs the fixture tests, protocol conformance and an adapter smoke test on the unpacked distribution with a pinned build of watcher `main`. The fleet tests cover 79 distinct targets across multiple namespaces and two origins, fixed counts, cooldown and quota, timeout and recovery, stale evidence, restart, and a Deployment reverting during the final pass. The smoke test uses the real daemon and the packaged OpenChamber and Copilot watcher adapters with synthetic session hosts and disposable watcher state. After building the watcher CLI and its adapters (`npm run build`, `npm run package:opencode`, `npm run package:copilot` in the watcher checkout), run it with:

```sh
SSW_CLI=/path/to/watcher/dist/cli/main.js \
  SSW_PLUGIN_DIR=/path/to/unpacked/package npm run test:adapter-smoke
```

## Releasing

1. In a pull request, bump `version` in `package.json` and `plugin.json` and add the release notes to `CHANGELOG.md`. Merge after CI passes.
2. Tag the merge commit (`git tag v1.2.3 <sha> && git push origin v1.2.3`), run `npm pack`, and write `SHA256SUMS` with `shasum -a 256 *.tgz`.
3. Publish: `gh release create v1.2.3 <package>.tgz SHA256SUMS --title v1.2.3 --notes-file <notes>`.
4. Publish it to watchers: `scripts/publish-ssw-release.sh v1.2.3`. It checks the tag against `plugin.json`, records the package's SHA-256 in `ssw-release.json` on the `release` branch and pushes that branch. Watchers whose plugin list includes this repository install it at their next `ssw plugin sync` (daemon start, then every six hours).
