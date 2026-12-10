# Kubernetes source plugin for Session Source Watcher

An opt-in [protocol 1 source plugin](https://github.com/cschneider/session-source-watcher/blob/8a19f3f39654aeba6b8e13291598c91bcdf28de5/docs/plugin-api.md) for verifying exact-image or selected Pod template rollouts of individual namespaced `apps/v1` Deployments and fixed fleets. Register an explicit Deployment or fleet to get a local, opaque watcher URL. The URL is a locator; it never becomes a network destination. Registration does not enroll a watch.

## Install and register

Requires Session Source Watcher **0.6.15 or later** and Node.js 22.13 or later on macOS or Linux. The plugin has no runtime dependencies. Download `session-source-watcher-kubernetes-1.1.0.tgz` from the [v1.1.0 release](https://github.com/cschneider/session-source-watcher-kubernetes/releases/tag/v1.1.0), extract it, and run `ssw plugin install ./package` from the directory containing the extracted `package` directory. From a checkout, use `ssw plugin install .`; to build the standalone artifact, run `npm pack`.

Use a private JSON kubeconfig with an explicit HTTPS server and embedded CA. The selected user must have either an embedded client certificate and key or, when installing from a checkout with exec support, a Kubernetes exec credential helper. Give the authenticated principal only the read permissions described below. Export the selected context to JSON without contacting the cluster:

```sh
umask 077
kubectl --kubeconfig /absolute/path/to/source-config --context example-context \
  config view --minify --flatten --raw -o json > /absolute/path/to/watcher-config.json
```

Use a fresh output file that only your account can read (mode `0600`). Treat it as a credential. Then register the exact intent:

```sh
ssw plugin run kubernetes register \
  --kubeconfig /absolute/path/to/watcher-config.json --context example-context \
  --namespace example --deployment web --container web \
  --image registry.example.invalid/web:v2 --min-generation 12
```

Omit `--min-generation` if there is no minimum. Use an explicit tag or digest; a digest identifies an immutable artifact. Submit the printed URL through the watcher's normal `watch_add` when you want to observe it. A target record pins the current Deployment UID, API origin, CA and authentication profile. Identical registrations reuse the same URL. A changed image, minimum generation, credential pin, or Deployment UID gives a different URL. Register again after intentional changes to the authentication profile or Deployment replacement; existing URLs stay bound to the registered profile.

### Use an exec credential helper

Inspect the selected context's `user.exec` stanza before registering. Registration runs this trusted local program to check the Deployment, then records the canonical absolute executable path, original command, arguments, configured environment overrides, and exec options in the owner-only target or fleet record. An absolute command works directly; relative paths with a directory are resolved against the JSON kubeconfig's directory, and bare command names are looked up on the registration process's `PATH`. Use an absolute command if you move a kubeconfig with a relative command. Keep credentials out of helper arguments and environment overrides because the local record stores them verbatim.

Use `client.authentication.k8s.io/v1` or `v1beta1` and a helper that can return credentials without interaction. Set `interactiveMode: Never` when configuring a new helper. `IfAvailable` also works with interaction disabled, while `Always` prevents registration. The plugin gives the helper no terminal or stdin, sets `KUBERNETES_EXEC_INFO` with `interactive: false`, and enforces a five-second timeout and a 64 KiB combined output limit. The plugin keeps returned bearer tokens or PEM client certificates and keys in memory until expiry, HTTP 401, or process exit; if the helper omits an expiry, it uses the certificate's lifetime when available. It discards the rejected credential on HTTP 401 and retries once if the poll has enough call budget.

If the helper cannot sign in silently, the watch reports **Login expired — run kubectl once to sign in again**. In your own terminal, use the same credentials and context, for example:

```sh
kubectl --kubeconfig /absolute/path/to/watcher-config.json --context example-context \
  --namespace example get deployment web
```

The next successful poll clears the blocker automatically, provided the helper can use the refreshed login. The watcher cannot complete device or browser login on the user's behalf. If the registered exec stanza, API endpoint or trust changes, restore the selected configuration or register a new target and watch its new URL. Polling uses the pinned executable even if the command would now resolve to a different path on `PATH`.

### Register and watch a fleet

Fleet support is available from the checkout (`ssw plugin install .`). The v1.0.0 archive supports individual Deployments.

Save an owner-only JSON file (mode `0600`) with an explicit target list. Each member needs an absolute kubeconfig path and the exact context, namespace, Deployment and regular container. Contexts may refer to different API origins. Supply one exact image for the fleet:

```json
[
  { "kubeconfig": "/absolute/path/to/watcher-config.json", "context": "east", "namespace": "web", "deployment": "frontend", "container": "app" },
  { "kubeconfig": "/absolute/path/to/watcher-config.json", "context": "west", "namespace": "web", "deployment": "frontend", "container": "app" }
]
```

```sh
ssw plugin run kubernetes register-fleet --targets /absolute/path/to/fleet.json \
  --image registry.example.invalid/web:v2
```

Register at most 100 distinct targets. Repeat entries for the same context, API origin, namespace, Deployment and container collapse into one; conflicting credentials for a duplicate are rejected. Registration pins targets with Deployment GETs in series. If any target cannot be pinned, registration fails without publishing a fleet URL. Identical selections, pins, image and timeout give the same URL regardless of list order. The plugin never reads Git, discovers extra targets, or changes the registered list.

Enroll the returned `k8s-fleet://fleet/<id>` URL with `watch_add`. This creates **one** watch. The panel reports, for example, `10/79 verified · 4 rolling out · 65 waiting · 0 blocked/stale`. Counts always sum to the fixed list size. Progress is quiet in chat; new blockers and targets stalled for 20 minutes are reported through the `state` category. Evidence age is tracked per target; observations older than 30 minutes no longer count as verified. An unreadable target stays in the denominator.

The fleet uses the same verification predicate as a single Deployment. Once every target has a recent candidate, the plugin rechecks the entire fleet in bounded batches, oldest evidence first. A failed, contradictory or stale observation prevents completion. The final watcher read refreshes the oldest confirmation again and reports success only if every target passed the fleet sweep and its confirmation is still within **30 minutes**. This verifies a window of observations across the fleet; Kubernetes does not provide an atomic snapshot across clusters.

The fleet reports a timeout separately from success and lists the numbers of targets still unverified. The default is 48 hours after enrollment; set `--timeout-s` at registration to change it (60 seconds to six days). Use `ssw plugin run kubernetes fleet-targets <k8s-fleet URL>` to resolve those numbers to the fixed list. Keep the watcher's own `policy.expiresAt`, if set, later than the fleet timeout so the plugin can deliver its expiry summary. If the watcher expires the subscription first, the panel retains the last reported counts. The default stop conditions are `verified` and `fleet-expired`.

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
  --kubeconfig /absolute/path/to/watcher-config.json --context example-context \
  --namespace example --deployment web --template-conditions /absolute/path/to/conditions.json

ssw plugin run kubernetes register-fleet --targets /absolute/path/to/fleet.json \
  --template-conditions /absolute/path/to/conditions.json
```

Omit `--image` and `--container` for template watches. Omit `container` from every fleet entry; the same conditions apply to each explicitly listed Deployment. Identical conditions reuse the same opaque URL regardless of clause order. `--min-generation` remains available for single targets.

The single watch reports **Template applied** when the Deployment meets the conditions and verifies separately that enough ready Pods come from the matching ReplicaSet. Fleet counts distinguish waiting targets from those rolling out and those verified. A template that already matched on the first observation still needs ready Pods and a final sweep. Completion reports whether the template was already matching (the count for fleets); matching state does not identify which change produced it.

## Verification and delivery

- The Deployment must be unpaused and observed at its current generation (and at or above the optional minimum). Desired replicas must be positive, and updated, total and available replicas must each equal desired. The controller must not report `ProgressDeadlineExceeded` for the current generation.
- One non-deleting ReplicaSet must be controller-owned by the pinned Deployment and match its desired template, ignoring the `pod-template-hash` label. The required number of distinct Pods must be controller-owned by that ReplicaSet, non-deleting, `Running` and `Ready`. With template conditions, the Pods must also match those conditions; for instance, an admission-injected regular container can prevent an exact-order match. With an exact image, the named regular container must be running and ready and carry the literal requested reference in both Pod spec and container status. A runtime-rewritten reference is not treated as an exact match; use the reference reported by both surfaces. A tag does not prove a specific digest.
- A second Deployment GET must confirm the same UID, generation, template and converged status after the child reads. Two consecutive complete samples of the same rollout nominate verification. A separate fresh final sweep must confirm it before the watch completes. Partial, failed, or contradictory reads break the streak. An already-matching rollout follows the same checks and gets an explicit completion label.
- Waiting, progressing and verifying statuses are quiet in chat. Persistent pause, stale/blocked rollout and supersession changes are delivered after the watcher's status debounce. Transport, authentication and coverage failures are reflected in watch health. Only `verified` ends a default watch. Include the `state` category (selected by default) for completion in chat. An explicit `until: []` keeps watching without a completion message. To use the v1 defaults on an older watch, enroll a new watch with the registered URL.

## Authentication, access and bounds

- The plugin uses the explicitly named context and namespace. It has no fallback to `KUBECONFIG`, `current-context`, or a context's default namespace. It uses direct HTTPS with either an embedded client certificate or credentials from the registered exec helper. It rejects static bearer tokens, proxies and TLS verification overrides. It does not ask the server for identity via a POST.
- The client exposes only namespaced GET of the selected Deployment and selector-bounded LIST of ReplicaSets and Pods. Registration only uses the Deployment GET. Kubernetes RBAC grants LIST over the namespace, even though the plugin narrows each request with a label selector. No cluster-wide list or workload mutation is needed.
- Requests use the configured origin, verify TLS with the configured CA and hostname, and never follow redirects. Clients cap calls at 12 per read (or the watcher's lower allowance), responses at 1 MiB, list scans at 5 pages of 100 items per kind and network work at 20 seconds. A scan that hits its page or call limit returns incomplete coverage. A fleet read attempts at most three targets, with up to five seconds per target, and processes ordinary reads from least recently attempted to most recently attempted. Fleet reads are spaced at least ten seconds apart except for the watcher's immediate final confirmation.
- The plugin shares a rolling 600-call budget per API origin per hour across all active fleet and individual watches, regardless of kubeconfig, credential or namespace. Samples of the same origin queue in arrival order, and throttling pauses only the affected origin. Charged calls and `Retry-After` survive plugin restarts. A large fleet concentrated on one origin can take longer or expire if available quota cannot keep all evidence fresh.
- Failures describe the category (credential, RBAC, missing Deployment or API, throttling, transport, or invalid response). The plugin does not emit raw Kubernetes objects, server error bodies, helper output or credentials. Embedded certificates and private keys stay in the selected kubeconfig; credentials returned by a helper are never written to watcher state or logs. Helpers may maintain their own sign-in caches.

## Test against fixtures

Requires OpenSSL for disposable test certificates. The fake Kubernetes API binds to loopback, uses HTTPS with mutual TLS or synthetic bearer tokens, and records requests. The conformance command installs, registers, and checks the plugin inside a temporary watcher state directory; it doesn't need a cluster or existing watcher state.

```sh
npm test
npm run test:conformance             # runs ssw plugin check with an isolated state directory
# Or use the CLI from a built watcher checkout:
SSW_CLI=/path/to/watcher/dist/cli/main.js npm run test:conformance
```

CI runs the fixture tests, protocol conformance and an adapter smoke test on the unpacked distribution with a pinned build of watcher `main`. The fleet tests cover 79 distinct targets across multiple namespaces and two origins, duplicates, concurrent fleets, cooldown and quota, stale evidence, restart, and a Deployment reverting during the final pass. The smoke test uses the real daemon and the packaged OpenChamber and Copilot watcher adapters with synthetic session hosts and disposable watcher state. After building the watcher CLI and its adapters (`npm run build`, `npm run package:opencode`, `npm run package:copilot` in the watcher checkout), run it with:

```sh
SSW_CLI=/path/to/watcher/dist/cli/main.js \
  SSW_PLUGIN_DIR=/path/to/unpacked/package npm run test:adapter-smoke
```
