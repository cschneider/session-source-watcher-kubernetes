# Kubernetes source plugin for Session Source Watcher

An opt-in [protocol 1 source plugin](https://github.com/cschneider/session-source-watcher/blob/8a19f3f39654aeba6b8e13291598c91bcdf28de5/docs/plugin-api.md) for exact-image rollout verification of individual namespaced `apps/v1` Deployments. Register an explicit target and get a local, opaque `k8s-rollout://target/<id>` URL. The URL is a watcher locator; it never becomes a network destination. Registration does not enroll a watch.

## Install and register

Requires Session Source Watcher **0.6.15 or later** and Node.js 22.13 or later on macOS or Linux. The plugin has no runtime dependencies. Download `session-source-watcher-kubernetes-1.0.0.tgz` from the [v1.0.0 release](https://github.com/cschneider/session-source-watcher-kubernetes/releases/tag/v1.0.0), extract it, and run `ssw plugin install ./package` from the directory containing the extracted `package` directory. From a checkout, use `ssw plugin install .`; to build the standalone artifact, run `npm pack`.

Use a private JSON kubeconfig with an explicit HTTPS server, embedded CA, and embedded client certificate and key. Use a Kubernetes API endpoint configured to authenticate that client certificate and grant the certificate principal read-only permissions. An existing kubeconfig with this authentication method can be exported to JSON without contacting the cluster:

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

Omit `--min-generation` if there is no minimum. Use an explicit tag or digest; a digest identifies an immutable artifact. Submit the printed URL through the watcher's normal `watch_add` when you want to observe it. A target record pins the current Deployment UID, API origin, CA and client certificate. Identical registrations reuse the same URL. A changed image, minimum generation, credential pin, or Deployment UID gives a different URL. Register again after intentional certificate rotation or Deployment replacement; existing URLs remain bound to their original identity.

## Verification and delivery

- The Deployment must be unpaused and observed at its current generation (and at or above the optional minimum). Desired replicas must be positive, and updated, total and available replicas must each equal desired. The controller must not report `ProgressDeadlineExceeded` for the current generation.
- One non-deleting ReplicaSet must be controller-owned by the pinned Deployment and match its desired template, ignoring the `pod-template-hash` label. The required number of distinct Pods must be controller-owned by that ReplicaSet, non-deleting, `Running` and `Ready`. The named regular container must be running and ready and carry the literal requested reference in both Pod spec and container status. A runtime-rewritten reference is not treated as an exact match; use the reference reported by both surfaces. A tag does not prove a specific digest.
- A second Deployment GET must confirm the same UID, generation, template and converged status after the child reads. Two consecutive complete samples of the same rollout nominate verification. A separate fresh final sweep must confirm it before the watch completes. Partial, failed, or contradictory reads break the streak. An already-matching rollout follows the same checks and gets an explicit completion label.
- Waiting, progressing and verifying statuses are quiet in chat. Persistent pause, stale/blocked rollout and supersession changes are delivered after the watcher's status debounce. Transport, authentication and coverage failures are reflected in watch health. Only `verified` ends a default watch. Include the `state` category (selected by default) for completion in chat. An explicit `until: []` keeps watching without a completion message. To use the v1 defaults on an older watch, enroll a new watch with the registered URL.

## Authentication, access and bounds

- The plugin uses the explicitly named context and namespace. It has no fallback to `KUBECONFIG`, `current-context`, or a context's default namespace. It supports direct TLS with client certificates; it does not run credential commands, use bearer tokens or proxies, or allow TLS verification overrides. It pins the selected certificate rather than asking the server for identity via a POST.
- The client exposes only namespaced GET of the selected Deployment and selector-bounded LIST of ReplicaSets and Pods. Registration only uses the Deployment GET. Kubernetes RBAC grants LIST over the namespace, even though the plugin narrows each request with a label selector. No cluster-wide list or workload mutation is needed.
- Requests use the configured origin, verify TLS with the configured CA and hostname, and never follow redirects. Clients cap calls at 12 per read (or the watcher's lower allowance), responses at 1 MiB, list scans at 5 pages of 100 items per kind and network work at 20 seconds. A scan that hits its page or call limit returns incomplete coverage. The manifest allows two concurrent requests and budgets 600 calls per API origin per hour.
- Failures describe the category (credential, RBAC, missing Deployment or API, throttling, transport, or invalid response). Raw Kubernetes objects, server error bodies and credentials are not emitted. Local target records contain only the selection, resource UID and pins; certificates and private keys stay in the selected kubeconfig.

## Test against fixtures

Requires OpenSSL for disposable test certificates. The fake Kubernetes API binds to loopback, uses HTTPS with mutual TLS, and records the requests. The conformance command installs, registers, and checks the plugin inside a temporary watcher state directory; it doesn't need a cluster or existing watcher state.

```sh
npm test
npm run test:conformance             # runs ssw plugin check with an isolated state directory
# Or use the CLI from a built watcher checkout:
SSW_CLI=/path/to/watcher/dist/cli/main.js npm run test:conformance
```

CI runs the fixture tests, protocol conformance and an adapter smoke test on the unpacked distribution with a pinned build of watcher `main`. The smoke test uses the real daemon and the packaged OpenChamber and Copilot watcher adapters with synthetic session hosts; it does not start either desktop application. After building the watcher CLI and its adapters (`npm run build`, `npm run package:opencode`, `npm run package:copilot` in the watcher checkout), run it with:

```sh
SSW_CLI=/path/to/watcher/dist/cli/main.js \
  SSW_PLUGIN_DIR=/path/to/unpacked/package npm run test:adapter-smoke
```
