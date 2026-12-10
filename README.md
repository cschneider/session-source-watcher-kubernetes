# Kubernetes source plugin for Session Source Watcher

An opt-in [protocol 1 source plugin](https://github.com/cschneider/session-source-watcher/blob/v0.6.14/docs/plugin-api.md) for individual namespaced `apps/v1` Deployments. Register an explicit target and get a local, opaque `k8s-rollout://target/<id>` URL. The URL is a watcher locator; it never becomes a network destination. Registration does not enroll a watch.

This foundation observes the pinned Deployment's generation. It records the expected container image and optional minimum generation as part of the target identity. It does not evaluate rollout convergence or emit a terminal result.

## Install and register

Requires Session Source Watcher (tested with v0.6.14) and Node.js 22.13 or later on macOS or Linux. The plugin has no runtime dependencies. From a checkout, use `ssw plugin install .`; for a standalone artifact, run `npm pack`, extract the archive, and use `ssw plugin install <extracted-package-directory>`.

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

## Authentication, access and bounds

- The plugin uses the explicitly named context and namespace. It has no fallback to `KUBECONFIG`, `current-context`, or a context's default namespace. It supports direct TLS with client certificates; it does not run credential commands, use bearer tokens or proxies, or allow TLS verification overrides. It pins the selected certificate rather than asking the server for identity via a POST.
- The client exposes only namespaced GET of the selected Deployment and selector-bounded LIST of ReplicaSets and Pods. Registration and observation use only the Deployment GET. The list helpers support the later rollout evaluator. Kubernetes RBAC grants LIST over the namespace, even though the plugin narrows each request with a label selector. Grant only the documented read verbs; no cluster-wide list or workload mutation is needed.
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

CI runs the fixture tests and protocol conformance on the unpacked distributable with the pinned SSW CLI.
