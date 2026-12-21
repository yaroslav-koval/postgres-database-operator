# postgres-database-operator

[![Lint](https://github.com/yaroslav-koval/postgres-database-operator/actions/workflows/lint.yml/badge.svg)](https://github.com/yaroslav-koval/postgres-database-operator/actions/workflows/lint.yml)
[![Tests](https://github.com/yaroslav-koval/postgres-database-operator/actions/workflows/test.yml/badge.svg)](https://github.com/yaroslav-koval/postgres-database-operator/actions/workflows/test.yml)
[![E2E Tests](https://github.com/yaroslav-koval/postgres-database-operator/actions/workflows/test-e2e.yml/badge.svg)](https://github.com/yaroslav-koval/postgres-database-operator/actions/workflows/test-e2e.yml)

A Kubernetes operator that creates a database and a login role on a Postgres server that
already exists, and gives the application a Secret with the connection URL.

Status: a learning project, API version `v1alpha1`. Not meant for production.

## Features

- One `PostgresDatabase` object = one database, one role that owns it, one connection Secret.
- `deletionPolicy`: `Delete` drops the database and the role, `Retain` keeps them and the Secret.
- The operator only touches databases and roles it created. It marks them with a comment in
  Postgres and refuses objects that belong to someone else.
- The admin Secret is protected while in use: it cannot be deleted before the
  `PostgresDatabase` objects that reference it.
- A `Ready` condition and Kubernetes events report every step and every failure.

## Custom resource

```yaml
apiVersion: db.yaroslav-koval.github.io/v1alpha1
kind: PostgresDatabase
metadata:
  name: orders
spec:
  database: orders          # database and role name, cannot be changed later
  external:
    adminSecretRef:         # Secret in the same namespace with the admin connection URL
      name: postgres-admin
      key: url
  deletionPolicy: Delete    # Delete (default) or Retain
```

The admin Secret must have the label `db.yaroslav-koval.github.io/watched: "true"`.
The operator does not read Secrets without it.

The result is the Secret `orders-connection` with the keys `url`, `username` and `password`.
Its name is also written to `status.secretName`.

```sh
kubectl get pgdb
# NAME     DATABASE   SECRETNAME          READY
# orders   orders     orders-connection   True
```

## Getting started

Needs Docker, kubectl and minikube.

```sh
minikube start
kubectl apply -k config/samples/db   # dev Postgres and its admin Secret
make redeploy                        # build the image, load it into minikube, deploy
kubectl apply -k config/samples      # a sample PostgresDatabase
kubectl get pgdb
```

Remove everything:

```sh
kubectl delete -k config/samples
make undeploy
```

## Development

Needs Go (version in `go.mod`), Docker and kind.

| Command | What it runs |
|---|---|
| `make test` | unit tests, integration tests against a real Postgres (testcontainers), controller tests with envtest |
| `make test-e2e` | builds the image, creates a kind cluster, deploys the operator and tests it as a Pod |
| `make lint` | golangci-lint |
| `make manifests generate` | regenerates the CRD, the RBAC role and the deepcopy code |

The project is built with [Kubebuilder](https://book.kubebuilder.io).

## Topics learned

The Kubernetes and operator concepts this project was built to practice.

API machinery

- Scheme: how a Go type maps to its group, version and kind.
- Object versions: `generation` (spec changes) and `resourceVersion` (every change).
- Optimistic concurrency: compare-and-swap on `resourceVersion`, 409 Conflict.
- Update, Patch and server-side apply; the status subresource.
- Watch: a list, then one long-lived stream; reconnect from the last `resourceVersion`,
  relist on 410 Gone.

CRD design

- Spec and status; Go types with Kubebuilder markers as the single source.
- Validation: required and optional fields, enums, defaults, CEL rules, an immutable field.
- Printer columns and short names.
- API versioning: served and storage versions, conversion (theory).
- Secret references only inside the same namespace (confused deputy problem).

Controller-runtime internals

- Manager, controllers, health probes, metrics server, graceful shutdown.
- Informer cache: list and watch per kind, resync, a write does not update the cache.
- Work queue: one key is never given to two workers, events for one key collapse.
- Retries: backoff, `RequeueAfter`, terminal errors.
- Watches: `For`, `Owns`, and `Watches` with a map function and a field index.
- Predicates: ready-made (`GenerationChangedPredicate`) and custom.
- Cache with a label selector, applied on the server side.
- Leader election with a Lease and what happens on takeover.

Reconcile design

- Level-based and idempotent; after a restart every object is reconciled again.
- Pitfalls: own writes trigger a new run, reads from a stale cache.
- Status: a `Ready` condition with `observedGeneration`, never read back to make decisions.
- Events: reason and action, repeated events merged into a series; events, conditions and
  logs each have their own use.

Object lifecycle

- Finalizers: `deletionTimestamp`, cleanup of external state, objects stuck in Terminating.
- Owner references and garbage collection: background, foreground, orphan.
- Namespace deletion: no order between kinds, a finalizer can leave the namespace stuck.
- "In use" protection: a finalizer on a Secret that other objects reference.

Security

- Role and ClusterRole, RoleBinding and ClusterRoleBinding.
- Least access: all verbs on the operator's own resource, the minimum on everything else.
- `list` and `watch` return full Secret data; RBAC cannot filter by label.
- Operator identity: ServiceAccount token and in-cluster config.
- Metrics endpoint protected with TokenReview and SubjectAccessReview.
- Pod Security Standards: the `restricted` level.

Deploy

- The operator as a Pod: distroless image, kustomize bases and overlays.
- Local images in minikube and kind.
- Delivery options: one install YAML, Helm, OLM.

Testing an operator

- Four levels: unit, integration with a real Postgres, envtest, e2e in kind.
- envtest is only the API server and etcd: no garbage collection, no namespace deletion.
- What only e2e can check: the image, RBAC, garbage collection, namespace deletion,
  operator downtime, a login from an application Pod.

## License

Apache License 2.0, see [LICENSE](LICENSE).
