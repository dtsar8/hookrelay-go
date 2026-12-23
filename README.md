# hookrelay — Go implementation

[![CI](https://github.com/dtsar8/hookrelay-go/actions/workflows/ci.yml/badge.svg)](https://github.com/dtsar8/hookrelay-go/actions/workflows/ci.yml)


Self-hosted webhook delivery service: one Go binary + Postgres. Retries with
exponential backoff, DLQ with replay, HMAC-SHA256 signatures, SSE status
stream, Prometheus metrics. Same contract and schema as the
[Rust reference implementation](https://github.com/dtsar8/hookrelay-rust); see
[`../README.md`](https://github.com/dtsar8/hookrelay) for the multilingual overview and the
theoretical comparison of implementations.

## Run

```bash
docker compose up --build          # app on :8081, Postgres on 127.0.0.1:5435
# or locally (Go >= 1.24):
DATABASE_URL=postgres://rusthook:rusthook@localhost:5435/rusthook go run .
```

> **Docker quirks:**
> - Listen port is set via **`BIND_ADDR=0.0.0.0:<port>`**, not `PORT=<port>`.
> - SSRF bypass: `ALLOW_PRIVATE_ENDPOINTS=1`.
> - To reach a receiver on the host from a container add `--add-host=host.docker.internal:host-gateway`
>   and register the endpoint as `http://host.docker.internal:<port>` (not `localhost`).
> - Idempotency key is read from the **`Idempotency-Key` header**.
> - See [impl-quirks.md](https://github.com/dtsar8/hookrelay/blob/main/docs/impl-quirks.md) for the full cross-impl reference.

## Test

```bash
go test ./...                                   # unit tests
DATABASE_URL=postgres://rusthook:rusthook@127.0.0.1:5435/hookrelay_go_test \
  go test -run TestFullDeliveryFlow -v ./...    # integration (real Postgres)
```


## Known limitations

- Docker image built and smoke-tested via `docker compose up --build` (delivery verified). See the [hub README](https://github.com/dtsar8/hookrelay).
- Rate limiter and metrics counters are in-memory (exactly one process per database).
- Endpoint secrets are stored in plaintext (required for signing); protect the database accordingly.
- SSRF checks have a residual DNS-rebinding TOCTOU risk; without `API_KEY` the API is open.
- Multi-tenancy and gRPC are planned v2.
- Integration test is skipped when `DATABASE_URL` is unset; create the test database first (e.g. run Postgres via the Rust repo's `scripts/test.sh` pattern or `createdb` against a local Postgres on 5435).

## Layout (SDLC stages = git history)

| File | Stage | Role |
|---|---|---|
| `domain.go` | Design | state machine, retry policy, HMAC, SSRF (pure, unit-tested) |
| `store.go` | Implementation | all SQL: idempotent fan-out, SKIP LOCKED claim, attempt journal, DLQ tx |
| `api.go` | Implementation | REST handlers, auth middleware, SSE polling stream |
| `worker.go` | Implementation | goroutine delivery loop, rate limiter |
| `metrics.go` | Implementation | hand-rolled Prometheus exposition |
| `main.go` | Wiring | config, embedded migrations, server + workers |
| `*_test.go` | Verification | unit + end-to-end flow (signature, idempotency, DLQ cycle) |

## Kubernetes

Manifests are in `k8s/` (namespace, ConfigMap, demo Secret, PostgreSQL with PVC,
app Deployment with probes and resource limits, Service, HPA). The image is built
locally and loaded into a kind cluster:

    docker build -t hookrelay-go:local .
    kind create cluster --name hookrelay
    kind load docker-image hookrelay-go:local --name hookrelay
    kubectl apply -f k8s/namespace.yaml -f k8s/configmap.yaml -f k8s/secret.example.yaml -f k8s/postgres.yaml -f k8s/deployment.yaml
    kubectl -n hookrelay rollout status deployment/hookrelay
    kubectl -n hookrelay port-forward svc/hookrelay 18080:80
    curl localhost:18080/health

`k8s/ingress.yaml` is optional and applies only when an ingress controller
(such as traefik) is installed. The demo secret values must be changed before
any real deployment.
