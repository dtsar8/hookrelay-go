# hookrelay — Go implementation

Self-hosted webhook delivery service: one Go binary + Postgres. Retries with
exponential backoff, DLQ with replay, HMAC-SHA256 signatures, SSE status
stream, Prometheus metrics. Same contract and schema as the
[Rust reference implementation](../rust/README.md); see
[`../README.md`](../README.md) for the multilingual overview and the
theoretical comparison of implementations.

## Run

```bash
docker compose up --build          # app on :8081, Postgres on 127.0.0.1:5435
# or locally (Go >= 1.24):
DATABASE_URL=postgres://rusthook:rusthook@localhost:5435/rusthook go run .
```

## Test

```bash
go test ./...                                   # unit tests
DATABASE_URL=postgres://rusthook:rusthook@127.0.0.1:55432/hookrelay_go_test \
  go test -run TestFullDeliveryFlow -v ./...    # integration (real Postgres)
```


## Known limitations

- Docker image was not built in the development sandbox (compose config validated); the first `docker compose up --build` is the control point. See `../README.md`.
- Rate limiter and metrics counters are in-memory (exactly one process per database).
- Endpoint secrets are stored in plaintext (required for signing); protect the database accordingly.
- SSRF checks have a residual DNS-rebinding TOCTOU risk; without `API_KEY` the API is open.
- Multi-tenancy and gRPC are planned v2.
- Integration test is skipped when `DATABASE_URL` is unset; create the test database first (e.g. run Postgres via the Rust repo's `scripts/test.sh` pattern or `createdb` against a local Postgres on 55432).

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
