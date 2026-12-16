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
