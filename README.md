# hookrelay — Go implementation

Self-hosted webhook delivery service (see `../README.md` for the multilingual overview).

**Status: skeleton.** This repository grows by SDLC stages:

1. Skeleton (this commit) — Go module + `/health` stub.
2. Domain — retry policy, HMAC signing, SSRF validation (unit-tested).
3. Store + API — Postgres schema/queries, REST endpoints (no worker yet).
4. Worker — delivery loop; binary becomes end-to-end runnable.
5. Tests + deploy — integration test against real Postgres, Dockerfile/compose.
