# asyncnacos Agent Guide

This file is an entry point. [CONTRIBUTING.md](CONTRIBUTING.md) is the guide
for every change: read its Design, Nacos as reference, Code and tests, and Pull
requests sections before editing. [ARCHITECTURE.md](ARCHITECTURE.md) holds the
code map and the invariants that every change keeps. [RELEASING.md](RELEASING.md)
covers releases.

`asyncnacos` is an async client for Nacos 2.x and 3.x over gRPC: `config`,
`naming`, `lock` and `ai` (the MCP and Prompt registries) under
`src/asyncnacos`, built on `core` and `transport`, with blocking clients in
`sync`. Unit tests in `tests/unit` mirror the source and run on the fakes in
`tests/support`; `tests/integration` runs against the servers of
`tests/integration/compose.yaml`.

## Rules for agents

- Ask before changing the public API, package boundaries, wire behavior or
  dependencies, or making a substantial design change; bring what official
  Nacos does, cited as CONTRIBUTING.md describes.
- Never loosen an assertion, delete a test, or lower the coverage floor to
  make a check pass; a bug that a test shows is a strict `xfail`.
- Iterate with `uv run --locked pytest tests/unit/<area>`, then run
  `uv run --locked pre-commit run --all-files` and
  `uv run --locked pytest -m "not nacos"`. A change to wire behavior also runs
  the integration tests against a 2.x and a 3.x server.
