# Contributing to asyncnacos

Bug reports, fixes, tests, documentation and compatibility findings are
welcome. Participation is governed by [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md);
report vulnerabilities as [SECURITY.md](SECURITY.md) describes, not in a public
issue.

## Reporting a bug

Open an issue with:

- the versions of asyncnacos, Python and the Nacos server, and whether the
  server runs with authentication;
- the smallest code that shows the problem, and what you expected instead;
- the traceback, and the log of the `asyncnacos` logger at `DEBUG` if the
  problem involves connections. Leave `httpx` and `httpcore` at `INFO`: at
  `DEBUG` they log the login token.

## Proposing a change

Open an issue before a pull request, for a fix as for a feature, so that the
problem and the approach are agreed before the code. A pull request without an
agreed issue may be closed.

## Development setup

Install Git, [uv](https://docs.astral.sh/uv/) and Docker, then run:

```console
git clone https://github.com/cnzakii/asyncnacos.git
cd asyncnacos
uv sync --locked
uv run --locked pre-commit install
```

Run the checks that CI runs before you push:

```console
uv run --locked pre-commit run --all-files
uv run --locked pytest -m "not nacos"
```

The integration tests, marked `nacos`, need a real server. Start one of the
versions in `tests/integration/compose.yaml` and point the tests at it:

```console
docker compose -f tests/integration/compose.yaml up -d --wait nacos3
ASYNCNACOS_TEST_NACOS=127.0.0.1:8848 uv run --locked pytest -m nacos
docker compose -f tests/integration/compose.yaml down -v
```

CI runs them against the oldest and newest supported 2.x releases and the
newest release of each 3.x minor line, listed in `.github/workflows/ci.yml`.
It also runs the unit tests with the lowest dependency versions that
`pyproject.toml` allows.

## Design

[ARCHITECTURE.md](ARCHITECTURE.md) describes the product boundary, the map of
the code, and the invariants every change keeps: the lifecycle of what the
client holds, the four outcomes of a request, and the one failure policy of
the `Reconciler`. Read it before a change that touches more than one module.

- The API follows ordinary Python practice; protocol and behavior follow
  official Nacos, as below.
- Before 1.0, a wrong design is replaced, not kept beside its replacement.

## Nacos as reference

Official Nacos at its latest release, the server and its official clients, is
the authority for protocol and behavior; link the upstream source or document
a change relies on. In the `alibaba/nacos` source:

- `api/src/main/proto/nacos_grpc_service.proto`, and the request and response
  classes under `api/src/main/java/com/alibaba/nacos/api/**/remote`;
- `common/src/main/java/com/alibaba/nacos/common/remote/client`, `client` and
  `client-basic` for the services and authentication;
- the server modules for what the server does.

Cite a file as `alibaba/nacos@<tag>:<path>:<line>`. Behavior a real server
shows outranks what its source suggests; confirm it against the servers of
`tests/integration/compose.yaml`. `nacos-sdk-python` is observed practice and
a list of defects to avoid, not a reference.

## Code and tests

- Ruff and ty check the code; public APIs have Google-style docstrings that
  state their contract. Never log tokens, passwords or signatures.
- Unit tests mirror `src/asyncnacos` under `tests/unit` and use the fakes in
  `tests/support`; they wait on events, never on sleeps. Test what a docstring
  or the protocol promises, and delete code that no test can reach rather than
  testing around it. CI fails below the coverage floor in `pyproject.toml`.
- Hypothesis tests state what holds for every input (`test_*_properties.py`)
  or for every sequence of operations on a state machine
  (`test_*_states.py`). They try the same few examples on every run;
  `HYPOTHESIS_PROFILE=long uv run pytest -k "properties or states"` searches
  far longer, with new examples each time.
- `tests/model` checks a model of the lock protocol against the rules of the
  server, exhaustively with `ASYNCNACOS_MODEL_EXHAUSTIVE=1`.
- A counterexample that shows a bug is kept as a test, marked
  `xfail(strict=True)` with the bug as its reason, until the bug is fixed.

## Pull requests

A pull request does one thing and fills in the pull request template. A public
contract changes in one pull request: its runtime code, exports, docstrings,
tests, README.md when the change shows there, and an entry under
`## [Unreleased]` in CHANGELOG.md for anything a user would notice.

It is merged once CI passes and a maintainer approves it. Releases are
described in [RELEASING.md](RELEASING.md). By contributing, you agree that your
contribution is licensed under the project's [MIT License](LICENSE).
