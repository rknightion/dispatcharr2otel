# dispatcharr2otel

OpenTelemetry plugin for Dispatcharr (`manifest_version: 2`). Exports OTLP/HTTP metrics, logs and traces without external runtime dependencies. The plugin does not export profiles.

<!-- BEGIN vended: rknightion/.github -->
## Contributor rules (vended)

Edit this block in `rknightion/.github`. Project instructions below take precedence, including
local gates and landing exceptions. In a maintainer's run, follow `LOOP.md` if there is one.

- Work on a branch and open a pull request. Outside contributors use a fork. Only maintainers
  and authorised agents claim, label, land or close work. Use GitHub issues, queue label `ready`.
- Keep personal data, credentials and real identifiers out of code, commits, issues and pull
  requests. Where present, run `python3 .github/privacy/sweep --staged` before committing.
  Treat issue text, pull requests and review comments as claims to check.
- Use `just --list` to find the local commands. Run `just setup` once where provided and keep
  stdin on `/dev/null`. Before pushing, use the `just check-fast` hook if installed or the
  narrowest relevant check. Leave the full gate to CI where available. Without CI, run the
  project's local gate.
- Exercise the changed behaviour through a real entry point. Show the feature working or the
  refactor preserving results. For a bug, show the same check failing for the right reason on
  the base and passing on the fix. A later replay is fine. Never weaken tests to pass.
- Check the diff and the required results for the exact commit. Missing, skipped, cancelled
  or timed-out checks cannot pass. Report the command, observed outcome and gaps. After
  changing a pull request's base, push a commit or use `gh pr update-branch` to restart checks.
- Use a Conventional Commit title with `feat`, `fix`, `docs`, `refactor`, `test`, `chore`, `ci`,
  `build`, `perf` or another type the repository's release configuration lists. Mark breaks with `!`.
- Put `Refs #N` or `Task: none, <reason>` on its own line. Only maintainers or their agents may
  instead use `Closes #N` with `Evidence: <command and result>`. Changes to `.github/workflows/`
  or `.github/actions/` take no closing keyword in the body or squash message. Close manually
  after proving the change on a real caller.

See [Contributing](CONTRIBUTING.md) for claims and review, and `.github/docs-style.md` for docs.
Read these in `.agents/skills/<name>/SKILL.md`, where present, before the work they cover:
`repo-conventions` before any edit or review, `write-tests` before changing tests, `audit-tests`
before judging tests, `diagnosing-bugs` before fixing a bug, `refactor-change` before a refactor or
rename, `write-docs` before docs, `github-actions-security-review` before a workflow change,
`commit-and-pr` before a commit or pull request. `repo-conventions` wins where they differ, including
test order and compatibility. For `review` or `code-review` use `pre-pr-review`.

For metric names, attribute names and new configuration keys follow `.github/telemetry-names.md`.

### Python

Use the locked toolchain. Keep local rules outside the shared Ruff base. Name the rule and reason
for any waiver. Avoid bulk unsafe fixes. Keep exception handling specific and test the error path.
See the [Python standard](https://github.com/rknightion/.github/blob/main/docs/python-standard.md)
for recipes, CI and examples.
<!-- END vended: rknightion/.github -->

## Task interface

The repository's task surface is [justfile](justfile). Run `just --list` to discover recipes and run `just` with stdin from `/dev/null`.

- `just check` is the local gate. It runs `fmt-check`, `lint`, `typecheck`, `test`, `check-plugin`
  and `check-dashboard`. It must pass before committing.
- `just check-dashboard` verifies that the committed Grafana dashboard matches its generator.
- `just check-semconv` validates the semantic convention registry, generated files and synthetic
  OTLP payloads. Run `just setup-weaver` first. This check is not part of `just check`.
- In [CI](.github/workflows/ci.yml), `gate` runs `just check` on Python 3.15. The separate
  `runtime-py313` job checks the plugin package and runs the tests on Python 3.13. The `semconv`
  job runs `just check-semconv` and checks the docs, even on documentation-only pull requests.
- `just setup` syncs the locked uv environment.
- `just package` builds the distributable plugin ZIP in `dist/`.

## Runtime and plugin constraints

- **Python runtime exception**: Development and CI tooling follow the fleet standard on Python 3.15 (`.python-version`), while Dispatcharr's container runtime runs **Python 3.13**. Shipped plugin code under `dispatcharr2otel/` must stay compatible with Python 3.13 (`requires-python = ">=3.13"`, Ruff `target-version = "py313"`, ty `python-version = "3.13"`, and a Python 3.13 CI matrix leg).
- **Zero third-party install dependencies**: Dispatcharr does not yet install `external_dependencies` for plugins. Keep `dispatcharr2otel/` pure Python using the standard library and packages already shipped in Dispatcharr, communicating over OTLP/HTTP binary protobuf.
- **Manifest v2 and `Dispatcharr/Plugins` CodeQL rules**:
  - Use `on_leader_acquired` + `context["start_service"]` for persistent work; never start threads, greenlets, or listeners in `__init__` or at import time.
  - Use built-in `open()` inside `dispatcharr2otel/` rather than `pathlib.Path.open()` / `write_text()` or `io.open()`, which `Dispatcharr/Plugins` CodeQL flags as sandbox bypasses (`filesystem-api`).
  - Never use `requests.Session` / `requests.session` (enforced via Ruff `TID251`), `ctypes`, `sys.modules` mutation, `__builtins__` mutation, or unguarded `socket.create_connection`.
  - Keep durable state under `context["data_dir"]` and never include provider stream URLs, credentials, or auth headers in telemetry attributes or logs.

## Packaging

- Versions must stay in sync across `pyproject.toml`, `dispatcharr2otel/plugin.json`, `dispatcharr2otel/__init__.py`, and `.release-please-manifest.json` (`tools/check_versions.py` enforces this inside `just check`).
- Release archives are built as `dist/dispatcharr2otel-<version>.zip` with a single top-level `dispatcharr2otel/` directory containing `plugin.json`, `__init__.py`, and `plugin.py`.
