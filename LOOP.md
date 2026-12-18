# Loop: dispatcharr2otel
tier: guarded
gate: just check
ci-required: ci-success
ci-budget: 5m
release-on-push: no
deploy-on-push: no
tracker: github
landing: pr

Public repository: no private hostnames, IPTV provider URLs, tokens, email addresses, IP addresses, or internal identifiers in any tracked file, fixture, issue, or pull request. Write the shape, not the instance. Run `just` with stdin from `/dev/null`.

Tracker model: `~/repos/agent-docs/docs/github-tracker.md` (maintainers only).

## Focused proof

Dispatch once for the pushed test-only comparator and once for the fix, with the same
selector. `run_pattern` takes a pytest `-k` expression. Check that the comparator
failed for the expected reason and the fix passed.

```sh
gh workflow run red-proof.yml -f ref="$sha" -f package=tests/test_identity.py -f run_pattern=test_identity_modes_and_static_mapping
```

## Queue

- A charter selects among ready issues by kind, area, and priority (`p1` to `p3`). Never queue a `needs-owner` or `needs-triage` issue, or the Renovate Dependency Dashboard.
- A queue row names the issue as `#N`.

## Credentials

- This repository holds no credentials or live endpoints. Live integration checks against a Dispatcharr instance or OTLP collector belong on the root with credentials read outside this repository.

## Traps

- Shipped plugin code under `dispatcharr2otel/` targets Dispatcharr's Python 3.13 runtime with zero third-party install dependencies.
- Keep `dispatcharr2otel/` clean under `Dispatcharr/Plugins` `manifest_version: 2` CodeQL rules: use built-in `open()` instead of `Path.write_text()`/`io.open()`, and never use `requests.Session`, `ctypes`, `sys.modules` replacement, or `__builtins__` mutation.
- Keep versions synchronised across `pyproject.toml`, `dispatcharr2otel/plugin.json`, `dispatcharr2otel/__init__.py`, and `.release-please-manifest.json`.
