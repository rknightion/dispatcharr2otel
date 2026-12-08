# Architecture

## Dispatcharr plugin runtime

Dispatcharr `v0.34.x` runs Python 3.13 inside a multi-process stack (uWSGI with gevent workers, Daphne, Celery prefork and thread workers, Redis, PostgreSQL, and Nginx). Enabled plugins are imported in every worker process, while one process cluster-wide is elected leader via a Redis lease (`on_leader_acquired` / `on_leader_lost`) and given a native OS thread through `context["start_service"]`.

## Key constraints

- **Pure Python self-contained ZIP**: Dispatcharr does not install `external_dependencies` for plugins yet, so the plugin speaks OTLP/HTTP JSON using only stdlib and packages already present in Dispatcharr.
- **Manifest v2 capabilities**: Declares `persistent_service`, `outbound_network`, `proxy_internals`, and `user_data`.
- **Registry security checks**: Follows `Dispatcharr/Plugins` CodeQL rules (built-in `open()` instead of `Path.write_text()` or `io.open()`, no `requests.Session`, no `ctypes`, no `sys.modules` mutation).
- **Version-stable storage**: Persists checkpoints and state strictly under `context["data_dir"]`.
