# Changelog

All notable changes to this project are documented in this file.
The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and the project adheres to [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.9.2] - 2026-12-21

### Changed

- Python lockfile updated to the latest releases (OpenTelemetry 1.46.2, maturin 1.16, ruff 0.17.8, mypy 2.5,
  pytest 9.2, wemake-python-styleguide 1.9.1, hypothesis 6.177).
- Aligned `OTLPSpanProcessor` batching validation with `opentelemetry-sdk` 1.46: `schedule_delay_millis` now allows
  `0` (non-negative) and `export_timeout_millis` must be positive.
- CI workflows updated to `astral-sh/setup-uv@v10.4.2`.
- Added the Python 3.15 classifier to `pyproject.toml` and updated the `README.md` compatibility table and lint
  command description.

## [0.9.1] - 2026-10-24

### Changed

- Built with PyO3 0.30 and ureq 3.5; the Rust and Python lock files are brought up to the latest releases (ruff
  0.17, hypothesis 6.170). The package's own dependencies and behaviour are unchanged.
- CI uses setup-uv 10.3.
- A SessionStart hook sets the repository up in cloud sessions of Claude Code: it installs the Python and Rust
  dependencies and builds the extension, so the tests and linters run at once. It stays out of the sdist.
- `make lint`, and so CI, runs wemake-python-styleguide through flake8 alongside ruff, configured in `setup.cfg`.
  The code follows it; the batching settings of `BatchSpanProcessor` move to a module of their own, and the exit
  handler records that it has run in an event rather than a global. Behaviour is unchanged.

## [0.9.0] - 2026-10-11

### Added

- A Rust panic never reaches the application nor aborts the interpreter (#12): `on_end`, `force_flush` and
  `shutdown` catch it, count it and log it on the `fastotel` logger; a panic on the worker loses the batch at hand,
  counted as failed, and is logged at the next flush or shutdown.
- `force_flush` takes a float or None for `timeout_millis`; None waits `export_timeout_millis`.
- Spans ended after `shutdown` are counted as dropped, as `BatchSpanProcessor` counts sampled ones in its metrics.
- An exit handler, run after those of the providers, closes every processor to the other threads and, before
  Python 3.14, keeps daemon threads from taking the GIL inside the native code, where CPython would end them in a
  way that aborts the process on glibc: a thread back from a wait hangs, and the handler waits a few seconds at
  most for the others to leave.
- The README says what happens to spans still queued at exit in each case; tests run each exit in a process of its
  own, and 32 threads end spans alongside flushes and a shutdown on GIL and free-threaded builds.
- `docs/adr/0007-flush-shutdown-and-exit.md`: flush, shutdown, exit and panics, and where they differ from
  `BatchSpanProcessor`.

### Changed

- `force_flush` returns False after `shutdown`, as `BatchSpanProcessor` 1.45 does.
- `on_end` after `shutdown` no longer copies the span: one atomic load, and the span is counted.
- `shutdown` closes the queue, so a span ended while it runs is exported or counted as dropped, never lost
  unnoticed. Spans that find no worker, because the thread could not be started, are counted as dropped too.

## [0.8.0] - 2026-10-10

### Added

- Retries (#11): a batch answered with 429, 502, 503 or 504, or that meets a connection error, is sent again with
  exponential backoff and jitter or after the answer's `Retry-After`, in at most 6 attempts and within `timeout`,
  as the reference `OTLPSpanExporter` does; a shutdown that stops waiting ends them and drops what is left. Other
  errors drop the batch; redirects are not followed.
- `compression` applies: `gzip` and `deflate` bodies with `Content-Encoding`, unless the headers carry one.
- The TLS files apply to an `https://` endpoint: `certificate_file` replaces the OS trust store, and
  `client_certificate_file` with `client_key_file` gives mTLS, all through rustls. A file that cannot be read or
  holds no usable certificate or key raises from the constructor.
- The spans of dropped batches, the spans a partial success rejects and the retries are counted, for `stats()` in
  #14.
- `docs/adr/0006-production-transport.md`: the retries, compression and TLS, and where they differ from the
  reference.

### Changed

- `timeout` bounds the export of a batch, retries included, rather than a single request.

## [0.7.0] - 2026-10-10

### Added

- `OTLPSpanProcessor` reads the exporter configuration of the reference `OTLPSpanExporter` (#10): the arguments
  `endpoint`, `headers`, `timeout`, `compression`, `certificate_file`, `client_key_file` and
  `client_certificate_file`, or the `OTEL_EXPORTER_OTLP_TRACES_*` and `OTEL_EXPORTER_OTLP_*` variables, with the
  reference's precedence, header parsing and percent-decoding, defaults and warnings, compared with the reference
  in the tests. Headers and the timeout apply to every request; compression and the TLS files are read and applied
  with #11.
- `docs/adr/0005-exporter-configuration.md`: how the configuration is read and where fastotel differs from the
  reference: a header HTTP cannot carry raises `ValueError` at construction, and `compression` also takes a string.

### Changed

- Requests carry `User-Agent: fastotel/<version>` instead of ureq's.
- The request timeout, fixed at 10 s, is now `timeout` or `OTEL_EXPORTER_OTLP_TIMEOUT`.

## [0.6.0] - 2026-10-10

### Added

- `OTLPSpanProcessor` takes the batching settings of `BatchSpanProcessor` (#9): `max_queue_size`,
  `schedule_delay_millis`, `max_export_batch_size` and `export_timeout_millis`, or the `OTEL_BSP_*` variables, with
  the SDK's defaults, parsing, error log and checks, compared with `BatchSpanProcessor` in the tests. A batch leaves
  when it is full or when the delay expires; `shutdown()` waits up to the export timeout.
- A full queue drops the span and counts it, without blocking `on_end`; while the collector hangs, fastotel holds
  at most the queue and the batch being sent.
- `docs/adr/0004-batching-and-the-queue.md`: the settings, the queue and where fastotel differs from
  `BatchSpanProcessor`.

### Changed

- The worker is woken by a full batch or its timer instead of by every span, so `on_end` no longer pays for waking
  a thread: about 0.6 µs less per span. The queue allocates as it fills, so a large `max_queue_size` costs no
  memory up front.

## [0.5.0] - 2026-10-10

### Added

- `OTLPSpanProcessor` sends every field of a span, encoded as the reference `OTLPSpanExporter` encodes it (#8):
  attributes of every type (bool, int, float, str, bytes, None, sequences and mappings, nested) on the span, the
  resource, the scope, events and links; events, links, status, trace state, the is-remote flags, the dropped
  counts, schema URLs and scope attributes. Spans group into resources and scopes as the reference groups them.
- A compatibility test: the same spans, hand-picked and generated with `hypothesis`, go through the reference
  exporter and through fastotel, and the decoded requests must be equal.
- `docs/adr/0003-span-encoding.md`: the encoding, the values OTLP cannot express, and the two cases where
  fastotel differs from the reference: an attribute nested deeper than protobuf decoders accept is left out, and
  a span whose name or other string field is not valid UTF-8 is dropped alone rather than with its batch.

## [0.4.0] - 2026-10-10

### Added

- `fastotel.OTLPSpanProcessor`, a `SpanProcessor` that sends finished spans over OTLP/HTTP protobuf in place of
  `BatchSpanProcessor` with `OTLPSpanExporter` (#7). `on_end` copies the span into Rust; a native thread, started by
  the first span, batches, encodes and posts them to `endpoint` (default `http://localhost:4318/v1/traces`) without
  taking the GIL. This first slice sends the ids, name, kind, times and string attributes of a span, the string
  attributes of its resource and the name and version of its scope; the other fields, the `OTEL_*` variables,
  retries and gzip follow in the tickets of #5.
- `docs/adr/0002-export-pipeline.md`: the crates and the thread model the pipeline is built on.
- Dependencies on `opentelemetry-api` and `opentelemetry-sdk` 1.16 or newer.

## [0.3.0] - 2026-10-10

### Added

- `make bench`: `pyperf` scenarios in `bench/` that measure what the stock SDK costs an application, the API
  with no SDK against `BatchSpanProcessor` with a no-op exporter and with the OTLP/HTTP exporter sending to a
  local sink (#6). They report ns per span on the hot path, the throughput of a CPU-bound workload at 1k, 5k
  and 10k spans/s, the CPU time of the exporter thread and the share of spans lost, on a GIL and a free-threaded
  build. The package itself is unchanged; the benchmark dependencies live in the `bench` dependency group.
- `docs/adr/0001-why-fastotel.md`: the numbers and the go/no-go decision for building fastotel.

## [0.2.0] - 2026-10-09

### Added

- Wheels for the free-threaded CPython 3.14 (`cp314t`) on every platform, next to the `abi3` ones (#3). The
  native module declares that it does not need the GIL, so importing it keeps the GIL off.
- CI runs the tests on CPython 3.11, 3.12, 3.13, 3.14, 3.14t and on the 3.15 and 3.15t pre-releases; every
  wheel is tested on its own runner, the `abi3` one on 3.11, 3.14 and 3.15.

## [0.1.0] - 2026-10-09

### Added

- The package skeleton: a PyO3 extension module built with maturin, `fastotel.__version__`, type stubs and
  `py.typed`. Nothing replaces the OpenTelemetry SDK yet; see #1 for the plan.
- `abi3` wheels for CPython 3.11 and newer on Linux (manylinux and musllinux, x86_64 and aarch64), macOS
  (x86_64 and arm64) and Windows (x64 and arm64), plus the sdist.
- Releases: every version that reaches `master` is published to PyPI through Trusted Publishing, tagged and
  given release notes from this file.

[Unreleased]: https://github.com/troyan-dy/fastotel/compare/v0.9.2...HEAD
[0.9.2]: https://github.com/troyan-dy/fastotel/compare/v0.9.1...v0.9.2
[0.9.1]: https://github.com/troyan-dy/fastotel/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/troyan-dy/fastotel/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/troyan-dy/fastotel/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/troyan-dy/fastotel/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/troyan-dy/fastotel/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/troyan-dy/fastotel/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/troyan-dy/fastotel/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/troyan-dy/fastotel/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/troyan-dy/fastotel/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/troyan-dy/fastotel/releases/tag/v0.1.0
