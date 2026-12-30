# Changelog

## [Unreleased]

### Documentation

- Align the pinned spec with v0.15.0 and document `4XL` deprecation: the server runs it as `3XL` (128 threads). Preserve existing wire compatibility.

### Fixed

- Update the testcontainers dependency graph to remove the known `golang.org/x/net/html` parser advisory GO-2024-3333, preserving Go 1.22 and the direct dependency pin. Other dependency advisories remain.

### Changed

- Align the spec pin with v0.14.0: decode and serialize query progress at the top level, preserve query-log thread/fingerprint/session metadata, and expose `SessionKindHTTP`.
- Cancel queries without a session ID. Existing direct calls with one legacy session ID remain supported; interfaces/method values must adopt the new variadic signature.
- `QueryLogResponse.Progress` is now embedded and serializes flat rather than under `progress`; keyed struct literals and pointer access remain supported.

## [1.1.0](https://github.com/altertable-ai/altertable-lakehouse-go/compare/github.com/altertable-ai/altertable-lakehouse-go-v1.0.0...github.com/altertable-ai/altertable-lakehouse-go-v1.1.0) (2026-10-07)


### Features

* **query:** support bind parameters ([#24](https://github.com/altertable-ai/altertable-lakehouse-go/issues/24)) ([97ec947](https://github.com/altertable-ai/altertable-lakehouse-go/commit/97ec947a59f692816a9b5c68fa6e2902b781a9d8))

## [1.0.0](https://github.com/altertable-ai/altertable-lakehouse-go/compare/github.com/altertable-ai/altertable-lakehouse-go-v0.4.1...github.com/altertable-ai/altertable-lakehouse-go-v1.0.0) (2026-09-07)


### ⚠ BREAKING CHANGES

* **api:** align lakehouse client with v0.13.0 ([#21](https://github.com/altertable-ai/altertable-lakehouse-go/issues/21))

### Features

* **api:** align lakehouse client with v0.13.0 ([#21](https://github.com/altertable-ai/altertable-lakehouse-go/issues/21)) ([f1fc45b](https://github.com/altertable-ai/altertable-lakehouse-go/commit/f1fc45bed316bc5696c1d6060c3b72dbe29161c8))

## [Unreleased]

### Added

- Add named and positional query bind values through `QueryRequest.Params`.
- Add typed upload parameters with `create_append` support.
- Add `QueryRaw` for CSV, JSONL, and Parquet query responses.
- Add query options for SQL dialect and expanded compute sizes.

### Changed

- Send composite upsert keys and cursor fields without the retired upsert mode parameter.
- Make `Query` lazily stream default-format NDJSON rows and surface backend errors with line context during iteration.
- Default uploads without an explicit mode to `append`.

### Removed

- Remove unsupported `QueryRequest.Visible`.

## [0.4.1](https://github.com/altertable-ai/altertable-lakehouse-go/compare/github.com/altertable-ai/altertable-lakehouse-go-v0.4.0...github.com/altertable-ai/altertable-lakehouse-go-v0.4.1) (2026-06-30)


### Bug Fixes

* **api:** expose upsert API ([#13](https://github.com/altertable-ai/altertable-lakehouse-go/issues/13)) ([777417b](https://github.com/altertable-ai/altertable-lakehouse-go/commit/777417b0c933f882dd229938c677353bc2275b8c))

## [0.4.0](https://github.com/altertable-ai/altertable-lakehouse-go/compare/github.com/altertable-ai/altertable-lakehouse-go-v0.3.0...github.com/altertable-ai/altertable-lakehouse-go-v0.4.0) (2026-05-17)


### Features

* **autocomplete:** re-enable autocomplete ([#10](https://github.com/altertable-ai/altertable-lakehouse-go/issues/10)) ([8cb1415](https://github.com/altertable-ai/altertable-lakehouse-go/commit/8cb1415a13cb10febb0fcf3bd4f57b7c9c1488a5))

## [0.3.0](https://github.com/altertable-ai/altertable-lakehouse-go/compare/github.com/altertable-ai/altertable-lakehouse-go-v0.2.0...github.com/altertable-ai/altertable-lakehouse-go-v0.3.0) (2026-05-14)


### Features

* **client:** add v0.11.0 lakehouse endpoints ([#7](https://github.com/altertable-ai/altertable-lakehouse-go/issues/7)) ([e0a16f6](https://github.com/altertable-ai/altertable-lakehouse-go/commit/e0a16f64cb2813395b5eb8fea6d9352e7b1addc2))

## [0.2.0](https://github.com/altertable-ai/altertable-lakehouse-go/compare/github.com/altertable-ai/altertable-lakehouse-go-v0.1.0...github.com/altertable-ai/altertable-lakehouse-go-v0.2.0) (2026-05-14)


### Features

* bootstrap lakehouse go sdk ([#2](https://github.com/altertable-ai/altertable-lakehouse-go/issues/2)) ([77a5189](https://github.com/altertable-ai/altertable-lakehouse-go/commit/77a5189972d23f69e012a549a8e0890bbe1b3eea))


### Bug Fixes

* keep default user agent in sync with release version ([#5](https://github.com/altertable-ai/altertable-lakehouse-go/issues/5)) ([65617b1](https://github.com/altertable-ai/altertable-lakehouse-go/commit/65617b1a1c9d6ec2be84079325624a4fc6ac5e64))

## 0.1.0

- initial Go SDK bootstrap for the Altertable Lakehouse API
- add typed client for append, query, queryAll, getQuery, cancelQuery, upsert, and validate
- add typed error hierarchy, configurable transport, and mock-backed tests
