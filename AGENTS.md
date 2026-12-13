# Koma (Suwayomi-Server → Rust) — Agent Operating Guide

## Boundary
- **Goal:** standalone pure-Rust manga server (unofficial Rust rewrite of Suwayomi-Server, wire-compatible with Suwayomi clients); no JVM at all (ADR-023) and no legacy Kotlin/Java code in this repo.
- **Where work lives:** standalone workspace at repo root (`MAP.md`, `DECISIONS.md`, `GLOSSARY.md`, `HANDOFF.md`, `RULES.md`, `research/`, `app-cases/`, `core/`, `app/`, `config/`, `source-api/`, `source-host/`, `track/`).
- **Local-only files:** `data-record/` (gitignored) and `requests.jsonl` are never committed.

## Architecture
`core/` (`suwayomi-core` lib): the data core built as one block (ADR-022); `config/` is done. `app/` (`suwayomi-server` binary): starts `suwayomi_core::bootstrap` and serves it; no JVM, no proxy (lifted 2026-12-05, ADR-022). Stack (ADR-012, 019, 020): tokio, axum, async-graphql 7.2.1, reqwest, prost, `hocon-parser` + own line editor for server.conf, `turso` storage (ADR-009). Extensions are WASM components (`source-api/wit/extension.wit`) loaded by `core/src/source/wasm.rs` from `<rootDir>/extensions/*.wasm` (ADR-030); the server has no dependency on any extensions repo. Cases: `app-cases/http` (553, numbered `cNNN-` so they run in order on one data dir), route inventory `app-cases/ROUTES.md`, fixtures `app-cases/fixtures`.

## State
Open work and claims: `MAP.md`. Latest checkpoint: `HANDOFF.md`. Decisions: ADRs in `DECISIONS.md` are accepted; search `DECISIONS.md` / `GLOSSARY.md` when a question touches them, do not re-ask. Port rules the user corrected: `rust-anything rules .`.

## Standing Rules
- **Ponytail:** smallest complete diff, reuse existing modules, no speculative abstractions; end each turn with 1–2 lines on what was skipped and any risk.
- **No comments:** do not write code comments (`//`, `///`, `//!`, `/* */`, `#`) in code you write. Exceptions: the markers rust-anything requires (`// INFALLIBLE: <why>`, `// SAFETY: <why>`), `#!` shebangs, and files rust-anything generates. Comments drift and mislead agents.
- **Lint configs (user-set, do not loosen):** `pyproject.toml` (ty: all rules error; ruff E,F,B,I,UP,ANN,RUF), clippy `unwrap_used`/`expect_used`/`panic`/`todo`/`unimplemented` = deny in every crate (`clippy.toml` allows them only in tests).
- **Rust:** zero `unsafe`, zero production `.unwrap()` / `.expect()` / `panic!()` (except `// INFALLIBLE:` cases gate accepts), zero pedantic warnings, functions < 100 lines. New crates set `unsafe_code = "forbid"` and `clippy::pedantic` in `[lints]`.
- **Idioms:** write Rust, not Kotlin: the idiom lints in each `[lints.clippy]` hold under `-D warnings`; run `ast-grep scan core/src app/src source-api/src` from the repo root (rules in `rules/`, history in `AUDIT.md`). No `get_` on field-like accessors, no `*Manager`/`*Service`/`*Helper` type names, module `Error` enums instead of `Result<_, String>` except at the WIT boundary.
- **Agent reports:** paste the raw last lines of `cargo clippy --all-targets -- -D warnings` and the `test result` lines verbatim; a summary saying "pass" is not accepted (agents twice reported clippy clean while `map_unwrap_or`/`assigning_clones` failed).
- **Proof:** a unit is done only when `gate` passes and `app replay` stays 100%. Never edit a recorded case, waive, attest or bind obligations: those are the user's decisions. Run `obligations` with `--lang kotlin` (ADR-015).
- **Git (ADR-014):** work on branch `main`; one commit per unit after the gates pass, with a `MAP.md` row; draft PR with `gh` at each wave checkpoint; update `HANDOFF.md` then.

## Verification Gates (Run Before Every Commit)
From the repo root:
```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

## Known Toolchain & Crate Gotchas
- **`turso = { version = "=0.9.0-pre.8", default-features = false }`**: MUST keep `default-features = false` so `turso` does not enable C-backed `mimalloc` (`#[global_allocator]` hijack).
- **`reqwest = "0.12"`**: stay on `0.12` with `default-features = false` + `rustls-tls` (`ring`, avoiding `reqwest 0.13`'s `aws-lc-rs` `cmake`/`nasm` Windows build requirement, and avoiding `native-tls`/Schannel's lack of ALPN HTTP/2 on Windows which triggers Cloudflare challenges).
- **Cargo target dir** is `D:\cargo-target` (global `CARGO_TARGET_DIR`), not `<crate>/target`.
- **Keep scratch space on D:** Before builds, tests, replay, or agent runs, create a unique directory under `D:\koma-temp` and set `TEMP`, `TMP`, and `TMPDIR` to it for the process and its children. Put test server roots, logs, generated fixtures, and temporary binaries there. For Go builds set `GOCACHE=D:\koma-temp\go-build`. Keep Cargo output in `D:\cargo-target`. Clean up only your own scratch directory after its processes exit. Keep any retained diagnostics on D:.
- **Git Bash path mangling:** `cmd /c` becomes `cmd C:/`; run rust-anything `app record/replay` with `MSYS_NO_PATHCONV=1`.
- **Never name a binary `cmd`** (or any Windows built-in): Windows resolves the app directory first and the front door spawned itself.
- **rust-anything language detection:** the repo root detects as Java. `analyze`/`bridge` find Kotlin units only with `server` as root (`bridge server src/main/kotlin/... -o rust/<name>-rs`); only top-level Kotlin functions bridge, `object`/class members do not.
- **Never the real data dir:** the app (and `app lift`, which starts it) defaults to `%LOCALAPPDATA%\Tachidesk`, the user's real data. Every automated run sets `JAVA_TOOL_OPTIONS=-Dsuwayomi.tachidesk.config.server.rootDir=<scratch dir>` (2026-12-05: a lift run reset the user's server.conf). Never pass the bare exe to `--build`; `record-server-rust.cmd` sets `rootDir=./data-record` (a bare-exe replay rewrote the real server.conf again).
- **Port 4567** is the user's installed Tachidesk; recordings use `PORT` (default 4599) via `record-server.cmd`.
- **Windows MSVC:** VS 2022 Build Tools (17.14, VC tools) are installed; `cc` finds them through vswhere (`rust-anything doctor` reports `cc` missing only because no `cc` command is on `PATH`).
- `kotlinc` 2.5.0 (scoop), `javac 25`, `gh`, `python` are on `PATH`.
- **No `eza` under dumb terminals** (`TERM=dumb` hangs it); use `fd` / `rg`.

## Resume Checklist
1. `git status` on `main`.
2. Read `HANDOFF.md` and the open list in `MAP.md`, then wait for the user's direction.
3. Before porting a unit: `rust-anything rules .`, its research file in `research/`, and the language file for Kotlin.
