# sail-wasm

Decode **Spark Connect plans in the browser** with no JVM and no backend, by reusing
[LakeSail](https://github.com/lakehq/sail)'s Rust crates compiled to `wasm32`.

Any Spark Connect client — PySpark, or the Scala / Go / Rust Connect clients — produces a
serialized `spark.connect.Plan`. Hand those bytes to this wasm and it decodes the plan and
converts it to Sail's internal `spec::QueryPlan`, entirely in the browser (or any wasm host:
Pyodide/JupyterLite, Node, any runtime). The client language doesn't matter — only the plan
bytes do.

```
any Spark Connect client  (PySpark / Scala / Go / Rust ...)
  -> serialized spark.connect.Plan  (protobuf bytes)
   -> convert_plan(plan_proto_bytes) -> spec::QueryPlan    [this repo, wasm]
        decode spark.connect.Plan (prost)
        -> spec::QueryPlan       (sail-spark-connect, runs in wasm)   ✅ working
        -> resolve_and_execute_plan (sail-plan) -> DataFusion         ⬜ next milestone
```

## Status: conversion works in wasm; execution is next

The hard feasibility question is answered: **Sail's Connect-proto → `spec::Plan` conversion
compiles to `wasm32` and runs in the browser.** `convert_plan(bytes) -> string` decodes a
`spark.connect.Plan` and returns the converted `spec::QueryPlan` (debug-rendered). A wasm
runtime test (`wasm-pack test --node`) exercises it end to end.

This required a Sail fork — [`HyukjinKwon/sail@wasm-connect-convert`](https://github.com/HyukjinKwon/sail/tree/wasm-connect-convert)
— that adds `wasm32` support **without changing any conversion logic**. The changes are
purely `cfg`-gating and feature-scoping:

- The gRPC server, distributed executor (`sail-execution`), Python UDF (`pyo3`), and cloud
  object-store backends are gated behind `cfg(not(target_arch = "wasm32"))`. None are needed
  to convert a plan.
- On wasm, `datafusion` is built with a minimal feature set (no `compression`/`parquet`/`avro`
  C codecs, which don't cross-compile).
- `getrandom` uses its browser backend; `parquet-variant`'s 64-bit-only compile-time size
  assertions are gated to 64-bit targets (vendored in `vendor/`).

Native Sail builds are unchanged.

### What's not here yet: execution

Executing the converted `spec::Plan` (`sail-plan::resolve_and_execute_plan` → DataFusion →
Arrow) is the next milestone and is **not** wired. `sail-plan` still pulls a non-wasm async +
cloud stack (tonic, the distributed executor, object-store cloud backends); making the
executor wasm-capable is a larger, separate effort.

## Build

```bash
rustup target add wasm32-unknown-unknown
cargo install wasm-pack   # or: brew install wasm-pack

wasm-pack build --target web --release   # -> pkg/
wasm-pack test --node                    # runs the conversion test in a wasm runtime
```

Sail's crates compile `.proto` files at build time, so you need `protoc`
(`brew install protobuf` / `apt-get install protobuf-compiler`). The `sail-*` dependencies
are pinned to a fork commit in `Cargo.toml`; bump that `rev` to move to a newer Sail.

## Hosting / release

`.github/workflows/ci.yml` builds the wasm package and runs the conversion test on every
push/PR. `.github/workflows/release.yml` (manual: Actions tab → "build-and-release" → Run
workflow) builds the package and publishes a GitHub Release with `sail_wasm_bg.wasm` +
`sail_wasm.js` + the `.d.ts`, tagged from the `Cargo.toml` version.

Browser loading notes (see `examples/loader.js`):
- GitHub Release assets come back as `application/octet-stream`; wasm-bindgen's loader falls
  back from `instantiateStreaming` to arrayBuffer instantiation, so they still work.
- If you hit CORS, mirror via **jsDelivr** (`https://cdn.jsdelivr.net/gh/<you>/sail-wasm@<tag>/...`),
  which sets CORS + correct content-type — but jsDelivr's `/gh/` serves files committed at a
  git tag, so you'd also commit `pkg/` at the tag (or use GitHub Pages instead).
