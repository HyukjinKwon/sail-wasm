# sail-wasm

A proof-of-concept that **runs Spark Connect plans in the browser** with no JVM and no
backend, by reusing [LakeSail](https://github.com/lakehq/sail)'s Rust crates compiled to
`wasm32`.

Any Spark Connect client (PySpark, or the Scala / Go / Rust Connect clients) produces a
serialized `spark.connect.Plan`. Hand those bytes to this wasm and it decodes the plan,
converts it to Sail's internal `spec::Plan`, resolves and executes it via DataFusion, and
returns the result as Arrow IPC, entirely in the browser (or any wasm host: Pyodide/
JupyterLite, Node, any runtime). The client language does not matter, only the plan bytes do.

```
any Spark Connect client  (PySpark / Scala / Go / Rust ...)
  -> serialized spark.connect.Plan  (protobuf bytes)
   -> execute_plan(plan_proto_bytes) -> Arrow IPC          [this repo, wasm]
        decode spark.connect.Plan (prost)
        -> spec::Plan                  (sail-spark-connect)
        -> resolve_and_execute_plan    (sail-plan -> DataFusion)
        -> collect RecordBatches -> Arrow IPC stream
```

## What works

Two entry points, both exercised by a wasm-runtime test suite (`wasm-pack test --node --release`):

- `convert_plan(bytes) -> string` : decode + convert to `spec::QueryPlan` (debug-rendered).
- `execute_plan(bytes) -> Uint8Array` : decode + convert + resolve + execute, returning Arrow
  IPC. Tested on `SELECT 1`, scalar arithmetic, and `spark.range(...)`.

This is a POC / demo. It reuses Sail's crates with **no change to the conversion or execution
logic** — the only fork changes are `cfg`-gating and feature-scoping for `wasm32`. Native Sail
builds are unchanged. The fork lives at
[`HyukjinKwon/sail@wasm-connect-convert`](https://github.com/HyukjinKwon/sail/tree/wasm-connect-convert);
the `sail-*` deps in `Cargo.toml` are pinned to a commit there.

### Limitations (what the wasm build leaves out)

These features depend on crates that don't compile to `wasm32` and are gated off; a plan that
needs one returns an error at runtime rather than crashing:

- **Python UDFs / UDTFs** — `pyo3` embeds a CPython interpreter (no wasm).
- **Cloud / file I/O** — cloud object stores (S3/GCS/Azure pull `ring`/`reqwest` TLS), and the
  Avro/Parquet/Python file formats (C codecs / pyo3). In-memory and computed plans are fine.
- **Multi-partition operators** (e.g. `UNION ALL`, shuffles) — DataFusion spawns tokio tasks
  for these, which the single-threaded wasm runtime can't do. The session pins
  `target_partitions = 1`; single-partition plans (projection, filter, arithmetic, range)
  execute fine.
- **The distributed executor and gRPC server** — not needed in-browser.

How the fork achieves this: the gRPC server, distributed executor, Python UDF layer, and
cloud backends are gated behind `cfg(not(target_arch = "wasm32"))`; on wasm, `datafusion` uses
a minimal feature set (no compression/parquet/avro C codecs), `object_store` drops its cloud
backends, `tonic` is codegen-only (no transport), `getrandom` uses its browser backend,
`comfy-table` drops `crossterm`, and `parquet-variant`'s 64-bit-only size assertions are gated
to 64-bit targets.

## Build

```bash
rustup target add wasm32-unknown-unknown
cargo install wasm-pack   # or: brew install wasm-pack

wasm-pack build --target web --release      # -> pkg/
wasm-pack test --node --release             # runs conversion + execution tests in wasm
```

(`--release` is required for the tests: the debug build bundles unoptimized DataFusion and
exceeds Node's 1 GB WebAssembly module limit.)

Sail's crates compile `.proto` files at build time, so you need `protoc`
(`brew install protobuf` or `apt-get install protobuf-compiler`). To move to a newer Sail,
bump the `rev` on the `sail-*` git deps in `Cargo.toml`.

## CI and release

`.github/workflows/ci.yml` builds the wasm package and runs the conversion tests on every
push and PR. `.github/workflows/release.yml` is manual (Actions tab, "build-and-release", Run
workflow): it builds the package and publishes a GitHub Release with `sail_wasm_bg.wasm`,
`sail_wasm.js`, and the `.d.ts`, tagged from the `Cargo.toml` version.

Browser loading notes (see `examples/loader.js`):
- GitHub Release assets come back as `application/octet-stream`; wasm-bindgen's loader falls
  back from `instantiateStreaming` to arrayBuffer instantiation, so they still work.
- If you hit CORS, mirror via jsDelivr (`https://cdn.jsdelivr.net/gh/<you>/sail-wasm@<tag>/...`),
  which sets CORS and the correct content-type. jsDelivr's `/gh/` serves files committed at a
  git tag, so you would also commit `pkg/` at the tag (or use GitHub Pages instead).
