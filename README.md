# sail-wasm

A proof-of-concept that decodes **Spark Connect plans in the browser** with no JVM and no
backend, by reusing [LakeSail](https://github.com/lakehq/sail)'s Rust crates compiled to
`wasm32`.

Any Spark Connect client (PySpark, or the Scala / Go / Rust Connect clients) produces a
serialized `spark.connect.Plan`. Hand those bytes to this wasm and it decodes the plan and
converts it to Sail's internal `spec::QueryPlan`, entirely in the browser (or any wasm host:
Pyodide/JupyterLite, Node, any runtime). The client language does not matter, only the plan
bytes do.

```
any Spark Connect client  (PySpark / Scala / Go / Rust ...)
  -> serialized spark.connect.Plan  (protobuf bytes)
   -> convert_plan(plan_proto_bytes) -> spec::QueryPlan    [this repo, wasm]
        decode spark.connect.Plan (prost)
        -> spec::QueryPlan       (sail-spark-connect, runs in wasm)
```

## What works

`convert_plan(bytes) -> string` decodes a `spark.connect.Plan` and returns the converted
`spec::QueryPlan` (debug-rendered). A wasm-runtime test suite (`wasm-pack test --node`)
exercises it end to end on SQL and relational plans.

This is a POC / demo. It proves that Sail's Connect-proto to `spec::Plan` conversion compiles
to `wasm32` and runs in the browser, reusing Sail's crates with **no change to the conversion
logic**. The only fork changes are `cfg`-gating and feature-scoping: the gRPC server, the
distributed executor, the Python UDF layer (pyo3), and cloud object-store backends are gated
behind `cfg(not(target_arch = "wasm32"))`; on wasm, `datafusion` uses a minimal feature set
(no compression/parquet/avro C codecs), `getrandom` uses its browser backend, and
`parquet-variant`'s 64-bit-only size assertions are gated to 64-bit targets. Native Sail
builds are unchanged. The fork lives at
[`HyukjinKwon/sail@wasm-connect-convert`](https://github.com/HyukjinKwon/sail/tree/wasm-connect-convert)
and the `sail-*` deps in `Cargo.toml` are pinned to a commit there.

Actually executing the converted plan (`sail-plan::resolve_and_execute_plan` to DataFusion to
Arrow) is a possible next step. It needs the Python UDF layer gated out of the executor too,
which is a larger fork change and is not done here.

## Build

```bash
rustup target add wasm32-unknown-unknown
cargo install wasm-pack   # or: brew install wasm-pack

wasm-pack build --target web --release   # -> pkg/
wasm-pack test --node                    # runs the conversion tests in a wasm runtime
```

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
