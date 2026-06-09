# sail-wasm

Run **PySpark in the browser** with no JVM and no backend, by reusing
[LakeSail](https://github.com/lakehq/sail)'s Rust crates compiled to `wasm32`.

This repo does **not** modify Sail. It depends on Sail's public crates, adds a tiny
`execute_plan(bytes) -> arrow` entry point, and ships the resulting `.wasm` as a GitHub
Release. The PySpark Connect client (running in Pyodide/JupyterLite) sends a serialized
`spark.connect.Plan`; this wasm decodes it, executes it via DataFusion, and returns Arrow.

```
JupyterLite / Pyodide
  stock pyspark client
   -> in-memory ChannelBuilder (no grpcio)          [lives in / next to Apache Spark]
   -> execute_plan(plan_proto_bytes) -> arrow_ipc    [this repo, wasm]
        decode spark.connect.Plan (prost)
        -> spec::Plan            (sail-spark-connect)   <-- the one symbol to bind
        -> resolve_and_execute_plan (sail-plan, PUBLIC)
        -> DataFusion execution -> RecordBatches -> Arrow IPC
```

## Status: feasibility spike

This is a scaffold to answer one question fast: **do Sail's crates compile to `wasm32`
unmodified, and is the Connect-proto -> `spec::Plan` conversion reachable from outside?**

What the source survey already established:
- `sail-plan` exposes a **public** executor: `resolve_and_execute_plan(&SessionContext,
  Arc<PlanConfig>, spec::Plan)`. Reusable. Good.
- The **Connect-proto -> `spec::Plan`** conversion lives in `sail-spark-connect` and looks
  internal (`pub(crate)`, tied to the tonic service). This is the gap. See
  `connect_plan_to_spec` in `src/lib.rs`.

## The feasibility gate (do this first)

You need Rust + the wasm target (this machine has no Rust toolchain):

```bash
rustup target add wasm32-unknown-unknown
cargo install wasm-pack

# Point the deps at a real Sail release tag first:
#   edit Cargo.toml -> set tag = "vX.Y.Z" for both sail-* deps
#   (find tags at https://github.com/lakehq/sail/releases)

wasm-pack build --target web --release
```

Read the first error. It will be one of:

1. **A dependency does not compile to wasm32** (tonic/tokio/object_store/mimalloc, etc.).
   -> Try `default-features = false` and re-add only the features you need in `Cargo.toml`.
   If a *non-optional* dep pulls it in, you cannot strip it without forking Sail.
2. **`connect_plan_to_spec` / `PlanConfig` symbols don't resolve.**
   -> The conversion isn't public. Minimal fix: fork `sail-spark-connect`, add a one-line
   `pub` re-export of the conversion, and point the git dep at your fork.
3. **It builds.** -> Zero-touch reuse works. Wire up `connect_plan_to_spec`, then ship.

`cargo check` (native) is a faster inner loop than `wasm-pack build` while you bind symbols;
use the wasm build to catch the dep-graph issues.

## Hosting / release

`.github/workflows/release.yml` polls `lakehq/sail` daily, builds against any new tag, and
publishes a GitHub Release with `sail_wasm_bg.wasm` + `sail_wasm.js`. Trigger the first one
manually (Actions tab -> "build-and-release" -> Run workflow).

Browser loading notes (see `examples/loader.js`):
- GitHub Release assets come back as `application/octet-stream`; wasm-bindgen's loader falls
  back from `instantiateStreaming` to arrayBuffer instantiation, so they still work.
- If you hit CORS, mirror via **jsDelivr** (`https://cdn.jsdelivr.net/gh/<you>/sail-wasm@<tag>/...`),
  which sets CORS + correct content-type — but jsDelivr's `/gh/` serves files committed at a
  git tag, so you'd also commit `pkg/` at the tag (or use GitHub Pages instead).
- Build DataFusion **single-threaded** to avoid needing COOP/COEP headers on the docs page.

## The other half (not in this repo)

The PySpark client must stop hard-importing `grpcio` (absent in Pyodide). Either:
- an external Pyodide adapter that shims `grpc` in `sys.modules` + injects a custom
  `channelBuilder(...)` (zero changes to Apache Spark, but fragile), or
- a small upstream change making the Connect client transport pluggable (robust).

That change + this wasm + a JupyterLite page = PySpark running entirely in the browser.

## License

Apache-2.0 (matches Apache Spark and Sail).
