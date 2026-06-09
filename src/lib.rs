//! sail-wasm: execute a Spark Connect plan in the browser by reusing LakeSail's crates.
//!
//! Pipeline:
//!   spark.connect.Plan (proto bytes from the PySpark client)
//!     -> decode (prost)
//!     -> convert to Sail's `spec::Plan`            [THE KNOWN GAP — see below]
//!     -> sail_plan::resolve_and_execute_plan(...)  [public API]
//!     -> collect RecordBatches
//!     -> Arrow IPC stream bytes back to the caller
//!
//! ## The known gap (read before building)
//! `sail-plan` exposes a PUBLIC executor: `resolve_and_execute_plan(&SessionContext,
//! Arc<PlanConfig>, spec::Plan)`. But it takes Sail's `spec::Plan`, NOT the raw
//! `spark.connect.Plan` protobuf. The proto -> spec conversion lives in
//! `sail-spark-connect` and appears to be internal (`pub(crate)` / tied to the tonic
//! service). `connect_plan_to_spec` below is the single symbol you must bind to a real
//! Sail function. The first `cargo build` will tell you whether that conversion is
//! reachable from outside the crate:
//!   * reachable  -> zero-touch reuse works, wire it up here.
//!   * not public -> you need a thin fork of sail-spark-connect that re-exports it.
//!
//! Everything else here is the stable scaffolding around that one call.

use std::sync::Arc;

use wasm_bindgen::prelude::*;

use prost::Message;

// Spark Connect proto types. `sail-spark-connect` builds them via
// `tonic::include_proto!("spark.connect")` under `spark::connect`.
// If that module path differs, fix this `use` after the first build.
use sail_spark_connect::spark::connect as sc;

use datafusion::prelude::SessionContext;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::ipc::writer::StreamWriter;

#[wasm_bindgen(start)]
pub fn start() {
    // Surface Rust panics in the browser console instead of an opaque "unreachable".
    console_error_panic_hook::set_once();
}

/// Execute a serialized `spark.connect.Plan` and return Arrow IPC **stream** bytes.
///
/// Called from JS/Pyodide as: `execute_plan(planBytes) -> Uint8Array`.
#[wasm_bindgen]
pub async fn execute_plan(plan_bytes: &[u8]) -> Result<Vec<u8>, JsValue> {
    // 1. Decode the Spark Connect Plan protobuf.
    let plan = sc::Plan::decode(plan_bytes).map_err(js_err("decode spark.connect.Plan"))?;

    // 2. Convert to Sail's spec::Plan. <-- THE GAP. See module docs.
    let spec_plan = connect_plan_to_spec(plan)?;

    // 3. Resolve + execute via the PUBLIC sail-plan API.
    let ctx = SessionContext::new();
    let config = Arc::new(plan_config());
    let (physical, _explain) = sail_plan::resolve_and_execute_plan(&ctx, config, spec_plan)
        .await
        .map_err(js_err("resolve_and_execute_plan"))?;

    // 4. Collect all batches (browser = single-threaded; this is fine for quickstart data).
    let batches = datafusion::physical_plan::collect(physical, ctx.task_ctx())
        .await
        .map_err(js_err("collect"))?;

    // 5. Encode Arrow IPC stream.
    encode_ipc_stream(&batches).map_err(js_err("arrow ipc encode"))
}

/// Build the PlanConfig sail-plan expects.
///
/// TODO: confirm the real type path + constructor on first build. Candidates:
///   `sail_plan::config::PlanConfig::default()` or a `PlanConfig::new(...)`.
fn plan_config() -> sail_plan::config::PlanConfig {
    sail_plan::config::PlanConfig::default()
}

/// Convert a decoded `spark.connect.Plan` into Sail's `spec::Plan`.
///
/// THIS IS THE ONE SYMBOL TO BIND. It is intentionally left unimplemented so the build
/// fails loudly and points you at exactly what to reach for in `sail-spark-connect`.
/// Look for a `TryFrom<sc::Relation>`/`TryFrom<sc::Plan>` impl, or a function such as
/// `relation_to_spec` / `from_relation` in sail-spark-connect's connect module. If it is
/// `pub`, call it here. If it is `pub(crate)`, fork sail-spark-connect and add a one-line
/// `pub` re-export (the minimal "touch").
fn connect_plan_to_spec(_plan: sc::Plan) -> Result<sail_plan::spec::Plan, JsValue> {
    Err(JsValue::from_str(
        "connect_plan_to_spec: not wired yet. Bind this to sail-spark-connect's \
         Connect-proto -> spec::Plan conversion (see src/lib.rs module docs).",
    ))
}

/// Encode RecordBatches as a single Arrow IPC stream.
fn encode_ipc_stream(batches: &[RecordBatch]) -> Result<Vec<u8>, String> {
    let mut buf: Vec<u8> = Vec::new();
    if let Some(first) = batches.first() {
        let mut writer =
            StreamWriter::try_new(&mut buf, &first.schema()).map_err(|e| e.to_string())?;
        for b in batches {
            writer.write(b).map_err(|e| e.to_string())?;
        }
        writer.finish().map_err(|e| e.to_string())?;
    }
    Ok(buf)
}

/// Small helper: turn any Display error into a JsValue with context.
fn js_err<E: std::fmt::Display>(ctx: &'static str) -> impl Fn(E) -> JsValue {
    move |e| JsValue::from_str(&format!("{ctx}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::Int32Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::ipc::reader::StreamReader;

    /// No batches -> no IPC stream (a schema-less stream would be invalid anyway).
    #[test]
    fn empty_batches_produce_empty_buffer() {
        assert!(encode_ipc_stream(&[]).unwrap().is_empty());
    }

    /// A batch encoded to the IPC stream must decode back to the same schema and rows.
    #[test]
    fn batch_round_trips_through_ipc_stream() {
        let schema = Arc::new(Schema::new(vec![Field::new("a", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![1, 2, 3]))],
        )
        .unwrap();

        let bytes = encode_ipc_stream(std::slice::from_ref(&batch)).unwrap();
        assert!(!bytes.is_empty());

        let mut reader = StreamReader::try_new(std::io::Cursor::new(bytes), None).unwrap();
        let decoded = reader.next().unwrap().unwrap();
        assert_eq!(decoded.schema(), schema);
        assert_eq!(decoded.num_rows(), 3);
    }
}
