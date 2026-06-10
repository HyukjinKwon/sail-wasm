//! sail-wasm: decode a Spark Connect plan in the browser by reusing LakeSail's crates.
//!
//! Pipeline (conversion-only milestone):
//!   spark.connect.Plan (proto bytes from any Spark Connect client)
//!     -> decode (prost)
//!     -> convert to Sail's `spec::QueryPlan`   [sail-spark-connect, runs in wasm]
//!     -> return a debug rendering
//!
//! ## Status
//! This proves the hard half — that Sail's Connect-proto -> `spec::Plan` conversion compiles
//! to `wasm32` and runs in the browser, reusing Sail's crates unmodified except for wasm
//! feature-gating (the gRPC server, distributed executor, Python UDF, and cloud object-store
//! backends are gated off; none are needed to convert a plan). Executing the resulting
//! `spec::Plan` via DataFusion is the next milestone and is not wired here, because Sail's
//! executor (`sail-plan`) still pulls a non-wasm async/cloud stack.

use prost::Message;
use wasm_bindgen::prelude::*;

use sail_common::spec;
use sail_spark_connect::spark::connect as sc;

#[wasm_bindgen(start)]
pub fn start() {
    // Surface Rust panics in the browser console instead of an opaque "unreachable".
    console_error_panic_hook::set_once();
}

/// Decode a serialized `spark.connect.Plan` and convert it to Sail's `spec::QueryPlan`,
/// returning a debug rendering of the converted plan.
///
/// Called from JS/Pyodide as: `convert_plan(planBytes) -> string`.
#[wasm_bindgen]
pub fn convert_plan(plan_bytes: &[u8]) -> Result<String, JsValue> {
    let plan = sc::Plan::decode(plan_bytes)
        .map_err(|e| JsValue::from_str(&format!("decode spark.connect.Plan: {e}")))?;
    let spec_plan = spec::QueryPlan::try_from(plan)
        .map_err(|e| JsValue::from_str(&format!("connect plan -> spec::QueryPlan: {e}")))?;
    Ok(format!("{spec_plan:#?}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use wasm_bindgen_test::wasm_bindgen_test;

    /// A `spark.connect.Plan` whose root is a SQL relation should convert without error.
    /// Runs in the real wasm runtime via `wasm-pack test --node`.
    #[wasm_bindgen_test]
    fn converts_a_sql_plan() {
        let plan = sc::Plan {
            op_type: Some(sc::plan::OpType::Root(sc::Relation {
                common: None,
                rel_type: Some(sc::relation::RelType::Sql(sc::Sql {
                    query: "SELECT 1 AS a".to_string(),
                    args: Default::default(),
                    pos_args: Default::default(),
                    named_arguments: Default::default(),
                    pos_arguments: Default::default(),
                })),
            })),
        };
        let bytes = plan.encode_to_vec();
        let rendered = convert_plan(&bytes).expect("conversion should succeed");
        assert!(!rendered.is_empty());
    }
}
