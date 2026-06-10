//! sail-wasm: execute a Spark Connect plan in the browser by reusing LakeSail's crates.
//!
//! Pipeline:
//!   spark.connect.Plan (proto bytes from any Spark Connect client)
//!     -> decode (prost)
//!     -> convert to Sail's spec::QueryPlan        [sail-spark-connect]
//!     -> resolve_and_execute_plan -> DataFusion   [sail-plan]
//!     -> collect RecordBatches -> Arrow IPC stream bytes
//!
//! Two entry points:
//!   - `convert_plan(bytes) -> string`     : decode + convert only (debug rendering)
//!   - `execute_plan(bytes) -> Uint8Array` : decode + convert + execute -> Arrow IPC
//!
//! Python UDFs, cloud object stores, and streaming sources are not available in the wasm
//! build (those crates are gated off); plans using them return an error at runtime.

use std::collections::HashMap;
use std::sync::Arc;

use prost::Message;
use wasm_bindgen::prelude::*;

use async_trait::async_trait;
use datafusion::arrow::ipc::writer::StreamWriter;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::execution::context::QueryPlanner;
use datafusion::execution::{SessionState, SessionStateBuilder};
use datafusion::logical_expr::{LogicalPlan, UserDefinedLogicalNode};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};
use datafusion::common::Result as DFResult;
use datafusion::prelude::SessionContext;
use sail_catalog::manager::{CatalogManager, CatalogManagerOptions};
use sail_catalog::provider::CatalogProvider;
use sail_catalog_memory::MemoryCatalogProvider;
use sail_common::spec;
use sail_common_datafusion::catalog::display::DefaultCatalogDisplay;
use sail_common_datafusion::session::plan::PlanService;
use sail_plan::catalog::SparkCatalogObjectDisplay;
use sail_plan::config::PlanConfig;
use sail_plan::formatter::SparkPlanFormatter;
use sail_spark_connect::spark::connect as sc;

/// Query planner that maps Sail's custom logical nodes to physical execution. Only the
/// nodes reachable without the server/cloud stack are handled (e.g. `RangeNode`); everything
/// else is delegated to DataFusion's default planner.
#[derive(Debug)]
struct WasmQueryPlanner;

#[async_trait]
impl QueryPlanner for WasmQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &SessionState,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(WasmExtensionPlanner)])
            .create_physical_plan(logical_plan, session_state)
            .await
    }
}

#[derive(Debug)]
struct WasmExtensionPlanner;

#[async_trait]
impl ExtensionPlanner for WasmExtensionPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        _physical_inputs: &[Arc<dyn ExecutionPlan>],
        _session_state: &SessionState,
    ) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
        use sail_physical_plan::range::RangeExec;
        if let Some(node) = node.as_any().downcast_ref::<sail_logical_plan::range::RangeNode>() {
            let schema = UserDefinedLogicalNode::schema(node).inner().clone();
            let projection = (0..schema.fields().len()).collect();
            Ok(Some(Arc::new(RangeExec::try_new(
                node.range().clone(),
                node.num_partitions(),
                schema,
                projection,
            )?)))
        } else {
            Ok(None)
        }
    }
}

/// Build a minimal Sail session: a memory catalog + the PlanService extension that the
/// resolver requires, plus a query planner for Sail's core custom nodes. (No distributed
/// job runner / cloud catalogs — those need the server stack that doesn't build for wasm.)
fn create_session() -> Result<SessionContext, JsValue> {
    let err = |e: String| JsValue::from_str(&format!("session setup: {e}"));
    // wasm is single-threaded: force a single partition so operators don't spawn tokio tasks
    // (DataFusion's multi-partition exec uses a JoinSet, which panics with no thread support).
    let config = datafusion::prelude::SessionConfig::new().with_target_partitions(1);
    let mut state = SessionStateBuilder::new()
        .with_config(config)
        .with_default_features()
        .with_query_planner(Arc::new(WasmQueryPlanner))
        .build();
    let catalog_manager = CatalogManager::try_new(CatalogManagerOptions {
        catalogs: HashMap::from([(
            "sail".to_string(),
            Arc::new(
                MemoryCatalogProvider::new(
                    "sail".to_string(),
                    vec![Arc::from("default")]
                        .try_into()
                        .map_err(|e| err(format!("{e}")))?,
                    None,
                ),
            ) as Arc<dyn CatalogProvider>,
        )]),
        default_catalog: "sail".to_string(),
        default_database: vec!["default".to_string()],
        global_temporary_database: vec!["global_temp".to_string()],
    })
    .map_err(|e| err(format!("{e}")))?;
    let plan_service = PlanService::new(
        Box::new(DefaultCatalogDisplay::<SparkCatalogObjectDisplay>::default()),
        Box::new(SparkPlanFormatter),
    );
    state.config_mut().set_extension(Arc::new(catalog_manager));
    state.config_mut().set_extension(Arc::new(plan_service));
    Ok(SessionContext::new_with_state(state))
}

#[wasm_bindgen(start)]
pub fn start() {
    // Surface Rust panics in the browser console instead of an opaque "unreachable".
    console_error_panic_hook::set_once();
}

/// Decode a serialized `spark.connect.Plan` and convert it to Sail's `spec::QueryPlan`.
fn decode_to_spec(plan_bytes: &[u8]) -> Result<spec::QueryPlan, JsValue> {
    let plan = sc::Plan::decode(plan_bytes)
        .map_err(|e| JsValue::from_str(&format!("decode spark.connect.Plan: {e}")))?;
    spec::QueryPlan::try_from(plan)
        .map_err(|e| JsValue::from_str(&format!("connect plan -> spec::QueryPlan: {e}")))
}

/// Decode + convert only: returns a debug rendering of the converted `spec::QueryPlan`.
#[wasm_bindgen]
pub fn convert_plan(plan_bytes: &[u8]) -> Result<String, JsValue> {
    Ok(format!("{:#?}", decode_to_spec(plan_bytes)?))
}

/// Decode, convert, resolve, and execute a `spark.connect.Plan` via DataFusion, returning
/// the result as Arrow IPC **stream** bytes. Called from JS as `await execute_plan(bytes)`.
#[wasm_bindgen]
pub async fn execute_plan(plan_bytes: Vec<u8>) -> Result<Vec<u8>, JsValue> {
    let query_plan = decode_to_spec(&plan_bytes)?;
    let ctx = create_session()?;
    let config = Arc::new(PlanConfig::default());
    let (physical, _explain) =
        sail_plan::resolve_and_execute_plan(&ctx, config, spec::Plan::Query(query_plan))
            .await
            .map_err(|e| JsValue::from_str(&format!("resolve_and_execute_plan: {e}")))?;
    let batches = datafusion::physical_plan::collect(physical, ctx.task_ctx())
        .await
        .map_err(|e| JsValue::from_str(&format!("collect: {e}")))?;
    encode_ipc_stream(&batches).map_err(|e| JsValue::from_str(&format!("arrow ipc encode: {e}")))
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

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::ipc::reader::StreamReader;
    use wasm_bindgen_test::wasm_bindgen_test;

    fn root_plan_bytes(rel_type: sc::relation::RelType) -> Vec<u8> {
        sc::Plan {
            op_type: Some(sc::plan::OpType::Root(sc::Relation {
                common: None,
                rel_type: Some(rel_type),
            })),
        }
        .encode_to_vec()
    }

    fn sql(query: &str) -> sc::relation::RelType {
        sc::relation::RelType::Sql(sc::Sql {
            query: query.to_string(),
            args: Default::default(),
            pos_args: Default::default(),
            named_arguments: Default::default(),
            pos_arguments: Default::default(),
        })
    }

    /// Total rows across all batches in an Arrow IPC stream.
    fn ipc_row_count(ipc: &[u8]) -> usize {
        let reader = StreamReader::try_new(std::io::Cursor::new(ipc.to_vec()), None).unwrap();
        reader.map(|b| b.unwrap().num_rows()).sum()
    }

    // --- conversion (no execution) ---

    #[wasm_bindgen_test]
    fn converts_a_sql_plan() {
        let rendered = convert_plan(&root_plan_bytes(sql("SELECT 1 AS a"))).expect("convert");
        assert!(!rendered.is_empty());
    }

    #[wasm_bindgen_test]
    fn rejects_garbage_bytes() {
        assert!(convert_plan(&[0xffu8, 0xff, 0xff, 0xff, 0x0f]).is_err());
    }

    // --- execution (decode -> convert -> DataFusion -> Arrow) ---

    #[wasm_bindgen_test]
    async fn executes_select_literal() {
        let ipc = execute_plan(root_plan_bytes(sql("SELECT 1 AS a")))
            .await
            .expect("execution should succeed");
        assert_eq!(ipc_row_count(&ipc), 1);
    }

    #[wasm_bindgen_test]
    async fn executes_arithmetic() {
        let ipc = execute_plan(root_plan_bytes(sql("SELECT 6 % 4 AS r, 2 + 3 AS s")))
            .await
            .expect("execution should succeed");
        assert_eq!(ipc_row_count(&ipc), 1);
    }

    // NOTE: operators that span multiple partitions (e.g. UNION ALL) are not supported here:
    // DataFusion spawns tokio tasks for them, which panics on the single-threaded wasm runtime.
    // Single-partition plans (projection, arithmetic, range) execute fine.

    #[wasm_bindgen_test]
    async fn executes_a_range_relation() {
        let ipc = execute_plan(root_plan_bytes(sc::relation::RelType::Range(sc::Range {
            start: Some(0),
            end: 7,
            step: 1,
            num_partitions: None,
        })))
        .await
        .expect("range execution should succeed");
        assert_eq!(ipc_row_count(&ipc), 7);
    }
}
