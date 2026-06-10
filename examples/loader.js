// How the PySpark-in-browser docs runtime loads sail-wasm and runs a Connect plan.
//
// This is the JS side that the in-memory Spark Connect channel calls. In JupyterLite/Pyodide
// you reach these from Python via the `js` FFI module.

// Pin an exact release tag. Two URL options:
//   A) GitHub Release asset (what the CI publishes):
const TAG = "v0.0.0";
const OWNER = "YOUR_GITHUB_USERNAME";
const BASE = `https://github.com/${OWNER}/sail-wasm/releases/download/${TAG}`;
//   B) jsDelivr mirror (set CORS + content-type for you; requires the artifacts to be
//      committed at a git tag, not only attached as release assets):
//   const BASE = `https://cdn.jsdelivr.net/gh/${OWNER}/sail-wasm@${TAG}`;

// Runtime URL => must use dynamic import(), not a static `import ... from`.
let mod = null;
let ready = null;

export async function ensureReady() {
  if (!ready) {
    ready = (async () => {
      mod = await import(`${BASE}/sail_wasm.js`);
      // Pass the explicit .wasm URL. wasm-bindgen falls back from instantiateStreaming
      // to arrayBuffer instantiation automatically, so a GitHub asset served as
      // application/octet-stream still works.
      await mod.default(`${BASE}/sail_wasm_bg.wasm`);
    })();
  }
  await ready;
}

// planBytes: Uint8Array of a serialized spark.connect.Plan.
// returns:   string — the converted Sail spec::QueryPlan (debug-rendered).
export async function convertPlan(planBytes) {
  await ensureReady();
  return mod.convert_plan(planBytes);
}

// planBytes: Uint8Array of a serialized spark.connect.Plan.
// returns:   Uint8Array — an Arrow IPC stream of the executed result.
export async function executePlan(planBytes) {
  await ensureReady();
  return mod.execute_plan(planBytes);
}
