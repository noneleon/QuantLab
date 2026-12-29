use anyhow::{anyhow, Context, Result};
use base64::Engine as _;
use ort::environment::Environment;
use ort::session::Session;
use ort::value::TensorRef;
use std::collections::HashMap;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::OnceLock;

fn shared_onnx_env() -> Result<&'static Environment> {
    static ENV: OnceLock<Environment> = OnceLock::new();
    if let Some(env) = ENV.get() {
        return Ok(env);
    }
    let env = ort::init()
        .with_name("quantlab")
        .build()
        .map_err(|e| anyhow!("init ONNX Runtime environment: {e}"))?;
    Ok(ENV.get_or_init(|| env))
}

/// Loaded ONNX Runtime session bundled with a reusable scratch input buffer to avoid
/// per-tick heap allocations during microsecond HFT inference.
struct LoadedOnnxModel {
    session: Session,
    input_name: String,
    scratch: Vec<f32>,
}

/// Manages in-process ONNX Runtime models loaded from a strategy project directory or
/// base64-encoded `ObjectStore` entries.
pub struct OnnxModelRegistry {
    project_dir: Option<PathBuf>,
    models: HashMap<String, LoadedOnnxModel>,
}

impl Default for OnnxModelRegistry {
    fn default() -> Self {
        Self::new(None)
    }
}

impl OnnxModelRegistry {
    pub fn new(project_dir: Option<PathBuf>) -> Self {
        Self {
            project_dir,
            models: HashMap::new(),
        }
    }

    /// Loads an `.onnx` model from a relative path confined inside `project_dir`,
    /// rejecting any path traversal (`..`) or absolute escapes.
    pub fn load_file(&mut self, alias: &str, rel_path: &str) -> Result<()> {
        let Some(ref root) = self.project_dir else {
            return Err(anyhow!(
                "Cannot load ONNX file '{rel_path}': strategy project directory is unavailable"
            ));
        };
        let path = resolve_confined_path(root, rel_path)?;
        let bytes =
            fs::read(&path).with_context(|| format!("read ONNX model {}", path.display()))?;
        self.load_bytes(alias, &bytes)
    }

    /// Loads an `.onnx` model from raw bytes (e.g., decoded from `ObjectStore` or unit tests).
    pub fn load_bytes(&mut self, alias: &str, bytes: &[u8]) -> Result<()> {
        let key = alias.trim().to_lowercase();
        if key.is_empty() {
            return Err(anyhow!("ONNX model alias cannot be empty"));
        }
        if bytes.is_empty() {
            return Err(anyhow!("ONNX model '{key}' bytes are empty"));
        }
        let env = shared_onnx_env()?;
        let session = Session::builder(env)
            .map_err(|e| anyhow!("create ONNX session builder: {e}"))?
            .with_intra_threads(1)
            .map_err(|e| anyhow!("configure ONNX intra threads: {e}"))?
            .commit_from_memory(bytes)
            .map_err(|e| anyhow!("load ONNX model '{key}': {e}"))?;
        let input_name = session
            .inputs()
            .first()
            .map(|i| i.name().to_string())
            .unwrap_or_else(|| "input".to_string());
        self.models.insert(
            key,
            LoadedOnnxModel {
                session,
                input_name,
                scratch: Vec::with_capacity(64),
            },
        );
        Ok(())
    }

    /// Loads a model from a base64-encoded `ObjectStore` value (`b64:<payload>` or raw base64).
    pub fn load_from_object_store(
        &mut self,
        alias: &str,
        key: &str,
        object_store: &HashMap<String, String>,
    ) -> Result<()> {
        let raw = object_store
            .get(key)
            .ok_or_else(|| anyhow!("ObjectStore key '{key}' not found for ONNX model '{alias}'"))?;
        let b64 = raw.strip_prefix("b64:").unwrap_or(raw).trim();
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(b64)
            .with_context(|| format!("decode base64 ONNX model from ObjectStore key '{key}'"))?;
        self.load_bytes(alias, &bytes)
    }

    pub fn is_loaded(&self, alias: &str) -> bool {
        self.models.contains_key(&alias.trim().to_lowercase())
    }

    /// Runs synchronous in-process ONNX inference over a 1×N `f32` feature vector,
    /// reusing the model's internal scratch buffer with zero-copy `TensorRef`.
    pub fn predict_vec(&mut self, alias: &str, features: &[f64]) -> Result<Vec<f64>> {
        let key = alias.trim().to_lowercase();
        let model = self
            .models
            .get_mut(&key)
            .ok_or_else(|| anyhow!("ONNX model '{key}' is not loaded"))?;
        model.scratch.clear();
        model.scratch.reserve(features.len());
        for &v in features {
            model
                .scratch
                .push(if v.is_finite() { v as f32 } else { 0.0 });
        }
        let n = model.scratch.len();
        let input_tensor = TensorRef::from_array_view(([1usize, n], model.scratch.as_slice()))
            .map_err(|e| anyhow!("build ONNX input tensor view: {e}"))?;
        let outputs = model
            .session
            .run(ort::inputs![model.input_name.as_str() => input_tensor])
            .map_err(|e| anyhow!("ONNX inference failed for '{key}': {e}"))?;
        let (_name, out_val) = outputs
            .iter()
            .next()
            .ok_or_else(|| anyhow!("ONNX model '{key}' produced no outputs"))?;
        let (_shape, slice) = out_val
            .try_extract_tensor::<f32>()
            .map_err(|e| anyhow!("extract ONNX f32 output tensor for '{key}': {e}"))?;
        Ok(slice.iter().map(|&x| x as f64).collect())
    }

    pub fn predict_scalar(&mut self, alias: &str, features: &[f64]) -> Result<f64> {
        let v = self.predict_vec(alias, features)?;
        Ok(v.first().copied().unwrap_or(0.0))
    }
}

/// Declarative Rust-side ONNX feature binding registered by Python strategies so inference
/// runs natively in Rust on every tick/orderbook/bar without crossing stdio IPC.
#[derive(Debug, Clone)]
pub struct OnnxFeatureBinding {
    pub alias: String,
    pub feature_names: Vec<String>,
}

fn resolve_confined_path(root: &Path, rel_path: &str) -> Result<PathBuf> {
    let rel = Path::new(rel_path);
    if rel.is_absolute() {
        return Err(anyhow!(
            "ONNX model path must be relative to project directory: {rel_path}"
        ));
    }
    for comp in rel.components() {
        match comp {
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(anyhow!("Invalid ONNX model path traversal: {rel_path}"));
            }
            _ => {}
        }
    }
    let root_canon = root
        .canonicalize()
        .with_context(|| format!("canonicalize project root {}", root.display()))?;
    let joined = root_canon.join(rel);
    let canon = joined
        .canonicalize()
        .with_context(|| format!("resolve ONNX model {}", joined.display()))?;
    if !canon.starts_with(&root_canon) {
        return Err(anyhow!(
            "ONNX model path escapes project directory: {rel_path}"
        ));
    }
    Ok(canon)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn pb_varint(out: &mut Vec<u8>, mut val: u64) {
        while val >= 0x80 {
            out.push(((val as u8) & 0x7f) | 0x80);
            val >>= 7;
        }
        out.push(val as u8);
    }

    fn pb_tag(out: &mut Vec<u8>, field: u32, wire: u8) {
        pb_varint(out, ((field as u64) << 3) | (wire as u64));
    }

    fn pb_bytes(out: &mut Vec<u8>, field: u32, data: &[u8]) {
        pb_tag(out, field, 2);
        pb_varint(out, data.len() as u64);
        out.extend_from_slice(data);
    }

    fn pb_str(out: &mut Vec<u8>, field: u32, s: &str) {
        pb_bytes(out, field, s.as_bytes());
    }

    fn pb_int64(out: &mut Vec<u8>, field: u32, v: i64) {
        pb_tag(out, field, 0);
        pb_varint(out, v as u64);
    }

    fn make_tensor_type_proto(elem_type: i64, dims: &[i64]) -> Vec<u8> {
        let mut shape = Vec::new();
        for &d in dims {
            let mut dim = Vec::new();
            pb_int64(&mut dim, 1, d);
            pb_bytes(&mut shape, 1, &dim);
        }
        let mut tensor_t = Vec::new();
        pb_int64(&mut tensor_t, 1, elem_type); // 1 = FLOAT
        pb_bytes(&mut tensor_t, 2, &shape);
        let mut type_p = Vec::new();
        pb_bytes(&mut type_p, 1, &tensor_t);
        type_p
    }

    fn make_value_info(name: &str, dims: &[i64]) -> Vec<u8> {
        let mut vi = Vec::new();
        pb_str(&mut vi, 1, name);
        pb_bytes(&mut vi, 2, &make_tensor_type_proto(1, dims));
        vi
    }

    fn make_float_tensor(name: &str, dims: &[i64], data: &[f32]) -> Vec<u8> {
        let mut t = Vec::new();
        for &d in dims {
            pb_int64(&mut t, 1, d); // dims
        }
        pb_int64(&mut t, 2, 1); // data_type = FLOAT
        pb_str(&mut t, 8, name);
        let mut raw = Vec::with_capacity(data.len() * 4);
        for &v in data {
            raw.extend_from_slice(&v.to_le_bytes());
        }
        pb_bytes(&mut t, 9, &raw); // raw_data
        t
    }

    /// Generates a spec-compliant ONNX IR v7 / opset 13 protobuf computing `y = x @ W + b`
    /// where `x: [1, 3]`, `W: [3, 1]`, `b: [1]`, `y: [1, 1]`.
    fn build_linear_onnx_bytes(weights: [f32; 3], bias: f32) -> Vec<u8> {
        let mut n_matmul = Vec::new();
        pb_str(&mut n_matmul, 1, "input");
        pb_str(&mut n_matmul, 1, "W");
        pb_str(&mut n_matmul, 2, "mm_out");
        pb_str(&mut n_matmul, 4, "MatMul");

        let mut n_add = Vec::new();
        pb_str(&mut n_add, 1, "mm_out");
        pb_str(&mut n_add, 1, "b");
        pb_str(&mut n_add, 2, "output");
        pb_str(&mut n_add, 4, "Add");

        let mut graph = Vec::new();
        pb_bytes(&mut graph, 1, &n_matmul);
        pb_bytes(&mut graph, 1, &n_add);
        pb_str(&mut graph, 2, "linear_alpha");
        pb_bytes(&mut graph, 5, &make_float_tensor("W", &[3, 1], &weights));
        pb_bytes(&mut graph, 5, &make_float_tensor("b", &[1], &[bias]));
        pb_bytes(&mut graph, 11, &make_value_info("input", &[1, 3]));
        pb_bytes(&mut graph, 12, &make_value_info("output", &[1, 1]));

        let mut opset = Vec::new();
        pb_str(&mut opset, 1, ""); // default ai.onnx domain
        pb_int64(&mut opset, 2, 13);

        let mut model = Vec::new();
        pb_int64(&mut model, 1, 7); // ir_version = 7
        pb_bytes(&mut model, 7, &graph);
        pb_bytes(&mut model, 8, &opset);
        model
    }

    #[test]
    fn onnx_registry_loads_and_runs_microsecond_inference() {
        let bytes = build_linear_onnx_bytes([0.5, -0.25, 1.0], 0.1);
        let mut reg = OnnxModelRegistry::new(None);
        reg.load_bytes("alpha", &bytes)
            .expect("load linear ONNX model");
        let y = reg
            .predict_scalar("alpha", &[2.0, 4.0, 1.5])
            .expect("predict");
        // 2.0*0.5 + 4.0*(-0.25) + 1.5*1.0 + 0.1 = 1.6
        assert!((y - 1.6).abs() < 1e-4, "expected 1.6, got {y}");

        // Warm latency check (100 calls)
        let t0 = Instant::now();
        for i in 0..100 {
            let _ = reg
                .predict_scalar("alpha", &[i as f64 * 0.01, -0.2, 0.5])
                .unwrap();
        }
        let avg_us = t0.elapsed().as_micros() as f64 / 100.0;
        assert!(
            avg_us < 5_000.0,
            "ONNX inference unexpectedly slow: {avg_us} us"
        );

        // Reject path traversal
        let tmp = std::env::temp_dir().join(format!("ql_onnx_{}", std::process::id()));
        let _ = fs::create_dir_all(&tmp);
        let mut file_reg = OnnxModelRegistry::new(Some(tmp.clone()));
        assert!(file_reg.load_file("bad", "../escape.onnx").is_err());
        let _ = fs::remove_dir_all(&tmp);
    }
}
