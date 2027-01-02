use anyhow::{anyhow, bail, Context, Result};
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

/// O(1) circular ring buffer assembling `[1, seq_len, num_features]` lookback sequence tensors
/// per `(model_alias, symbol)` with zero per-tick heap allocations once warmed up.
#[derive(Debug, Clone)]
pub struct RollingFeatureWindow {
    seq_len: usize,
    num_features: usize,
    ring: Vec<f64>,
    head: usize,
    count: usize,
}

impl RollingFeatureWindow {
    pub fn new(seq_len: usize, num_features: usize) -> Self {
        let t = seq_len.max(1);
        let f = num_features.max(1);
        Self {
            seq_len: t,
            num_features: f,
            ring: vec![0.0; t * f],
            head: 0,
            count: 0,
        }
    }

    #[inline]
    pub fn seq_len(&self) -> usize {
        self.seq_len
    }

    #[inline]
    pub fn num_features(&self) -> usize {
        self.num_features
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.count
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    #[inline]
    pub fn is_ready(&self) -> bool {
        self.count >= self.seq_len
    }

    pub fn reset(&mut self) {
        self.head = 0;
        self.count = 0;
        self.ring.fill(0.0);
    }

    /// Pushes one `[num_features]` step in O(F) time. Automatically resizes if shape changes.
    pub fn push_step(&mut self, features: &[f64]) {
        let f = features.len().max(1);
        if f != self.num_features {
            *self = Self::new(self.seq_len, f);
        }
        let slot_start = self.head * self.num_features;
        for (idx, dst) in self.ring[slot_start..slot_start + self.num_features]
            .iter_mut()
            .enumerate()
        {
            let v = features.get(idx).copied().unwrap_or(0.0);
            *dst = if v.is_finite() { v } else { 0.0 };
        }
        self.head = (self.head + 1) % self.seq_len;
        if self.count < self.seq_len {
            self.count += 1;
        }
    }

    /// Copies the chronological `[seq_len, num_features]` sequence (oldest -> newest) into `out`.
    /// Returns `false` if fewer than `seq_len` steps have been observed so far.
    pub fn assemble_contiguous(&self, out: &mut Vec<f64>) -> bool {
        if !self.is_ready() {
            return false;
        }
        let total = self.seq_len * self.num_features;
        out.clear();
        out.reserve(total);
        // When full (`count == seq_len`), `head` points to the oldest slot.
        let split = self.head * self.num_features;
        out.extend_from_slice(&self.ring[split..total]);
        if split > 0 {
            out.extend_from_slice(&self.ring[..split]);
        }
        true
    }
}

/// Loaded ONNX Runtime session bundled with reusable `f32`/`f64` scratch buffers to avoid
/// per-tick heap allocations during microsecond HFT inference.
struct LoadedOnnxModel {
    session: Session,
    input_name: String,
    primary_output_name: String,
    is_f64_input: Option<bool>,
    scratch_f32: Vec<f32>,
    scratch_f64: Vec<f64>,
}

/// Manages in-process ONNX Runtime models (both flat `[1, F]` and temporal `[1, T, F]` sequence
/// architectures with named multi-output heads) loaded from a strategy project directory or
/// base64-encoded `ObjectStore` entries.
pub struct OnnxModelRegistry {
    project_dir: Option<PathBuf>,
    models: HashMap<String, LoadedOnnxModel>,
    windows: HashMap<(String, String), RollingFeatureWindow>,
    seq_scratch: Vec<f64>,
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
            windows: HashMap::new(),
            seq_scratch: Vec::with_capacity(256),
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
        let primary_output_name = session
            .outputs()
            .first()
            .map(|o| o.name().to_string())
            .unwrap_or_else(|| "output".to_string());
        self.windows.retain(|(a, _), _| a != &key);
        self.models.insert(
            key,
            LoadedOnnxModel {
                session,
                input_name,
                primary_output_name,
                is_f64_input: None,
                scratch_f32: Vec::with_capacity(64),
                scratch_f64: Vec::with_capacity(64),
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

    pub fn primary_output_name(&self, alias: &str) -> Option<&str> {
        self.models
            .get(&alias.trim().to_lowercase())
            .map(|m| m.primary_output_name.as_str())
    }

    /// Runs arbitrary-rank tensor inference (e.g. `[1, F]` or `[1, T, F]`), supporting both
    /// `f32` and `f64` ONNX input/output tensors and returning all named multi-output heads.
    pub fn predict_tensor(
        &mut self,
        alias: &str,
        shape: &[usize],
        data: &[f64],
    ) -> Result<HashMap<String, Vec<f64>>> {
        if shape.is_empty() {
            bail!("ONNX tensor shape cannot be empty");
        }
        let expected_len: usize = shape
            .iter()
            .try_fold(1usize, |acc, &d| acc.checked_mul(d))
            .ok_or_else(|| anyhow!("ONNX tensor shape product overflow"))?;
        if expected_len != data.len() {
            bail!(
                "ONNX tensor shape {shape:?} expects {expected_len} elements, got {}",
                data.len()
            );
        }

        let key = alias.trim().to_lowercase();
        let model = self
            .models
            .get_mut(&key)
            .ok_or_else(|| anyhow!("ONNX model '{key}' is not loaded"))?;

        match model.is_f64_input {
            Some(false) => run_model_f32(model, &key, shape, data),
            Some(true) => run_model_f64(model, &key, shape, data),
            None => match run_model_f32(model, &key, shape, data) {
                Ok(out) => {
                    model.is_f64_input = Some(false);
                    Ok(out)
                }
                Err(e32) => match run_model_f64(model, &key, shape, data) {
                    Ok(out) => {
                        model.is_f64_input = Some(true);
                        Ok(out)
                    }
                    Err(_) => Err(e32),
                },
            },
        }
    }

    /// Pushes `step_features` into the O(1) `RollingFeatureWindow` for `(alias, symbol)` and,
    /// once `seq_len` steps have accumulated, executes `[1, seq_len, num_features]` inference.
    pub fn push_and_predict_seq(
        &mut self,
        alias: &str,
        symbol: &str,
        seq_len: usize,
        step_features: &[f64],
    ) -> Result<Option<HashMap<String, Vec<f64>>>> {
        if step_features.is_empty() {
            bail!("ONNX sequence step_features cannot be empty");
        }
        let key = alias.trim().to_lowercase();
        if !self.models.contains_key(&key) {
            bail!("ONNX model '{key}' is not loaded");
        }
        let sym = symbol.trim().to_uppercase();
        let t = seq_len.max(1);
        let f = step_features.len();
        let win = self
            .windows
            .entry((key.clone(), sym))
            .or_insert_with(|| RollingFeatureWindow::new(t, f));
        if win.seq_len() != t || win.num_features() != f {
            *win = RollingFeatureWindow::new(t, f);
        }
        win.push_step(step_features);
        let mut seq_buf = std::mem::take(&mut self.seq_scratch);
        let ready = win.assemble_contiguous(&mut seq_buf);
        if !ready {
            self.seq_scratch = seq_buf;
            return Ok(None);
        }
        let res = self.predict_tensor(&key, &[1, t, f], &seq_buf);
        self.seq_scratch = seq_buf;
        res.map(Some)
    }

    /// Runs synchronous in-process ONNX inference over a 1×N feature vector,
    /// reusing the model's internal scratch buffer with zero-copy `TensorRef`.
    pub fn predict_vec(&mut self, alias: &str, features: &[f64]) -> Result<Vec<f64>> {
        let primary = self
            .primary_output_name(alias)
            .map(str::to_string)
            .unwrap_or_else(|| "output".to_string());
        let mut map = self.predict_tensor(alias, &[1usize, features.len()], features)?;
        if let Some(v) = map.remove(&primary) {
            return Ok(v);
        }
        Ok(map.into_values().next().unwrap_or_default())
    }

    pub fn predict_scalar(&mut self, alias: &str, features: &[f64]) -> Result<f64> {
        let v = self.predict_vec(alias, features)?;
        Ok(v.first().copied().unwrap_or(0.0))
    }
}

fn run_model_f32(
    model: &mut LoadedOnnxModel,
    key: &str,
    shape: &[usize],
    data: &[f64],
) -> Result<HashMap<String, Vec<f64>>> {
    model.scratch_f32.clear();
    model.scratch_f32.reserve(data.len());
    for &v in data {
        model
            .scratch_f32
            .push(if v.is_finite() { v as f32 } else { 0.0 });
    }
    let input_tensor = TensorRef::from_array_view((shape.to_vec(), model.scratch_f32.as_slice()))
        .map_err(|e| anyhow!("build ONNX f32 input tensor view: {e}"))?;
    let outputs = model
        .session
        .run(ort::inputs![model.input_name.as_str() => input_tensor])
        .map_err(|e| anyhow!("ONNX inference failed for '{key}': {e}"))?;
    extract_all_outputs(&outputs, key)
}

fn run_model_f64(
    model: &mut LoadedOnnxModel,
    key: &str,
    shape: &[usize],
    data: &[f64],
) -> Result<HashMap<String, Vec<f64>>> {
    model.scratch_f64.clear();
    model.scratch_f64.reserve(data.len());
    for &v in data {
        model.scratch_f64.push(if v.is_finite() { v } else { 0.0 });
    }
    let input_tensor = TensorRef::from_array_view((shape.to_vec(), model.scratch_f64.as_slice()))
        .map_err(|e| anyhow!("build ONNX f64 input tensor view: {e}"))?;
    let outputs = model
        .session
        .run(ort::inputs![model.input_name.as_str() => input_tensor])
        .map_err(|e| anyhow!("ONNX f64 inference failed for '{key}': {e}"))?;
    extract_all_outputs(&outputs, key)
}

fn extract_all_outputs(
    outputs: &ort::session::SessionOutputs<'_>,
    key: &str,
) -> Result<HashMap<String, Vec<f64>>> {
    let mut out = HashMap::with_capacity(outputs.len().max(1));
    for (name, val) in outputs.iter() {
        if let Ok((_sh, s32)) = val.try_extract_tensor::<f32>() {
            out.insert(name.to_string(), s32.iter().map(|&x| x as f64).collect());
        } else if let Ok((_sh, s64)) = val.try_extract_tensor::<f64>() {
            out.insert(name.to_string(), s64.to_vec());
        } else if let Ok((_sh, si64)) = val.try_extract_tensor::<i64>() {
            out.insert(name.to_string(), si64.iter().map(|&x| x as f64).collect());
        } else {
            bail!("Unsupported ONNX output tensor element type on '{key}' head '{name}'");
        }
    }
    if out.is_empty() {
        bail!("ONNX model '{key}' produced no outputs");
    }
    Ok(out)
}

/// Declarative Rust-side ONNX feature binding registered by strategies so flat `[1, F]` or
/// rolling `[1, T, F]` sequence inference runs natively in Rust on every tick/orderbook/bar.
#[derive(Debug, Clone)]
pub struct OnnxFeatureBinding {
    pub alias: String,
    pub feature_names: Vec<String>,
    pub seq_len: Option<usize>,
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

/// Builds a deterministic spec-compliant ONNX IR v7 / opset 13 `[1, T, F]` temporal sequence
/// model with two named output heads (`alpha` and `volatility`):
/// `input [1, T, F] -> Reshape([1, T*F]) -> MatMul(W_alpha) + b_alpha -> alpha`,
/// and `Reshape([1, T*F]) -> MatMul(W_vol) + b_vol -> volatility`.
pub fn build_sequence_multihead_onnx_bytes(
    seq_len: usize,
    num_features: usize,
    w_alpha: &[f32],
    b_alpha: f32,
    w_vol: &[f32],
    b_vol: f32,
) -> Vec<u8> {
    let flat = (seq_len * num_features) as i64;
    assert_eq!(w_alpha.len(), flat as usize);
    assert_eq!(w_vol.len(), flat as usize);

    let mut n_reshape = Vec::new();
    pb_str(&mut n_reshape, 1, "input");
    pb_str(&mut n_reshape, 1, "flat_shape");
    pb_str(&mut n_reshape, 2, "x_flat");
    pb_str(&mut n_reshape, 4, "Reshape");

    let mut n_mm_a = Vec::new();
    pb_str(&mut n_mm_a, 1, "x_flat");
    pb_str(&mut n_mm_a, 1, "W_alpha");
    pb_str(&mut n_mm_a, 2, "mm_a");
    pb_str(&mut n_mm_a, 4, "MatMul");

    let mut n_add_a = Vec::new();
    pb_str(&mut n_add_a, 1, "mm_a");
    pb_str(&mut n_add_a, 1, "b_alpha");
    pb_str(&mut n_add_a, 2, "alpha");
    pb_str(&mut n_add_a, 4, "Add");

    let mut n_mm_v = Vec::new();
    pb_str(&mut n_mm_v, 1, "x_flat");
    pb_str(&mut n_mm_v, 1, "W_vol");
    pb_str(&mut n_mm_v, 2, "mm_v");
    pb_str(&mut n_mm_v, 4, "MatMul");

    let mut n_add_v = Vec::new();
    pb_str(&mut n_add_v, 1, "mm_v");
    pb_str(&mut n_add_v, 1, "b_vol");
    pb_str(&mut n_add_v, 2, "volatility");
    pb_str(&mut n_add_v, 4, "Add");

    let mut graph = Vec::new();
    for node in [&n_reshape, &n_mm_a, &n_add_a, &n_mm_v, &n_add_v] {
        pb_bytes(&mut graph, 1, node);
    }
    pb_str(&mut graph, 2, "seq_tcn_multihead");
    pb_bytes(
        &mut graph,
        5,
        &make_i64_tensor("flat_shape", &[2], &[1, flat]),
    );
    pb_bytes(
        &mut graph,
        5,
        &make_float_tensor("W_alpha", &[flat, 1], w_alpha),
    );
    pb_bytes(
        &mut graph,
        5,
        &make_float_tensor("b_alpha", &[1], &[b_alpha]),
    );
    pb_bytes(
        &mut graph,
        5,
        &make_float_tensor("W_vol", &[flat, 1], w_vol),
    );
    pb_bytes(&mut graph, 5, &make_float_tensor("b_vol", &[1], &[b_vol]));
    pb_bytes(
        &mut graph,
        11,
        &make_value_info("input", 1, &[1, seq_len as i64, num_features as i64]),
    );
    pb_bytes(&mut graph, 12, &make_value_info("alpha", 1, &[1, 1]));
    pb_bytes(&mut graph, 12, &make_value_info("volatility", 1, &[1, 1]));

    let mut opset = Vec::new();
    pb_str(&mut opset, 1, "");
    pb_int64(&mut opset, 2, 13);

    let mut model = Vec::new();
    pb_int64(&mut model, 1, 7);
    pb_bytes(&mut model, 7, &graph);
    pb_bytes(&mut model, 8, &opset);
    model
}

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
    pb_int64(&mut tensor_t, 1, elem_type);
    pb_bytes(&mut tensor_t, 2, &shape);
    let mut type_p = Vec::new();
    pb_bytes(&mut type_p, 1, &tensor_t);
    type_p
}

fn make_value_info(name: &str, elem_type: i64, dims: &[i64]) -> Vec<u8> {
    let mut vi = Vec::new();
    pb_str(&mut vi, 1, name);
    pb_bytes(&mut vi, 2, &make_tensor_type_proto(elem_type, dims));
    vi
}

fn make_float_tensor(name: &str, dims: &[i64], data: &[f32]) -> Vec<u8> {
    let mut t = Vec::new();
    for &d in dims {
        pb_int64(&mut t, 1, d);
    }
    pb_int64(&mut t, 2, 1); // FLOAT
    pb_str(&mut t, 8, name);
    let mut raw = Vec::with_capacity(data.len() * 4);
    for &v in data {
        raw.extend_from_slice(&v.to_le_bytes());
    }
    pb_bytes(&mut t, 9, &raw);
    t
}

fn make_i64_tensor(name: &str, dims: &[i64], data: &[i64]) -> Vec<u8> {
    let mut t = Vec::new();
    for &d in dims {
        pb_int64(&mut t, 1, d);
    }
    pb_int64(&mut t, 2, 7); // INT64
    pb_str(&mut t, 8, name);
    let mut raw = Vec::with_capacity(data.len() * 8);
    for &v in data {
        raw.extend_from_slice(&v.to_le_bytes());
    }
    pb_bytes(&mut t, 9, &raw);
    t
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    fn make_double_tensor(name: &str, dims: &[i64], data: &[f64]) -> Vec<u8> {
        let mut t = Vec::new();
        for &d in dims {
            pb_int64(&mut t, 1, d);
        }
        pb_int64(&mut t, 2, 11); // DOUBLE (f64)
        pb_str(&mut t, 8, name);
        let mut raw = Vec::with_capacity(data.len() * 8);
        for &v in data {
            raw.extend_from_slice(&v.to_le_bytes());
        }
        pb_bytes(&mut t, 9, &raw);
        t
    }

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
        pb_bytes(&mut graph, 11, &make_value_info("input", 1, &[1, 3]));
        pb_bytes(&mut graph, 12, &make_value_info("output", 1, &[1, 1]));

        let mut opset = Vec::new();
        pb_str(&mut opset, 1, "");
        pb_int64(&mut opset, 2, 13);

        let mut model = Vec::new();
        pb_int64(&mut model, 1, 7);
        pb_bytes(&mut model, 7, &graph);
        pb_bytes(&mut model, 8, &opset);
        model
    }

    fn build_f64_linear_onnx_bytes(weights: [f64; 2], bias: f64) -> Vec<u8> {
        let mut n_matmul = Vec::new();
        pb_str(&mut n_matmul, 1, "x64");
        pb_str(&mut n_matmul, 1, "W64");
        pb_str(&mut n_matmul, 2, "mm64");
        pb_str(&mut n_matmul, 4, "MatMul");

        let mut n_add = Vec::new();
        pb_str(&mut n_add, 1, "mm64");
        pb_str(&mut n_add, 1, "b64");
        pb_str(&mut n_add, 2, "y64");
        pb_str(&mut n_add, 4, "Add");

        let mut graph = Vec::new();
        pb_bytes(&mut graph, 1, &n_matmul);
        pb_bytes(&mut graph, 1, &n_add);
        pb_str(&mut graph, 2, "linear_f64");
        pb_bytes(&mut graph, 5, &make_double_tensor("W64", &[2, 1], &weights));
        pb_bytes(&mut graph, 5, &make_double_tensor("b64", &[1], &[bias]));
        pb_bytes(&mut graph, 11, &make_value_info("x64", 11, &[1, 2]));
        pb_bytes(&mut graph, 12, &make_value_info("y64", 11, &[1, 1]));

        let mut opset = Vec::new();
        pb_str(&mut opset, 1, "");
        pb_int64(&mut opset, 2, 13);

        let mut model = Vec::new();
        pb_int64(&mut model, 1, 7);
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
        assert!((y - 1.6).abs() < 1e-4, "expected 1.6, got {y}");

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

        let tmp = std::env::temp_dir().join(format!("ql_onnx_{}", std::process::id()));
        let _ = fs::create_dir_all(&tmp);
        let mut file_reg = OnnxModelRegistry::new(Some(tmp.clone()));
        assert!(file_reg.load_file("bad", "../escape.onnx").is_err());
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn v360_sequence_1_t_f_rolling_window_multihead_and_f64_tensor_inference() {
        // 1. [1, T=4, F=2] multi-head sequence model (`alpha` + `volatility`)
        let w_alpha = [0.1_f32, 0.0, 0.2, 0.0, 0.3, 0.0, 0.4, 0.5];
        let w_vol = [0.05_f32, 0.1, 0.05, 0.1, 0.05, 0.1, 0.05, 0.2];
        let seq_bytes = build_sequence_multihead_onnx_bytes(4, 2, &w_alpha, 0.05, &w_vol, 0.02);

        let mut reg = OnnxModelRegistry::new(None);
        reg.load_bytes("tcn", &seq_bytes).unwrap();

        // Warmup steps 1..3 must return Ok(None) while RollingFeatureWindow fills
        for s in 1..=3 {
            let out = reg
                .push_and_predict_seq("tcn", "BTCUSDT", 4, &[s as f64, 1.0])
                .unwrap();
            assert!(out.is_none(), "step {s} should still be warming up");
        }
        // Step 4 completes [1, 4, 2] chronological sequence: [(1,1), (2,1), (3,1), (4,2)]
        let heads = reg
            .push_and_predict_seq("tcn", "BTCUSDT", 4, &[4.0, 2.0])
            .unwrap()
            .expect("step 4 must emit multi-head prediction");
        let alpha = heads["alpha"][0];
        let vol = heads["volatility"][0];
        // alpha = 1*0.1 + 2*0.2 + 3*0.3 + 4*0.4 + 2*0.5 + 0.05 = 0.1 + 0.4 + 0.9 + 1.6 + 1.0 + 0.05 = 4.05
        assert!(
            (alpha - 4.05).abs() < 1e-4,
            "expected alpha=4.05, got {alpha}"
        );
        // vol = (1+2+3+4)*0.05 + (1+1+1)*0.1 + 2*0.2 + 0.02 = 0.50 + 0.30 + 0.40 + 0.02 = 1.22
        assert!((vol - 1.22).abs() < 1e-4, "expected vol=1.22, got {vol}");

        // Step 5 rolls O(1) circular ring buffer to [(2,1), (3,1), (4,2), (10,0)]
        let heads5 = reg
            .push_and_predict_seq("tcn", "BTCUSDT", 4, &[10.0, 0.0])
            .unwrap()
            .expect("step 5 rolling prediction");
        // alpha5 = 2*0.1 + 3*0.2 + 4*0.3 + 10*0.4 + 0*0.5 + 0.05 = 0.2 + 0.6 + 1.2 + 4.0 + 0.05 = 6.05
        assert!(
            (heads5["alpha"][0] - 6.05).abs() < 1e-4,
            "expected rolled alpha=6.05, got {}",
            heads5["alpha"][0]
        );

        // 2. Native f64 (`tensor(double)`) ONNX model auto-detection
        let f64_bytes = build_f64_linear_onnx_bytes([1.25, -0.75], 0.5);
        reg.load_bytes("dbl", &f64_bytes).unwrap();
        let out64 = reg.predict_tensor("dbl", &[1, 2], &[4.0, 2.0]).unwrap();
        // 4.0*1.25 - 2.0*0.75 + 0.5 = 5.0 - 1.5 + 0.5 = 4.0
        assert!((out64["y64"][0] - 4.0).abs() < 1e-9);
    }
}
