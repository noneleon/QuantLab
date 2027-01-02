use anyhow::{anyhow, Context, Result};
use quantlab_core::{Resolution, StrategyLanguage, SymbolProperties};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Component, Path, PathBuf};

use crate::python_runtime::validate_python_file;
use crate::rhai_runtime::compile_rhai_project;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectManifest {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub language: StrategyLanguage,
    pub entry_file: String,
    #[serde(default)]
    pub default_dataset: String,
    #[serde(default)]
    pub resolution: Resolution,
    #[serde(default)]
    pub parameters: BTreeMap<String, Value>,
    #[serde(default)]
    pub symbol_properties: BTreeMap<String, SymbolProperties>,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub updated_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StrategyProject {
    pub id: String,
    pub manifest: ProjectManifest,
    pub files: Vec<ProjectFileInfo>,
    pub tree_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectFileInfo {
    pub path: String,
    pub size_bytes: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProjectFileContent {
    pub path: String,
    pub content: String,
    pub sha256: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileDiagnostic {
    pub file: String,
    pub severity: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ValidationOutcome {
    pub ok: bool,
    pub language: StrategyLanguage,
    pub compile_ms: f64,
    pub diagnostics: Vec<FileDiagnostic>,
}

/// File-backed multi-file strategy workspace. All user strategies and starter templates live on disk
/// so nothing is hardcoded in the Rust engine.
pub struct StrategyProjectStore {
    workspace_dir: PathBuf,
    templates_dir: PathBuf,
    repo_root: PathBuf,
}

impl StrategyProjectStore {
    pub fn open(repo_root: &Path) -> Result<Self> {
        let workspace_dir = repo_root.join("strategies").join("workspace");
        Self::open_with_workspace(repo_root, &workspace_dir)
    }

    pub fn open_with_workspace(repo_root: &Path, workspace_dir: &Path) -> Result<Self> {
        let templates_dir = repo_root.join("strategies").join("_templates");
        fs::create_dir_all(workspace_dir)?;
        fs::create_dir_all(&templates_dir)?;

        let store = Self {
            workspace_dir: workspace_dir.to_path_buf(),
            templates_dir,
            repo_root: repo_root.to_path_buf(),
        };
        store.seed_workspace_from_templates()?;
        Ok(store)
    }

    /// Ensures any disk-based starter template missing from workspace is seeded once
    /// without overwriting existing user projects.
    fn seed_workspace_from_templates(&self) -> Result<()> {
        static SEED_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _guard = SEED_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        for tmpl in self.list_templates()? {
            let src = self.templates_dir.join(&tmpl.id);
            let dst = self.workspace_dir.join(&tmpl.id);
            if src.exists() && !dst.exists() {
                copy_dir_recursive(&src, &dst)?;
            }
        }
        Ok(())
    }

    pub fn project_dir(&self, id: &str) -> Result<PathBuf> {
        let safe = sanitize_project_id(id)?;
        Ok(self.workspace_dir.join(safe))
    }

    pub fn list_templates(&self) -> Result<Vec<StrategyProject>> {
        self.scan_dir(&self.templates_dir)
    }

    pub fn list_projects(&self) -> Result<Vec<StrategyProject>> {
        self.scan_dir(&self.workspace_dir)
    }

    fn scan_dir(&self, dir: &Path) -> Result<Vec<StrategyProject>> {
        let mut projects = Vec::new();
        if !dir.exists() {
            return Ok(projects);
        }
        for ent in fs::read_dir(dir)? {
            let ent = ent?;
            let path = ent.path();
            if !path.is_dir() {
                continue;
            }
            let Some(id) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if id.starts_with('.') {
                continue;
            }
            if let Ok(proj) = self.load_project_from_dir(id, &path) {
                projects.push(proj);
            }
        }
        projects.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(projects)
    }

    pub fn get_project(&self, id: &str) -> Result<StrategyProject> {
        let dir = self.project_dir(id)?;
        if !dir.exists() {
            return Err(anyhow!("Strategy project not found: {id}"));
        }
        self.load_project_from_dir(id, &dir)
    }

    fn load_project_from_dir(&self, id: &str, dir: &Path) -> Result<StrategyProject> {
        let manifest_path = dir.join("strategy.toml");
        let manifest: ProjectManifest = if manifest_path.exists() {
            let txt = fs::read_to_string(&manifest_path)?;
            toml::from_str(&txt).with_context(|| format!("parse {}", manifest_path.display()))?
        } else {
            let is_py = dir.join("main.py").exists();
            ProjectManifest {
                name: id.to_string(),
                description: String::new(),
                language: if is_py {
                    StrategyLanguage::Python
                } else {
                    StrategyLanguage::Rhai
                },
                entry_file: if is_py {
                    "main.py".into()
                } else {
                    "main.rhai".into()
                },
                default_dataset: "synth-spy-1m".into(),
                resolution: Resolution::default(),
                parameters: BTreeMap::new(),
                symbol_properties: BTreeMap::new(),
                tags: Vec::new(),
                updated_at: chrono::Utc::now().to_rfc3339(),
            }
        };

        let files = collect_files(dir)?;
        let mut hasher = Sha256::new();
        for f in &files {
            hasher.update(f.path.as_bytes());
            hasher.update(b":");
            hasher.update(f.sha256.as_bytes());
            hasher.update(b"\n");
        }
        let tree_hash = hex::encode(hasher.finalize());

        Ok(StrategyProject {
            id: id.to_string(),
            manifest,
            files,
            tree_hash,
        })
    }

    pub fn create_project(
        &self,
        name: &str,
        description: &str,
        language: StrategyLanguage,
        template_id: Option<&str>,
    ) -> Result<StrategyProject> {
        let id = sanitize_project_id(name)?;
        let dst = self.workspace_dir.join(&id);
        if dst.exists() {
            return Err(anyhow!("Strategy project '{id}' already exists"));
        }

        if let Some(tid) = template_id.filter(|s| !s.trim().is_empty()) {
            let src = self.templates_dir.join(sanitize_project_id(tid)?);
            if !src.exists() {
                return Err(anyhow!("Template not found: {tid}"));
            }
            copy_dir_recursive(&src, &dst)?;
            let mut proj = self.load_project_from_dir(&id, &dst)?;
            proj.manifest.name = name.trim().to_string();
            if !description.trim().is_empty() {
                proj.manifest.description = description.trim().to_string();
            }
            proj.manifest.updated_at = chrono::Utc::now().to_rfc3339();
            self.write_manifest(&dst, &proj.manifest)?;
            return self.get_project(&id);
        }

        fs::create_dir_all(&dst)?;
        let entry_file = language.entry_file().to_string();
        let manifest = ProjectManifest {
            name: name.trim().to_string(),
            description: description.trim().to_string(),
            language,
            entry_file: entry_file.clone(),
            default_dataset: "synth-spy-1m".into(),
            resolution: Resolution::default(),
            parameters: BTreeMap::from([("symbol".into(), Value::String("SPY".into()))]),
            symbol_properties: BTreeMap::new(),
            tags: vec![language.as_str().into()],
            updated_at: chrono::Utc::now().to_rfc3339(),
        };
        self.write_manifest(&dst, &manifest)?;

        let starter_code = match language {
            StrategyLanguage::Rhai => {
                r#"// Custom Dynamic Rhai Strategy (microsecond-latency Rust embedded script)
fn initialize(ctx) {
    let sym = ctx.param_str("symbol", "SPY");
    ctx.state_set("symbol", sym);
    ctx.log("Strategy initialized for " + sym);
}

fn on_bar(ctx, bar) {
    let sym = ctx.state_str("symbol");
    if bar.symbol != sym { return; }
    // Add your own trading logic here — indicators, signals, limit/stop/market orders.
}
"#
            }
            StrategyLanguage::Python => {
                r#"# Custom Dynamic Python Strategy (QuantConnect QCAlgorithm-style)
from AlgorithmImports import QCAlgorithm


class CustomStrategy(QCAlgorithm):
    def initialize(self):
        self.symbol = str(self.get_parameter("symbol", "SPY"))
        self.log(f"Strategy initialized for {self.symbol}")

    def on_data(self, data):
        if not data.contains_key(self.symbol):
            return
        # Add your own trading logic here — indicators, signals, orders.
"#
            }
        };
        fs::write(dst.join(&entry_file), starter_code)?;
        self.get_project(&id)
    }

    pub fn clone_project(&self, src_id: &str, new_name: &str) -> Result<StrategyProject> {
        let src_dir = self.project_dir(src_id)?;
        if !src_dir.exists() {
            return Err(anyhow!("Source project not found: {src_id}"));
        }
        let dst_id = sanitize_project_id(new_name)?;
        let dst_dir = self.workspace_dir.join(&dst_id);
        if dst_dir.exists() {
            return Err(anyhow!("Target project '{dst_id}' already exists"));
        }
        copy_dir_recursive(&src_dir, &dst_dir)?;
        let mut proj = self.load_project_from_dir(&dst_id, &dst_dir)?;
        proj.manifest.name = new_name.trim().to_string();
        proj.manifest.updated_at = chrono::Utc::now().to_rfc3339();
        self.write_manifest(&dst_dir, &proj.manifest)?;
        self.get_project(&dst_id)
    }

    pub fn reset_to_template(
        &self,
        id: &str,
        template_id: Option<&str>,
    ) -> Result<StrategyProject> {
        let dst_dir = self.project_dir(id)?;
        if !dst_dir.exists() {
            return Err(anyhow!("Project not found: {id}"));
        }
        let tid = template_id.filter(|s| !s.trim().is_empty()).unwrap_or(id);
        let src_dir = self.templates_dir.join(sanitize_project_id(tid)?);
        if !src_dir.exists() {
            return Err(anyhow!("Matching starter template not found: {tid}"));
        }
        fs::remove_dir_all(&dst_dir)?;
        copy_dir_recursive(&src_dir, &dst_dir)?;
        self.get_project(id)
    }

    pub fn delete_project(&self, id: &str) -> Result<()> {
        let dir = self.project_dir(id)?;
        if !dir.exists() {
            return Err(anyhow!("Project not found: {id}"));
        }
        fs::remove_dir_all(&dir)?;
        Ok(())
    }

    pub fn update_manifest(
        &self,
        id: &str,
        mut manifest: ProjectManifest,
    ) -> Result<StrategyProject> {
        let dir = self.project_dir(id)?;
        if !dir.exists() {
            return Err(anyhow!("Project not found: {id}"));
        }
        manifest.updated_at = chrono::Utc::now().to_rfc3339();
        self.write_manifest(&dir, &manifest)?;
        self.get_project(id)
    }

    fn write_manifest(&self, dir: &Path, manifest: &ProjectManifest) -> Result<()> {
        let txt = toml::to_string_pretty(manifest)?;
        fs::write(dir.join("strategy.toml"), txt)?;
        Ok(())
    }

    pub fn read_file(&self, id: &str, rel_path: &str) -> Result<ProjectFileContent> {
        let dir = self.project_dir(id)?;
        let path = safe_join(&dir, rel_path)?;
        let content =
            fs::read_to_string(&path).with_context(|| format!("read file {}", path.display()))?;
        let sha256 = sha256_bytes(content.as_bytes());
        Ok(ProjectFileContent {
            path: normalize_rel_path(rel_path),
            content,
            sha256,
        })
    }

    pub fn write_file(
        &self,
        id: &str,
        rel_path: &str,
        content: &str,
    ) -> Result<ProjectFileContent> {
        let dir = self.project_dir(id)?;
        if !dir.exists() {
            return Err(anyhow!("Project not found: {id}"));
        }
        let path = safe_join(&dir, rel_path)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&path, content)?;
        let sha256 = sha256_bytes(content.as_bytes());
        Ok(ProjectFileContent {
            path: normalize_rel_path(rel_path),
            content: content.to_string(),
            sha256,
        })
    }

    pub fn rename_file(&self, id: &str, old_path: &str, new_path: &str) -> Result<ProjectFileInfo> {
        let old_norm = normalize_rel_path(old_path);
        let new_norm = normalize_rel_path(new_path);
        if old_norm == "strategy.toml" || new_norm == "strategy.toml" {
            return Err(anyhow!("Cannot rename strategy.toml manifest"));
        }
        let dir = self.project_dir(id)?;
        let src = safe_join(&dir, old_path)?;
        let dst = safe_join(&dir, new_path)?;
        if !src.exists() {
            return Err(anyhow!("File not found: {old_path}"));
        }
        if dst.exists() {
            return Err(anyhow!("Destination already exists: {new_path}"));
        }
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::rename(&src, &dst)?;
        let bytes = fs::read(&dst)?;
        Ok(ProjectFileInfo {
            path: normalize_rel_path(new_path),
            size_bytes: bytes.len() as u64,
            sha256: sha256_bytes(&bytes),
        })
    }

    pub fn delete_file(&self, id: &str, rel_path: &str) -> Result<()> {
        let norm = normalize_rel_path(rel_path);
        if norm == "strategy.toml" {
            return Err(anyhow!("Cannot delete strategy.toml manifest"));
        }
        let proj = self.get_project(id)?;
        if norm == normalize_rel_path(&proj.manifest.entry_file) {
            return Err(anyhow!(
                "Cannot delete active entry_file '{}'",
                proj.manifest.entry_file
            ));
        }
        let dir = self.project_dir(id)?;
        let path = safe_join(&dir, rel_path)?;
        if !path.exists() {
            return Err(anyhow!("File not found: {rel_path}"));
        }
        fs::remove_file(&path)?;
        Ok(())
    }

    pub fn validate_project(&self, id: &str) -> Result<ValidationOutcome> {
        let project = self.get_project(id)?;
        let dir = self.project_dir(id)?;
        let start = std::time::Instant::now();
        let mut diagnostics = Vec::new();

        match project.manifest.language {
            StrategyLanguage::Rhai => {
                if let Err(err) = compile_rhai_project(&dir, &project.manifest.entry_file) {
                    diagnostics.push(FileDiagnostic {
                        file: project.manifest.entry_file.clone(),
                        severity: "error".into(),
                        message: err.to_string(),
                    });
                }
            }
            StrategyLanguage::Python => {
                for f in &project.files {
                    if f.path.ends_with(".py") {
                        let full = dir.join(&f.path);
                        if let Some(err) = validate_python_file(&full, Some(&self.repo_root))? {
                            diagnostics.push(FileDiagnostic {
                                file: f.path.clone(),
                                severity: "error".into(),
                                message: err,
                            });
                        }
                    }
                }
            }
        }

        let compile_ms = start.elapsed().as_secs_f64() * 1000.0;
        Ok(ValidationOutcome {
            ok: diagnostics.is_empty(),
            language: project.manifest.language,
            compile_ms,
            diagnostics,
        })
    }
}

fn sanitize_project_id(raw: &str) -> Result<String> {
    let cleaned: String = raw
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    let trimmed = cleaned.trim_matches('-').to_string();
    if trimmed.is_empty() || trimmed == "." || trimmed == ".." {
        return Err(anyhow!("Invalid project identifier: {raw}"));
    }
    Ok(trimmed)
}

fn normalize_rel_path(p: &str) -> String {
    p.replace('\\', "/").trim_start_matches('/').to_string()
}

fn safe_join(base: &Path, rel: &str) -> Result<PathBuf> {
    if rel.contains(':') || rel.contains('\0') {
        return Err(anyhow!(
            "Invalid file path (forbidden drive or NUL character rejected): {rel}"
        ));
    }
    let normalized = rel.replace('\\', "/");
    if normalized.starts_with('/') {
        return Err(anyhow!("Invalid file path (absolute path rejected): {rel}"));
    }
    let rel_path = Path::new(&normalized);
    let mut clean = PathBuf::new();
    for comp in rel_path.components() {
        match comp {
            Component::Normal(c) => clean.push(c),
            Component::CurDir => {}
            _ => {
                return Err(anyhow!(
                    "Invalid file path (path traversal rejected): {rel}"
                ))
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(anyhow!("Empty file path"));
    }
    Ok(base.join(clean))
}

fn sha256_bytes(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

fn collect_files(root: &Path) -> Result<Vec<ProjectFileInfo>> {
    let mut out = Vec::new();
    collect_files_rec(root, root, &mut out)?;
    out.sort_by(|a, b| a.path.cmp(&b.path));
    Ok(out)
}

fn collect_files_rec(root: &Path, dir: &Path, out: &mut Vec<ProjectFileInfo>) -> Result<()> {
    for ent in fs::read_dir(dir)? {
        let ent = ent?;
        let p = ent.path();
        let name = ent.file_name().to_string_lossy().to_string();
        if name == "__pycache__" || name.starts_with('.') {
            continue;
        }
        if p.is_dir() {
            collect_files_rec(root, &p, out)?;
        } else if p.is_file() {
            let rel = p.strip_prefix(root)?.to_string_lossy().replace('\\', "/");
            let bytes = fs::read(&p)?;
            out.push(ProjectFileInfo {
                path: rel,
                size_bytes: bytes.len() as u64,
                sha256: sha256_bytes(&bytes),
            });
        }
    }
    Ok(())
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<()> {
    fs::create_dir_all(dst)?;
    for ent in fs::read_dir(src)? {
        let ent = ent?;
        let sp = ent.path();
        let dp = dst.join(ent.file_name());
        if sp.is_dir() {
            copy_dir_recursive(&sp, &dp)?;
        } else {
            fs::copy(&sp, &dp)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_join_blocks_path_traversal_and_absolute_paths() {
        let base = std::env::temp_dir().join("quantlab_project");
        assert!(safe_join(&base, "../secret.txt").is_err());
        assert!(safe_join(&base, "..\\secret.txt").is_err());
        assert!(safe_join(&base, "helpers/../../etc/passwd").is_err());
        assert!(safe_join(&base, "helpers\\..\\..\\secret.txt").is_err());
        assert!(safe_join(&base, "/etc/passwd").is_err());
        assert!(safe_join(&base, "\\Windows\\System32\\cmd.exe").is_err());
        assert!(safe_join(&base, "C:\\Windows\\win.ini").is_err());
        assert!(safe_join(&base, "").is_err());
        assert!(safe_join(&base, ".").is_err());

        let ok = safe_join(&base, "./helpers/signals.rhai").unwrap();
        assert_eq!(ok, base.join("helpers").join("signals.rhai"));
        let ok_win = safe_join(&base, "helpers\\signals.rhai").unwrap();
        assert_eq!(ok_win, base.join("helpers").join("signals.rhai"));
    }

    #[test]
    fn project_store_enforces_manifest_protection_and_path_isolation() {
        let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .parent()
            .unwrap()
            .to_path_buf();
        let tmp_ws = std::env::temp_dir().join(format!(
            "ql_proj_store_test_{}_{}",
            std::process::id(),
            quantlab_core::now_ns()
        ));
        let store = StrategyProjectStore::open_with_workspace(&repo_root, &tmp_ws).unwrap();

        let proj = store
            .create_project("unit-safe-proj", "test", StrategyLanguage::Rhai, None)
            .unwrap();
        assert!(store
            .write_file(&proj.id, "../escape.rhai", "// bad")
            .is_err());
        assert!(store.read_file(&proj.id, "../../Cargo.toml").is_err());
        assert!(store.delete_file(&proj.id, "strategy.toml").is_err());

        store
            .write_file(&proj.id, "helpers/alpha.rhai", "fn boost(x) { x * 2.0 }\n")
            .unwrap();
        let read_back = store.read_file(&proj.id, "helpers/alpha.rhai").unwrap();
        assert!(read_back.content.contains("boost"));
        store
            .rename_file(&proj.id, "helpers/alpha.rhai", "helpers/beta.rhai")
            .unwrap();
        store.delete_file(&proj.id, "helpers/beta.rhai").unwrap();

        let _ = fs::remove_dir_all(&tmp_ws);
    }
}
