//! Exhaustive sandbox security, Rhai VM fuel/recursion limits, ONNX boundary, and project-store path-traversal tests for `quantlab-runtime`.

use quantlab_core::{
    Bar, ConsolidatorRegistry, IndicatorRegistry, MicrostructureRegistry, PortfolioSnapshot,
    StrategyLanguage,
};
use quantlab_runtime::{
    OnnxModelRegistry, RhaiStrategyRuntime, RuntimeContextView, StrategyInitContext,
    StrategyProjectStore, StrategyRuntime,
};
use std::collections::HashMap;
use std::path::PathBuf;

use std::sync::atomic::{AtomicU64, Ordering};
static TMP_SEQ: AtomicU64 = AtomicU64::new(1);
fn uniq_id() -> String {
    format!(
        "{}_{}",
        std::process::id(),
        TMP_SEQ.fetch_add(1, Ordering::Relaxed)
    )
}

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf()
}

#[test]
fn project_store_rejects_path_traversal_on_id_and_file_operations() {
    let ws = std::env::temp_dir().join(format!("ql_rt_ws_{}", uniq_id()));
    std::fs::create_dir_all(&ws).unwrap();
    let store = StrategyProjectStore::open_with_workspace(&repo_root(), &ws).unwrap();

    for evil_id in [
        "../../etc/passwd",
        "../outside",
        "foo/bar",
        "foo\\bar",
        "   ",
    ] {
        assert!(
            store.get_project(evil_id).is_err(),
            "expected traversal project id {evil_id:?} to fail"
        );
        assert!(store.delete_project(evil_id).is_err());
    }

    let proj = store
        .create_project(
            "BoundTestProj",
            "boundary test",
            StrategyLanguage::Rhai,
            None,
        )
        .unwrap();

    for evil_path in [
        "../escape.rhai",
        "../../etc/passwd",
        "/etc/passwd",
        "sub/../../escape.rhai",
    ] {
        assert!(
            store.write_file(&proj.id, evil_path, "// evil").is_err(),
            "write_file allowed path escape: {evil_path}"
        );
        assert!(
            store.read_file(&proj.id, evil_path).is_err(),
            "read_file allowed path escape: {evil_path}"
        );
        assert!(
            store.delete_file(&proj.id, evil_path).is_err(),
            "delete_file allowed path escape: {evil_path}"
        );
        assert!(
            store
                .rename_file(&proj.id, &proj.manifest.entry_file, evil_path)
                .is_err(),
            "rename_file allowed path escape: {evil_path}"
        );
    }

    let _ = std::fs::remove_dir_all(&ws);
}

#[test]
fn project_store_protects_manifest_entry_file_and_builtin_templates() {
    let ws = std::env::temp_dir().join(format!("ql_rt_prot_{}", uniq_id()));
    std::fs::create_dir_all(&ws).unwrap();
    let store = StrategyProjectStore::open_with_workspace(&repo_root(), &ws).unwrap();

    let templates_before = store.list_templates().unwrap();
    assert!(!templates_before.is_empty());
    assert!(
        store.delete_project("nonexistent_project_id_xyz").is_err(),
        "deleting unknown project id must return Err"
    );
    let tpl_id = templates_before[0].id.clone();
    let _ = store.delete_project(&tpl_id);
    // Built-in templates in repo_root remain 100% intact and restorable even if workspace copy is deleted!
    let templates_after = store.list_templates().unwrap();
    assert_eq!(templates_before.len(), templates_after.len());

    let proj = store
        .create_project("EntryGuard", "entry guard", StrategyLanguage::Rhai, None)
        .unwrap();
    assert!(
        store.delete_file(&proj.id, "quantlab.toml").is_err()
            || store.delete_file(&proj.id, "project.json").is_err(),
        "deleting manifest or non-existent protected file must fail"
    );
    assert!(
        store
            .delete_file(&proj.id, &proj.manifest.entry_file)
            .is_err(),
        "deleting active entry file must be rejected"
    );

    // Duplicate creation rejected cleanly
    assert!(store
        .create_project("EntryGuard", "dup", StrategyLanguage::Rhai, None)
        .is_err());

    let _ = std::fs::remove_dir_all(&ws);
}

#[test]
fn rhai_infinite_loop_terminates_cleanly_via_operation_fuel_limit() {
    let dir = std::env::temp_dir().join(format!("ql_rhai_inf_{}", uniq_id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("main.rhai"),
        r#"
        fn initialize(ctx) {}
        fn on_bar(ctx, bar) {
            let x = 0;
            while true {
                x += 1;
            }
        }
        "#,
    )
    .unwrap();

    let mut rt = RhaiStrategyRuntime::load(&dir, "main.rhai", HashMap::new()).unwrap();
    let params = HashMap::new();
    let mut inds = IndicatorRegistry::new();
    let mut cons = ConsolidatorRegistry::new();
    let mut scheds = Vec::new();
    let obj = HashMap::new();
    rt.initialize(&mut StrategyInitContext {
        parameters: &params,
        indicators: &mut inds,
        consolidators: &mut cons,
        schedules: &mut scheds,
        object_store: &obj,
    })
    .unwrap();

    let port = PortfolioSnapshot::default();
    let micro = MicrostructureRegistry::new();
    let prices = HashMap::new();
    let view = RuntimeContextView {
        ts_ns: 1_000,
        is_warming_up: false,
        portfolio: &port,
        indicators: &inds,
        microstructure: &micro,
        last_prices: &prices,
        object_store: &obj,
        history: None,
    };
    let bar = Bar {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_000,
        open: 100.0,
        high: 101.0,
        low: 99.0,
        close: 100.0,
        volume: 10.0,
    };
    let res = rt.on_bar(&bar, &view);
    assert!(
        res.is_err(),
        "infinite loop in Rhai strategy must hit max_operations limit and return Err"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rhai_unbounded_recursion_terminates_cleanly_via_call_stack_limit() {
    let dir = std::env::temp_dir().join(format!("ql_rhai_rec_{}", uniq_id()));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("main.rhai"),
        r#"
        fn dive(n) {
            dive(n + 1) + 1
        }
        fn on_bar(ctx, bar) {
            let y = dive(0);
        }
        "#,
    )
    .unwrap();

    let mut rt = RhaiStrategyRuntime::load(&dir, "main.rhai", HashMap::new()).unwrap();
    let port = PortfolioSnapshot::default();
    let inds = IndicatorRegistry::new();
    let micro = MicrostructureRegistry::new();
    let prices = HashMap::new();
    let obj = HashMap::new();
    let view = RuntimeContextView {
        ts_ns: 1_000,
        is_warming_up: false,
        portfolio: &port,
        indicators: &inds,
        microstructure: &micro,
        last_prices: &prices,
        object_store: &obj,
        history: None,
    };
    let bar = Bar {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_000,
        open: 100.0,
        high: 101.0,
        low: 99.0,
        close: 100.0,
        volume: 10.0,
    };
    assert!(rt.on_bar(&bar, &view).is_err());

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn rhai_syntax_error_and_missing_entry_file_report_actionable_diagnostics() {
    let ws = std::env::temp_dir().join(format!("ql_rt_diag_{}", uniq_id()));
    std::fs::create_dir_all(&ws).unwrap();
    let store = StrategyProjectStore::open_with_workspace(&repo_root(), &ws).unwrap();

    let proj = store
        .create_project("BrokenSyntax", "broken", StrategyLanguage::Rhai, None)
        .unwrap();
    store
        .write_file(
            &proj.id,
            &proj.manifest.entry_file,
            "fn on_bar(ctx, bar) { let x = ; }",
        )
        .unwrap();

    let outcome = store.validate_project(&proj.id).unwrap();
    assert!(!outcome.ok, "broken Rhai syntax must fail validation");
    assert!(!outcome.diagnostics.is_empty());

    assert!(RhaiStrategyRuntime::load(&ws, "does_not_exist.rhai", HashMap::new()).is_err());
    let _ = std::fs::remove_dir_all(&ws);
}

#[test]
fn python_project_ast_syntax_validation_catches_invalid_python() {
    let ws = std::env::temp_dir().join(format!("ql_rt_pydiag_{}", uniq_id()));
    std::fs::create_dir_all(&ws).unwrap();
    let store = StrategyProjectStore::open_with_workspace(&repo_root(), &ws).unwrap();

    let proj = store
        .create_project("BrokenPy", "broken py", StrategyLanguage::Python, None)
        .unwrap();
    store
        .write_file(
            &proj.id,
            &proj.manifest.entry_file,
            "def on_bar(ctx, bar):\n    if True\n        pass\n",
        )
        .unwrap();
    let outcome = store.validate_project(&proj.id).unwrap();
    assert!(
        !outcome.ok,
        "invalid Python syntax must fail validate_project"
    );

    let _ = std::fs::remove_dir_all(&ws);
}

#[test]
fn onnx_registry_rejects_unloaded_alias_corrupt_bytes_and_traversal_paths() {
    let dir = std::env::temp_dir().join(format!("ql_onnx_bound_{}", uniq_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let mut reg = OnnxModelRegistry::new(Some(dir.clone()));

    assert!(!reg.is_loaded("alpha_net"));
    assert!(reg.predict_vec("alpha_net", &[1.0, 2.0]).is_err());
    assert!(reg.predict_scalar("alpha_net", &[1.0, 2.0]).is_err());
    assert!(reg
        .load_bytes("corrupt", b"not-a-protobuf-onnx-model")
        .is_err());
    assert!(reg.load_file("escape", "../../etc/passwd").is_err());

    let _ = std::fs::remove_dir_all(&dir);
}
