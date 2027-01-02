//! Exhaustive headless CLI subprocess boundary and error-exit tests for `quantlab-cli`.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

fn copy_dir_recursive(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).unwrap();
    for entry in fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        if src_path.is_dir() {
            copy_dir_recursive(&src_path, &dst_path);
        } else {
            fs::copy(&src_path, &dst_path).unwrap();
        }
    }
}

fn make_isolated_env(tag: &str) -> (PathBuf, PathBuf) {
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let base = std::env::temp_dir().join(format!("ql_cli_bound_{tag}_{}", uuid::Uuid::new_v4()));
    let root = base.join("root");
    let data = base.join("data");
    fs::create_dir_all(&data).unwrap();
    let src_tmpl = repo_root
        .join("strategies")
        .join("_templates")
        .join("sma_crossover_rhai");
    let dst_tmpl = root
        .join("strategies")
        .join("_templates")
        .join("sma_crossover_rhai");
    copy_dir_recursive(&src_tmpl, &dst_tmpl);
    (base, data)
}

#[test]
fn cli_version_and_unknown_subcommand_exit_codes() {
    let bin = env!("CARGO_BIN_EXE_quantlab");
    let ver = Command::new(bin).arg("--version").output().unwrap();
    assert!(ver.status.success());
    assert!(String::from_utf8_lossy(&ver.stdout).contains("3.5.0"));

    let bad = Command::new(bin)
        .arg("nonexistent-subcommand-xyz")
        .output()
        .unwrap();
    assert!(!bad.status.success());
}

#[test]
fn cli_data_list_on_empty_directory_emits_valid_empty_json_array() {
    let bin = env!("CARGO_BIN_EXE_quantlab");
    let (base, data) = make_isolated_env("empty_list");
    let root = base.join("root");

    let out = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            data.to_str().unwrap(),
            "--json",
            "data",
            "list",
        ])
        .output()
        .unwrap();
    assert!(out.status.success());
    let parsed: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(
        parsed.is_array(),
        "expected JSON array from `data list --json`, got {parsed}"
    );

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn cli_data_import_rejects_missing_and_corrupt_csv_without_panic() {
    let bin = env!("CARGO_BIN_EXE_quantlab");
    let (base, data) = make_isolated_env("bad_import");
    let root = base.join("root");

    // 1. Nonexistent file
    let out_missing = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            data.to_str().unwrap(),
            "--json",
            "data",
            "import",
            "--file",
            data.join("does_not_exist.csv").to_str().unwrap(),
            "--name",
            "bad1",
        ])
        .output()
        .unwrap();
    assert!(!out_missing.status.success());

    // 2. Corrupt CSV missing required OHLC columns
    let corrupt_csv = data.join("corrupt.csv");
    fs::write(&corrupt_csv, "foo,bar,baz\n1,2,3\n").unwrap();
    let out_corrupt = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            data.to_str().unwrap(),
            "--json",
            "data",
            "import",
            "--file",
            corrupt_csv.to_str().unwrap(),
            "--name",
            "bad2",
        ])
        .output()
        .unwrap();
    assert!(!out_corrupt.status.success());

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn cli_project_validate_returns_failure_on_broken_rhai_syntax() {
    let bin = env!("CARGO_BIN_EXE_quantlab");
    let (base, data) = make_isolated_env("bad_rhai");
    let root = base.join("root");

    // Corrupt the workspace project's main.rhai after store initialization
    let _ = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            data.to_str().unwrap(),
            "--json",
            "project",
            "list",
        ])
        .output()
        .unwrap();

    let broken_main = root
        .join("strategies")
        .join("workspace")
        .join("sma_crossover_rhai")
        .join("main.rhai");
    if let Some(parent) = broken_main.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(
        root.join("strategies")
            .join("workspace")
            .join("sma_crossover_rhai")
            .join("strategy.toml"),
        "name = \"Broken\"\nlanguage = \"rhai\"\nentry_file = \"main.rhai\"\n",
    )
    .unwrap();
    fs::write(&broken_main, "fn on_bar(ctx, bar) { let broken = ; }").unwrap();

    let out = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            data.to_str().unwrap(),
            "--json",
            "project",
            "validate",
            "--project",
            "sma_crossover_rhai",
        ])
        .output()
        .unwrap();
    assert!(
        !out.status.success(),
        "broken syntax must fail CLI project validate"
    );

    let _ = fs::remove_dir_all(&base);
}

#[test]
fn cli_backtest_run_fails_cleanly_on_nonexistent_dataset_or_project() {
    let bin = env!("CARGO_BIN_EXE_quantlab");
    let (base, data) = make_isolated_env("missing_bt");
    let root = base.join("root");

    let out_no_ds = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            data.to_str().unwrap(),
            "--json",
            "backtest",
            "run",
            "--project",
            "sma_crossover_rhai",
            "--dataset",
            "nonexistent-dataset",
        ])
        .output()
        .unwrap();
    assert!(!out_no_ds.status.success());

    let out_no_proj = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            data.to_str().unwrap(),
            "--json",
            "backtest",
            "run",
            "--project",
            "nonexistent_project_xyz",
            "--dataset",
            "nonexistent-dataset",
        ])
        .output()
        .unwrap();
    assert!(!out_no_proj.status.success());

    let _ = fs::remove_dir_all(&base);
}
