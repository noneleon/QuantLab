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

fn make_isolated_root(prefix: &str) -> PathBuf {
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
    let tmp_root = std::env::temp_dir().join(format!("{prefix}_{}", uuid::Uuid::new_v4()));
    let tmpl_name = "sma_crossover_rhai";
    let src_tmpl = repo_root
        .join("strategies")
        .join("_templates")
        .join(tmpl_name);
    let dst_tmpl = tmp_root
        .join("strategies")
        .join("_templates")
        .join(tmpl_name);
    copy_dir_recursive(&src_tmpl, &dst_tmpl);
    tmp_root
}

#[test]
fn cli_runs_data_project_backtest_ci_gate_and_optimize_headlessly() {
    let bin = env!("CARGO_BIN_EXE_quantlab");
    let root = make_isolated_root("ql_cli_root");
    let tmp_data = std::env::temp_dir().join(format!("ql_cli_e2e_{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&tmp_data).unwrap();

    // Write a compact CSV bar dataset
    let csv_path = tmp_data.join("spy.csv");
    let mut csv = String::from("timestamp,open,high,low,close,volume\n");
    for i in 0..80i64 {
        let px = 100.0 + i as f64 * 0.25 + (i as f64 * 0.3).sin() * 2.0;
        let ts = 1_704_067_200 + i * 60;
        csv.push_str(&format!(
            "{ts},{px:.2},{:.2},{:.2},{px:.2},100\n",
            px + 0.5,
            px - 0.5
        ));
    }
    fs::write(&csv_path, csv).unwrap();

    // 1. data import --json
    let out_imp = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            tmp_data.to_str().unwrap(),
            "--json",
            "data",
            "import",
            "--file",
            csv_path.to_str().unwrap(),
            "--name",
            "cli-spy",
        ])
        .output()
        .unwrap();
    assert!(
        out_imp.status.success(),
        "data import failed: {}",
        String::from_utf8_lossy(&out_imp.stderr)
    );

    // 2. data list --json
    let out_list = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            tmp_data.to_str().unwrap(),
            "--json",
            "data",
            "list",
        ])
        .output()
        .unwrap();
    assert!(out_list.status.success());
    assert!(String::from_utf8_lossy(&out_list.stdout).contains("cli-spy"));

    // 3. project validate --project sma_crossover_rhai --json
    let out_val = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            tmp_data.to_str().unwrap(),
            "--json",
            "project",
            "validate",
            "--project",
            "sma_crossover_rhai",
        ])
        .output()
        .unwrap();
    assert!(
        out_val.status.success(),
        "project validate failed: {}",
        String::from_utf8_lossy(&out_val.stderr)
    );

    // 4. backtest run --html-out --json (plus CI gate breach exit code 2!)
    let html_path = tmp_data.join("report.html");
    let out_bt = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            tmp_data.to_str().unwrap(),
            "--json",
            "backtest",
            "run",
            "--project",
            "sma_crossover_rhai",
            "--dataset",
            "cli-spy",
            "--params",
            "fast=3",
            "--params",
            "slow=8",
            "--html-out",
            html_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out_bt.status.success(),
        "backtest run failed: {}",
        String::from_utf8_lossy(&out_bt.stderr)
    );
    assert!(html_path.exists());
    let bt_json: serde_json::Value = serde_json::from_slice(&out_bt.stdout).unwrap();
    assert!(bt_json["metrics"]["total_return_pct"].is_number());

    let out_gate = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            tmp_data.to_str().unwrap(),
            "--json",
            "backtest",
            "run",
            "--project",
            "sma_crossover_rhai",
            "--dataset",
            "cli-spy",
            "--min-sharpe",
            "999.0",
        ])
        .output()
        .unwrap();
    assert_eq!(
        out_gate.status.code(),
        Some(2),
        "expected CI gate exit code 2"
    );

    // 5. optimize run --config opt.toml --json
    let opt_toml = tmp_data.join("opt.toml");
    fs::write(
        &opt_toml,
        r#"
project_id = "sma_crossover_rhai"
dataset = "cli-spy"
method = "latin_hypercube"
max_trials = 6
objective = "sharpe_ratio"

[[param_ranges]]
name = "fast"
min = 2.0
max = 6.0
step = 1.0
is_int = true
"#,
    )
    .unwrap();
    let out_opt = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            tmp_data.to_str().unwrap(),
            "--json",
            "optimize",
            "run",
            "--project",
            "sma_crossover_rhai",
            "--dataset",
            "cli-spy",
            "--config",
            opt_toml.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        out_opt.status.success(),
        "optimize run failed: {}",
        String::from_utf8_lossy(&out_opt.stderr)
    );
    let opt_json: serde_json::Value = serde_json::from_slice(&out_opt.stdout).unwrap();
    assert_eq!(opt_json["trial_count"], 6);
    assert!(opt_json["deflated_sharpe_ratio"].is_number());

    let _ = fs::remove_dir_all(&tmp_data);
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn v301_cli_symbol_execution_overrides_and_paper_flags() {
    let bin = env!("CARGO_BIN_EXE_quantlab");
    let root = make_isolated_root("ql_cli_v301_root");
    let tmp_data = std::env::temp_dir().join(format!("ql_cli_v301_{}", uuid::Uuid::new_v4()));
    fs::create_dir_all(&tmp_data).unwrap();

    let csv_path = tmp_data.join("spy_bars.csv");
    let mut csv = String::from("timestamp,open,high,low,close,volume\n");
    for i in 0..40i64 {
        let px = 400.0 + i as f64 * 0.5;
        let ts = 1_704_067_200 + i * 60;
        csv.push_str(&format!(
            "{ts},{px:.2},{:.2},{:.2},{px:.2},500\n",
            px + 0.5,
            px - 0.5
        ));
    }
    fs::write(&csv_path, csv).unwrap();

    // --symbol SPY on `data import --name spy-1m`
    let out_imp = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            tmp_data.to_str().unwrap(),
            "--json",
            "data",
            "import",
            "--file",
            csv_path.to_str().unwrap(),
            "--name",
            "spy-1m",
            "--symbol",
            "SPY",
        ])
        .output()
        .unwrap();
    assert!(
        out_imp.status.success(),
        "data import --symbol failed: {}",
        String::from_utf8_lossy(&out_imp.stderr)
    );
    let imp_json: serde_json::Value = serde_json::from_slice(&out_imp.stdout).unwrap();
    assert_eq!(imp_json["dataset"]["symbols"][0], "SPY");

    // --initial-cash / --fee-bps / --slippage-bps / --fill-mode close
    let out_bt = Command::new(bin)
        .args([
            "--root",
            root.to_str().unwrap(),
            "--data-dir",
            tmp_data.to_str().unwrap(),
            "--json",
            "backtest",
            "run",
            "--project",
            "sma_crossover_rhai",
            "--dataset",
            "spy-1m",
            "--params",
            "symbol=SPY",
            "--initial-cash",
            "250000",
            "--fee-bps",
            "5.0",
            "--slippage-bps",
            "2.0",
            "--fill-mode",
            "close",
        ])
        .output()
        .unwrap();
    assert!(
        out_bt.status.success(),
        "backtest run with overrides failed: {}",
        String::from_utf8_lossy(&out_bt.stderr)
    );
    let bt_json: serde_json::Value = serde_json::from_slice(&out_bt.stdout).unwrap();
    let final_eq = bt_json["metrics"]["final_equity"].as_f64().unwrap();
    assert!(
        final_eq > 200_000.0 && final_eq < 350_000.0,
        "Expected --initial-cash 250000 reflected in final_equity, got {final_eq}"
    );

    // --credential-profile and --arm-live exposed on `paper start --help`
    let out_help = Command::new(bin)
        .args(["paper", "start", "--help"])
        .output()
        .unwrap();
    assert!(out_help.status.success());
    let help_txt = String::from_utf8_lossy(&out_help.stdout);
    assert!(help_txt.contains("--credential-profile"));
    assert!(help_txt.contains("--arm-live"));

    let _ = fs::remove_dir_all(&tmp_data);
    let _ = fs::remove_dir_all(&root);
}
