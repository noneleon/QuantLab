use std::fs;
use std::process::Command;

#[test]
fn cli_runs_data_project_backtest_ci_gate_and_optimize_headlessly() {
    let bin = env!("CARGO_BIN_EXE_quantlab");
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .to_path_buf();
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
}
