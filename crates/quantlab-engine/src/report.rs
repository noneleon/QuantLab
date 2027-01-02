use crate::backtest::BacktestRunRecord;
use std::collections::BTreeMap;

/// Static inline bootstrap & button event-listener script embedded in standalone HTML tearsheets.
/// Contains zero dynamic user data so its SHA-256 hash can be strictly whitelisted in CSP
/// without permitting `'unsafe-inline'` scripts or inline `onclick` attributes.
pub const REPORT_INLINE_SCRIPT: &str = r#"
  (function() {
    try {
      var saved = localStorage.getItem("quantlab-theme");
      var mode = (saved === "light" || saved === "dark")
        ? saved
        : (window.matchMedia && window.matchMedia("(prefers-color-scheme: light)").matches ? "light" : "dark");
      document.documentElement.setAttribute("data-theme", mode);
    } catch(e) {}
    document.addEventListener("DOMContentLoaded", function() {
      var tBtn = document.getElementById("btn-toggle-theme");
      if (tBtn) {
        tBtn.addEventListener("click", function() {
          var cur = document.documentElement.getAttribute("data-theme") === "light" ? "dark" : "light";
          document.documentElement.setAttribute("data-theme", cur);
          try { localStorage.setItem("quantlab-theme", cur); } catch(e) {}
        });
      }
      var pBtn = document.getElementById("btn-print-report");
      if (pBtn) {
        pBtn.addEventListener("click", function() {
          window.print();
        });
      }
    });
  })();
"#;

/// Renders a standalone, printable QuantConnect-inspired HTML tearsheet report
/// with built-in Light & Dark mode support.
pub fn render_backtest_html_report(rec: &BacktestRunRecord) -> String {
    let m = &rec.metrics;
    let l = &rec.latency;
    let svg_equity = render_equity_svg(&rec.equity_curve);

    let mut by_year: BTreeMap<i32, [Option<f64>; 12]> = BTreeMap::new();
    for cell in &rec.monthly_returns {
        if (1..=12).contains(&cell.month) {
            by_year.entry(cell.year).or_insert([None; 12])[(cell.month - 1) as usize] =
                Some(cell.return_pct);
        }
    }
    let mut monthly_rows = String::new();
    for (year, months) in by_year.iter().rev() {
        let mut ytd = 1.0_f64;
        monthly_rows.push_str(&format!("<tr><td><strong>{year}</strong></td>"));
        for val in months {
            if let Some(pct) = val {
                ytd *= 1.0 + (*pct / 100.0);
                let cls = if *pct >= 0.0 { "pos" } else { "neg" };
                monthly_rows.push_str(&format!("<td class=\"{cls}\">{pct:+.2}%</td>"));
            } else {
                monthly_rows.push_str("<td class=\"muted\">—</td>");
            }
        }
        let ytd_pct = (ytd - 1.0) * 100.0;
        let ycls = if ytd_pct >= 0.0 { "pos" } else { "neg" };
        monthly_rows.push_str(&format!(
            "<td class=\"{ycls}\"><strong>{ytd_pct:+.2}%</strong></td></tr>"
        ));
    }
    if monthly_rows.is_empty() {
        monthly_rows.push_str(
            "<tr><td colspan=\"14\" class=\"muted\">Intraday / single-month period</td></tr>",
        );
    }

    let mut trades_rows = String::new();
    for rt in rec.round_trips.iter().take(60) {
        let cls = if rt.net_pnl >= 0.0 { "pos" } else { "neg" };
        trades_rows.push_str(&format!(
            "<tr><td>{}</td><td>{}</td><td>{:.4}</td><td>{:.4}</td><td>{:.4}</td><td class=\"{cls}\">${:+.2}</td><td class=\"{cls}\">{:+.2}%</td></tr>",
            html_escape(&rt.symbol),
            html_escape(&rt.direction),
            rt.quantity,
            rt.entry_price,
            rt.exit_price,
            rt.net_pnl,
            rt.return_pct
        ));
    }
    if trades_rows.is_empty() {
        trades_rows.push_str(
            "<tr><td colspan=\"7\" class=\"muted\">No closed round-trip trades recorded</td></tr>",
        );
    }

    let prov_banner = if format!("{:?}", rec.provenance)
        .to_lowercase()
        .contains("synthetic")
    {
        "<div class=\"warn\">PROVENANCE: SYNTHETIC SIMULATION DATA — Do not treat as historical live performance.</div>"
    } else {
        ""
    };

    let algo_section = if rec.algo_orders.is_empty() {
        String::new()
    } else {
        let mut rows = String::new();
        for ao in &rec.algo_orders {
            let is_cls = if ao.implementation_shortfall_bps <= 0.0 {
                "pos"
            } else {
                "neg"
            };
            let vs_cls = if ao.vwap_slippage_bps <= 0.0 {
                "pos"
            } else {
                "neg"
            };
            rows.push_str(&format!(
                "<tr><td>{}</td><td>{}</td><td>{}</td><td>{}</td><td>{:.2} / {:.2} ({:.1}%)</td><td>{}</td><td>{:.4}</td><td>{:.4}</td><td class=\"{is_cls}\">{:+.2} bps</td><td class=\"{vs_cls}\">{:+.2} bps</td></tr>",
                html_escape(&ao.parent_id),
                html_escape(ao.params.algo_name().to_uppercase().as_str()),
                html_escape(&ao.symbol),
                html_escape(&format!("{:?}", ao.status)),
                ao.filled_qty,
                ao.total_quantity,
                ao.fill_ratio_pct(),
                ao.child_orders_submitted,
                ao.arrival_mid_price,
                ao.exec_vwap,
                ao.implementation_shortfall_bps,
                ao.vwap_slippage_bps,
            ));
        }
        format!(
            "<h2>Algorithmic Execution &amp; TCA</h2><div class=\"card\"><table><thead><tr><th>Parent ID</th><th>Algo</th><th>Symbol</th><th>Status</th><th>Progress</th><th>Slices</th><th>Arrival Mid</th><th>Exec VWAP</th><th>IS (bps)</th><th>VWAP Slip</th></tr></thead><tbody>{rows}</tbody></table></div>"
        )
    };
    let greeks_section = if m.portfolio_greeks.is_some() || m.stress_margin_req > 1e-6 {
        let g = m.portfolio_greeks.as_ref();
        let d = g.map(|x| x.net_delta_dollars).unwrap_or(0.0);
        let gam = g.map(|x| x.net_gamma_1pct_dollars).unwrap_or(0.0);
        let v = g.map(|x| x.net_vega_1vol_dollars).unwrap_or(0.0);
        let t = g.map(|x| x.net_theta_daily_dollars).unwrap_or(0.0);
        let d_cls = if d >= 0.0 { "pos" } else { "neg" };
        let g_cls = if gam >= 0.0 { "pos" } else { "neg" };
        let v_cls = if v >= 0.0 { "pos" } else { "neg" };
        let t_cls = if t >= 0.0 { "pos" } else { "neg" };
        format!(
            "<h2>Portfolio Greeks &amp; SPAN Stress Margin</h2><div class=\"grid\"><div class=\"kpi\"><div class=\"lbl\">Net Delta ($)</div><div class=\"val {d_cls}\">{d:+.2}</div></div><div class=\"kpi\"><div class=\"lbl\">Gamma 1% ($)</div><div class=\"val {g_cls}\">{gam:+.2}</div></div><div class=\"kpi\"><div class=\"lbl\">Vega 1v ($)</div><div class=\"val {v_cls}\">{v:+.2}</div></div><div class=\"kpi\"><div class=\"lbl\">Theta / Day ($)</div><div class=\"val {t_cls}\">{t:+.2}</div></div><div class=\"kpi\"><div class=\"lbl\">SPAN Stress Margin</div><div class=\"val\">${:.2}</div></div></div>",
            m.stress_margin_req
        )
    } else {
        String::new()
    };
    let equity_attr_section = if let Some(ref ea) = m.equity_attribution {
        let mut srows = String::new();
        for br in &ea.brinson_sectors {
            srows.push_str(&format!(
                "<tr><td>{}</td><td>{:.2}%</td><td>{:.2}%</td><td>{:+.2}%</td><td>{:+.2}%</td><td>{:+.2}%</td><td>{:+.2}%</td><td>{:+.2}%</td><td>{:+.2}%</td></tr>",
                html_escape(&br.sector),
                br.portfolio_weight_pct,
                br.benchmark_weight_pct,
                br.portfolio_return_pct,
                br.benchmark_return_pct,
                br.allocation_effect_pct,
                br.selection_effect_pct,
                br.interaction_effect_pct,
                br.total_active_effect_pct,
            ));
        }
        let sec_tbl = if srows.is_empty() {
            String::new()
        } else {
            format!(
                "<div class=\"card\"><table><thead><tr><th>GICS Sector</th><th>Port Wt</th><th>Bench Wt</th><th>Port Ret</th><th>Bench Ret</th><th>Allocation</th><th>Selection</th><th>Interaction</th><th>Total Active</th></tr></thead><tbody>{srows}</tbody></table></div>"
            )
        };
        let te_str = ea
            .tracking_error_pct
            .map(|v| format!("{v:.2}%"))
            .unwrap_or_else(|| "—".into());
        let ash_str = ea
            .active_share_pct
            .map(|v| format!("{v:.2}%"))
            .unwrap_or_else(|| "—".into());
        format!(
            "<h2>Long/Short &amp; Brinson-Fachler Attribution</h2><div class=\"grid\"><div class=\"kpi\"><div class=\"lbl\">Long PnL ({} trades)</div><div class=\"val {}\">${:+.2}</div></div><div class=\"kpi\"><div class=\"lbl\">Short PnL ({} trades)</div><div class=\"val {}\">${:+.2}</div></div><div class=\"kpi\"><div class=\"lbl\">Avg Gross / Net</div><div class=\"val\">{:.1}% / {:+.1}%</div></div><div class=\"kpi\"><div class=\"lbl\">Ann. Turnover</div><div class=\"val\">{:.1}%</div></div><div class=\"kpi\"><div class=\"lbl\">TE / Active Share</div><div class=\"val\">{te_str} / {ash_str}</div></div></div>{sec_tbl}",
            ea.long_trades,
            if ea.long_realized_pnl >= 0.0 { "pos" } else { "neg" },
            ea.long_realized_pnl,
            ea.short_trades,
            if ea.short_realized_pnl >= 0.0 { "pos" } else { "neg" },
            ea.short_realized_pnl,
            ea.avg_gross_exposure_pct,
            ea.avg_net_exposure_pct,
            ea.annualized_turnover_pct,
        )
    } else {
        String::new()
    };
    let short_sha: String = rec.strategy_hash.chars().take(10).collect();

    format!(
        r#"<!doctype html>
<html lang="en" data-theme="dark">
<head>
<meta charset="utf-8"/>
<title>QuantLab Tearsheet · {title}</title>
<style>
  :root, :root[data-theme="dark"] {{
    --bg:#0b101b; --card:#111827; --thead:#0f172a; --text:#e2e8f0; --muted:#94a3b8;
    --border:rgba(148,163,184,0.18); --pos:#10b981; --neg:#fb7185; --accent:#38bdf8;
    --warn-bg:rgba(245,158,11,0.15); --warn-border:#f59e0b; --warn-text:#fcd34d;
  }}
  :root[data-theme="light"] {{
    --bg:#f1f5f9; --card:#ffffff; --thead:#f8fafc; --text:#0f172a; --muted:#64748b;
    --border:rgba(15,23,42,0.14); --pos:#059669; --neg:#dc2626; --accent:#0284c7;
    --warn-bg:rgba(217,119,6,0.11); --warn-border:#d97706; --warn-text:#92400e;
  }}
  body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; background:var(--bg); color:var(--text); margin:0; padding:28px; transition:background 0.15s, color 0.15s; }}
  .wrap {{ max-width: 1140px; margin: 0 auto; }}
  .hdr {{ display:flex; justify-content:space-between; align-items:flex-start; gap:12px; flex-wrap:wrap; }}
  h1 {{ margin:0 0 4px; font-size:22px; }}
  h2 {{ font-size:12.5px; text-transform:uppercase; letter-spacing:0.06em; color:var(--muted); margin:22px 0 8px; }}
  .sub {{ color:var(--muted); font-size:12px; font-family:monospace; margin-bottom:16px; }}
  .btn {{ background:var(--card); color:var(--text); border:1px solid var(--border); border-radius:7px; padding:6px 12px; font-size:12px; font-weight:600; cursor:pointer; }}
  .warn {{ background:var(--warn-bg); border:1px solid var(--warn-border); color:var(--warn-text); padding:8px 12px; border-radius:8px; font-size:12px; margin-bottom:16px; font-weight:600; }}
  .grid {{ display:grid; grid-template-columns:repeat(6, 1fr); gap:10px; }}
  .kpi {{ background:var(--card); border:1px solid var(--border); border-radius:8px; padding:10px 12px; }}
  .kpi .lbl {{ font-size:10px; text-transform:uppercase; color:var(--muted); }}
  .kpi .val {{ font-size:16.5px; font-weight:700; font-family:monospace; margin-top:3px; }}
  .card {{ background:var(--card); border:1px solid var(--border); border-radius:10px; padding:14px; }}
  table {{ width:100%; border-collapse:collapse; font-size:12px; font-family:monospace; }}
  th, td {{ padding:6px 8px; border-bottom:1px solid var(--border); text-align:right; }}
  th:first-child, td:first-child {{ text-align:left; }}
  th {{ color:var(--muted); background:var(--thead); }}
  .pos {{ color:var(--pos); }}
  .neg {{ color:var(--neg); }}
  .muted {{ color:var(--muted); }}
  .eq-stroke {{ stroke: var(--accent); }}
  @media (max-width: 860px) {{ .grid {{ grid-template-columns:repeat(2, 1fr); }} }}
  @media print {{
    .no-print {{ display:none !important; }}
    body {{ background:#fff !important; color:#0f172a !important; }}
    .kpi, .card {{ background:#f8fafc !important; border-color:#cbd5e1 !important; }}
  }}
</style>
<script>{inline_script}</script>
</head>
<body>
<div class="wrap">
  <div class="hdr">
    <div>
      <h1>QuantLab Tearsheet · {title}</h1>
      <div class="sub">Run ID: {id} · Runtime: {lang} · Dataset: {ds} · Strategy SHA: {sha} · Created: {created}</div>
    </div>
    <div class="no-print" style="display:flex;gap:8px;">
      <button id="btn-toggle-theme" type="button" class="btn">Toggle Light / Dark</button>
      <button id="btn-print-report" type="button" class="btn">Print / Save PDF</button>
    </div>
  </div>
  {prov_banner}
  <div class="grid">
    <div class="kpi"><div class="lbl">Total Return</div><div class="val {ret_cls}">{ret:+.2}%</div></div>
    <div class="kpi"><div class="lbl">CAGR</div><div class="val">{cagr:+.2}%</div></div>
    <div class="kpi"><div class="lbl">Sharpe / Sortino</div><div class="val">{sharpe:.2} / {sortino:.2}</div></div>
    <div class="kpi"><div class="lbl">Max Drawdown</div><div class="val neg">-{dd:.2}%</div></div>
    <div class="kpi"><div class="lbl">Alpha / Beta</div><div class="val">{alpha:+.2}% / {beta:.2}</div></div>
    <div class="kpi"><div class="lbl">Win Rate / PF</div><div class="val">{wr:.1}% / {pf:.2}</div></div>
    <div class="kpi"><div class="lbl">Final Equity</div><div class="val">${eq:.2}</div></div>
    <div class="kpi"><div class="lbl">Info Ratio / Calmar</div><div class="val">{ir:.2} / {calmar:.2}</div></div>
    <div class="kpi"><div class="lbl">VaR 95% / CVaR</div><div class="val">{var95:+.2}% / {cvar95:+.2}%</div></div>
    <div class="kpi"><div class="lbl">Expectancy / Payoff</div><div class="val">${exp:+.2} / {payoff:.2}</div></div>
    <div class="kpi"><div class="lbl">Engine Latency P50/P99</div><div class="val pos">{p50:.1} / {p99:.1} μs</div></div>
    <div class="kpi"><div class="lbl">Throughput</div><div class="val">{eps:.0} evt/s</div></div>
  </div>

  <h2>Equity Curve</h2>
  <div class="card">{svg_equity}</div>

  <h2>Monthly Returns (%)</h2>
  <div class="card">
    <table>
      <thead><tr><th>Year</th><th>Jan</th><th>Feb</th><th>Mar</th><th>Apr</th><th>May</th><th>Jun</th><th>Jul</th><th>Aug</th><th>Sep</th><th>Oct</th><th>Nov</th><th>Dec</th><th>YTD</th></tr></thead>
      <tbody>{monthly_rows}</tbody>
    </table>
  </div>

  <h2>Closed Round-Trip Trades (Top 60 of {closed})</h2>
  <div class="card">
    <table>
      <thead><tr><th>Symbol</th><th>Dir</th><th>Qty</th><th>Entry</th><th>Exit</th><th>Net PnL</th><th>Return</th></tr></thead>
      <tbody>{trades_rows}</tbody>
    </table>
  </div>
  {algo_section}
  {greeks_section}
  {equity_attr_section}
</div>
</body>
</html>"#,
        algo_section = algo_section,
        greeks_section = greeks_section,
        equity_attr_section = equity_attr_section,
        inline_script = REPORT_INLINE_SCRIPT,
        title = html_escape(&rec.project_name),
        id = html_escape(&rec.id),
        lang = rec.language.as_str().to_uppercase(),
        ds = html_escape(&rec.dataset_name),
        sha = html_escape(&short_sha),
        created = html_escape(&rec.created_at),
        ret_cls = if m.total_return_pct >= 0.0 {
            "pos"
        } else {
            "neg"
        },
        ret = m.total_return_pct,
        cagr = m.cagr_pct,
        sharpe = m.sharpe_ratio,
        sortino = m.sortino_ratio,
        dd = m.max_drawdown_pct,
        alpha = m.alpha_pct,
        beta = m.beta,
        wr = m.win_rate_pct,
        pf = m.profit_factor,
        eq = m.final_equity,
        ir = m.information_ratio,
        calmar = m.calmar_ratio,
        var95 = m.var_95_pct,
        cvar95 = m.cvar_95_pct,
        exp = m.expectancy,
        payoff = m.payoff_ratio,
        p50 = l.p50_us,
        p99 = l.p99_us,
        eps = l.events_per_sec,
        closed = m.closed_trades,
    )
}

fn render_equity_svg(points: &[quantlab_core::EquityPoint]) -> String {
    if points.len() < 2 {
        return "<div class=\"muted\">Insufficient points</div>".into();
    }
    let w = 1040.0;
    let h = 210.0;
    let min_eq = points
        .iter()
        .map(|p| p.equity)
        .fold(f64::INFINITY, f64::min);
    let max_eq = points
        .iter()
        .map(|p| p.equity)
        .fold(f64::NEG_INFINITY, f64::max);
    let span = (max_eq - min_eq).max(1.0);

    let mut path = String::new();
    for (i, p) in points.iter().enumerate() {
        let x = (i as f64 / (points.len() - 1) as f64) * w;
        let y = h - ((p.equity - min_eq) / span) * (h - 20.0) - 10.0;
        if i == 0 {
            path.push_str(&format!("M {x:.1} {y:.1}"));
        } else {
            path.push_str(&format!(" L {x:.1} {y:.1}"));
        }
    }
    format!(
        r##"<svg viewBox="0 0 {w} {h}" width="100%" height="210"><path class="eq-stroke" d="{path}" fill="none" stroke-width="2.2"/></svg>"##
    )
}

pub fn html_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

#[cfg(test)]
mod tests {
    use super::*;
    use quantlab_core::{
        BacktestMetrics, DataProvenance, EquityPoint, ExecutionConfig, LatencyReport,
        RoundTripTrade, StrategyLanguage,
    };
    use std::collections::HashMap;

    #[test]
    fn html_report_escapes_xss_payloads_and_avoids_inline_event_attributes() {
        let rec = BacktestRunRecord {
            id: "bt-<script>alert('id')</script>".into(),
            project_id: "xss-proj".into(),
            project_name: "Alpha <img src=x onerror=\"alert(1)\"> & 'Beta'".into(),
            language: StrategyLanguage::Rhai,
            strategy_hash: "deadbeef123456".into(),
            dataset_name: "ds-\"><svg onload=alert(2)>".into(),
            dataset_hash: "cafebabe".into(),
            provenance: DataProvenance::Synthetic,
            status: crate::backtest::BacktestStatus::Completed,
            error: None,
            parameters: HashMap::new(),
            execution: ExecutionConfig::default(),
            created_at: "2026-12-28T00:00:00Z".into(),
            metrics: BacktestMetrics {
                initial_cash: 100_000.0,
                final_equity: 105_000.0,
                total_return_pct: 5.0,
                closed_trades: 1,
                ..BacktestMetrics::default()
            },
            latency: LatencyReport {
                sample_count: 10,
                total_elapsed_ms: 1.0,
                events_per_sec: 10_000.0,
                min_us: 1.0,
                mean_us: 2.0,
                p50_us: 2.0,
                p95_us: 4.0,
                p99_us: 5.0,
                p999_us: 6.0,
                max_us: 7.0,
                sub_ms_pct: 100.0,
                buckets: Vec::new(),
                ..LatencyReport::default()
            },
            equity_curve: vec![
                EquityPoint {
                    ts_ns: 1_000,
                    equity: 100_000.0,
                    cash: 100_000.0,
                    drawdown_pct: 0.0,
                    benchmark: None,
                },
                EquityPoint {
                    ts_ns: 2_000,
                    equity: 105_000.0,
                    cash: 105_000.0,
                    drawdown_pct: 0.0,
                    benchmark: None,
                },
            ],
            chart_bars: Vec::new(),
            orders: Vec::new(),
            fills: Vec::new(),
            round_trips: vec![RoundTripTrade {
                symbol: "<script>evil()</script>".into(),
                direction: "Long\" onclick=\"evil()".into(),
                entry_ts_ns: 1_000,
                exit_ts_ns: 2_000,
                duration_secs: 1.0,
                quantity: 1.0,
                entry_price: 100.0,
                exit_price: 105.0,
                gross_pnl: 5.0,
                net_pnl: 5.0,
                return_pct: 5.0,
                fees: 0.0,
            }],
            monthly_returns: Vec::new(),
            rolling_metrics: Vec::new(),
            logs: Vec::new(),
            plots: Vec::new(),
            algo_orders: Vec::new(),
            ipc_round_trips: 0,
            dirty_object_store_keys: Vec::new(),
        };

        let html = render_backtest_html_report(&rec);
        assert!(!html.contains("<script>alert"));
        assert!(!html.contains("<script>evil"));
        assert!(!html.contains("<img src=x"));
        assert!(!html.contains("<svg onload="));
        assert!(!html.contains("onclick=\""));
        assert!(html.contains("&lt;script&gt;evil()&lt;/script&gt;"));
        assert!(html.contains("Long&quot; onclick=&quot;evil()"));
        assert!(html.contains("PROVENANCE: SYNTHETIC SIMULATION DATA"));
    }
}
