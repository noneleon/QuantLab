// Multi-Symbol Statistical Arbitrage (Log-Price Spread OLS Z-Score) — Dynamic Rhai Strategy
// Demonstrates timestamp-synchronized multi-asset pairing, rolling OLS hedge ratio beta,
// portfolio rebalancing (`ctx.rebalance`), scheduled checks (`ctx.schedule_every`), and 5m Consolidators.

fn initialize(ctx) {
    let a = ctx.param_symbol("leg_a", "SPY");
    let b = ctx.param_symbol("leg_b", "QQQ");
    let win = ctx.param_int("z_window", 40);
    if win < 5 {
        win = 5;
    }

    ctx.state_set("a", a);
    ctx.state_set("b", b);
    ctx.state_set("win", win);
    ctx.state_set("entry_z", ctx.param_float("entry_z", 1.8));
    ctx.state_set("exit_z", ctx.param_float("exit_z", 0.35));
    ctx.state_set("gross", ctx.param_float("gross_weight", 0.90));
    ctx.state_set("ts_a", -1);
    ctx.state_set("ts_b", -2);
    ctx.state_set("px_a", 0.0);
    ctx.state_set("px_b", 0.0);
    ctx.state_set("last_eval_ts", -1);
    ctx.state_set("pair_bars", 0);
    ctx.state_set("hist_a", []);
    ctx.state_set("hist_b", []);
    ctx.state_set("last_beta", 1.0);
    ctx.state_set("last_z", 0.0);
    ctx.state_set("regime", 0);

    // Consolidate 1m bars into 5m bars and run hourly pair health checks
    ctx.consolidate(a, 300);
    ctx.schedule_every(60, "pair_health_check");
    ctx.log("Initialized Pairs StatArb: " + a + " vs " + b + " (window=" + win + ")");
}

fn on_bar(ctx, bar) {
    let a = ctx.state_str("a");
    let b = ctx.state_str("b");
    if bar.close <= 0.0 {
        return;
    }

    if bar.symbol == a {
        ctx.state_set("ts_a", bar.ts_ns);
        ctx.state_set("px_a", bar.close);
    } else if bar.symbol == b {
        ctx.state_set("ts_b", bar.ts_ns);
        ctx.state_set("px_b", bar.close);
    } else {
        return;
    }

    // Only evaluate spread when BOTH legs have updated at the exact same bar timestamp,
    // preventing stale (t vs t-1) pairing regardless of alphabetical symbol ordering.
    let ts_a = ctx.state_int("ts_a", -1);
    let ts_b = ctx.state_int("ts_b", -2);
    let last_eval_ts = ctx.state_int("last_eval_ts", -1);
    if ts_a <= 0 || ts_a != ts_b || ts_a == last_eval_ts {
        return;
    }
    ctx.state_set("last_eval_ts", ts_a);

    let px_a = ctx.state_float("px_a", 0.0);
    let px_b = ctx.state_float("px_b", 0.0);
    if px_a <= 0.0 || px_b <= 0.0 {
        return;
    }

    let la = px_a.ln();
    let lb = px_b.ln();
    let win = ctx.state_int("win", 40);
    let count = ctx.state_int("pair_bars", 0);
    let hist_a = ctx.state_get("hist_a");
    let hist_b = ctx.state_get("hist_b");

    if hist_a.len() < win {
        hist_a.push(la);
        hist_b.push(lb);
    } else {
        let slot = count % win;
        hist_a[slot] = la;
        hist_b[slot] = lb;
    }
    ctx.state_set("hist_a", hist_a);
    ctx.state_set("hist_b", hist_b);
    ctx.state_set("pair_bars", count + 1);

    if hist_a.len() < win {
        return;
    }

    // Rolling OLS hedge ratio beta on log prices: ln(P_A) = alpha + beta * ln(P_B) + eps
    let n_f = win.to_float();
    let sum_a = 0.0;
    let sum_b = 0.0;
    for i in 0..win {
        sum_a += hist_a[i];
        sum_b += hist_b[i];
    }
    let mean_a = sum_a / n_f;
    let mean_b = sum_b / n_f;

    let cov_ab = 0.0;
    let var_b = 0.0;
    for i in 0..win {
        let da = hist_a[i] - mean_a;
        let db = hist_b[i] - mean_b;
        cov_ab += da * db;
        var_b += db * db;
    }

    let beta = if var_b > 0.000000000001 { cov_ab / var_b } else { 1.0 };
    if beta < 0.10 {
        beta = 0.10;
    }
    if beta > 5.0 {
        beta = 5.0;
    }

    let mean_s = mean_a - beta * mean_b;
    let sum_sq = 0.0;
    for i in 0..win {
        let ds = (hist_a[i] - beta * hist_b[i]) - mean_s;
        sum_sq += ds * ds;
    }
    let denom_n = if win > 1 { (win - 1).to_float() } else { 1.0 };
    let std_s = (sum_sq / denom_n).sqrt();
    if std_s <= 0.000000001 {
        return;
    }

    let curr_s = la - beta * lb;
    let spread_z = (curr_s - mean_s) / std_s;
    ctx.state_set("last_beta", beta);
    ctx.state_set("last_z", spread_z);
    ctx.plot("Spread Z-Score", "LogSpread Z", spread_z);

    let entry_z = ctx.state_float("entry_z", 1.8);
    let exit_z = ctx.state_float("exit_z", 0.35);
    let gross = ctx.state_float("gross", 0.90);
    let regime = ctx.state_int("regime", 0);

    // Beta-neutral dollar weights scaled to target gross exposure: |w_A| + |w_B| = gross
    let norm = 1.0 + beta;
    let w_a = gross / norm;
    let w_b = (gross * beta) / norm;

    if spread_z > entry_z && regime != -1 {
        // Spread rich -> Short Leg A, Long beta-weighted Leg B
        let weights = #{};
        weights[a] = -w_a;
        weights[b] = w_b;
        ctx.rebalance(weights);
        ctx.state_set("regime", -1);
    } else if spread_z < -entry_z && regime != 1 {
        // Spread cheap -> Long Leg A, Short beta-weighted Leg B
        let weights = #{};
        weights[a] = w_a;
        weights[b] = -w_b;
        ctx.rebalance(weights);
        ctx.state_set("regime", 1);
    } else if regime != 0 && spread_z.abs() < exit_z {
        ctx.liquidate();
        ctx.state_set("regime", 0);
    }
}

fn on_schedule(ctx, name) {
    if name == "pair_health_check" {
        let beta = ctx.state_float("last_beta", 1.0);
        ctx.plot("Hedge Ratio", "Rolling Beta", beta);
    }
}

fn on_consolidated_bar(ctx, period_secs, bar) {
    ctx.plot("Consolidated 5m", bar.symbol + " 5m Close", bar.close);
}
