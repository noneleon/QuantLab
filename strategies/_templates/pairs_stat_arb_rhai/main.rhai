// Multi-Symbol Statistical Arbitrage (Pairs Spread Z-Score) — Dynamic Rhai Strategy
// Demonstrates multi-asset portfolio rebalancing (`ctx.rebalance`), Z-Score, and 5-minute Consolidators.

fn initialize(ctx) {
    let a = ctx.param_str("leg_a", "SPY");
    let b = ctx.param_str("leg_b", "QQQ");
    let win = ctx.param_int("z_window", 40);

    ctx.state_set("a", a);
    ctx.state_set("b", b);
    ctx.state_set("entry_z", ctx.param_float("entry_z", 1.8));
    ctx.state_set("exit_z", ctx.param_float("exit_z", 0.35));
    ctx.state_set("gross", ctx.param_float("gross_weight", 0.90));
    ctx.state_set("za", ctx.zscore(a, win));
    ctx.state_set("zb", ctx.zscore(b, win));
    ctx.state_set("regime", 0);

    // Consolidate 1m bars into 5m bars for macro trend telemetry
    ctx.consolidate(a, 300);
    ctx.log("Initialized Pairs StatArb: " + a + " vs " + b + " (window=" + win + ")");
}

fn on_bar(ctx, bar) {
    let a = ctx.state_str("a");
    let b = ctx.state_str("b");
    if bar.symbol != b {
        return;
    }

    let za_k = ctx.state_str("za");
    let zb_k = ctx.state_str("zb");
    if !ctx.ind_ready(za_k) || !ctx.ind_ready(zb_k) {
        return;
    }

    let spread_z = ctx.ind_value(za_k) - ctx.ind_value(zb_k);
    ctx.plot("Spread Z-Score", "Z(A) - Z(B)", spread_z);

    let entry_z = ctx.state_float("entry_z", 1.8);
    let exit_z = ctx.state_float("exit_z", 0.35);
    let half = ctx.state_float("gross", 0.90) * 0.5;
    let regime = ctx.state_int("regime", 0);

    if spread_z > entry_z && regime != -1 {
        // Leg A rich vs Leg B -> Short A, Long B
        let weights = #{};
        weights[a] = -half;
        weights[b] = half;
        ctx.rebalance(weights);
        ctx.state_set("regime", -1);
    } else if spread_z < -entry_z && regime != 1 {
        // Leg A cheap vs Leg B -> Long A, Short B
        let weights = #{};
        weights[a] = half;
        weights[b] = -half;
        ctx.rebalance(weights);
        ctx.state_set("regime", 1);
    } else if regime != 0 && spread_z.abs() < exit_z {
        ctx.liquidate();
        ctx.state_set("regime", 0);
    }
}

fn on_consolidated_bar(ctx, period_secs, bar) {
    ctx.plot("Consolidated 5m", bar.symbol + " 5m Close", bar.close);
}
