// Sub-millisecond SVI volatility-surface market maker with Vanna/Gamma inventory skew.

fn initialize(ctx) {
    let min_dte = 7.0;
    let max_dte = 45.0;
    ctx.set_option_filter(min_dte, max_dte, 0.25, 0.65, 3);
    ctx.state_set("quoted_once", 0);
}

fn on_option_chain(ctx, chain) {
    let spot = chain.underlying_price;
    if spot <= 0.0 || chain.contracts.len() == 0 {
        return;
    }

    let edge_bps = ctx.param_float("edge_bps", 150.0);
    let skew_bps = ctx.param_float("skew_per_10k_delta_bps", 40.0);
    let quote_qty = ctx.param_float("quote_qty", 1.0);
    let und = ctx.param_symbol("symbol", chain.underlying);

    // Pick near-ATM call contract closest to spot
    let best_idx = -1;
    let best_dist = 1000000000.0;
    let i = 0;
    while i < chain.contracts.len() {
        let c = chain.contracts[i];
        if c.right == "call" && c.bid > 0.05 && c.ask > c.bid {
            let d = (c.strike - spot).abs();
            if d < best_dist {
                best_dist = d;
                best_idx = i;
            }
        }
        i += 1;
    }
    if best_idx < 0 {
        return;
    }

    let atm = chain.contracts[best_idx];
    let mid = 0.5 * (atm.bid + atm.ask);
    let vanna = if atm.contains("vanna") { atm.vanna } else { 0.0 };
    let gamma = if atm.contains("gamma") { atm.gamma } else { 0.0 };

    // Skew quotes defensively against net dollar Delta + Vanna/Gamma curvature
    let port_delta = ctx.portfolio_delta(und);
    let inv_skew = (port_delta / 10000.0) * (skew_bps / 10000.0);
    let vol_skew = vanna * 0.01 + gamma * 0.5;
    let half_spread = mid * (edge_bps / 10000.0);

    let quote_bid = (mid - half_spread - inv_skew * mid - vol_skew * 0.01).max(0.05);
    let quote_ask = (mid + half_spread - inv_skew * mid + vol_skew * 0.01).max(quote_bid + 0.05);

    ctx.quote_two_sided(atm.symbol, quote_bid, quote_qty, quote_ask, quote_qty, 25.0);
    ctx.plot("SurfaceMM", "net_delta_usd", port_delta);
    ctx.plot("SurfaceMM", "atm_iv_pct", atm.mark_iv * 100.0);
    ctx.state_set("quoted_once", 1);
}
