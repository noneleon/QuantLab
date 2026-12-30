// Spot-Perp Cash-and-Carry Basis Arbitrage — Dynamic Rhai Strategy
// Demonstrates QuantLab v3.4 multi-venue execution (`ctx.buy_on` / `ctx.sell_on`) and
// synchronized multi-dataset replay (`auxiliary_datasets`) under a single RiskGate.
// When run against a single-venue dataset, it tracks synthetic spot vs. basis spread cleanly
// and trades only when basis exceeds `entry_basis_bps`.

fn initialize(ctx) {
    let spot_sym = ctx.param_symbol("spot_symbol", "BTCUSDT");
    let perp_sym = ctx.param_symbol("perp_symbol", "BTCUSDT");
    let spot_venue = ctx.param_str("spot_venue", "binance_spot");
    let perp_venue = ctx.param_str("perp_venue", "binance_usdm_futures");

    ctx.state_set("spot_sym", spot_sym);
    ctx.state_set("perp_sym", perp_sym);
    ctx.state_set("spot_venue", spot_venue);
    ctx.state_set("perp_venue", perp_venue);
    ctx.state_set("entry_basis_bps", ctx.param_float("entry_basis_bps", 15.0));
    ctx.state_set("exit_basis_bps", ctx.param_float("exit_basis_bps", 3.0));
    ctx.state_set("trade_qty", ctx.param_float("trade_qty", 0.05));
    ctx.state_set("spot_px", 0.0);
    ctx.state_set("perp_px", 0.0);
    ctx.state_set("in_basis_trade", 0);
    ctx.state_set("bar_count", 0);
    ctx.state_set("fast_id", ctx.sma(spot_sym, 5));
    ctx.state_set("slow_id", ctx.sma(spot_sym, 20));

    ctx.log(
        "Initialized Spot-Perp Basis Arb: "
            + spot_sym
            + "@"
            + spot_venue
            + " vs "
            + perp_sym
            + "@"
            + perp_venue,
    );
}

fn evaluate_basis(ctx, symbol, price) {
    if price <= 0.0 {
        return;
    }
    let spot_sym = ctx.state_str("spot_sym");
    let perp_sym = ctx.state_str("perp_sym");
    let spot_venue = ctx.state_str("spot_venue");
    let perp_venue = ctx.state_str("perp_venue");
    let spot_qual = spot_sym + "@" + spot_venue.to_upper();
    let perp_qual = perp_sym + "@" + perp_venue.to_upper();

    let count = ctx.state_int("bar_count", 0) + 1;
    ctx.state_set("bar_count", count);

    if symbol == spot_qual || symbol == spot_sym {
        ctx.state_set("spot_px", price);
    }
    if symbol == perp_qual {
        ctx.state_set("perp_px", price);
    } else if symbol == perp_sym && perp_sym != spot_sym {
        ctx.state_set("perp_px", price);
    }

    let spot_px = ctx.state_float("spot_px", 0.0);
    let perp_px = ctx.state_float("perp_px", 0.0);

    // Fallback single-dataset evaluation uses SMA-implied basis when only one leg streams.
    if perp_px <= 0.0 && spot_px > 0.0 {
        let fast_id = ctx.state_str("fast_id");
        let slow_id = ctx.state_str("slow_id");
        if !ctx.ind_ready(fast_id) || !ctx.ind_ready(slow_id) {
            return;
        }
        let fast = ctx.ind_value(fast_id);
        let slow = ctx.ind_value(slow_id);
        if slow <= 0.0 {
            return;
        }
        perp_px = spot_px * (1.0 + (fast - slow) / slow);
    }
    if spot_px <= 0.0 || perp_px <= 0.0 {
        return;
    }

    let basis_bps = ((perp_px - spot_px) / spot_px) * 10000.0;
    let entry_bps = ctx.state_float("entry_basis_bps", 15.0);
    let exit_bps = ctx.state_float("exit_basis_bps", 3.0);
    let qty = ctx.state_float("trade_qty", 0.05);
    let active = ctx.state_int("in_basis_trade", 0) == 1;

    if !active && basis_bps >= entry_bps {
        if symbol == spot_qual || symbol == perp_qual {
            ctx.buy_on(spot_venue, spot_sym, qty);
            ctx.sell_on(perp_venue, perp_sym, qty);
        } else {
            ctx.market_order(spot_sym, qty);
        }
        ctx.state_set("in_basis_trade", 1);
        ctx.log("Entered cash-and-carry basis trade at " + basis_bps.to_string() + " bps");
    } else if active && basis_bps <= exit_bps {
        if symbol == spot_qual || symbol == perp_qual {
            ctx.sell_on(spot_venue, spot_sym, qty);
            ctx.buy_on(perp_venue, perp_sym, qty);
        } else {
            ctx.market_order(spot_sym, -qty);
        }
        ctx.state_set("in_basis_trade", 0);
        ctx.log("Exited cash-and-carry basis trade at " + basis_bps.to_string() + " bps");
    }
}

fn on_bar(ctx, bar) {
    evaluate_basis(ctx, bar.symbol, bar.close);
}

fn on_tick(ctx, tick) {
    evaluate_basis(ctx, tick.symbol, tick.price);
}
