// RSI Mean Reversion with ATR Volatility Regime Filter & Stop — Dynamic Rhai Strategy

fn initialize(ctx) {
    let sym = ctx.param_symbol("symbol", "SPY");
    let period = ctx.param_int("rsi_period", 14);
    let atr_period = ctx.param_int("atr_period", 14);

    ctx.state_set("symbol", sym);
    ctx.state_set("oversold", ctx.param_float("oversold", 32.0));
    ctx.state_set("overbought", ctx.param_float("overbought", 68.0));
    ctx.state_set("max_hold", ctx.param_int("max_hold_bars", 20));
    ctx.state_set("allocation", ctx.param_float("allocation", 0.90));
    ctx.state_set("max_atr_pct", ctx.param_float("max_atr_pct", 0.045));
    ctx.state_set("atr_stop_mult", ctx.param_float("atr_stop_mult", 2.5));
    ctx.state_set("rsi_key", ctx.rsi(sym, period));
    ctx.state_set("atr_key", ctx.atr(sym, atr_period));
    ctx.state_set("held_bars", 0);
    ctx.state_set("stop_price", 0.0);

    ctx.log("Initialized RSI(" + period + ") + ATR(" + atr_period + ") Mean Reversion on " + sym);
}

fn on_bar(ctx, bar) {
    let sym = ctx.state_str("symbol");
    if bar.symbol != sym || bar.close <= 0.0 {
        return;
    }

    let rsi_k = ctx.state_str("rsi_key");
    let atr_k = ctx.state_str("atr_key");
    if !ctx.ind_ready(rsi_k) || !ctx.ind_ready(atr_k) {
        return;
    }

    let rsi = ctx.ind_value(rsi_k);
    let atr = ctx.ind_value(atr_k);
    let atr_pct = atr / bar.close;
    ctx.plot("RSI", "RSI", rsi);
    ctx.plot("Volatility", "ATR", atr);

    let invested = ctx.is_invested(sym);
    let oversold = ctx.state_float("oversold", 32.0);
    let overbought = ctx.state_float("overbought", 68.0);
    let max_hold = ctx.state_int("max_hold", 20);
    let alloc = ctx.state_float("allocation", 0.90);
    let max_atr_pct = ctx.state_float("max_atr_pct", 0.045);
    let atr_stop_mult = ctx.state_float("atr_stop_mult", 2.5);

    if !invested {
        ctx.state_set("held_bars", 0);
        // Only enter mean-reversion longs when ATR/Price regime is below panic crash threshold
        if rsi < oversold && atr_pct <= max_atr_pct {
            ctx.set_holdings(sym, alloc, "rsi-atr-entry");
            ctx.state_set("stop_price", bar.close - atr_stop_mult * atr);
        }
        return;
    }

    let held = ctx.state_int("held_bars", 0) + 1;
    ctx.state_set("held_bars", held);
    let stop_px = ctx.state_float("stop_price", 0.0);

    if rsi > overbought || held >= max_hold || (stop_px > 0.0 && bar.close <= stop_px) {
        ctx.liquidate(sym);
        ctx.state_set("held_bars", 0);
        ctx.state_set("stop_price", 0.0);
    }
}
