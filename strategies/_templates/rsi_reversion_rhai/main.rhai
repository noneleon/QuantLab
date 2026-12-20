// RSI Mean Reversion with Volatility Filter — Dynamic Rhai Strategy

fn initialize(ctx) {
    let sym = ctx.param_str("symbol", "SPY");
    let period = ctx.param_int("rsi_period", 14);

    ctx.state_set("symbol", sym);
    ctx.state_set("oversold", ctx.param_float("oversold", 32.0));
    ctx.state_set("overbought", ctx.param_float("overbought", 68.0));
    ctx.state_set("max_hold", ctx.param_int("max_hold_bars", 20));
    ctx.state_set("allocation", ctx.param_float("allocation", 0.90));
    ctx.state_set("rsi_key", ctx.rsi(sym, period));
    ctx.state_set("atr_key", ctx.atr(sym, 14));
    ctx.state_set("held_bars", 0);

    ctx.log("Initialized RSI(" + period + ") Mean Reversion on " + sym);
}

fn on_bar(ctx, bar) {
    let sym = ctx.state_str("symbol");
    if bar.symbol != sym {
        return;
    }

    let rsi_k = ctx.state_str("rsi_key");
    if !ctx.ind_ready(rsi_k) {
        return;
    }

    let rsi = ctx.ind_value(rsi_k);
    let atr = ctx.ind_value(ctx.state_str("atr_key"));
    ctx.plot("RSI", "RSI", rsi);
    ctx.plot("Volatility", "ATR", atr);

    let invested = ctx.is_invested(sym);
    let oversold = ctx.state_float("oversold", 32.0);
    let overbought = ctx.state_float("overbought", 68.0);
    let max_hold = ctx.state_int("max_hold", 20);
    let alloc = ctx.state_float("allocation", 0.90);

    if !invested {
        if rsi < oversold {
            ctx.set_holdings(sym, alloc, "rsi-entry");
            ctx.state_set("held_bars", 0);
        }
        return;
    }

    let held = ctx.state_int("held_bars", 0) + 1;
    ctx.state_set("held_bars", held);

    if rsi > overbought || held >= max_hold {
        ctx.liquidate(sym);
        ctx.state_set("held_bars", 0);
    }
}
