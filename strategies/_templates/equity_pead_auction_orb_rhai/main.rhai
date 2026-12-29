fn initialize(ctx) {
    ctx.set_calendar("nyse");
    let sym = ctx.param_str("symbol", "AAPL");
    let lb = ctx.param_int("lookback", 15);
    ctx.sma(sym, lb);
    ctx.rsi(sym, lb);
    ctx.state_set("trades", 0);
}

fn on_bar(ctx, bar) {
    let sym = ctx.param_str("symbol", "AAPL");
    if bar.symbol != sym {
        return;
    }
    let lb = ctx.param_int("lookback", 15);
    let avoid_days = ctx.param_int("max_days_avoid_earnings", 2);
    let tw = ctx.param_float("target_weight", 0.50);

    let d_earn = ctx.days_to_earnings(sym);
    if d_earn >= 0 && d_earn <= avoid_days {
        if ctx.is_invested(sym) {
            ctx.liquidate(sym);
        }
        return;
    }

    let sma_k = "SMA_" + sym + "_" + lb.to_string();
    if !ctx.ind_ready(sma_k) {
        return;
    }
    let sma_v = ctx.ind_value(sma_k);
    let pos = ctx.position_qty(sym);

    if bar.close > sma_v && pos <= 0.0 {
        let alphas = #{
            "AAPL": (bar.close - sma_v) / sma_v,
            "MSFT": 0.0,
            "SPY": 0.0
        };
        let w = ctx.optimize_equity_basket(alphas, "long_only", 1.0);
        let alloc = if w.contains(sym) { w[sym] } else { tw };
        if alloc > tw {
            alloc = tw;
        }
        let target_qty = ((ctx.equity() * alloc) / bar.close).floor();
        if target_qty >= 1.0 {
            ctx.market_on_open(sym, target_qty);
            ctx.state_set("trades", ctx.state_get("trades") + 1);
        }
    } else if bar.close < sma_v && pos > 0.0 {
        ctx.market_on_close(sym, -pos);
    }
}
