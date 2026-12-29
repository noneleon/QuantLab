// Dual SMA Crossover — Dynamic Rhai Strategy (runs in-process in Rust at microsecond latency)

fn initialize(ctx) {
    let sym = ctx.param_symbol("symbol", "SPY");
    let fast = ctx.param_int("fast", 12);
    let slow = ctx.param_int("slow", 36);
    let alloc = ctx.param_float("allocation", 0.95);

    ctx.state_set("symbol", sym);
    ctx.state_set("allocation", alloc);
    ctx.state_set("fast_key", ctx.sma(sym, fast));
    ctx.state_set("slow_key", ctx.sma(sym, slow));
    ctx.state_set("bar_count", 0);

    ctx.log("Initialized Rhai SMA(" + fast + "/" + slow + ") on " + sym);
}

fn on_bar(ctx, bar) {
    let sym = ctx.state_str("symbol");
    if bar.symbol != sym {
        return;
    }

    let fast_k = ctx.state_str("fast_key");
    let slow_k = ctx.state_str("slow_key");
    if !ctx.ind_ready(slow_k) {
        return;
    }

    let fast = ctx.ind_value(fast_k);
    let slow = ctx.ind_value(slow_k);
    let count = ctx.state_int("bar_count", 0) + 1;
    ctx.state_set("bar_count", count);

    if count % 5 == 0 {
        ctx.plot("Moving Averages", "Fast SMA", fast);
        ctx.plot("Moving Averages", "Slow SMA", slow);
    }

    let qty = ctx.position_qty(sym);
    let alloc = ctx.state_float("allocation", 0.95);

    if fast > slow && qty <= 0.0 {
        ctx.set_holdings(sym, alloc, "golden-cross");
    } else if fast < slow && qty > 0.0 {
        ctx.liquidate(sym);
    }
}

fn on_order_event(ctx, order) {
    if order.status == "filled" {
        ctx.log("FILLED " + order.side + " " + order.symbol + " qty=" + order.filled_qty + " @ " + order.avg_fill_price);
    }
}
