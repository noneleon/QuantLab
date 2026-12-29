// Millisecond Tick OrderBook Imbalance & Micro-EMA Momentum (Rhai)
// Runs directly on 50ms tick streams to exercise sub-millisecond Rust engine latency.

fn initialize(ctx) {
    let sym = ctx.param_symbol("symbol", "BTCUSDT");
    let fast = ctx.param_int("fast_ticks", 20);
    let slow = ctx.param_int("slow_ticks", 80);

    ctx.state_set("symbol", sym);
    ctx.state_set("fast_k", ctx.ema(sym, fast));
    ctx.state_set("slow_k", ctx.ema(sym, slow));
    ctx.state_set("imb_thresh", ctx.param_float("imbalance_threshold", 0.18));
    ctx.state_set("order_qty", ctx.param_float("order_qty", 0.25));
    ctx.state_set("cooldown", ctx.param_int("cooldown_ticks", 30));
    ctx.state_set("ticks_since_trade", 9999);
    ctx.state_set("tick_count", 0);
    ctx.state_set("inflight_until_tick", 0);

    ctx.log("Initialized HFT Tick Microstructure on " + sym);
}

fn on_tick(ctx, tick) {
    let sym = ctx.state_str("symbol");
    if tick.symbol != sym || tick.price <= 0.0 {
        return;
    }

    let count = ctx.state_int("tick_count", 0) + 1;
    ctx.state_set("tick_count", count);
    let since = ctx.state_int("ticks_since_trade", 9999) + 1;
    ctx.state_set("ticks_since_trade", since);

    let fast_k = ctx.state_str("fast_k");
    let slow_k = ctx.state_str("slow_k");
    if !ctx.ind_ready(slow_k) {
        return;
    }

    let denom = tick.bid_size + tick.ask_size;
    let imbalance = if denom > 0.0 {
        (tick.bid_size - tick.ask_size) / denom
    } else {
        0.0
    };

    let fast = ctx.ind_value(fast_k);
    let slow = ctx.ind_value(slow_k);

    if count % 200 == 0 {
        ctx.plot("Microstructure", "Book Imbalance", imbalance);
        ctx.plot("Microstructure", "Spread (bps)", (tick.spread / tick.price) * 10000.0);
    }

    let cooldown = ctx.state_int("cooldown", 30);
    let inflight_until = ctx.state_int("inflight_until_tick", 0);
    if since < cooldown || count < inflight_until {
        return;
    }

    let thresh = ctx.state_float("imb_thresh", 0.18);
    let qty_size = ctx.state_float("order_qty", 0.25);
    let pos = ctx.position_qty(sym);

    if fast > slow && imbalance > thresh && pos <= 0.0 {
        let buy_qty = qty_size - pos;
        ctx.market_order(sym, buy_qty);
        ctx.state_set("ticks_since_trade", 0);
        ctx.state_set("inflight_until_tick", count + 100);
    } else if fast < slow && imbalance < -thresh && pos >= 0.0 {
        let sell_qty = qty_size + pos;
        ctx.market_order(sym, -sell_qty);
        ctx.state_set("ticks_since_trade", 0);
        ctx.state_set("inflight_until_tick", count + 100);
    }
}

fn on_order_event(ctx, order) {
    if order.status == "filled" || order.status == "cancelled" || order.status == "rejected" {
        ctx.state_set("inflight_until_tick", 0);
    }
}
