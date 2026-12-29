// VPIN-Aware VWAP Execution Strategy (QuantLab v3.2.0 Rhai Template)
// Demonstrates parent-to-child VWAP slicing with microstructure tilt and TCA tracking.

fn initialize(ctx) {
    let sym = ctx.param_symbol("symbol", "BTCUSDT");
    ctx.state_set("symbol", sym);
    ctx.state_set("submitted", 0);
    ctx.log("Initialized VPIN-Aware VWAP Execution template for " + sym);
}

fn on_tick(ctx, tick) {
    let sym = ctx.state_str("symbol");
    if tick.symbol != sym {
        return;
    }
    if ctx.state_int("submitted", 0) == 1 {
        return;
    }
    let vpin = ctx.vpin(sym);
    ctx.plot("Microstructure", "VPIN", vpin);
    let target_qty = ctx.param_float("target_qty", 1.0);
    let dur = ctx.param_int("duration_secs", 120);
    let buckets = ctx.param_int("bucket_count", 6);
    let tilt = ctx.param_int("microstructure_tilt", 1) != 0;
    ctx.vwap_order(sym, target_qty, dur, buckets, tilt);
    ctx.state_set("submitted", 1);
    ctx.log("Submitted VWAP parent order qty=" + target_qty.to_string() + " buckets=" + buckets.to_string());
}

fn on_order_event(ctx, order) {
    if order.status == "filled" || order.status == "partially_filled" {
        ctx.log("Child fill " + order.id + " qty=" + order.filled_qty.to_string() + " px=" + order.avg_fill_price.to_string());
    }
}
