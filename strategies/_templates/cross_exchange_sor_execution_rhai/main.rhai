// Cross-Exchange Smart Order Router (SOR) Execution — Dynamic Rhai Strategy
// Demonstrates QuantLab v3.5 fee- and L2-depth-aware routing (`ctx.smart_buy`,
// `ctx.smart_sell`, `ctx.smart_limit_order`) and queue-preserving `ctx.amend_order`.
// Runs cleanly on both multi-dataset `@ALIAS` / `MultiVenueAdapter` sessions and
// single-venue datasets.

fn initialize(ctx) {
    let sym = ctx.param_symbol("symbol", "BTCUSDT");
    let qty = ctx.param_float("trade_qty", 0.05);
    let interval = ctx.param_int("entry_interval_ticks", 25);
    let hold = ctx.param_int("hold_ticks", 20);
    let offset_bps = ctx.param_float("limit_offset_bps", 15.0);

    ctx.state_set("sym", sym);
    ctx.state_set("qty", qty);
    ctx.state_set("interval", interval);
    ctx.state_set("hold", hold);
    ctx.state_set("offset_bps", offset_bps);
    ctx.state_set("ticks", 0);
    ctx.state_set("entry_tick", 0);
    ctx.state_set("in_position", 0);
    ctx.state_set("resting_id", "");

    ctx.log("Initialized Cross-Exchange SOR template for " + sym);
}

fn on_tick(ctx, tick) {
    let price = tick.price;
    if price <= 0.0 {
        return;
    }
    let sym = ctx.state_str("sym");
    let t = ctx.state_int("ticks", 0) + 1;
    ctx.state_set("ticks", t);

    let interval = ctx.state_int("interval", 25);
    let hold = ctx.state_int("hold", 20);
    let qty = ctx.state_float("qty", 0.05);
    let offset_bps = ctx.state_float("limit_offset_bps", 15.0);
    let in_pos = ctx.state_int("in_position", 0) == 1;
    let resting_id = ctx.state_str("resting_id");

    // Demonstrate queue-preserving amend on any open resting limit quote.
    if resting_id != "" && (t % 10 == 0) {
        let tightened = price * (1.0 - (offset_bps * 0.5) / 10000.0);
        ctx.amend_order(resting_id, tightened, qty);
        ctx.state_set("resting_id", "");
    }

    if !in_pos && (t % interval == 0) {
        ctx.smart_buy(sym, qty);
        ctx.state_set("in_position", 1);
        ctx.state_set("entry_tick", t);
        ctx.log("SOR smart_buy submitted at ref " + price.to_string());
    } else if in_pos && (t - ctx.state_int("entry_tick", 0) >= hold) {
        ctx.smart_sell(sym, qty);
        ctx.state_set("in_position", 0);
        ctx.log("SOR smart_sell submitted at ref " + price.to_string());
    }
}

fn on_bar(ctx, bar) {
    let fake_tick = #{ symbol: bar.symbol, price: bar.close, bid: bar.close, ask: bar.close, ts_ns: bar.ts_ns };
    on_tick(ctx, fake_tick);
}

fn on_order_event(ctx, order) {
    if order.status == "Accepted" && order.limit_price != () {
        ctx.state_set("resting_id", order.id);
    } else if order.status == "Filled" || order.status == "Cancelled" {
        if order.id == ctx.state_str("resting_id") {
            ctx.state_set("resting_id", "");
        }
    }
}
