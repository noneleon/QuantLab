// ONNX Microstructure Alpha (Rhai in-process Rust execution)
// Loads the bundled deterministic `alpha.onnx` model (input: [ofi_zscore, obi_l1, micro_div_bps])
// via Rust ONNX Runtime (`ort`) and executes sub-millisecond alpha scoring inside `on_tick`.

fn initialize(ctx) {
    let sym = ctx.param_symbol("symbol", "BTCUSDT");
    ctx.state_set("sym", sym);
    let ok = ctx.onnx_load("alpha", "alpha.onnx");
    ctx.state_set("model_ready", if ok { 1 } else { 0 });
    ctx.state_set("tick_n", 0);
    ctx.log("Loaded ONNX microstructure alpha model ready=" + ok.to_string() + " on " + sym);
}

fn on_tick(ctx, tick) {
    let sym = ctx.state_str("sym");
    if tick.symbol != sym {
        return;
    }
    if ctx.state_int("model_ready", 0) == 0 {
        return;
    }

    let n = ctx.state_int("tick_n", 0) + 1;
    ctx.state_set("tick_n", n);
    if n < 5 {
        return;
    }

    let ofi_z = ctx.ofi_zscore(sym);
    let obi = ctx.obi(sym);
    let micro_div = ctx.micro_div_bps(sym);
    let score = ctx.onnx_predict("alpha", [ofi_z, obi, micro_div]);

    let qty = ctx.param_float("order_qty", 0.05);
    let max_inv = ctx.param_float("max_inventory", 0.25);
    let entry_th = ctx.param_float("entry_threshold", 0.65);
    let exit_th = ctx.param_float("exit_threshold", 0.10);
    let pos = ctx.position_qty(sym);

    if score >= entry_th && pos + qty <= max_inv {
        ctx.market_order(sym, qty);
    } else if score <= -entry_th && pos - qty >= -max_inv {
        ctx.market_order(sym, -qty);
    } else if pos > 0.0 && score <= -exit_th {
        ctx.liquidate(sym);
    } else if pos < 0.0 && score >= exit_th {
        ctx.liquidate(sym);
    }
}
