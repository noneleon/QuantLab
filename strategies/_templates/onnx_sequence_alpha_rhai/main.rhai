// ONNX Sequence TCN Multi-Head Alpha (Rhai in-process Rust execution)
// Uses RollingFeatureWindow to assemble [1, 4, 2] lookback sequence tensors from
// bar return (bps) and intrabar range volatility (bps), evaluating both `alpha`
// and `volatility` output heads in microseconds with zero Python IPC overhead.

fn initialize(ctx) {
    let sym = ctx.param_symbol("symbol", "SPY");
    ctx.state_set("sym", sym);
    let ok = ctx.onnx_load("seq_tcn", "seq_alpha.onnx");
    ctx.state_set("model_ready", if ok { 1 } else { 0 });
    ctx.state_set("prev_close", 0.0);
    ctx.log("Loaded [1, 4, 2] sequence multi-head ONNX model ready=" + ok.to_string() + " on " + sym);
}

fn on_bar(ctx, bar) {
    let sym = ctx.state_str("sym");
    if bar.symbol != sym {
        return;
    }
    if ctx.state_int("model_ready", 0) == 0 {
        return;
    }

    let prev = ctx.state_float("prev_close", 0.0);
    ctx.state_set("prev_close", bar.close);
    if prev <= 0.0 {
        return;
    }

    let ret_bps = ((bar.close - prev) / prev) * 10000.0;
    let range_bps = ((bar.high - bar.low).abs() / bar.close.max(0.01)) * 10000.0;
    let seq_len = ctx.param_int("seq_len", 4);
    let pred = ctx.onnx_predict_seq("seq_tcn", sym, seq_len, [ret_bps, range_bps]);
    if !pred["ready"] {
        return;
    }

    let alpha = pred["alpha"];
    let pred_vol = pred["volatility"].abs().max(5.0);
    let target_vol = ctx.param_float("target_vol_bps", 35.0);
    let max_w = ctx.param_float("max_weight", 0.90);
    let entry_th = ctx.param_float("entry_threshold", 0.25);
    let exit_th = ctx.param_float("exit_threshold", 0.05);
    let vol_scale = (target_vol / pred_vol).min(1.0).max(0.10);
    let pos = ctx.position_qty(sym);

    if alpha >= entry_th && pos <= 0.0 {
        ctx.set_holdings(sym, (max_w * vol_scale).min(max_w));
    } else if alpha <= -entry_th && pos >= 0.0 {
        ctx.set_holdings(sym, -(max_w * vol_scale).min(max_w));
    } else if pos > 0.0 && alpha <= exit_th {
        ctx.liquidate(sym);
    } else if pos < 0.0 && alpha >= -exit_th {
        ctx.liquidate(sym);
    }
}
