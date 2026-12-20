// Avellaneda-Stoikov Inventory-Skewed HFT Market Maker + VPIN & OBI Adverse-Selection Guard
// Executes in-process inside the Rust engine (~5-12 us P50 tick-to-quote latency).
//
// Core Microstructure Equations:
//   Alpha Fair Price:   P_fair   = P_micro * (1 + alpha_lead_bps / 10_000)
//   Reservation Price:  r(s, q)  = P_fair  * (1 - inv_skew_bps   / 10_000)
//   Optimal Half-Spread: delta   = max(base_half_spread, vol_mult * sigma_bps) * toxicity_mult
//   Adverse-Selection Shield: pulls vulnerable passive side during one-sided OBI/OFI sweeps
//   FIFO Queue Preservation: ctx.quote_two_sided(...) keeps resting order & queue priority
//                            whenever target price moves less than `quote_tolerance_bps`.

fn initialize(ctx) {
    let sym = ctx.param_str("symbol", "BTCUSDT");
    ctx.state_set("sym", sym);
    ctx.state_set("tick_n", 0);
    ctx.log("Initialized Avellaneda-Stoikov HFT Market Maker on " + sym);
}

fn on_tick(ctx, tick) {
    let sym = ctx.state_str("sym");
    if tick.symbol != sym {
        return;
    }

    let n = ctx.state_int("tick_n", 0) + 1;
    ctx.state_set("tick_n", n);

    let micro = ctx.microprice(sym);
    if micro <= 0.0 {
        return;
    }

    let quote_sz = ctx.param_float("quote_size", 0.05);
    let max_inv = ctx.param_float("max_inventory", 0.40);
    let gamma = ctx.param_float("gamma_risk", 0.90);
    let base_hs_bps = ctx.param_float("base_half_spread_bps", 0.68);
    let vol_mult = ctx.param_float("vol_spread_mult", 0.85);
    let vpin_widen = ctx.param_float("vpin_widen_threshold", 0.52);
    let vpin_halt = ctx.param_float("vpin_halt_threshold", 0.72);
    let obi_guard = ctx.param_float("obi_adverse_guard", 0.34);
    let tol_bps = ctx.param_float("quote_tolerance_bps", 0.42);

    let vpin = ctx.vpin(sym);
    let obi = ctx.obi(sym);
    let ofi_z = ctx.ofi_zscore(sym);
    let micro_div = ctx.micro_div_bps(sym);
    let vol_bps = ctx.micro_vol_bps(sym);
    let inv = ctx.position_qty(sym);

    // 1. VPIN Order-Flow Toxicity Circuit Breaker: pull resting quotes during toxic cascades
    if vpin >= vpin_halt {
        ctx.quote_two_sided(sym, 0.0, 0.0, 0.0, 0.0, tol_bps);
        return;
    }

    // 2. Forward-Looking Reservation Price (Stoikov Microprice lead + Inventory mean-reversion skew)
    let inv_ratio = inv / max_inv;
    let alpha_lead_bps = 1.25 * micro_div + 0.22 * ofi_z;
    let inv_skew_bps = inv_ratio * gamma * (vol_bps + 1.1);
    let reservation_px = micro * (1.0 + (alpha_lead_bps - inv_skew_bps) / 10000.0);

    // 3. Dynamic Half-Spread widened when VPIN approaches informed-trading regime
    let half_spread_bps = base_hs_bps;
    let dyn_vol_hs = vol_mult * vol_bps;
    if dyn_vol_hs > half_spread_bps {
        half_spread_bps = dyn_vol_hs;
    }
    if vpin > vpin_widen {
        let tox_scale = 1.0 + 2.5 * ((vpin - vpin_widen) / (vpin_halt - vpin_widen));
        half_spread_bps = half_spread_bps * tox_scale;
    }

    let bid_px = reservation_px * (1.0 - half_spread_bps / 10000.0);
    let ask_px = reservation_px * (1.0 + half_spread_bps / 10000.0);

    // Ensure Post-Only passive placement never crosses live top-of-book
    if tick.ask > 0.0 && bid_px >= tick.ask {
        bid_px = tick.bid;
    }
    if tick.bid > 0.0 && ask_px <= tick.bid {
        ask_px = tick.ask;
    }

    // 4. Asymmetric Adverse-Selection Shield + Hard Inventory Caps:
    //    Do not leave passive Bid exposed to strong downward OBI/OFI sweeps (unless covering short),
    //    and do not leave passive Ask exposed to strong upward OBI/OFI sweeps (unless reducing long).
    let bid_sz = quote_sz;
    let ask_sz = quote_sz;
    if inv >= max_inv || ((obi < -obi_guard || ofi_z < -1.45) && inv >= 0.0) {
        bid_sz = 0.0;
    }
    if inv <= -max_inv || ((obi > obi_guard || ofi_z > 1.45) && inv <= 0.0) {
        ask_sz = 0.0;
    }

    ctx.quote_two_sided(sym, bid_px, bid_sz, ask_px, ask_sz, tol_bps);

    if n % 200 == 0 {
        ctx.plot("HFT Microstructure", "VPIN", vpin);
        ctx.plot("HFT Microstructure", "OFI_ZScore", ofi_z);
        ctx.plot("Inventory", "NetPosition", inv);
    }
}
