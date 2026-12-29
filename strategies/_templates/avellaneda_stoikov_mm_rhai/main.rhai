// Avellaneda-Stoikov Inventory-Skewed HFT Market Maker + VPIN & OBI Adverse-Selection Guard
// Executes in-process inside the Rust engine (~5-12 us P50 tick-to-quote latency).
//
// Core Microstructure Equations:
//   Alpha Fair Price:    P_fair  = P_micro * (1 + alpha_lead_bps / 10_000)
//   Reservation Price:   r(s, q) = P_fair  * (1 - inv_skew_bps   / 10_000)
//   Optimal Half-Spread: delta   = max(base_hs, 0.50 * live_spread, vol_mult * sigma_bps) * tox_mult
//   Adverse-Selection Shield: pulls vulnerable passive side during one-sided OBI/OFI sweeps
//   FIFO Queue Preservation: ctx.quote_two_sided(...) keeps resting order & queue priority
//                            whenever target price moves less than `quote_tolerance_bps`.

fn initialize(ctx) {
    let sym = ctx.param_symbol("symbol", "BTCUSDT");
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
    if quote_sz <= 0.0 {
        return;
    }
    let max_inv = ctx.param_float("max_inventory", 0.35);
    if max_inv < 0.000001 {
        max_inv = 0.000001;
    }
    let gamma = ctx.param_float("gamma_risk", 1.15);
    let base_hs_bps = ctx.param_float("base_half_spread_bps", 0.68);
    let vol_mult = ctx.param_float("vol_spread_mult", 1.55);
    let vpin_widen = ctx.param_float("vpin_widen_threshold", 0.52);
    let vpin_halt = ctx.param_float("vpin_halt_threshold", 0.72);
    let obi_guard = ctx.param_float("obi_adverse_guard", 0.30);
    let tol_bps = ctx.param_float("quote_tolerance_bps", 0.42);

    let vpin = ctx.vpin(sym);
    let obi = ctx.obi(sym);
    let ofi_z = ctx.ofi_zscore(sym);
    let micro_div = ctx.micro_div_bps(sym);
    let vol_bps = ctx.micro_vol_bps(sym);
    let live_spread_bps = ctx.spread_bps(sym);
    let inv = ctx.position_qty(sym);

    // 1. VPIN Order-Flow Toxicity Circuit Breaker: pull vulnerable quotes and passively shed tail inventory
    if vpin >= vpin_halt {
        let tail_thresh = max_inv * 0.50;
        if inv > tail_thresh {
            let exit_ask = if tick.ask > 0.0 { tick.ask } else { micro * 1.0002 };
            let reduce_sz = inv - tail_thresh;
            if reduce_sz > quote_sz {
                reduce_sz = quote_sz;
            }
            ctx.quote_two_sided(sym, 0.0, 0.0, exit_ask, reduce_sz, tol_bps);
        } else if inv < -tail_thresh {
            let exit_bid = if tick.bid > 0.0 { tick.bid } else { micro * 0.9998 };
            let reduce_sz = (-inv) - tail_thresh;
            if reduce_sz > quote_sz {
                reduce_sz = quote_sz;
            }
            ctx.quote_two_sided(sym, exit_bid, reduce_sz, 0.0, 0.0, tol_bps);
        } else {
            ctx.quote_two_sided(sym, 0.0, 0.0, 0.0, 0.0, tol_bps);
        }
        return;
    }

    // 2. Forward-Looking Reservation Price (Stoikov Microprice lead + strong inventory mean-reversion)
    let inv_ratio = inv / max_inv;
    let alpha_lead_bps = 1.30 * micro_div + 0.24 * ofi_z;
    let inv_skew_bps = inv_ratio * gamma * (vol_bps + 1.15);
    let reservation_px = micro * (1.0 + (alpha_lead_bps - inv_skew_bps) / 10000.0);

    // 3. Volatility- & Spread-Adaptive Half-Spread (never quotes narrower than single-tick jump vol!)
    let half_spread_bps = base_hs_bps;
    let spread_floor = live_spread_bps * 0.50;
    if spread_floor > half_spread_bps {
        half_spread_bps = spread_floor;
    }
    let dyn_vol_hs = vol_mult * vol_bps;
    if dyn_vol_hs > half_spread_bps {
        half_spread_bps = dyn_vol_hs;
    }
    if vpin > vpin_widen {
        let vpin_span = vpin_halt - vpin_widen;
        if vpin_span < 0.05 {
            vpin_span = 0.05;
        }
        let tox_scale = 1.0 + 2.5 * ((vpin - vpin_widen) / vpin_span);
        half_spread_bps = half_spread_bps * tox_scale;
    }

    let bid_px = reservation_px * (1.0 - half_spread_bps / 10000.0);
    let ask_px = reservation_px * (1.0 + half_spread_bps / 10000.0);

    // Ensure Post-Only passive placement never crosses live top-of-book or inverts bid >= ask
    if tick.ask > 0.0 && bid_px >= tick.ask {
        bid_px = tick.bid;
    }
    if tick.bid > 0.0 && ask_px <= tick.bid {
        ask_px = tick.ask;
    }
    if bid_px >= ask_px {
        let mid_ref = if tick.bid > 0.0 && tick.ask > tick.bid {
            (tick.bid + tick.ask) * 0.5
        } else {
            micro
        };
        let min_hs = mid_ref * 0.00005;
        bid_px = mid_ref - min_hs;
        ask_px = mid_ref + min_hs;
    }

    // 4. Asymmetric Adverse-Selection Shield + Hard Inventory Caps:
    //    Pull vulnerable passive side during directional OBI/OFI sweeps unless reducing inventory.
    let bid_sz = quote_sz;
    let ask_sz = quote_sz;
    if inv >= max_inv || ((obi < -obi_guard || ofi_z < -1.35) && inv >= 0.0) {
        bid_sz = 0.0;
    }
    if inv <= -max_inv || ((obi > obi_guard || ofi_z > 1.35) && inv <= 0.0) {
        ask_sz = 0.0;
    }

    ctx.quote_two_sided(sym, bid_px, bid_sz, ask_px, ask_sz, tol_bps);

    if n % 200 == 0 {
        ctx.plot("HFT Microstructure", "VPIN", vpin);
        ctx.plot("HFT Microstructure", "OFI_ZScore", ofi_z);
        ctx.plot("Inventory", "NetPosition", inv);
    }
}
