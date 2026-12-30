#![allow(clippy::field_reassign_with_default)]
use super::*;
use quantlab_core::{BrokeragePreset, RiskConfig};

#[test]
fn fifo_queue_position_and_maker_rebate_and_post_only_work() {
    let mut cfg = ExecutionConfig::default();
    cfg.brokerage_preset = BrokeragePreset::HftMakerRebate;
    cfg.simulated_latency_us = 200; // 200 us gateway latency
    let mut engine = MatchingEngine::new(cfg);
    let mut portfolio = PortfolioAccountant::new(100_000.0);
    let risk = RiskGate::new(RiskConfig::default(), 100_000.0);

    // 1. Post-Only crossing spread -> rejected immediately
    let mut cross_req =
        OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
    cross_req.limit_price = Some(100.10);
    cross_req.post_only = true;
    let (rej, fill0) = engine.submit_order(
        cross_req,
        1_000_000,
        100.05,
        Some((100.00, 100.10)),
        false,
        &risk,
        &mut portfolio,
    );
    assert!(fill0.is_none());
    assert_eq!(rej.status, OrderStatus::Cancelled);

    // 2. Passive Post-Only Bid at 100.00 submitted at t = 1_000_000 ns (effective at 1_200_000 ns)
    let mut mm_bid = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 2.0);
    mm_bid.limit_price = Some(100.00);
    mm_bid.post_only = true;
    let (ord, _) = engine.submit_order(
        mm_bid,
        1_000_000,
        100.05,
        Some((100.00, 100.10)),
        false,
        &risk,
        &mut portfolio,
    );
    assert_eq!(ord.effective_ts_ns, 1_200_000);

    // Tick before latency arrival (t = 1_100_000 ns) -> must NOT fill!
    let early_tick = MarketEvent::Tick(Tick {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_100_000,
        price: 100.00,
        size: 50.0,
        bid: 100.00,
        ask: 100.10,
        bid_size: 10.0,
        ask_size: 10.0,
    });
    assert!(engine
        .match_resting_orders(&early_tick, &risk, &mut portfolio)
        .is_empty());

    // Tick after latency arrival (t = 1_250_000 ns): joins behind bid_size = 10.0; size = 6.0 drains queue to 4.0
    let drain_tick = MarketEvent::Tick(Tick {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_250_000,
        price: 100.00,
        size: 6.0,
        bid: 100.00,
        ask: 100.10,
        bid_size: 10.0,
        ask_size: 10.0,
    });
    assert!(engine
        .match_resting_orders(&drain_tick, &risk, &mut portfolio)
        .is_empty());
    assert!((engine.open_orders[0].queue_ahead_qty - 4.0).abs() < 1e-9);

    // Next sell hit at 100.00 with size = 5.0 -> clears remaining 4.0 queue and partially fills 1.0 of our 2.0 order!
    let partial_tick = MarketEvent::Tick(Tick {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_300_000,
        price: 100.00,
        size: 5.0,
        bid: 100.00,
        ask: 100.10,
        bid_size: 5.0,
        ask_size: 10.0,
    });
    let fills = engine.match_resting_orders(&partial_tick, &risk, &mut portfolio);
    assert_eq!(fills.len(), 1);
    assert!((fills[0].1.quantity - 1.0).abs() < 1e-9);
    assert!(fills[0].1.is_maker);
    assert!(
        fills[0].1.fee < 0.0,
        "Maker fill should earn negative-fee Maker Rebate!"
    );
    assert_eq!(fills[0].0.status, OrderStatus::PartiallyFilled);
}

#[test]
fn next_bar_open_eliminates_same_bar_lookahead_and_persists_bracket_and_sl_first() {
    let mut cfg = ExecutionConfig::default();
    cfg.bar_fill_mode = BarFillMode::NextBarOpen;
    cfg.slippage_bps = 0.0;
    cfg.fee_bps = 0.0;
    let mut engine = MatchingEngine::new(cfg);
    let mut portfolio = PortfolioAccountant::new(100_000.0);
    let risk = RiskGate::new(RiskConfig::default(), 100_000.0);

    // Bar 1 signal submits Market Buy with TP=110 and SL=95 -> must NOT fill on Bar 1!
    let mut req = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 10.0);
    req.take_profit = Some(110.0);
    req.stop_loss = Some(95.0);
    let (ord, imm_fill) =
        engine.submit_order(req, 1_000_000_000, 100.0, None, true, &risk, &mut portfolio);
    assert!(
        imm_fill.is_none(),
        "NextBarOpen must not fill on signal bar"
    );
    assert_eq!(ord.take_profit, Some(110.0));
    assert_eq!(ord.stop_loss, Some(95.0));

    // Bar 2 opens at 101.0 -> Market order fills at 101.0 and spawns OCO TP & SL children!
    let bar2 = MarketEvent::Bar(Bar {
        symbol: "AAPL".into(),
        ts_ns: 2_000_000_000,
        open: 101.0,
        high: 103.0,
        low: 100.5,
        close: 102.0,
        volume: 1000.0,
    });
    let fills2 = engine.match_resting_orders(&bar2, &risk, &mut portfolio);
    assert_eq!(fills2.len(), 1);
    assert!((fills2[0].1.price - 101.0).abs() < 1e-9);
    assert_eq!(
        engine.open_orders.len(),
        2,
        "Resting fill must spawn both TP and SL bracket children"
    );

    // Bar 3 touches BOTH SL=95 (low=90) and TP=110 (high=115) -> pessimistic SL-first must trigger!
    let bar3 = MarketEvent::Bar(Bar {
        symbol: "AAPL".into(),
        ts_ns: 3_000_000_000,
        open: 102.0,
        high: 115.0,
        low: 90.0,
        close: 108.0,
        volume: 5000.0,
    });
    let fills3 = engine.match_resting_orders(&bar3, &risk, &mut portfolio);
    assert_eq!(fills3.len(), 1);
    assert_eq!(
        fills3[0].0.tag, "bracket-sl",
        "Dual-touch bar must trigger SL pessimistically before TP"
    );
    assert!((fills3[0].1.price - 95.0).abs() < 1e-9);
    assert!(
        engine.open_orders.is_empty(),
        "OCO sibling TP must be cancelled"
    );
}

#[test]
fn symmetric_cancel_latency_exposes_order_to_adverse_selection_while_in_flight() {
    let mut cfg = ExecutionConfig::default();
    cfg.simulated_latency_us = 500; // 500 us wire latency
    cfg.fee_bps = 0.0;
    let mut engine = MatchingEngine::new(cfg);
    let mut portfolio = PortfolioAccountant::new(100_000.0);
    let risk = RiskGate::new(RiskConfig::default(), 100_000.0);

    // Submit resting buy limit at t = 1_000_000 ns (effective at 1_500_000 ns)
    let mut req = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
    req.limit_price = Some(100.0);
    let (ord, _) = engine.submit_order(
        req,
        1_000_000,
        100.5,
        Some((100.0, 100.5)),
        false,
        &risk,
        &mut portfolio,
    );

    // Request cancel at t = 2_000_000 ns -> effective at t = 2_500_000 ns
    let cancel_res = engine.cancel_order(&ord.id, 2_000_000).unwrap();
    assert_eq!(cancel_res.pending_cancel_ts_ns, Some(2_500_000));
    assert_eq!(
        engine.open_orders.len(),
        1,
        "Order remains resting while cancel is in flight"
    );

    // Toxic flow hits 99.5 at t = 2_200_000 ns (< 2_500_000 ns) -> fills BEFORE cancel arrives!
    let toxic_tick = MarketEvent::Tick(Tick {
        symbol: "BTCUSDT".into(),
        ts_ns: 2_200_000,
        price: 99.5,
        size: 10.0,
        bid: 99.4,
        ask: 99.5,
        bid_size: 10.0,
        ask_size: 10.0,
    });
    let fills = engine.match_resting_orders(&toxic_tick, &risk, &mut portfolio);
    assert_eq!(
        fills.len(),
        1,
        "Order must be adversarially filled while cancel is in flight"
    );

    // Second test: cancel arrives before market crosses -> properly cancelled, zero fill.
    let mut req2 = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
    req2.limit_price = Some(98.0);
    let (ord2, _) = engine.submit_order(
        req2,
        3_000_000,
        99.0,
        Some((98.5, 99.0)),
        false,
        &risk,
        &mut portfolio,
    );
    engine.cancel_order(&ord2.id, 4_000_000); // effective at 4_500_000
    let late_tick = MarketEvent::Tick(Tick {
        symbol: "BTCUSDT".into(),
        ts_ns: 4_600_000, // >= 4_500_000 -> cancel wins!
        price: 97.0,
        size: 10.0,
        bid: 97.0,
        ask: 97.1,
        bid_size: 10.0,
        ask_size: 10.0,
    });
    let fills2 = engine.match_resting_orders(&late_tick, &risk, &mut portfolio);
    assert!(
        fills2.is_empty(),
        "Order must be cancelled once cancel latency has elapsed"
    );
    assert!(engine.open_orders.is_empty());
}

#[test]
fn lot_and_tick_quantization_split_adjustment_and_l2_walk_the_book_vwap_work() {
    let mut cfg = ExecutionConfig::default();
    cfg.fee_bps = 0.0;
    cfg.slippage_bps = 0.0;
    cfg.queue_position_model = true;
    let mut engine = MatchingEngine::new(cfg);
    let mut portfolio = PortfolioAccountant::new(500_000.0);
    let mut risk_cfg = RiskConfig::default();
    risk_cfg.max_position_weight = 5.0;
    let risk = RiskGate::new(risk_cfg, 500_000.0);

    // 1. SetHoldings on ES (multiplier=50, lot_size=1.0) at 5800 ($290,000/contract):
    //    Target weight 1.0 on $500k => 1.724 contracts => rounds toward zero to 1.0 contract!
    let mut prices = HashMap::new();
    prices.insert("ES".into(), 5_800.0);
    let tw_req = MatchingEngine::build_target_weight_order(
        "ES",
        1.0,
        "target-es".into(),
        &portfolio,
        &prices,
    )
    .expect("target weight order for ES");
    assert!((tw_req.quantity - 1.0).abs() < 1e-9);

    // 2. Passive two-sided quote quantization on ES (tick_size = 0.25):
    //    Bid 5800.18 -> floors to 5800.00; Ask 5800.07 -> ceils to 5800.25 (never crosses!)
    engine.sync_two_sided_quotes(
        "ES",
        Some(5_800.18),
        1.9, // quantizes toward zero to 1.0 lot
        Some(5_800.07),
        2.4, // quantizes toward zero to 2.0 lots
        0.25,
        "es-mm",
        1_000,
        5_800.12,
        Some((5_800.00, 5_800.25)),
        false,
        &risk,
        &mut portfolio,
    );
    assert_eq!(engine.open_orders.len(), 2);
    let bid_o = engine
        .open_orders
        .iter()
        .find(|o| o.side == OrderSide::Buy)
        .unwrap();
    let ask_o = engine
        .open_orders
        .iter()
        .find(|o| o.side == OrderSide::Sell)
        .unwrap();
    assert!((bid_o.limit_price.unwrap() - 5_800.00).abs() < 1e-9);
    assert!((bid_o.quantity - 1.0).abs() < 1e-9);
    assert!((ask_o.limit_price.unwrap() - 5_800.25).abs() < 1e-9);
    assert!((ask_o.quantity - 2.0).abs() < 1e-9);
    engine.cancel_all(Some("ES"), 2_000);

    // 3. Multi-level L2 OrderBook Walk-the-Book VWAP, FOK rejection, IOC partial fill & L2 queue depletion
    let ob1 = MarketEvent::OrderBook(OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 10_000,
        bids: vec![
            OrderBookLevel {
                price: 60_000.0,
                size: 1.5,
            },
            OrderBookLevel {
                price: 59_990.0,
                size: 2.0,
            },
        ],
        asks: vec![
            OrderBookLevel {
                price: 60_010.0,
                size: 1.0,
            },
            OrderBookLevel {
                price: 60_020.0,
                size: 2.0,
            },
            OrderBookLevel {
                price: 60_050.0,
                size: 1.0,
            },
        ],
    });
    engine.match_resting_orders(&ob1, &risk, &mut portfolio);

    // 3a. FOK requesting 5.0 BTC (> 4.0 visible ask depth) must expire without consuming book!
    let mut fok_req =
        OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Market, 5.0);
    fok_req.time_in_force = TimeInForce::Fok;
    let (fok_ord, fok_fill) = engine.submit_order(
        fok_req,
        10_000,
        60_005.0,
        Some((60_000.0, 60_010.0)),
        false,
        &risk,
        &mut portfolio,
    );
    assert_eq!(fok_ord.status, OrderStatus::Expired);
    assert!(fok_fill.is_none());

    // 3b. Marketable Buy for 2.5 BTC walks asks[0] (1.0 @ 60010) + asks[1] (1.5 @ 60020)
    //     Exact VWAP = (1.0*60010 + 1.5*60020) / 2.5 = 60,016.0!
    let sweep_req = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Market, 2.5);
    let (sw_ord, sw_fill) = engine.submit_order(
        sweep_req,
        10_000,
        60_005.0,
        Some((60_000.0, 60_010.0)),
        false,
        &risk,
        &mut portfolio,
    );
    let sw_fill = sw_fill.expect("VWAP L2 sweep fill");
    assert_eq!(sw_ord.status, OrderStatus::Filled);
    assert!((sw_fill.price - 60_016.0).abs() < 1e-6);
    // Dollar impact vs best ask 60010 = (60016 - 60010) * 2.5 = $15.00
    assert!((sw_fill.slippage - 15.0).abs() < 1e-6);

    // 3c. IOC Limit Buy at 60_025 for 2.0 BTC only finds remaining 0.5 BTC @ 60_020 (asks[2] @ 60_050 > limit!)
    //     -> Partially fills 0.5 BTC @ 60_020 and cancels remainder!
    let mut ioc_req = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 2.0);
    ioc_req.limit_price = Some(60_025.0);
    ioc_req.time_in_force = TimeInForce::Ioc;
    let (ioc_ord, ioc_fill) = engine.submit_order(
        ioc_req,
        10_000,
        60_010.0,
        Some((60_000.0, 60_020.0)),
        false,
        &risk,
        &mut portfolio,
    );
    let ioc_fill = ioc_fill.expect("IOC partial fill");
    assert!((ioc_fill.quantity - 0.5).abs() < 1e-9);
    assert!((ioc_fill.price - 60_020.0).abs() < 1e-6);
    assert_eq!(ioc_ord.status, OrderStatus::Cancelled);

    // 3d. Passive resting Limit Buy at 60_000.0 joins behind bids[0] = 1.5 BTC and fills via L2 queue shrinkage!
    let mut passive_bid =
        OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 0.8);
    passive_bid.limit_price = Some(60_000.0);
    passive_bid.post_only = true;
    engine.submit_order(
        passive_bid,
        11_000,
        60_025.0,
        Some((60_000.0, 60_050.0)),
        false,
        &risk,
        &mut portfolio,
    );
    // Snapshot 2: initializes queue_ahead_qty = 1.5 BTC
    let ob2 = MarketEvent::OrderBook(OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 20_000,
        bids: vec![OrderBookLevel {
            price: 60_000.0,
            size: 1.5,
        }],
        asks: vec![OrderBookLevel {
            price: 60_050.0,
            size: 1.0,
        }],
    });
    assert!(engine
        .match_resting_orders(&ob2, &risk, &mut portfolio)
        .is_empty());
    assert!((engine.open_orders[0].queue_ahead_qty - 1.5).abs() < 1e-9);

    // Snapshot 3: bids[0] shrinks from 1.5 -> 0.4 (1.1 depleted => stays resting with 0.4 ahead)
    let ob3 = MarketEvent::OrderBook(OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 30_000,
        bids: vec![OrderBookLevel {
            price: 60_000.0,
            size: 0.4,
        }],
        asks: vec![OrderBookLevel {
            price: 60_050.0,
            size: 1.0,
        }],
    });
    assert!(engine
        .match_resting_orders(&ob3, &risk, &mut portfolio)
        .is_empty());
    assert!((engine.open_orders[0].queue_ahead_qty - 0.4).abs() < 1e-9);

    // Snapshot 4: bids[0] shrinks from 0.4 -> 0.0 (level wiped to 59_990 => fills all 0.8 BTC as Maker!)
    let ob4 = MarketEvent::OrderBook(OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 40_000,
        bids: vec![OrderBookLevel {
            price: 59_990.0,
            size: 2.0,
        }],
        asks: vec![OrderBookLevel {
            price: 60_040.0,
            size: 1.0,
        }],
    });
    let maker_fills = engine.match_resting_orders(&ob4, &risk, &mut portfolio);
    assert_eq!(maker_fills.len(), 1);
    assert!(maker_fills[0].1.is_maker);
    assert!((maker_fills[0].1.quantity - 0.8).abs() < 1e-9);
    assert!((maker_fills[0].1.price - 60_000.0).abs() < 1e-6);

    // 4. Stock Split adjustment on resting open order (NVDA 10-for-1 split)
    let mut nvda_lim = OrderRequest::simple("NVDA".into(), OrderSide::Buy, OrderType::Limit, 15.0);
    nvda_lim.limit_price = Some(900.0);
    nvda_lim.take_profit = Some(1_100.0);
    nvda_lim.stop_loss = Some(850.0);
    engine.submit_order(nvda_lim, 50_000, 950.0, None, false, &risk, &mut portfolio);
    engine.apply_corporate_action(&CorporateAction {
        symbol: "NVDA".into(),
        ts_ns: 60_000,
        kind: CorporateActionKind::Split { ratio: 10.0 },
    });
    let nvda_ord = engine
        .open_orders
        .iter()
        .find(|o| o.symbol == "NVDA")
        .unwrap();
    assert!((nvda_ord.quantity - 150.0).abs() < 1e-9);
    assert_eq!(nvda_ord.limit_price, Some(90.0));
    assert_eq!(nvda_ord.take_profit, Some(110.0));
    assert_eq!(nvda_ord.stop_loss, Some(85.0));
}

#[test]
fn post_only_crossing_cancelled_on_l2_under_zero_and_nonzero_latency() {
    let book_event = MarketEvent::OrderBook(OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_000,
        bids: vec![OrderBookLevel {
            price: 50_000.0,
            size: 2.0,
        }],
        asks: vec![OrderBookLevel {
            price: 50_010.0,
            size: 2.0,
        }],
    });

    for latency_us in [0_u64, 50_u64] {
        let mut exec = ExecutionConfig::default();
        exec.simulated_latency_us = latency_us;
        exec.queue_position_model = true;
        let mut engine = MatchingEngine::new(exec);
        let risk = RiskGate::new(RiskConfig::default(), 200_000.0);
        let mut portfolio = PortfolioAccountant::new(200_000.0);

        // Seed active L2 book
        engine.match_resting_orders(&book_event, &risk, &mut portfolio);

        // Pass a crossing Post-Only BUY limit (50_010 >= best_ask 50_010) even with stale/wider bid_ask
        let mut buy_po =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 0.5);
        buy_po.limit_price = Some(50_010.0);
        buy_po.post_only = true;
        let (ord, fill) = engine.submit_order(
            buy_po,
            2_000,
            50_005.0,
            Some((49_990.0, 50_050.0)),
            false,
            &risk,
            &mut portfolio,
        );
        if latency_us == 0 {
            assert!(
                fill.is_none(),
                "0us Post-Only crossing L2 ask must never fill as Taker"
            );
            assert_eq!(ord.status, OrderStatus::Cancelled);
            assert!(
                ord.reject_reason
                    .as_deref()
                    .unwrap_or("")
                    .contains("Post-Only"),
                "Expected Post-Only cancel reason, got {:?}",
                ord.reject_reason
            );
        } else {
            // On >0us latency, order arrives at the next book update and cancels on arrival
            let arrive = MarketEvent::OrderBook(OrderBookSnapshot {
                symbol: "BTCUSDT".into(),
                ts_ns: 60_000,
                bids: vec![OrderBookLevel {
                    price: 50_000.0,
                    size: 2.0,
                }],
                asks: vec![OrderBookLevel {
                    price: 50_010.0,
                    size: 2.0,
                }],
            });
            let fills = engine.match_resting_orders(&arrive, &risk, &mut portfolio);
            assert!(
                fills.is_empty(),
                ">0us Post-Only crossing L2 ask must cancel on arrival"
            );
            let stored = engine.all_orders.iter().find(|o| o.id == ord.id).unwrap();
            assert_eq!(stored.status, OrderStatus::Cancelled);
        }
    }
}

#[test]
fn atomic_iron_condor_combo_fills_all_legs_or_zero_on_uncrossed_limit() {
    use quantlab_core::{ComboLeg, ComboOrderRequest, ComboStrategyKind};

    let mut cfg = ExecutionConfig::default();
    cfg.initial_cash = 50_000.0;
    cfg.fee_bps = 0.0;
    cfg.min_fee = 0.0;
    cfg.slippage_bps = 0.0;
    let mut engine = MatchingEngine::new(cfg.clone());
    let mut portfolio = PortfolioAccountant::new(cfg.initial_cash);
    let risk = RiskGate::new(RiskConfig::default(), cfg.initial_cash);

    // SPY = 500, 30-DTE 480/485 Put Spread & 515/520 Call Spread
    let lp = "SPY-20261218-480-P";
    let sp = "SPY-20261218-485-P";
    let sc = "SPY-20261218-515-C";
    let lc = "SPY-20261218-520-C";
    engine.set_option_quote(lp, 1.00, 1.10, 1.05);
    engine.set_option_quote(sp, 1.85, 1.95, 1.90);
    engine.set_option_quote(sc, 1.80, 1.90, 1.85);
    engine.set_option_quote(lc, 0.95, 1.05, 1.00);
    // Executable net price = +1.10 - 1.85 - 1.80 + 1.05 = -1.50 (receives $1.50 credit)

    let mut prices = HashMap::new();
    prices.insert("SPY".to_string(), 500.0);

    let build_ic = |limit: f64| ComboOrderRequest {
        combo_id: None,
        kind: ComboStrategyKind::IronCondor,
        underlying: "SPY".into(),
        quantity: 1.0,
        legs: vec![
            ComboLeg {
                symbol: lp.into(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: None,
            },
            ComboLeg {
                symbol: sp.into(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: None,
            },
            ComboLeg {
                symbol: sc.into(),
                side: OrderSide::Sell,
                ratio: 1,
                con_id: None,
            },
            ComboLeg {
                symbol: lc.into(),
                side: OrderSide::Buy,
                ratio: 1,
                con_id: None,
            },
        ],
        net_limit_price: Some(limit),
        venue: None,
        tag: "ic-test".into(),
    };

    // 1. Uncrossed net credit limit (demand $2.00 credit when market offers $1.50) -> ZERO fills!
    let (un_orders, un_fills, warn) =
        engine.submit_combo(&build_ic(-2.00), 1_000, &prices, &risk, &mut portfolio);
    assert!(un_fills.is_empty(), "Uncrossed combo must fill zero legs");
    assert_eq!(un_orders.len(), 4);
    assert!(un_orders.iter().all(|o| o.status == OrderStatus::Cancelled));
    assert!(warn.unwrap_or_default().contains("uncrossed"));
    assert!(portfolio.positions.is_empty());

    // 2. Crossed net credit limit (require >= $1.40 credit; market gives $1.50) -> ALL 4 legs fill atomically!
    let (ok_orders, ok_fills, err) =
        engine.submit_combo(&build_ic(-1.40), 2_000, &prices, &risk, &mut portfolio);
    assert!(err.is_none(), "Crossed combo should succeed: {err:?}");
    assert_eq!(ok_orders.len(), 4);
    assert_eq!(ok_fills.len(), 4);
    assert!(ok_orders.iter().all(|o| o.status == OrderStatus::Filled));
    // Net credit received = $1.50 * 100 multiplier = +$150.00 cash
    assert!(
        (portfolio.cash - 50_150.0).abs() < 1e-4,
        "expected cash 50150.0, got {}",
        portfolio.cash
    );
    assert_eq!(portfolio.positions.len(), 4);

    // 3. Automated underlying Delta hedge using PortfolioSnapshot.portfolio_greeks
    let snap = portfolio.snapshot(2_000);
    assert!(snap.stress_margin_req > 0.0 && snap.stress_margin_req <= 500.0);
    let hedge_shares = (-snap.portfolio_greeks.net_delta_dollars / 500.0).round();
    if hedge_shares.abs() >= 1.0 {
        let side = if hedge_shares > 0.0 {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let req = OrderRequest::simple("SPY".into(), side, OrderType::Market, hedge_shares.abs());
        let (_ord, fill) = engine.submit_order(
            req,
            3_000,
            500.0,
            Some((500.0, 500.0)),
            false,
            &risk,
            &mut portfolio,
        );
        assert!(fill.is_some());
    }
}

#[test]
fn v340_china_ashare_hkex_microstructure_and_fees() {
    use chrono::TimeZone;
    use quantlab_core::{AccountType, AssetClass, SymbolProperties};
    let mut syms = SymbolPropertiesRegistry::new("CNY", Some(AssetClass::Equity));
    syms.upsert(SymbolProperties::preset_for("600519.SS"));
    syms.set_fx_rate_to_base("CNY", 1.0);
    syms.set_fx_rate_to_base("HKD", 1.0);

    let cfg = ExecutionConfig {
        base_currency: "CNY".into(),
        fee_model: quantlab_core::FeeModel::ChinaAShare,
        fee_bps: 2.5,
        min_fee: 5.0,
        slippage_bps: 0.0,
        spread_bps: 0.0,
        china_ashare_stamp_duty_bps: 5.0,
        ..ExecutionConfig::default()
    };
    let mut engine = MatchingEngine::with_symbols(cfg, syms.clone());
    engine.exchange_calendar = quantlab_core::ExchangeCalendar::SseSzse;
    let mut pf = PortfolioAccountant::with_config(1_000_000.0, AccountType::Cash, syms.clone())
        .with_equity_rules(
            quantlab_core::ExchangeCalendar::SseSzse,
            false,
            true,
            false,
            false,
        );
    let risk = RiskGate::new(RiskConfig::default(), 1_000_000.0);

    // Day 1 morning session (10:00 CST = 02:00 UTC)
    let d1_am = chrono::Utc
        .with_ymd_and_hms(2026, 7, 6, 2, 0, 0)
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let d1_lunch = chrono::Utc
        .with_ymd_and_hms(2026, 7, 6, 4, 0, 0)
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let d2_am = chrono::Utc
        .with_ymd_and_hms(2026, 7, 7, 2, 0, 0)
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();

    // Seed Day 1 bar so Day 2 gets prior_rth_close = 100.0 (±10% band = [90.00, 110.00])
    engine.match_resting_orders(
        &MarketEvent::Bar(Bar {
            symbol: "600519.SS".into(),
            ts_ns: d1_am,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.0,
            volume: 10_000.0,
        }),
        &risk,
        &mut pf,
    );

    // 1. Odd-lot BUY (150 shares) rejected by 100-share board lot rule.
    let (odd_buy, _) = engine.submit_order(
        OrderRequest::simple("600519.SS".into(), OrderSide::Buy, OrderType::Market, 150.0),
        d1_am,
        100.0,
        Some((100.0, 100.0)),
        false,
        &risk,
        &mut pf,
    );
    assert_eq!(odd_buy.status, OrderStatus::RiskRejected);
    assert!(odd_buy
        .reject_reason
        .unwrap_or_default()
        .contains("[BOARD_LOT]"));

    // 2. Valid 200-share BUY executes on Day 1 with 5.0 CNY min comm + 0.1 bps transfer fee (no buy stamp duty).
    let (ok_buy, buy_fill) = engine.submit_order(
        OrderRequest::simple("600519.SS".into(), OrderSide::Buy, OrderType::Market, 200.0),
        d1_am,
        100.0,
        Some((100.0, 100.0)),
        false,
        &risk,
        &mut pf,
    );
    assert_eq!(ok_buy.status, OrderStatus::Filled);
    let bf = buy_fill.unwrap();
    // Notional = 20,000 CNY; comm = max(5.0, 5.0) = 5.0, transfer = 0.20, stamp = 0.0 => 5.20
    assert!(
        (bf.fee - 5.20).abs() < 1e-6,
        "unexpected A-share buy fee: {}",
        bf.fee
    );

    // 3. Same-day SELL blocked by China A-Share T+1 lock!
    let (t1_rej, _) = engine.submit_order(
        OrderRequest::simple(
            "600519.SS".into(),
            OrderSide::Sell,
            OrderType::Market,
            100.0,
        ),
        d1_am + 60_000_000_000,
        100.0,
        Some((100.0, 100.0)),
        false,
        &risk,
        &mut pf,
    );
    assert_eq!(t1_rej.status, OrderStatus::RiskRejected);
    assert!(t1_rej
        .reject_reason
        .unwrap_or_default()
        .contains("[A_SHARE_T1]"));

    // 4. Resting limit order placed during lunch break must NOT fill until afternoon session.
    let mut lim_buy =
        OrderRequest::simple("600519.SS".into(), OrderSide::Buy, OrderType::Limit, 100.0);
    lim_buy.limit_price = Some(99.5);
    let (_, lf) = engine.submit_order(lim_buy, d1_lunch, 99.0, None, false, &risk, &mut pf);
    assert!(lf.is_none());
    let lunch_fills = engine.match_resting_orders(
        &MarketEvent::Bar(Bar {
            symbol: "600519.SS".into(),
            ts_ns: d1_lunch + 60_000_000_000,
            open: 99.0,
            high: 99.5,
            low: 98.5,
            close: 99.0,
            volume: 1_000.0,
        }),
        &risk,
        &mut pf,
    );
    assert!(
        lunch_fills.is_empty(),
        "No fills permitted during SSE/SZSE lunch break"
    );

    // 5. Roll to Day 2: prior_rth_close = 100.0 -> limit buy at 115.0 rejected by ±10% cage!
    pf.settle_due_cash(d2_am);
    engine.match_resting_orders(
        &MarketEvent::Bar(Bar {
            symbol: "600519.SS".into(),
            ts_ns: d2_am,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.0,
            volume: 5_000.0,
        }),
        &risk,
        &mut pf,
    );
    let mut cage_req =
        OrderRequest::simple("600519.SS".into(), OrderSide::Buy, OrderType::Limit, 100.0);
    cage_req.limit_price = Some(115.0);
    let (cage_rej, _) = engine.submit_order(cage_req, d2_am, 100.0, None, false, &risk, &mut pf);
    assert_eq!(cage_rej.status, OrderStatus::RiskRejected);
    assert!(cage_rej
        .reject_reason
        .unwrap_or_default()
        .contains("[PRICE_LIMIT_CAGE]"));

    // 6. Day 2 SELL succeeds with sell-only 5 bps stamp duty (10.0 CNY on 20,000 CNY).
    let (ok_sell, sell_fill) = engine.submit_order(
        OrderRequest::simple(
            "600519.SS".into(),
            OrderSide::Sell,
            OrderType::Market,
            200.0,
        ),
        d2_am,
        100.0,
        Some((100.0, 100.0)),
        false,
        &risk,
        &mut pf,
    );
    assert_eq!(ok_sell.status, OrderStatus::Filled);
    let sf = sell_fill.unwrap();
    // 5.0 comm + 0.20 transfer + 10.0 stamp = 15.20
    assert!(
        (sf.fee - 15.20).abs() < 1e-6,
        "unexpected A-share sell fee: {}",
        sf.fee
    );

    // 7. HKEX Equity fee model: bilateral stamp duty 0.1% rounded UP to nearest 1 HKD + 0.0085% levies.
    let mut hk_syms = SymbolPropertiesRegistry::new("HKD", Some(AssetClass::Equity));
    hk_syms.upsert(SymbolProperties::preset_for("0700.HK"));
    hk_syms.set_fx_rate_to_base("HKD", 1.0);
    let hk_cfg = ExecutionConfig {
        base_currency: "HKD".into(),
        fee_model: quantlab_core::FeeModel::HkexEquity,
        fee_bps: 0.0,
        min_fee: 0.0,
        slippage_bps: 0.0,
        spread_bps: 0.0,
        ..ExecutionConfig::default()
    };
    let hk_engine = MatchingEngine::with_symbols(hk_cfg, hk_syms);
    // Notional = 30,500 HKD => stamp ceil(30.5) = 31.0 HKD, levies = 30500 * 0.000085 = 2.5925
    let hk_fee = hk_engine.compute_fill_fee("0700.HK", OrderSide::Buy, 100.0, 30_500.0, false);
    assert!((hk_fee - (31.0 + 30_500.0 * 0.000_085)).abs() < 1e-6);
}

#[test]
fn v340_hkex_dynamic_tick_size_applies_to_l2_orderbook() {
    use quantlab_core::{AccountType, AssetClass, ExchangeCalendar, SymbolProperties};
    let mut hk_syms = SymbolPropertiesRegistry::new("HKD", Some(AssetClass::Equity));
    hk_syms.upsert(SymbolProperties::preset_for("0700.HK"));
    hk_syms.set_fx_rate_to_base("HKD", 1.0);
    let hk_cfg = ExecutionConfig {
        base_currency: "HKD".into(),
        exchange_calendar: Some(ExchangeCalendar::Hkex),
        queue_position_model: true,
        fee_bps: 0.0,
        min_fee: 0.0,
        slippage_bps: 0.0,
        spread_bps: 0.0,
        ..ExecutionConfig::default()
    };
    let mut engine = MatchingEngine::with_symbols(hk_cfg, hk_syms);
    let mut pf =
        PortfolioAccountant::with_config(500_000.0, AccountType::Cash, engine.symbols.clone());
    let risk = RiskGate::new(RiskConfig::default(), 500_000.0);

    // At HKD 15.00, HKEX Part A tick size is 0.02 (NOT default 0.01!).
    let t0 = 1_735_781_400_000_000_000_i64; // 01:30 UTC = 09:30 HKT
    let ob_init = OrderBookSnapshot {
        symbol: "0700.HK".into(),
        ts_ns: t0,
        bids: vec![OrderBookLevel {
            price: 14.98,
            size: 100.0,
        }],
        asks: vec![OrderBookLevel {
            price: 15.00,
            size: 100.0,
        }],
    };
    let _ = engine.match_resting_orders(&MarketEvent::OrderBook(ob_init), &risk, &mut pf);

    let mut req = OrderRequest::simple("0700.HK".into(), OrderSide::Buy, OrderType::Limit, 100.0);
    req.limit_price = Some(14.98);
    let (ord, fill) = engine.submit_order(req, t0 + 1_000_000, 15.00, None, false, &risk, &mut pf);
    assert!(fill.is_none());
    assert_eq!(ord.status, OrderStatus::Accepted);
    let open = engine.open_orders.iter().find(|o| o.id == ord.id).unwrap();
    assert!((open.queue_ahead_qty - (-1.0)).abs() < 1e-6);

    // First post-submit L2 snapshot initializes queue_ahead_qty from the 14.98 bid level.
    let ob_cap = OrderBookSnapshot {
        symbol: "0700.HK".into(),
        ts_ns: t0 + 1_500_000,
        bids: vec![OrderBookLevel {
            price: 14.98,
            size: 100.0,
        }],
        asks: vec![OrderBookLevel {
            price: 15.00,
            size: 100.0,
        }],
    };
    let cap_fills = engine.match_resting_orders(&MarketEvent::OrderBook(ob_cap), &risk, &mut pf);
    assert!(cap_fills.is_empty());
    let open_cap = engine.open_orders.iter().find(|o| o.id == ord.id).unwrap();
    assert!((open_cap.queue_ahead_qty - 100.0).abs() < 1e-6);

    // Moving ask to 14.98 crosses the resting buy at 14.98 on the HKEX 0.02 dynamic tick grid.
    let ob_down_half = OrderBookSnapshot {
        symbol: "0700.HK".into(),
        ts_ns: t0 + 2_000_000,
        bids: vec![OrderBookLevel {
            price: 14.96,
            size: 100.0,
        }],
        asks: vec![OrderBookLevel {
            price: 14.98,
            size: 50.0,
        }],
    };
    let fills = engine.match_resting_orders(&MarketEvent::OrderBook(ob_down_half), &risk, &mut pf);
    assert!(
        !fills.is_empty(),
        "HKEX ask hitting 14.98 must fill resting buy"
    );
    assert!((fills[0].1.price - 14.98).abs() < 1e-6);

    // Confirm effective_tick_size scales from 0.02 at 15.00 to 0.05 at 55.00 and 0.20 at 350.00.
    let props = engine.symbols.resolve("0700.HK");
    assert!((props.effective_tick_size(15.00) - 0.02).abs() < 1e-9);
    assert!((props.effective_tick_size(55.00) - 0.05).abs() < 1e-9);
    assert!((props.effective_tick_size(350.00) - 0.20).abs() < 1e-9);
}

#[test]
fn v350_strict_trade_queue_depletion_and_adverse_selection_penalty() {
    let mut exec = ExecutionConfig {
        queue_position_model: true,
        strict_trade_queue_depletion: true,
        cancel_queue_position_ratio: 0.5,
        maker_adverse_selection_bps: 4.0,
        simulated_latency_us: 0,
        ..ExecutionConfig::default()
    };
    exec = exec.normalized();
    let risk = RiskGate::new(RiskConfig::default(), 100_000.0);
    let mut pf = PortfolioAccountant::new(100_000.0);
    let mut engine = MatchingEngine::new(exec);
    let t0 = 1_735_800_000_000_000_000_i64;

    // Seed initial L2 book.
    let ob0 = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: t0,
        bids: vec![OrderBookLevel {
            price: 100.0,
            size: 10.0,
        }],
        asks: vec![OrderBookLevel {
            price: 100.5,
            size: 10.0,
        }],
    };
    let _ = engine.match_resting_orders(&MarketEvent::OrderBook(ob0), &risk, &mut pf);

    // Rest a passive buy at 100.0.
    let mut req = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
    req.limit_price = Some(100.0);
    let (ord, fill0) = engine.submit_order(req, t0 + 1_000, 100.25, None, false, &risk, &mut pf);
    assert!(fill0.is_none());
    assert_eq!(ord.status, OrderStatus::Accepted);

    // First post-submit L2 book sets queue_ahead_qty = 10.0.
    let ob1 = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: t0 + 2_000,
        bids: vec![OrderBookLevel {
            price: 100.0,
            size: 10.0,
        }],
        asks: vec![OrderBookLevel {
            price: 100.5,
            size: 10.0,
        }],
    };
    assert!(engine
        .match_resting_orders(&MarketEvent::OrderBook(ob1), &risk, &mut pf)
        .is_empty());
    let q_init = engine
        .open_orders
        .iter()
        .find(|o| o.id == ord.id)
        .unwrap()
        .queue_ahead_qty;
    assert!((q_init - 10.0).abs() < 1e-6);

    // Pure cancel flicker (size drops from 10.0 -> 0.5 with zero trade ticks):
    // strict_trade_queue_depletion scales cancel delta by ratio=0.5, keeping queue > 0.
    let ob_flicker = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: t0 + 3_000,
        bids: vec![OrderBookLevel {
            price: 100.0,
            size: 0.5,
        }],
        asks: vec![OrderBookLevel {
            price: 100.5,
            size: 10.0,
        }],
    };
    let flicker_fills =
        engine.match_resting_orders(&MarketEvent::OrderBook(ob_flicker), &risk, &mut pf);
    assert!(
        flicker_fills.is_empty(),
        "Pure cancel flicker must not falsely fill under strict_trade_queue_depletion"
    );
    let q_after_flicker = engine
        .open_orders
        .iter()
        .find(|o| o.id == ord.id)
        .unwrap()
        .queue_ahead_qty;
    assert!(
        q_after_flicker > 0.0,
        "Expected positive remaining queue after cancel flicker, got {q_after_flicker}"
    );

    // Rest a second passive buy at the exact same price 100.0 so multi-order volume sharing is verified.
    let mut req2 = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.5);
    req2.limit_price = Some(100.0);
    let (ord2, fill_ord2) =
        engine.submit_order(req2, t0 + 3_100, 100.25, None, false, &risk, &mut pf);
    assert!(fill_ord2.is_none());
    assert_eq!(ord2.status, OrderStatus::Accepted);
    // Arrive ord2 on book at 100.0 (size 0.5).
    let ob_arrive2 = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: t0 + 3_200,
        bids: vec![OrderBookLevel {
            price: 100.0,
            size: 0.5,
        }],
        asks: vec![OrderBookLevel {
            price: 100.5,
            size: 10.0,
        }],
    };
    assert!(engine
        .match_resting_orders(&MarketEvent::OrderBook(ob_arrive2), &risk, &mut pf)
        .is_empty());

    // Complete bid-level wipeout cancel flicker (100.0 disappears -> 99.5, ask stays 100.5, ZERO trade ticks):
    // strict_trade_queue_depletion MUST block fabricated fills for Crypto (`BTCUSDT`).
    let ob_wipe_flicker = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: t0 + 3_500,
        bids: vec![OrderBookLevel {
            price: 99.5,
            size: 8.0,
        }],
        asks: vec![OrderBookLevel {
            price: 100.5,
            size: 10.0,
        }],
    };
    assert!(
        engine
            .match_resting_orders(&MarketEvent::OrderBook(ob_wipe_flicker), &risk, &mut pf)
            .is_empty(),
        "Level-wipe cancel flicker without Tick prints must not fill under strict_trade_queue_depletion"
    );

    // Aggressive trade-through Tick print at 99.80 (< 100.0) on Crypto (`BTCUSDT`) followed by L2 book:
    // Both resting orders at 100.0 must fill cleanly as Maker (with +4 bps adverse-selection penalty).
    let agg_tick = Tick {
        symbol: "BTCUSDT".into(),
        ts_ns: t0 + 3_800,
        price: 99.80,
        size: 12.0,
        bid: 99.50,
        ask: 100.20,
        bid_size: 8.0,
        ask_size: 10.0,
    };
    let _ = engine.match_resting_orders(&MarketEvent::Tick(agg_tick), &risk, &mut pf);
    let ob_after_trade = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: t0 + 4_000,
        bids: vec![OrderBookLevel {
            price: 99.5,
            size: 8.0,
        }],
        asks: vec![OrderBookLevel {
            price: 100.2,
            size: 5.0,
        }],
    };
    let fills =
        engine.match_resting_orders(&MarketEvent::OrderBook(ob_after_trade), &risk, &mut pf);
    assert_eq!(
        fills.len(),
        2,
        "Expected both resting BTCUSDT orders at 100.0 to fill after aggressive trade-through Tick print"
    );
    assert!(
        fills.iter().all(|(_, f)| f.is_maker && f.price > 100.03),
        "Expected Buy maker adverse-selection penalty above 100.0, got {:?}",
        fills
    );
}
