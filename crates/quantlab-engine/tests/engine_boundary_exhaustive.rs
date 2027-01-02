#![allow(clippy::field_reassign_with_default)]
//! Exhaustive matching, L2 queue, settlement, wash-sale, risk-gate, SOR, L2 sync, auto-hedger, and CPCV/DSR boundary tests for `quantlab-engine`.

use quantlab_core::{
    parse_timestamp_ns, AccountType, AssetClass, AutoHedgeConfig, AutoHedgeExecutionStyle,
    AutoHedgeMode, Bar, CorporateAction, CorporateActionKind, ExchangeCalendar, ExecutionConfig,
    Fill, GicsSector, MarketEvent, OrderBookLevel, OrderBookSnapshot, OrderRequest, OrderSide,
    OrderStatus, OrderType, PortfolioSnapshot, RiskConfig, SymbolPropertiesRegistry, TaxLotMethod,
    Tick, TimeInForce,
};
use quantlab_engine::{
    adapters::{L2DiffDepthEvent, L2DiffDepthSynchronizer},
    auto_hedger::{AutoHedgeAction, AutoHedger, AUTO_HEDGE_TAG},
    brokers::multi_venue::{plan_smart_order_slices, SmartVenueCandidate},
    build_cpcv_folds, compute_deflated_sharpe_ratio,
    matching::MatchingEngine,
    portfolio::PortfolioAccountant,
    risk::RiskGate,
};
use std::collections::HashMap;

fn permissive_risk(initial_equity: f64) -> RiskGate {
    let mut cfg = RiskConfig::default();
    cfg.max_order_qty = 1e12;
    cfg.max_order_notional = 1e12;
    cfg.max_position_weight = 100.0;
    cfg.max_daily_loss_pct = 0.0;
    cfg.max_drawdown_pct = 100.0;
    cfg.fat_finger_bps = 0.0;
    RiskGate::new(cfg, initial_equity)
}

#[test]
fn matching_rejects_zero_negative_and_nan_order_quantities_and_prices() {
    let mut engine = MatchingEngine::new(ExecutionConfig::default());
    let risk = permissive_risk(100_000.0);
    let mut port = PortfolioAccountant::new(100_000.0);

    for bad_qty in [0.0, -5.0, f64::NAN, f64::INFINITY] {
        let req =
            OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Market, bad_qty);
        let (ord, fill) = engine.submit_order(req, 1_000, 50_000.0, None, false, &risk, &mut port);
        assert_eq!(
            ord.status,
            OrderStatus::RiskRejected,
            "bad_qty={bad_qty} must reject"
        );
        assert!(fill.is_none());
    }

    for bad_px in [0.0, -100.0, f64::NAN, f64::INFINITY] {
        let mut req = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
        req.limit_price = Some(bad_px);
        let (ord, fill) = engine.submit_order(req, 1_000, 50_000.0, None, false, &risk, &mut port);
        assert_eq!(
            ord.status,
            OrderStatus::RiskRejected,
            "bad_px={bad_px} must reject"
        );
        assert!(fill.is_none());
    }
}

#[test]
fn l2_queue_preserving_amend_downsize_retains_priority_while_crossing_post_only_cancels() {
    let mut cfg = ExecutionConfig::default();
    cfg.fee_bps = 0.0;
    cfg.slippage_bps = 0.0;
    cfg.spread_bps = 0.0;
    cfg.queue_position_model = true;
    cfg.strict_trade_queue_depletion = true;
    let mut engine = MatchingEngine::new(cfg);
    let risk = permissive_risk(1_000_000.0);
    let mut port = PortfolioAccountant::new(1_000_000.0);

    let mut req = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 5.0);
    req.limit_price = Some(100.0);
    req.post_only = true;
    let (ord, fill) = engine.submit_order(
        req,
        1_000,
        100.5,
        Some((100.0, 101.0)),
        false,
        &risk,
        &mut port,
    );
    assert!(fill.is_none());
    assert!(ord.status.is_open());

    let ob = MarketEvent::OrderBook(OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_001,
        bids: vec![OrderBookLevel {
            price: 100.0,
            size: 10.0,
        }],
        asks: vec![OrderBookLevel {
            price: 101.0,
            size: 10.0,
        }],
    });
    let _ = engine.match_resting_orders(&ob, &risk, &mut port);
    let initial_ahead = engine.open_orders[0].queue_ahead_qty;
    assert!((initial_ahead - 10.0).abs() < 1e-6);

    let tr = MarketEvent::Tick(Tick {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_002,
        price: 100.0,
        size: 6.0,
        bid: 100.0,
        ask: 101.0,
        bid_size: 4.0,
        ask_size: 10.0,
    });
    assert!(engine
        .match_resting_orders(&tr, &risk, &mut port)
        .is_empty());
    let ob2 = MarketEvent::OrderBook(OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_003,
        bids: vec![OrderBookLevel {
            price: 100.0,
            size: 4.0,
        }],
        asks: vec![OrderBookLevel {
            price: 101.0,
            size: 10.0,
        }],
    });
    assert!(engine
        .match_resting_orders(&ob2, &risk, &mut port)
        .is_empty());
    assert!((engine.open_orders[0].queue_ahead_qty - 4.0).abs() < 1e-6);

    // Downsizing quantity (5.0 -> 3.0) at identical price preserves remaining queue_ahead_qty (4.0)!
    let amended_down = engine
        .amend_order(&ord.id, Some(100.0), Some(3.0), 1_004)
        .unwrap();
    assert!((amended_down.quantity - 3.0).abs() < 1e-9);
    assert!(
        (amended_down.queue_ahead_qty - 4.0).abs() < 1e-6,
        "downsize amend must preserve depleted queue priority 4.0, got {}",
        amended_down.queue_ahead_qty
    );

    // Amending a Post-Only Buy into best ask (101.0) immediately cancels rather than taking liquidity!
    let crossed = engine
        .amend_order(&ord.id, Some(101.0), Some(3.0), 1_005)
        .unwrap();
    assert_eq!(crossed.status, OrderStatus::Cancelled);
}

#[test]
fn l2_copriced_resting_orders_conserve_public_trade_volume_without_double_fill() {
    let mut cfg = ExecutionConfig::default();
    cfg.fee_bps = 0.0;
    cfg.slippage_bps = 0.0;
    cfg.spread_bps = 0.0;
    cfg.queue_position_model = true;
    cfg.strict_trade_queue_depletion = true;
    let mut engine = MatchingEngine::new(cfg);
    let risk = permissive_risk(1_000_000.0);
    let mut port = PortfolioAccountant::new(1_000_000.0);

    let mut r1 = OrderRequest::simple("ETHUSDT".into(), OrderSide::Buy, OrderType::Limit, 4.0);
    r1.limit_price = Some(2000.0);
    let (o1, _) = engine.submit_order(
        r1,
        10,
        2000.5,
        Some((2000.0, 2001.0)),
        false,
        &risk,
        &mut port,
    );

    let mut r2 = OrderRequest::simple("ETHUSDT".into(), OrderSide::Buy, OrderType::Limit, 4.0);
    r2.limit_price = Some(2000.0);
    let (_o2, _) = engine.submit_order(
        r2,
        11,
        2000.5,
        Some((2000.0, 2001.0)),
        false,
        &risk,
        &mut port,
    );

    let ob = MarketEvent::OrderBook(OrderBookSnapshot {
        symbol: "ETHUSDT".into(),
        ts_ns: 12,
        bids: vec![OrderBookLevel {
            price: 2000.0,
            size: 5.0,
        }],
        asks: vec![OrderBookLevel {
            price: 2001.0,
            size: 5.0,
        }],
    });
    let _ = engine.match_resting_orders(&ob, &risk, &mut port);
    assert!((engine.open_orders[0].queue_ahead_qty - 5.0).abs() < 1e-6);

    // Public trade of 7.0 at 2000.0 + L2 snapshot wiping external 5.0 depth:
    // 5.0 depletes external book ahead, leaving strictly 2.0 to fill o1 and 0.0 for o2 (no double fill!)
    let tr = MarketEvent::Tick(Tick {
        symbol: "ETHUSDT".into(),
        ts_ns: 13,
        price: 2000.0,
        size: 7.0,
        bid: 1999.0,
        ask: 2001.0,
        bid_size: 5.0,
        ask_size: 5.0,
    });
    let _ = engine.match_resting_orders(&tr, &risk, &mut port);
    let ob2 = MarketEvent::OrderBook(OrderBookSnapshot {
        symbol: "ETHUSDT".into(),
        ts_ns: 14,
        bids: vec![OrderBookLevel {
            price: 1999.0,
            size: 5.0,
        }],
        asks: vec![OrderBookLevel {
            price: 2001.0,
            size: 5.0,
        }],
    });
    let fills = engine.match_resting_orders(&ob2, &risk, &mut port);
    let total_filled: f64 = fills.iter().map(|(_, f)| f.quantity).sum();
    assert!(
        (total_filled - 2.0).abs() < 1e-6,
        "expected exactly 2.0 filled across co-priced orders, got {total_filled}"
    );
    assert_eq!(fills[0].0.id, o1.id);
}

#[test]
fn fok_ioc_and_post_only_enforce_strict_execution_semantics_on_thin_l2_book() {
    let mut cfg = ExecutionConfig::default();
    cfg.fee_bps = 0.0;
    cfg.slippage_bps = 0.0;
    cfg.spread_bps = 0.0;
    cfg.queue_position_model = true;
    let mut engine = MatchingEngine::new(cfg);
    let risk = permissive_risk(1_000_000.0);
    let mut port = PortfolioAccountant::new(1_000_000.0);

    let ob = MarketEvent::OrderBook(OrderBookSnapshot {
        symbol: "SOLUSDT".into(),
        ts_ns: 100,
        bids: vec![OrderBookLevel {
            price: 149.0,
            size: 10.0,
        }],
        asks: vec![OrderBookLevel {
            price: 150.0,
            size: 5.0,
        }],
    });
    let _ = engine.match_resting_orders(&ob, &risk, &mut port);

    let mut po = OrderRequest::simple("SOLUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
    po.limit_price = Some(150.0);
    po.post_only = true;
    let (po_ord, po_fill) = engine.submit_order(
        po,
        101,
        149.5,
        Some((149.0, 150.0)),
        false,
        &risk,
        &mut port,
    );
    assert!(po_fill.is_none());
    assert!(matches!(
        po_ord.status,
        OrderStatus::Cancelled | OrderStatus::RiskRejected
    ));

    let mut fok = OrderRequest::simple("SOLUSDT".into(), OrderSide::Buy, OrderType::Limit, 5.01);
    fok.limit_price = Some(150.0);
    fok.time_in_force = TimeInForce::Fok;
    let (_, fok_fill) = engine.submit_order(
        fok,
        102,
        149.5,
        Some((149.0, 150.0)),
        false,
        &risk,
        &mut port,
    );
    assert!(
        fok_fill.is_none(),
        "FOK exceeding L2 available depth must not partially fill"
    );

    let mut ioc = OrderRequest::simple("SOLUSDT".into(), OrderSide::Buy, OrderType::Limit, 8.0);
    ioc.limit_price = Some(150.0);
    ioc.time_in_force = TimeInForce::Ioc;
    let (ioc_ord, ioc_fill) = engine.submit_order(
        ioc,
        103,
        149.5,
        Some((149.0, 150.0)),
        false,
        &risk,
        &mut port,
    );
    let fill = ioc_fill.expect("IOC should fill available L2 depth");
    assert!((fill.quantity - 5.0).abs() < 1e-6);
    assert_eq!(ioc_ord.status, OrderStatus::Cancelled);
    assert!(engine.open_orders.is_empty());
}

#[test]
fn china_a_share_t1_lock_board_lot_and_odd_lot_full_liquidation_boundaries() {
    let mut cfg = ExecutionConfig::default();
    cfg.base_currency = "CNY".into();
    cfg.fee_bps = 0.0;
    cfg.slippage_bps = 0.0;
    cfg.spread_bps = 0.0;
    cfg.exchange_calendar = Some(ExchangeCalendar::SseSzse);
    let mut symbols = SymbolPropertiesRegistry::new("CNY", Some(AssetClass::Equity));
    symbols.upsert(quantlab_core::SymbolProperties::preset_for("600519.SS"));
    symbols.set_fx_rate_to_base("CNY", 1.0);
    let mut engine = MatchingEngine::with_symbols(cfg.clone(), symbols.clone());
    engine.exchange_calendar = ExchangeCalendar::SseSzse;
    let risk = permissive_risk(1_000_000.0);
    let mut port = PortfolioAccountant::with_config(1_000_000.0, AccountType::Cash, symbols)
        .with_equity_rules(ExchangeCalendar::SseSzse, false, true, false, false);

    let day1_ts = parse_timestamp_ns("2026-01-05T02:00:00Z").unwrap(); // 10:00 CST
                                                                       // Odd-lot buy (150 shares of 600519.SS, not an integer multiple of 100-share board lot) is strictly rejected!
    let odd_buy =
        OrderRequest::simple("600519.SS".into(), OrderSide::Buy, OrderType::Market, 150.0);
    let (odd_ord, odd_fill) =
        engine.submit_order(odd_buy, day1_ts, 1500.0, None, false, &risk, &mut port);
    assert!(odd_fill.is_none());
    assert_eq!(odd_ord.status, OrderStatus::RiskRejected);

    // Exact 100-share board-lot buy succeeds and enters T+1 lock
    let buy_req =
        OrderRequest::simple("600519.SS".into(), OrderSide::Buy, OrderType::Market, 100.0);
    let (_, buy_fill) = engine.submit_order(
        buy_req,
        day1_ts + 100,
        1500.0,
        None,
        false,
        &risk,
        &mut port,
    );
    assert!((buy_fill.unwrap().quantity - 100.0).abs() < 1e-6);

    // Same-day sell is strictly blocked by China A-Share T+1 rule!
    assert!((port.available_to_sell_qty("600519.SS", day1_ts + 500)).abs() < 1e-9);
    let same_day_sell = OrderRequest::simple(
        "600519.SS".into(),
        OrderSide::Sell,
        OrderType::Market,
        100.0,
    );
    let (s_ord, s_fill) = engine.submit_order(
        same_day_sell,
        day1_ts + 1_000,
        1510.0,
        None,
        false,
        &risk,
        &mut port,
    );
    assert!(s_fill.is_none());
    assert_eq!(s_ord.status, OrderStatus::RiskRejected);

    // Stock dividend / split creates an odd-lot position (100 * 1.37 = 137 shares)
    port.apply_corporate_action(&CorporateAction {
        symbol: "600519.SS".into(),
        ts_ns: day1_ts + 3_600_000_000_000,
        kind: CorporateActionKind::Split { ratio: 1.37 },
    });

    // Next trading day: sell 100 shares, leaving 37 odd-lot shares, then liquidate full 37 odd-lot shares!
    let day2_ts = parse_timestamp_ns("2026-01-06T02:00:00Z").unwrap();
    let sell_100 = OrderRequest::simple(
        "600519.SS".into(),
        OrderSide::Sell,
        OrderType::Market,
        100.0,
    );
    let (_, f100) = engine.submit_order(sell_100, day2_ts, 1100.0, None, false, &risk, &mut port);
    assert!((f100.unwrap().quantity - 100.0).abs() < 1e-6);

    let sell_odd =
        OrderRequest::simple("600519.SS".into(), OrderSide::Sell, OrderType::Market, 37.0);
    let (_, f_odd) = engine.submit_order(
        sell_odd,
        day2_ts + 1_000,
        1100.0,
        None,
        false,
        &risk,
        &mut port,
    );
    assert!((f_odd.expect("full odd-lot close must succeed").quantity - 37.0).abs() < 1e-6);
}

#[test]
fn risk_gate_fat_finger_bps_zero_disables_collar_while_positive_threshold_enforces_deviation() {
    let exec_cfg = ExecutionConfig::default();
    let snap = PortfolioAccountant::new(100_000.0).snapshot(1_000);

    let mut disabled_cfg = RiskConfig::default();
    disabled_cfg.fat_finger_bps = 0.0;
    let disabled_gate = RiskGate::new(disabled_cfg, 100_000.0);
    let mut wide_lim =
        OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 0.1);
    wide_lim.limit_price = Some(45_000.0);
    assert!(
        disabled_gate
            .check_order(&wide_lim, 60_000.0, &snap, &exec_cfg, &[])
            .approved
    );

    let mut active_cfg = RiskConfig::default();
    active_cfg.fat_finger_bps = 100.0;
    let active_gate = RiskGate::new(active_cfg, 100_000.0);
    assert!(
        !active_gate
            .check_order(&wide_lim, 60_000.0, &snap, &exec_cfg, &[])
            .approved
    );
}
#[test]
fn sec_rule_201_ssr_triggers_at_minus_10_pct_and_blocks_marketable_short_sells() {
    let mut cfg = ExecutionConfig::default();
    cfg.exchange_calendar = Some(ExchangeCalendar::Nyse);
    cfg.enforce_ssr = true;
    let symbols = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));
    let mut engine = MatchingEngine::with_symbols(cfg, symbols.clone());
    engine.exchange_calendar = ExchangeCalendar::Nyse;
    let risk = permissive_risk(500_000.0);
    let mut port = PortfolioAccountant::with_config(500_000.0, AccountType::Margin, symbols);

    // Day 1 regular session bar (15:59 EST = 20:59 UTC) at $100.00 sets prior RTH close reference
    let d1_close = parse_timestamp_ns("2026-01-05T20:59:00Z").unwrap();
    let _ = engine.match_resting_orders(
        &MarketEvent::Bar(Bar {
            symbol: "NVDA".into(),
            ts_ns: d1_close,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.0,
            volume: 1_000_000.0,
        }),
        &risk,
        &mut port,
    );

    // Day 2 drop to $89.50 (-10.5% <= -10.0%) triggers SEC Rule 201 SSR
    let d2_open = parse_timestamp_ns("2026-01-06T15:00:00Z").unwrap();
    let _ = engine.match_resting_orders(
        &MarketEvent::Bar(Bar {
            symbol: "NVDA".into(),
            ts_ns: d2_open,
            open: 92.0,
            high: 92.0,
            low: 89.5,
            close: 89.5,
            volume: 2_000_000.0,
        }),
        &risk,
        &mut port,
    );
    assert!(engine.is_ssr_active("NVDA", d2_open + 1_000));

    // Marketable short sell at NBB ($89.50) must be rejected under SSR!
    let mut bad_short =
        OrderRequest::simple("NVDA".into(), OrderSide::Sell, OrderType::Limit, 10.0);
    bad_short.limit_price = Some(89.50);
    let (rej_ord, rej_fill) = engine.submit_order(
        bad_short,
        d2_open + 2_000,
        89.55,
        Some((89.50, 89.60)),
        false,
        &risk,
        &mut port,
    );
    assert!(rej_fill.is_none());
    assert_eq!(rej_ord.status, OrderStatus::RiskRejected);
}

#[test]
fn cash_account_t1_unsettled_proceeds_and_good_faith_violation_detection() {
    let symbols = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));
    let mut port = PortfolioAccountant::with_config(10_000.0, AccountType::Cash, symbols)
        .with_equity_rules(ExchangeCalendar::Nyse, true, true, true, false);

    let d1 = parse_timestamp_ns("2026-01-05T15:00:00Z").unwrap();
    // 1. Spend all $10,000 settled cash on AAPL
    let mut f_buy1 = Fill {
        fill_id: "f1".into(),
        order_id: "o1".into(),
        symbol: "AAPL".into(),
        side: OrderSide::Buy,
        quantity: 100.0,
        price: 100.0,
        fee: 0.0,
        slippage: 0.0,
        ts_ns: d1,
        realized_pnl: 0.0,
        is_maker: false,
    };
    port.apply_fill(&mut f_buy1);

    // 2. Sell AAPL same day -> generates $10,000 T+1 unsettled cash!
    let mut f_sell1 = Fill {
        fill_id: "f2".into(),
        order_id: "o2".into(),
        symbol: "AAPL".into(),
        side: OrderSide::Sell,
        quantity: 100.0,
        price: 100.0,
        fee: 0.0,
        slippage: 0.0,
        ts_ns: d1 + 60_000_000_000,
        realized_pnl: 0.0,
        is_maker: false,
    };
    port.apply_fill(&mut f_sell1);
    assert!(port.unsettled_cash_total() >= 9_999.0);

    // 3. Buy MSFT using those unsettled proceeds -> selling MSFT before T+1 settlement is a GFV!
    let mut f_buy2 = Fill {
        fill_id: "f3".into(),
        order_id: "o3".into(),
        symbol: "MSFT".into(),
        side: OrderSide::Buy,
        quantity: 50.0,
        price: 200.0,
        fee: 0.0,
        slippage: 0.0,
        ts_ns: d1 + 120_000_000_000,
        realized_pnl: 0.0,
        is_maker: false,
    };
    port.apply_fill(&mut f_buy2);
    assert!(
        port.would_cause_gfv("MSFT", 50.0, d1 + 180_000_000_000),
        "selling MSFT funded with unsettled AAPL proceeds prior to T+1 must flag GFV"
    );

    // 4. Advance past T+1 settlement -> cash settles and GFV hazard clears!
    let d3 = parse_timestamp_ns("2026-01-07T15:00:00Z").unwrap();
    port.settle_due_cash(d3);
    assert!(port.unsettled_cash_total().abs() < 1e-6);
    assert!(!port.would_cause_gfv("MSFT", 50.0, d3));
}

#[test]
fn irs_30_day_wash_sale_disallows_loss_within_window_and_adjusts_replacement_basis() {
    let day_ns = 86_400_000_000_000_i64;
    let base_ts = parse_timestamp_ns("2026-01-05T15:00:00Z").unwrap();
    let mut port = PortfolioAccountant::new(100_000.0).with_tax_and_dividend_options(
        TaxLotMethod::Fifo,
        true,
        false,
        0.0,
    );

    // Buy 10 SPY at $500, sell at $450 (-$500 loss), repurchase 10 SPY 10 days later at $460 -> Wash Sale!
    port.apply_fill(&mut Fill {
        fill_id: "w1".into(),
        order_id: "o1".into(),
        symbol: "SPY".into(),
        side: OrderSide::Buy,
        quantity: 10.0,
        price: 500.0,
        fee: 0.0,
        slippage: 0.0,
        ts_ns: base_ts,
        realized_pnl: 0.0,
        is_maker: false,
    });
    port.apply_fill(&mut Fill {
        fill_id: "w2".into(),
        order_id: "o2".into(),
        symbol: "SPY".into(),
        side: OrderSide::Sell,
        quantity: 10.0,
        price: 450.0,
        fee: 0.0,
        slippage: 0.0,
        ts_ns: base_ts + 2 * day_ns,
        realized_pnl: 0.0,
        is_maker: false,
    });
    port.apply_fill(&mut Fill {
        fill_id: "w3".into(),
        order_id: "o3".into(),
        symbol: "SPY".into(),
        side: OrderSide::Buy,
        quantity: 10.0,
        price: 460.0,
        fee: 0.0,
        slippage: 0.0,
        ts_ns: base_ts + 12 * day_ns,
        realized_pnl: 0.0,
        is_maker: false,
    });

    let snap = port.snapshot(base_ts + 12 * day_ns);
    assert!(
        snap.disallowed_wash_sale_loss >= 499.9,
        "expected $500 wash-sale loss deferral, got {}",
        snap.disallowed_wash_sale_loss
    );
    let lot = &port.tax_lots["SPY"][0];
    assert!(
        (lot.unit_cost + lot.wash_sale_basis_adj - 510.0).abs() < 1e-6,
        "expected tax-lot adjusted basis 510.0, got {} + {}",
        lot.unit_cost,
        lot.wash_sale_basis_adj
    );
}

#[test]
fn tax_lot_fifo_vs_hifo_realizes_expected_cost_basis() {
    let mk_port = |method: TaxLotMethod| {
        let mut p = PortfolioAccountant::new(100_000.0)
            .with_tax_and_dividend_options(method, false, false, 0.0);
        p.apply_fill(&mut Fill {
            fill_id: "l1".into(),
            order_id: "o1".into(),
            symbol: "QQQ".into(),
            side: OrderSide::Buy,
            quantity: 10.0,
            price: 100.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: 1_000,
            realized_pnl: 0.0,
            is_maker: false,
        });
        p.apply_fill(&mut Fill {
            fill_id: "l2".into(),
            order_id: "o2".into(),
            symbol: "QQQ".into(),
            side: OrderSide::Buy,
            quantity: 10.0,
            price: 200.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: 2_000,
            realized_pnl: 0.0,
            is_maker: false,
        });
        let mut sell = Fill {
            fill_id: "s1".into(),
            order_id: "o3".into(),
            symbol: "QQQ".into(),
            side: OrderSide::Sell,
            quantity: 10.0,
            price: 180.0,
            fee: 0.0,
            slippage: 0.0,
            ts_ns: 3_000,
            realized_pnl: 0.0,
            is_maker: false,
        };
        p.apply_fill(&mut sell);
        sell.realized_pnl
    };

    let fifo_pnl = mk_port(TaxLotMethod::Fifo);
    let hifo_pnl = mk_port(TaxLotMethod::Hifo);
    assert!((fifo_pnl - 800.0).abs() < 1e-6);
    assert!((hifo_pnl + 200.0).abs() < 1e-6);
}

#[test]
fn corporate_action_split_and_withheld_dividend_settlement_preserve_accounting_identities() {
    let mut port = PortfolioAccountant::new(50_000.0).with_tax_and_dividend_options(
        TaxLotMethod::Fifo,
        false,
        false,
        0.30,
    );
    port.apply_fill(&mut Fill {
        fill_id: "b1".into(),
        order_id: "o1".into(),
        symbol: "AAPL".into(),
        side: OrderSide::Buy,
        quantity: 100.0,
        price: 200.0,
        fee: 0.0,
        slippage: 0.0,
        ts_ns: 1_000,
        realized_pnl: 0.0,
        is_maker: false,
    });

    port.apply_corporate_action(&CorporateAction {
        symbol: "AAPL".into(),
        ts_ns: 2_000,
        kind: CorporateActionKind::Split { ratio: 4.0 },
    });
    assert!((port.positions["AAPL"].quantity - 400.0).abs() < 1e-6);
    assert!((port.positions["AAPL"].avg_cost - 50.0).abs() < 1e-6);

    port.apply_corporate_action(&CorporateAction {
        symbol: "AAPL".into(),
        ts_ns: 3_000,
        kind: CorporateActionKind::Dividend {
            cash_per_share: 1.0,
            pay_ts_ns: Some(5_000),
            withholding_tax_rate: 0.30,
        },
    });
    assert!((port.total_dividend_receivable_in_base() - 280.0).abs() < 1e-6);
    let mut prices = HashMap::new();
    prices.insert("AAPL".into(), 50.0);
    port.settle_due_dividends(4_999, Some(&prices));
    assert!((port.total_dividend_receivable_in_base() - 280.0).abs() < 1e-6);
    port.settle_due_dividends(5_000, Some(&prices));
    assert!(port.total_dividend_receivable_in_base().abs() < 1e-6);
    assert!((port.total_cash_in_base() - 30_280.0).abs() < 1e-6);
}

#[test]
fn risk_gate_rate_limit_state_persistence_and_flatten_emergency_bypass() {
    let mut cfg = RiskConfig::default();
    cfg.max_order_qty = 1e9;
    cfg.max_order_notional = 1e9;
    cfg.max_position_weight = 100.0;
    cfg.max_orders_per_sec = 2;
    cfg.max_drawdown_pct = 10.0;
    cfg.kill_switch_active = false;
    let mut gate = RiskGate::new(cfg, 100_000.0);
    let exec_cfg = ExecutionConfig::default();

    let t0 = 1_000_000_000_i64;
    assert!(gate.check_and_record_order_rate(t0).approved);
    assert!(gate.check_and_record_order_rate(t0 + 100_000_000).approved);
    // 3rd order within 1 second must be throttled!
    assert!(!gate.check_and_record_order_rate(t0 + 200_000_000).approved);
    // After >1s window slides, next order is permitted!
    assert!(
        gate.check_and_record_order_rate(t0 + 1_100_000_001)
            .approved
    );

    // State export & restore preserves peak equity across crash recovery
    gate.update_equity(120_000.0);
    let exported = gate.export_state();
    let mut restored = RiskGate::new(RiskConfig::default(), 50_000.0);
    restored.restore_state(&exported);
    assert!((restored.export_state().peak_equity - 120_000.0).abs() < 1e-6);

    // Drawdown breach (120k -> 100k = 16.67% > 10.0%) blocks risk-increasing orders,
    // BUT an emergency `[FLATTEN]` position-closing order MUST bypass and succeed!
    let mut port = PortfolioAccountant::new(80_000.0);
    port.apply_fill(&mut Fill {
        fill_id: "p1".into(),
        order_id: "o1".into(),
        symbol: "BTCUSDT".into(),
        side: OrderSide::Buy,
        quantity: 1.0,
        price: 20_000.0,
        fee: 0.0,
        slippage: 0.0,
        ts_ns: t0,
        realized_pnl: 0.0,
        is_maker: false,
    });
    let snap = port.snapshot(t0 + 2_000_000_000);

    let add_risk = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Market, 0.5);
    assert!(
        !gate
            .check_order(&add_risk, 20_000.0, &snap, &exec_cfg, &[])
            .approved
    );

    let mut flatten =
        OrderRequest::simple("BTCUSDT".into(), OrderSide::Sell, OrderType::Market, 1.0);
    flatten.tag = "[FLATTEN]".into();
    assert!(
        gate.check_order(&flatten, 20_000.0, &snap, &exec_cfg, &[])
            .approved,
        "[FLATTEN] close order must bypass drawdown halt so positions can liquidate!"
    );
}

#[test]
fn risk_gate_factor_var_limit_blocks_concentrated_addition_and_allows_de_risking() {
    let mut cfg = RiskConfig::default();
    cfg.max_order_qty = 1e9;
    cfg.max_order_notional = 1e9;
    cfg.max_position_weight = 100.0;
    cfg.max_portfolio_var_99_pct = Some(1.0); // Tight 1.0% 1-day 99% VaR limit
    let gate = RiskGate::new(cfg, 100_000.0);
    let exec_cfg = ExecutionConfig::default();
    let symbols = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));

    let mut betas = HashMap::new();
    betas.insert("TSLA".to_string(), 1.8);
    let mut sectors = HashMap::new();
    sectors.insert("TSLA".to_string(), GicsSector::ConsumerDiscretionary);
    let mut vols = HashMap::new();
    vols.insert("TSLA".to_string(), 0.80);
    gate.set_factor_context(
        betas,
        sectors,
        vols,
        vec!["TSLA".to_string()],
        vec![vec![0.64]],
    );

    let mut port = PortfolioAccountant::new(20_000.0);
    port.apply_fill(&mut Fill {
        fill_id: "t1".into(),
        order_id: "o1".into(),
        symbol: "TSLA".into(),
        side: OrderSide::Buy,
        quantity: 400.0,
        price: 200.0,
        fee: 0.0,
        slippage: 0.0,
        ts_ns: 1_000,
        realized_pnl: 0.0,
        is_maker: false,
    });
    let snap = port.snapshot(2_000);
    let (var_pct, cvar_pct, _, _) = gate.estimate_portfolio_tail_risk(&snap, &symbols);
    assert!(var_pct > 1.0 && cvar_pct > var_pct);

    let buy_more = OrderRequest::simple("TSLA".into(), OrderSide::Buy, OrderType::Market, 50.0);
    assert!(
        !gate
            .check_order(&buy_more, 200.0, &snap, &exec_cfg, &[])
            .approved
    );

    let sell_reduce =
        OrderRequest::simple("TSLA".into(), OrderSide::Sell, OrderType::Market, 100.0);
    assert!(
        gate.check_order(&sell_reduce, 200.0, &snap, &exec_cfg, &[])
            .approved,
        "VaR-reducing sell order must be permitted even when current VaR exceeds ceiling"
    );
}

#[test]
fn smart_order_router_sweeps_by_fee_adjusted_price_and_handles_empty_inputs() {
    let ob_high_fee = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 1,
        bids: vec![],
        asks: vec![OrderBookLevel {
            price: 100.00,
            size: 2.0,
        }], // +50 bps fee => eff 100.50!
    };
    let ob_low_fee = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 1,
        bids: vec![],
        asks: vec![OrderBookLevel {
            price: 100.10,
            size: 1.5,
        }], // +0 bps fee => eff 100.10!
    };
    let cands = vec![
        SmartVenueCandidate {
            alias: "high_fee".into(),
            taker_fee_bps: 50.0,
            lot_size: 0.1,
            min_qty: 0.5,
            orderbook: Some(&ob_high_fee),
            tick: None,
        },
        SmartVenueCandidate {
            alias: "low_fee".into(),
            taker_fee_bps: 0.0,
            lot_size: 0.1,
            min_qty: 0.5,
            orderbook: Some(&ob_low_fee),
            tick: None,
        },
    ];

    let slices = plan_smart_order_slices(OrderSide::Buy, OrderType::Market, 1.5, None, &cands);
    assert_eq!(slices.len(), 1);
    assert_eq!(slices[0].alias, "low_fee");
    assert!((slices[0].quantity - 1.5).abs() < 1e-9);

    assert!(
        plan_smart_order_slices(OrderSide::Buy, OrderType::Market, 0.0, None, &cands).is_empty()
    );
    assert!(plan_smart_order_slices(OrderSide::Buy, OrderType::Market, 1.0, None, &[]).is_empty());
}

#[test]
fn l2_diff_depth_synchronizer_buffers_pre_snapshot_detects_gaps_and_deletes_zero_levels() {
    let mut sync = L2DiffDepthSynchronizer::new("BTCUSDT");
    assert!(sync.needs_resync);

    assert!(sync
        .apply_diff(
            L2DiffDepthEvent {
                ts_ns: 10,
                first_update_id: 101,
                final_update_id: 102,
                bids: vec![(50_000.0, 0.0)],
                asks: vec![(50_002.0, 3.0)],
            },
            10,
        )
        .is_none());

    let snap = sync.apply_snapshot(
        100,
        11,
        &[(50_000.0, 1.0), (49_999.0, 2.0)],
        &[(50_001.0, 1.5)],
        10,
    );
    assert!(!sync.needs_resync);
    assert_eq!(sync.last_update_id, Some(102));
    assert_eq!(snap.bids[0].price, 49_999.0);
    assert_eq!(snap.asks.len(), 2);

    assert!(sync
        .apply_diff(
            L2DiffDepthEvent {
                ts_ns: 12,
                first_update_id: 101,
                final_update_id: 102,
                bids: vec![],
                asks: vec![],
            },
            10,
        )
        .is_none());
    assert!(!sync.needs_resync);
    assert_eq!(sync.gap_count, 0);

    assert!(sync
        .apply_diff(
            L2DiffDepthEvent {
                ts_ns: 13,
                first_update_id: 105,
                final_update_id: 106,
                bids: vec![(50_010.0, 1.0)],
                asks: vec![],
            },
            10,
        )
        .is_none());
    assert!(sync.needs_resync);
    assert_eq!(sync.gap_count, 1);
}

#[test]
fn auto_hedger_deadband_cooldown_pending_dedup_and_invalid_price_guards() {
    let mut hedger = AutoHedger::new(AutoHedgeConfig {
        mode: AutoHedgeMode::BetaNeutral,
        hedge_symbol: "SPY".into(),
        delta_tolerance: 5_000.0,
        beta_tolerance: 0.15,
        min_hedge_interval_secs: 60,
        execution_style: AutoHedgeExecutionStyle::Market,
    });

    let mut snap = PortfolioSnapshot::default();
    snap.equity = 100_000.0;

    assert!(hedger
        .evaluate(1_000_000_000, &snap, 500.0, 1.0, 1.0, 0.10, 1.0, 1.0, 0.0)
        .is_none());
    assert!(hedger
        .evaluate(1_000_000_000, &snap, 0.0, 1.0, 1.0, 0.80, 1.0, 1.0, 0.0)
        .is_none());
    assert!(hedger
        .evaluate(
            1_000_000_000,
            &snap,
            f64::NAN,
            1.0,
            1.0,
            0.80,
            1.0,
            1.0,
            0.0
        )
        .is_none());
    assert!(hedger
        .evaluate(
            1_000_000_000,
            &snap,
            500.0,
            1.0,
            1.0,
            0.50,
            1.0,
            1.0,
            -100.0
        )
        .is_none());

    let act = hedger
        .evaluate(100_000_000_000, &snap, 500.0, 1.0, 1.0, 0.50, 1.0, 1.0, 0.0)
        .expect("breach must emit hedge");
    match act {
        AutoHedgeAction::MarketOrder(req) => {
            assert_eq!(req.side, OrderSide::Sell);
            assert!((req.quantity - 100.0).abs() < 1e-6);
            assert!(req.tag.contains(AUTO_HEDGE_TAG));
        }
        _ => panic!("expected MarketOrder"),
    }
    assert!(
        hedger
            .evaluate(130_000_000_000, &snap, 500.0, 1.0, 1.0, 0.50, 1.0, 1.0, 0.0)
            .is_none(),
        "must suppress hedge inside 60s cooldown window"
    );
}

#[test]
fn cpcv_fold_builder_and_deflated_sharpe_ratio_degenerate_boundaries() {
    let short_events: Vec<MarketEvent> = (0..10)
        .map(|i| {
            MarketEvent::Bar(Bar {
                symbol: "SPY".into(),
                ts_ns: i * 60_000_000_000,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
                volume: 100.0,
            })
        })
        .collect();
    let (empty_folds, _) = build_cpcv_folds(&short_events, 6, 2, 2, 0.05);
    assert!(empty_folds.is_empty());

    let full_events: Vec<MarketEvent> = (0..120)
        .map(|i| {
            MarketEvent::Bar(Bar {
                symbol: "SPY".into(),
                ts_ns: (i + 1) * 60_000_000_000,
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
                volume: 100.0,
            })
        })
        .collect();
    let (folds, n_paths) = build_cpcv_folds(&full_events, 6, 2, 3, 0.05);
    assert_eq!(folds.len(), 15);
    assert_eq!(n_paths, 5);

    for srs in [
        vec![1.5],
        vec![1.2, 1.2, 1.2, 1.2],
        vec![-2.0, 0.0, 0.5, 2.5],
    ] {
        let (dsr, sr0, std_sr) = compute_deflated_sharpe_ratio(1.5, &srs, 252, -1.5, 12.0);
        assert!(
            dsr.is_finite() && (0.0..=1.0).contains(&dsr),
            "invalid DSR={dsr}"
        );
        assert!(sr0.is_finite() && std_sr.is_finite());
    }
}

#[test]
fn monte_carlo_handles_empty_single_point_zero_cash_and_extreme_iterations() {
    use quantlab_core::EquityPoint;
    use quantlab_engine::run_monte_carlo;

    let r_empty = run_monte_carlo(100_000.0, &[], 0, 42);
    assert!(r_empty.p50_final_equity.is_finite());

    let r_one = run_monte_carlo(
        0.0,
        &[EquityPoint {
            ts_ns: 1_000_000_000,
            equity: 100_000.0,
            cash: 100_000.0,
            benchmark: Some(100_000.0),
            drawdown_pct: 0.0,
        }],
        999_999,
        7,
    );
    assert!(r_one.p50_final_equity.is_finite());

    let flat_curve: Vec<EquityPoint> = (0..30)
        .map(|i| EquityPoint {
            ts_ns: (i + 1) * 86_400_000_000_000,
            equity: 100_000.0,
            cash: 100_000.0,
            benchmark: Some(100_000.0),
            drawdown_pct: 0.0,
        })
        .collect();
    let r_flat = run_monte_carlo(100_000.0, &flat_curve, 10, 99);
    assert_eq!(r_flat.iterations, 50, "iterations < 50 must clamp to 50");
    assert!((r_flat.p50_final_equity - 100_000.0).abs() < 1e-3);
    assert!(r_flat.prob_profit_pct.is_finite() && r_flat.p95_max_drawdown_pct.is_finite());
}

#[test]
fn cross_sectional_winsorize_ols_neutralization_and_fama_macbeth_degenerate_inputs() {
    use quantlab_engine::{
        compute_fama_macbeth, neutralize_cross_section_ols, winsorize_cross_section, WinsorizeMode,
    };

    // 1. Constant cross-section (MAD = 0) + NaN preservation
    let mut vals = vec![5.0, 5.0, 5.0, 5.0, f64::NAN, 100.0];
    winsorize_cross_section(&mut vals, WinsorizeMode::Mad { k: 3.0 });
    assert!(vals[4].is_nan());
    assert!(vals[0].is_finite() && vals[5].is_finite());

    let mut short_vals = vec![1.0, 1000.0];
    winsorize_cross_section(
        &mut short_vals,
        WinsorizeMode::Percentile { lo: 0.05, hi: 0.95 },
    );
    assert_eq!(short_vals, vec![1.0, 1000.0]);

    // 2. Rank-deficient / perfectly collinear design matrix in OLS neutralization never emits NaN
    let y = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0];
    let x_collinear: Vec<Vec<f64>> = (1..=6)
        .map(|i| vec![1.0, i as f64, 2.0 * i as f64])
        .collect();
    let resid = neutralize_cross_section_ols(&y, &x_collinear, 1e-4);
    assert_eq!(resid.len(), 6);
    assert!(resid.iter().all(|v| v.is_finite()));
    let resid_sum: f64 = resid.iter().sum();
    assert!(
        resid_sum.abs() < 1e-2,
        "OLS residual mean should be near 0, got {resid_sum}"
    );

    // Mismatched dimensions fall back cleanly without panic
    assert_eq!(
        neutralize_cross_section_ols(&[1.0, 2.0], &[vec![1.0]], 1e-4),
        vec![1.0, 2.0]
    );

    // 3. Fama-MacBeth Newey-West t-stat on empty, N=1, and zero-variance constant slopes
    let (m0, t0, nw0) = compute_fama_macbeth(&[], 4);
    assert_eq!((m0, t0, nw0), (0.0, 0.0, 0.0));
    let (m1, t1, nw1) = compute_fama_macbeth(&[0.05], 4);
    assert!((m1 - 0.05).abs() < 1e-9 && t1 == 0.0 && nw1 == 0.0);
    let (mc, tc, nwc) = compute_fama_macbeth(&[0.02, 0.02, 0.02, 0.02, 0.02], 3);
    assert!((mc - 0.02).abs() < 1e-9 && tc == 0.0 && nwc.is_finite());
}

#[test]
fn trading_halt_event_blocks_submissions_and_resting_matches_until_resumed() {
    let mut cfg = ExecutionConfig::default();
    cfg.fee_bps = 0.0;
    cfg.slippage_bps = 0.0;
    cfg.spread_bps = 0.0;
    let mut engine = MatchingEngine::new(cfg);
    let risk = permissive_risk(100_000.0);
    let mut port = PortfolioAccountant::new(100_000.0);

    // Place a resting Buy Limit @ 95.0 before halt
    let mut rest = OrderRequest::simple("GME".into(), OrderSide::Buy, OrderType::Limit, 10.0);
    rest.limit_price = Some(95.0);
    let (r_ord, _) = engine.submit_order(
        rest,
        100,
        100.0,
        Some((99.0, 101.0)),
        false,
        &risk,
        &mut port,
    );
    assert!(r_ord.status.is_open());

    // Exchange triggers LULD Trading Halt
    let _ = engine.match_resting_orders(
        &MarketEvent::TradingHalt {
            symbol: "GME".into(),
            ts_ns: 200,
            halted: true,
            reason: "LULD Volatility Pause".into(),
        },
        &risk,
        &mut port,
    );

    // New order during halt must be rejected with `[HALT_GUARD]`
    let during_halt = OrderRequest::simple("GME".into(), OrderSide::Buy, OrderType::Market, 5.0);
    let (h_ord, h_fill) =
        engine.submit_order(during_halt, 250, 90.0, None, false, &risk, &mut port);
    assert!(h_fill.is_none());
    assert_eq!(h_ord.status, OrderStatus::RiskRejected);
    assert!(h_ord
        .reject_reason
        .unwrap_or_default()
        .contains("HALT_GUARD"));

    // Price tick crossing 95.0 during halt MUST NOT fill resting order!
    let halt_tick = MarketEvent::Tick(Tick {
        symbol: "GME".into(),
        ts_ns: 300,
        price: 90.0,
        size: 100.0,
        bid: 89.0,
        ask: 90.0,
        bid_size: 50.0,
        ask_size: 50.0,
    });
    assert!(engine
        .match_resting_orders(&halt_tick, &risk, &mut port)
        .is_empty());

    // Resume trading -> crossing tick now fills the resting order!
    let _ = engine.match_resting_orders(
        &MarketEvent::TradingHalt {
            symbol: "GME".into(),
            ts_ns: 400,
            halted: false,
            reason: String::new(),
        },
        &risk,
        &mut port,
    );
    let resume_tick = MarketEvent::Tick(Tick {
        symbol: "GME".into(),
        ts_ns: 500,
        price: 90.0,
        size: 100.0,
        bid: 89.0,
        ask: 90.0,
        bid_size: 50.0,
        ask_size: 50.0,
    });
    let fills = engine.match_resting_orders(&resume_tick, &risk, &mut port);
    assert_eq!(fills.len(), 1);
    assert!((fills[0].1.quantity - 10.0).abs() < 1e-6);
}

#[test]
fn oco_bracket_children_spawn_on_fill_and_gap_through_cancels_sibling() {
    let mut cfg = ExecutionConfig::default();
    cfg.fee_bps = 0.0;
    cfg.slippage_bps = 0.0;
    cfg.spread_bps = 0.0;
    let mut engine = MatchingEngine::new(cfg);
    let risk = permissive_risk(100_000.0);
    let mut port = PortfolioAccountant::new(100_000.0);

    let mut parent = OrderRequest::simple("AAPL".into(), OrderSide::Buy, OrderType::Market, 10.0);
    parent.take_profit = Some(220.0);
    parent.stop_loss = Some(180.0);
    let (_, p_fill) = engine.submit_order(
        parent,
        1_000,
        200.0,
        Some((199.9, 200.0)),
        false,
        &risk,
        &mut port,
    );
    assert!(p_fill.is_some());
    assert_eq!(
        engine.open_orders.len(),
        2,
        "TP and SL OCO children must spawn"
    );

    // Overnight gap-down opening bar at $170.00 (< $180.00 stop_loss) triggers SL at realistic gap price $170.00
    // AND atomically cancels the $220.00 TP sibling so open_orders becomes completely empty!
    let gap_bar = MarketEvent::Bar(Bar {
        symbol: "AAPL".into(),
        ts_ns: 2_000,
        open: 170.0,
        high: 175.0,
        low: 168.0,
        close: 172.0,
        volume: 10_000.0,
    });
    let child_fills = engine.match_resting_orders(&gap_bar, &risk, &mut port);
    assert_eq!(child_fills.len(), 1);
    assert!((child_fills[0].1.price - 170.0).abs() < 1e-6);
    assert!(
        engine.open_orders.is_empty(),
        "OCO sibling take-profit must be cancelled when stop-loss fills"
    );
}

#[test]
fn multi_currency_fx_ledger_handles_non_usd_fills_and_ignores_invalid_fx_rates() {
    let mut symbols = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));
    symbols.upsert(quantlab_core::SymbolProperties::preset_for("0700.HK"));
    symbols.set_fx_rate_to_base("HKD", 0.128);

    let mut port = PortfolioAccountant::with_config(100_000.0, AccountType::Margin, symbols)
        .with_fx_options(true, 2.0, 500.0);

    // Invalid FX updates (0.0, negative, NaN) must never corrupt existing valid 0.128 HKDUSD rate
    port.set_fx_rate("HKD", 0.0);
    port.set_fx_rate("HKD", -1.0);
    port.set_fx_rate("HKD", f64::NAN);
    assert!((port.fx_rate_for_ccy("HKD") - 0.128).abs() < 1e-9);

    let mut hk_fill = Fill {
        fill_id: "hk1".into(),
        order_id: "o_hk".into(),
        symbol: "0700.HK".into(),
        side: OrderSide::Buy,
        quantity: 100.0,
        price: 380.0, // 38,000 HKD * 0.128 = $4,864 USD
        fee: 10.0,
        slippage: 0.0,
        ts_ns: 1_000,
        realized_pnl: 0.0,
        is_maker: false,
    };
    port.apply_fill(&mut hk_fill);
    let snap = port.snapshot(2_000);
    assert!(snap.equity.is_finite() && snap.equity > 99_000.0 && snap.equity <= 100_000.0);
}

#[test]
fn gateway_wire_latency_defers_order_activation_and_models_inflight_cancel_race() {
    let mut cfg = ExecutionConfig::default();
    cfg.fee_bps = 0.0;
    cfg.slippage_bps = 0.0;
    cfg.spread_bps = 0.0;
    cfg.simulated_latency_us = 500; // 500,000 ns wire latency
    let mut engine = MatchingEngine::new(cfg);
    let risk = permissive_risk(100_000.0);
    let mut port = PortfolioAccountant::new(100_000.0);

    // Submit Limit Buy @ 100.0 at t = 1_000_000 ns -> effective on book at t = 1_500_000 ns
    let mut req = OrderRequest::simple("BTCUSDT".into(), OrderSide::Buy, OrderType::Limit, 1.0);
    req.limit_price = Some(100.0);
    let (ord, imm_fill) = engine.submit_order(
        req,
        1_000_000,
        99.0,
        Some((98.9, 99.0)),
        false,
        &risk,
        &mut port,
    );
    assert!(
        imm_fill.is_none(),
        "order must stay in-flight during 500us wire latency"
    );

    // Tick at t = 1_200_000 ns (< 1_500_000 ns) cannot fill the in-flight order yet!
    let early_tick = MarketEvent::Tick(Tick {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_200_000,
        price: 99.0,
        size: 5.0,
        bid: 98.9,
        ask: 99.0,
        bid_size: 5.0,
        ask_size: 5.0,
    });
    assert!(engine
        .match_resting_orders(&early_tick, &risk, &mut port)
        .is_empty());

    // Strategy sends cancel at t = 1_300_000 ns -> cancel arrives at exchange at t = 1_800_000 ns.
    // A crossing print at t = 1_600_000 ns (after order arrived at 1.5ms, BEFORE cancel arrives at 1.8ms)
    // WINS the race and fills the order!
    let _ = engine.cancel_order(&ord.id, 1_300_000);
    let race_tick = MarketEvent::Tick(Tick {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_600_000,
        price: 99.5,
        size: 5.0,
        bid: 99.4,
        ask: 99.5,
        bid_size: 5.0,
        ask_size: 5.0,
    });
    let fills = engine.match_resting_orders(&race_tick, &risk, &mut port);
    assert_eq!(
        fills.len(),
        1,
        "adverse fill must win when tick arrives before cancel wire latency"
    );
}
