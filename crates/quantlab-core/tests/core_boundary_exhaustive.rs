//! Exhaustive numerical, invariant, adversarial, and boundary tests for `quantlab-core`.

use chrono::NaiveDate;
use quantlab_core::{
    baw_american_price, black76_price, bsm_greeks, bsm_price, compute_indicator_series,
    crr_binomial_price, dedup_sort_corporate_actions, estimate_barra_factor_covariance,
    estimate_ledoit_wolf_covariance, fit_svi_smile, hkex_part_a_tick_size, implied_volatility,
    list_supported_indicators, millis_to_ns, optimize_equity_basket, parse_option_symbol,
    parse_qualified_symbol, parse_timestamp_ns, AssetClass, Bar, BarConsolidator, CorporateAction,
    CorporateActionKind, CovarianceModel, DateRule, EquityBasketAssetInput,
    EquityBasketOptimizeRequest, EquityFundamentalRecord, EquityMandateMode, ExchangeCalendar,
    ExerciseStyle, GicsSector, HistoryBuffer, IndicatorRegistry, LatencyTracker, MarketEvent,
    OptionRight, OrderBookLevel, OrderBookSnapshot, OrderSide, Resolution, ScheduledRule,
    SymbolMicrostructureTracker, SymbolProperties, SymbolPropertiesRegistry, Tick, TimeRule,
    TradingSessionKind,
};

#[test]
fn timestamp_parser_rejects_malformed_and_non_leap_feb29() {
    assert_eq!(parse_timestamp_ns(""), None);
    assert_eq!(parse_timestamp_ns("   \t\n  "), None);
    assert_eq!(parse_timestamp_ns("not-a-timestamp"), None);
    assert_eq!(parse_timestamp_ns("2025-02-29"), None);
    assert_eq!(parse_timestamp_ns("2026-13-01T00:00:00Z"), None);
    assert!(parse_timestamp_ns("2024-02-29").is_some());
    assert!(parse_timestamp_ns("2024-02-29T23:59:59.999999999Z").is_some());
}

#[test]
fn timestamp_epoch_unit_disambiguation_and_i64_saturation_boundaries() {
    assert_eq!(parse_timestamp_ns("0"), Some(0));
    assert_eq!(
        parse_timestamp_ns("1700000000"),
        Some(1_700_000_000_000_000_000)
    );
    assert_eq!(parse_timestamp_ns("99999999999"), Some(i64::MAX));
    assert_eq!(
        parse_timestamp_ns("100000000000"),
        Some(100_000_000_000_i64.saturating_mul(1_000_000))
    );
    assert_eq!(parse_timestamp_ns("99999999999999"), Some(i64::MAX));
    assert_eq!(
        parse_timestamp_ns("100000000000000"),
        Some(100_000_000_000_000_i64.saturating_mul(1_000))
    );
    assert_eq!(
        parse_timestamp_ns("1700000000123456789"),
        Some(1_700_000_000_123_456_789)
    );
    assert_eq!(millis_to_ns(i64::MAX), i64::MAX);
    assert_eq!(millis_to_ns(i64::MIN), i64::MIN);
}

#[test]
fn qualified_symbol_and_resolution_parsing_edge_cases() {
    assert_eq!(
        parse_qualified_symbol("  btcusdt@BINANCE_FUTURES "),
        ("BTCUSDT".to_string(), Some("binance_futures".to_string()))
    );
    assert_eq!(parse_qualified_symbol("SPY@"), ("SPY@".to_string(), None));
    assert_eq!(
        parse_qualified_symbol("@BINANCE"),
        ("@BINANCE".to_string(), None)
    );
    assert_eq!(parse_qualified_symbol("   "), ("".to_string(), None));

    assert_eq!(Resolution::parse("TICK"), Some(Resolution::Tick));
    assert_eq!(Resolution::parse(" 1s "), Some(Resolution::Second));
    assert_eq!(Resolution::parse("1m"), Some(Resolution::Minute));
    assert_eq!(Resolution::parse("1H"), Some(Resolution::Hour));
    assert_eq!(Resolution::parse("daily"), Some(Resolution::Daily));
    assert_eq!(Resolution::parse("weekly"), None);
    assert_eq!(Resolution::Tick.bar_period_secs(), None);
}

#[test]
fn all_22_indicators_return_empty_on_empty_slice() {
    let descriptors = list_supported_indicators();
    assert!(descriptors.len() >= 22);
    for d in &descriptors {
        let empty = compute_indicator_series(&[], &d.code, 14, 2.0);
        assert!(empty.is_empty(), "expected empty output for {}", d.code);
    }
}

#[test]
fn all_22_indicators_survive_period_zero_flat_bars_and_flash_crash() {
    let descriptors = list_supported_indicators();
    let mut crash_bars = Vec::new();
    let prices = [
        50_000.0, 50_000.0, 1e-6, 1e-6, 0.0, 0.0, 50_000.0, 49_999.5, 50_001.0,
    ];
    for i in 0..60 {
        let px = prices[i % prices.len()];
        crash_bars.push(Bar {
            symbol: "BTCUSDT".into(),
            ts_ns: (i as i64 + 1) * 60_000_000_000,
            open: px,
            high: px,
            low: px,
            close: px,
            volume: if i % 3 == 0 { 0.0 } else { 10.0 },
        });
    }

    for d in &descriptors {
        for period in [0_usize, 1, 14] {
            let out = compute_indicator_series(&crash_bars, &d.code, period, 2.0);
            for (_, iv) in &out {
                assert!(
                    iv.value.is_finite(),
                    "non-finite primary value in {} (period={}): {}",
                    d.code,
                    period,
                    iv.value
                );
                for (aux_k, aux_v) in &iv.auxiliary {
                    assert!(
                        aux_v.is_finite(),
                        "non-finite aux {aux_k} in {} (period={}): {aux_v}",
                        d.code,
                        period
                    );
                }
            }
        }
    }
}

#[test]
fn rolling_o1_sma_accumulator_resists_catastrophic_cancellation_over_5000_bars() {
    let mut drift_bars = Vec::with_capacity(5_000);
    for i in 0..5_000 {
        let px = 100.0 + ((i * 37) % 113) as f64 * 0.37 + if i % 2 == 0 { 1e6 } else { 0.0 };
        drift_bars.push(Bar {
            symbol: "SPY".into(),
            ts_ns: (i as i64 + 1) * 60_000_000_000,
            open: px,
            high: px + 1.0,
            low: (px - 1.0).max(0.01),
            close: px,
            volume: 100.0 + (i % 19) as f64,
        });
    }
    let sma_series = compute_indicator_series(&drift_bars, "sma", 20, 0.0);
    let last_sma = sma_series.last().unwrap().1.value;
    let exact_sma: f64 = drift_bars[drift_bars.len() - 20..]
        .iter()
        .map(|b| b.close)
        .sum::<f64>()
        / 20.0;
    assert!(
        (last_sma - exact_sma).abs() < 1e-5,
        "O(1) SMA drifted from exact mean: got {last_sma}, expected {exact_sma}"
    );
}

#[test]
fn options_bsm_black76_and_greeks_handle_nan_inf_zero_and_negative_ttm() {
    for bad in [0.0, -10.0, f64::NAN, f64::INFINITY] {
        assert_eq!(
            bsm_price(bad, 100.0, 0.5, 0.05, 0.0, 0.2, OptionRight::Call),
            0.0
        );
        assert_eq!(
            bsm_price(100.0, bad, 0.5, 0.05, 0.0, 0.2, OptionRight::Put),
            0.0
        );
        assert_eq!(
            black76_price(bad, 100.0, 0.5, 0.05, 0.2, OptionRight::Call),
            0.0
        );
        let g = bsm_greeks(bad, 100.0, 0.5, 0.05, 0.0, 0.2, OptionRight::Call);
        assert_eq!(g.delta, 0.0);
        assert_eq!(g.gamma, 0.0);
    }

    assert!((bsm_price(125.0, 100.0, 0.0, 0.05, 0.02, 0.3, OptionRight::Call) - 25.0).abs() < 1e-9);
    assert!((bsm_price(80.0, 100.0, -0.25, 0.05, 0.02, 0.3, OptionRight::Put) - 20.0).abs() < 1e-9);
}

#[test]
fn options_negative_rate_put_call_parity_and_american_early_exercise_dominance() {
    let c_neg_r = bsm_price(100.0, 100.0, 1.0, -0.02, 0.0, 0.25, OptionRight::Call);
    let p_neg_r = bsm_price(100.0, 100.0, 1.0, -0.02, 0.0, 0.25, OptionRight::Put);
    let parity_rhs = 100.0 - 100.0 * (0.02_f64).exp();
    assert!(((c_neg_r - p_neg_r) - parity_rhs).abs() < 1e-7);

    let euro_put = bsm_price(75.0, 100.0, 1.0, 0.08, 0.0, 0.25, OptionRight::Put);
    let baw_put = baw_american_price(75.0, 100.0, 1.0, 0.08, 0.0, 0.25, OptionRight::Put);
    let crr_put = crr_binomial_price(
        75.0,
        100.0,
        1.0,
        0.08,
        0.0,
        0.25,
        OptionRight::Put,
        128,
        true,
    );
    assert!(baw_put >= euro_put - 1e-6 && baw_put >= 25.0 - 1e-6);
    assert!(crr_put >= euro_put - 1e-6 && crr_put >= 25.0 - 1e-6);
}

#[test]
fn implied_volatility_arbitrage_clamping_symbol_parser_and_svi_guardrails() {
    for bad_mkt in [0.0, -5.0, 0.01, 50_000.0, f64::NAN, f64::INFINITY] {
        let iv = implied_volatility(
            bad_mkt,
            100.0,
            80.0,
            0.5,
            0.05,
            0.0,
            OptionRight::Call,
            ExerciseStyle::European,
        );
        assert!(
            iv.is_finite() && (1e-4..=12.0).contains(&iv),
            "IV solver escaped [1e-4, 12.0] for mkt={bad_mkt}: got {iv}"
        );
    }

    for invalid_sym in [
        "",
        "SPY",
        "BTCUSDT",
        "SPY261399C00500000",
        "BTC-BADDATE-50000-X",
    ] {
        assert!(
            parse_option_symbol(invalid_sym).is_none(),
            "expected None for malformed option symbol {invalid_sym}"
        );
    }
    assert!(fit_svi_smile(&[(90.0, 0.25), (100.0, 0.22)], 100.0, 0.25).is_none());
    assert!(fit_svi_smile(
        &[
            (80.0, 0.3),
            (90.0, 0.25),
            (100.0, 0.22),
            (110.0, 0.24),
            (120.0, 0.28)
        ],
        0.0,
        0.25
    )
    .is_none());
}

#[test]
fn ledoit_wolf_and_barra_covariance_remain_positive_definite_on_collinear_rank_deficient_matrix() {
    assert!(estimate_ledoit_wolf_covariance(&[], 252.0).0.is_empty());
    let (t1_cov, _) = estimate_ledoit_wolf_covariance(&[vec![0.01], vec![-0.01]], 252.0);
    assert_eq!(t1_cov.len(), 2);
    assert!(t1_cov[0][0] > 0.0 && t1_cov[1][1] > 0.0);

    let base = vec![0.01, -0.02, 0.015, -0.005, 0.02, -0.01];
    let mut rets: Vec<Vec<f64>> = Vec::new();
    for i in 0..8 {
        let series = if i == 0 {
            vec![0.0; 6]
        } else if i % 2 == 0 {
            base.clone()
        } else {
            base.iter().map(|r| -2.0 * r).collect()
        };
        rets.push(series);
    }

    let (lw_cov, shrink_delta) = estimate_ledoit_wolf_covariance(&rets, 252.0);
    assert_eq!(lw_cov.len(), 8);
    assert!((0.0..=1.0).contains(&shrink_delta));
    let probe = [1.0, -1.0, 0.5, -0.5, 0.25, -0.25, 0.8, -0.8];
    let mut qf = 0.0;
    for i in 0..8 {
        assert!(lw_cov[i][i] > 0.0 && lw_cov[i][i].is_finite());
        for j in 0..8 {
            assert!((lw_cov[i][j] - lw_cov[j][i]).abs() < 1e-10);
            qf += probe[i] * lw_cov[i][j] * probe[j];
        }
    }
    assert!(qf > 0.0, "Ledoit-Wolf covariance must be positive definite");

    let betas = vec![1.1; 8];
    let sectors = vec![GicsSector::InformationTechnology; 8];
    let barra_cov = estimate_barra_factor_covariance(&rets, &betas, &sectors, 252.0);
    let mut barra_qf = 0.0;
    for i in 0..8 {
        for j in 0..8 {
            barra_qf += probe[i] * barra_cov[i][j] * probe[j];
        }
    }
    assert!(barra_qf > 0.0, "Barra covariance must be positive definite");
}

#[test]
fn equity_basket_optimizer_empty_rejection_and_zero_adv_weight_lock() {
    assert!(optimize_equity_basket(&EquityBasketOptimizeRequest::default()).is_err());

    let locked_req = EquityBasketOptimizeRequest {
        mandate: EquityMandateMode::DollarNeutralLongShort,
        assets: vec![
            EquityBasketAssetInput {
                symbol: "A".into(),
                alpha: 10.0,
                beta: 1.0,
                sector: GicsSector::Financials,
                adv_usd: Some(1_000_000.0),
                prev_weight: 0.20,
                benchmark_weight: 0.0,
                volatility: 0.20,
            },
            EquityBasketAssetInput {
                symbol: "B".into(),
                alpha: -10.0,
                beta: 1.0,
                sector: GicsSector::Energy,
                adv_usd: Some(1_000_000.0),
                prev_weight: -0.20,
                benchmark_weight: 0.0,
                volatility: 0.20,
            },
        ],
        covariance_model: CovarianceModel::LedoitWolf,
        capital_usd: 1_000_000.0,
        gross_leverage: 0.40,
        min_weight: -0.50,
        max_weight: 0.50,
        max_adv_pct: Some(0.0),
        ..Default::default()
    };
    let locked_res = optimize_equity_basket(&locked_req).unwrap();
    assert!((locked_res.weights["A"] - 0.20).abs() < 1e-6);
    assert!((locked_res.weights["B"] + 0.20).abs() < 1e-6);
}

#[test]
fn hkex_part_a_tick_tiers_passive_quote_rounding_and_fx_nan_guard() {
    assert!((hkex_part_a_tick_size(0.0) - 0.01).abs() < 1e-9);
    assert!((hkex_part_a_tick_size(f64::NAN) - 0.01).abs() < 1e-9);
    assert!((hkex_part_a_tick_size(0.249) - 0.001).abs() < 1e-9);
    assert!((hkex_part_a_tick_size(0.25) - 0.005).abs() < 1e-9);
    assert!((hkex_part_a_tick_size(0.495) - 0.005).abs() < 1e-9);
    assert!((hkex_part_a_tick_size(0.50) - 0.01).abs() < 1e-9);
    assert!((hkex_part_a_tick_size(9.99) - 0.01).abs() < 1e-9);
    assert!((hkex_part_a_tick_size(10.00) - 0.02).abs() < 1e-9);
    assert!((hkex_part_a_tick_size(4998.0) - 2.0).abs() < 1e-9);
    assert!((hkex_part_a_tick_size(5000.0) - 5.0).abs() < 1e-9);

    let hk_props = SymbolProperties::preset_for("0700.HK");
    let raw_px = 380.13;
    let buy_q = hk_props.quantize_passive_quote_price(raw_px, OrderSide::Buy);
    let sell_q = hk_props.quantize_passive_quote_price(raw_px, OrderSide::Sell);
    assert!(buy_q <= raw_px + 1e-9);
    assert!(sell_q >= raw_px - 1e-9);
    assert!(sell_q > buy_q);
    assert_eq!(hk_props.quantize_qty_toward_zero(99.9), 0.0);
    assert_eq!(hk_props.quantize_qty_toward_zero(150.0), 100.0);

    let mut reg = SymbolPropertiesRegistry::new("USD", Some(AssetClass::Equity));
    reg.set_fx_rate_to_base("HKD", 0.128);
    reg.set_fx_rate_to_base("HKD", -5.0);
    reg.set_fx_rate_to_base("HKD", f64::NAN);
    assert!((reg.fx_rate_for(&hk_props) - 0.128).abs() < 1e-9);
}

#[test]
fn exchange_calendar_holidays_early_close_and_scheduled_rule_once_per_day_guard() {
    let nyse = ExchangeCalendar::Nyse;
    assert!(nyse.is_holiday(NaiveDate::from_ymd_opt(2026, 7, 3).unwrap()));
    assert!(nyse.is_early_close(NaiveDate::from_ymd_opt(2026, 11, 27).unwrap()));
    assert_eq!(
        ExchangeCalendar::Crypto24x7.classify_session(1_700_000_000_000_000_000),
        TradingSessionKind::Regular
    );

    let mut rule = ScheduledRule::new(
        "open_bell".to_string(),
        nyse,
        DateRule::EveryTradingDay,
        TimeRule::AfterMarketOpen { minutes: 5 },
    );
    let open_ts = parse_timestamp_ns("2026-01-05T14:34:59Z").unwrap();
    let fire_ts = parse_timestamp_ns("2026-01-05T14:35:00Z").unwrap();
    let repeat_ts = parse_timestamp_ns("2026-01-05T14:36:00Z").unwrap();
    assert!(!rule.check_and_fire(open_ts));
    assert!(rule.check_and_fire(fire_ts));
    assert!(!rule.check_and_fire(repeat_ts));
}

#[test]
fn history_buffer_capacity_one_eviction_and_strict_nanosecond_pit_gate() {
    let mut hb = HistoryBuffer::new(0);
    hb.set_pit_metadata(
        vec![EquityFundamentalRecord {
            symbol: "AAPL".into(),
            report_period: "2025-12-31".into(),
            filing_ts_ns: 1_000,
            market_cap: Some(3e12),
            shares_outstanding: Some(15e9),
            sector: GicsSector::InformationTechnology,
            industry: String::new(),
            pe_ratio: Some(28.0),
            pb_ratio: None,
            ps_ratio: None,
            ev_ebitda: None,
            roe: None,
            roa: None,
            gross_margin: None,
            operating_margin: None,
            debt_to_equity: None,
            fcf_yield: None,
            revenue_growth_yoy: None,
            eps_growth_yoy: None,
            dividend_yield: None,
        }],
        Vec::new(),
    );
    assert!(hb.pit_fundamental_record("AAPL", 999).is_none());
    assert!(hb.pit_fundamental_record("AAPL", 1_000).is_some());

    for i in 1..=18 {
        hb.push_bar(Bar {
            symbol: "AAPL".into(),
            ts_ns: i * 10,
            open: 100.0 + i as f64,
            high: 101.0 + i as f64,
            low: 99.0 + i as f64,
            close: 100.0 + i as f64,
            volume: 10.0,
        });
    }
    // Capacity=0 clamps safely to floor=16 and evicts oldest bars cleanly
    assert_eq!(hb.len_for("AAPL"), 16);
    assert_eq!(hb.latest_bar("AAPL").unwrap().close, 118.0);
}

#[test]
fn microstructure_empty_orderbook_bar_consolidator_and_latency_tracker_extremes() {
    let mut ms = SymbolMicrostructureTracker::new("BTCUSDT");
    let snap_empty = ms.update_orderbook(&OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 1,
        bids: vec![],
        asks: vec![],
    });
    assert!(snap_empty.microprice.is_finite());

    let snap_zero_sz = ms.update_orderbook(&OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 2,
        bids: vec![OrderBookLevel {
            price: 100.0,
            size: 0.0,
        }],
        asks: vec![OrderBookLevel {
            price: 100.0,
            size: 0.0,
        }],
    });
    assert!(snap_zero_sz.microprice.is_finite() && snap_zero_sz.obi_l1.is_finite());

    let mut cons = BarConsolidator::new("BTCUSDT", 60);
    assert!(cons.flush().is_none());
    assert!(cons
        .update_tick(&Tick {
            symbol: "ETHUSDT".into(),
            ts_ns: 1_000_000_000,
            price: 3000.0,
            size: 1.0,
            bid: 2999.0,
            ask: 3001.0,
            bid_size: 1.0,
            ask_size: 1.0,
        })
        .is_none());

    let mut lt = LatencyTracker::new(0);
    assert_eq!(lt.report().sample_count, 0);
    lt.record_ns(0);
    lt.record_ns(u64::MAX / 2);
    let rep = lt.report();
    assert_eq!(rep.sample_count, 2);
    assert!(rep.p99_us.is_finite());
}

#[test]
fn corporate_action_dedup_case_insensitivity_and_indicator_registry_keying() {
    let mut cas = vec![
        CorporateAction {
            symbol: "AAPL".into(),
            ts_ns: 200,
            kind: CorporateActionKind::Split { ratio: 4.0 },
        },
        CorporateAction {
            symbol: "aapl".into(),
            ts_ns: 200,
            kind: CorporateActionKind::Split { ratio: 4.0 },
        },
        CorporateAction {
            symbol: "AAPL".into(),
            ts_ns: 100,
            kind: CorporateActionKind::Dividend {
                cash_per_share: 0.25,
                pay_ts_ns: None,
                withholding_tax_rate: 0.0,
            },
        },
    ];
    dedup_sort_corporate_actions(&mut cas);
    assert_eq!(cas.len(), 2);
    assert_eq!(cas[0].ts_ns, 100);
    assert_eq!(cas[1].ts_ns, 200);

    let mut reg_ind = IndicatorRegistry::new();
    let k = reg_ind.register_sma("AAPL", 2);
    let _ = MarketEvent::Bar(Bar {
        symbol: "AAPL".into(),
        ts_ns: 1,
        open: 10.0,
        high: 10.0,
        low: 10.0,
        close: 10.0,
        volume: 1.0,
    });
    assert!(!k.is_empty());
}
