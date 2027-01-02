//! Exhaustive storage, streaming Parquet, CSV injection, orderbook sanitization, and futures stitching boundary tests for `quantlab-data`.

use quantlab_core::{Bar, DatasetSchemaKind, MarketEvent, OrderBookLevel, OrderBookSnapshot, Tick};
use quantlab_data::{
    io::{
        bars_to_csv, orderbooks_to_csv, orderbooks_to_jsonl, parse_bars_csv, parse_orderbooks_csv,
        parse_orderbooks_jsonl, parse_ticks_csv, read_bars_parquet, read_ticks_parquet,
        sanitize_csv_cell, write_bars_parquet, write_l2_events_parquet, write_ticks_parquet,
    },
    merge_event_streams_kway, parse_dataset_spec, qualify_event, qualify_symbol_with_alias,
    sanitize_dataset_filename, stitch_contract_bars,
    validation::{sanitize_orderbook_snapshot, validate_and_sort_bars, validate_and_sort_ticks},
    AdjustmentMethod, ContinuousContractInput, KWayStreamingEventIter, RollRule,
    StreamingParquetEventIter,
};

#[test]
fn csv_dde_formula_injection_payloads_are_neutralized() {
    for payload in [
        "=CMD|' /C calc'!A0",
        "+1+1",
        "-2+3",
        "@SUM(A1:A10)",
        "\t=IMPORTXML()",
        "\r=HYPERLINK()",
        "   =EVIL()",
    ] {
        let safe = sanitize_csv_cell(payload);
        assert!(
            safe.starts_with('\''),
            "CSV injection payload {payload:?} was not neutralized: {safe:?}"
        );
    }
    assert_eq!(sanitize_csv_cell("BTCUSDT"), "BTCUSDT");
    assert_eq!(sanitize_csv_cell(""), "");
}

#[test]
fn dataset_filename_sanitizer_strips_directory_traversal_and_separators() {
    for raw in [
        "../../etc/passwd",
        "..\\..\\Windows\\System32",
        "foo/bar\\baz:qux",
    ] {
        let clean = sanitize_dataset_filename(raw);
        assert!(!clean.contains(".."), "traversal remained in {clean}");
        assert!(!clean.contains('/'), "slash remained in {clean}");
        assert!(!clean.contains('\\'), "backslash remained in {clean}");
    }
}

#[test]
fn bar_validator_drops_nan_negative_and_repairs_inverted_high_low_and_duplicates() {
    let raw_bars = vec![
        Bar {
            symbol: "SPY".into(),
            ts_ns: 300,
            open: 100.0,
            high: 105.0,
            low: 99.0,
            close: 102.0,
            volume: 50.0,
        },
        Bar {
            symbol: "SPY".into(),
            ts_ns: 100,
            open: -5.0,
            high: 100.0,
            low: 90.0,
            close: 95.0,
            volume: 10.0,
        },
        Bar {
            symbol: "SPY".into(),
            ts_ns: 200,
            open: f64::NAN,
            high: 100.0,
            low: 90.0,
            close: 95.0,
            volume: 10.0,
        },
        Bar {
            symbol: "   ".into(),
            ts_ns: 120,
            open: 100.0,
            high: 101.0,
            low: 99.0,
            close: 100.0,
            volume: 10.0,
        },
        Bar {
            symbol: "SPY".into(),
            ts_ns: 150,
            open: 100.0,
            high: 98.0,
            low: 101.0,
            close: 99.5,
            volume: 10.0,
        },
        Bar {
            symbol: "SPY".into(),
            ts_ns: 300,
            open: 100.0,
            high: 106.0,
            low: 99.0,
            close: 103.0,
            volume: 60.0,
        },
    ];
    let (clean_bars, rep) = validate_and_sort_bars(raw_bars);
    assert!(!clean_bars.is_empty());
    for w in clean_bars.windows(2) {
        assert!(w[0].ts_ns <= w[1].ts_ns);
    }
    for b in &clean_bars {
        assert!(b.open > 0.0 && b.high >= b.low && b.volume >= 0.0);
    }
    assert!(rep.dropped_rows >= 3);
    assert!(rep.duplicate_rows >= 1);
}

#[test]
fn tick_and_orderbook_validators_filter_zero_prices_and_flag_crossed_books() {
    let (clean_ticks, tick_rep) = validate_and_sort_ticks(vec![
        Tick {
            symbol: "BTC".into(),
            ts_ns: 20,
            price: 0.0,
            size: 1.0,
            bid: 0.0,
            ask: 0.0,
            bid_size: 0.0,
            ask_size: 0.0,
        },
        Tick {
            symbol: "BTC".into(),
            ts_ns: 10,
            price: 65_000.0,
            size: 0.5,
            bid: 64_999.0,
            ask: 65_001.0,
            bid_size: 1.0,
            ask_size: 1.0,
        },
    ]);
    assert_eq!(clean_ticks.len(), 1);
    assert_eq!(tick_rep.dropped_rows, 1);

    let ob_empty = sanitize_orderbook_snapshot(OrderBookSnapshot {
        symbol: "BTC".into(),
        ts_ns: 1,
        bids: vec![OrderBookLevel {
            price: -1.0,
            size: 5.0,
        }],
        asks: vec![OrderBookLevel {
            price: 100.0,
            size: 0.0,
        }],
    });
    assert!(ob_empty.is_none());

    let (ob_crossed, was_crossed) = sanitize_orderbook_snapshot(OrderBookSnapshot {
        symbol: "BTC".into(),
        ts_ns: 2,
        bids: vec![
            OrderBookLevel {
                price: 99.0,
                size: 1.0,
            },
            OrderBookLevel {
                price: 101.5,
                size: 1.0,
            },
            OrderBookLevel {
                price: 102.0,
                size: 2.0,
            },
        ],
        asks: vec![
            OrderBookLevel {
                price: 103.0,
                size: 1.0,
            },
            OrderBookLevel {
                price: 101.5,
                size: 1.0,
            },
            OrderBookLevel {
                price: 101.0,
                size: 3.0,
            },
        ],
    })
    .expect("valid levels exist");
    assert!(
        was_crossed,
        "bid 102 >= ask 101 must flag and repair crossed book"
    );
    assert_eq!(ob_crossed.bids[0].price, 99.0);
    assert_eq!(ob_crossed.asks[0].price, 103.0);
    assert!(ob_crossed.bids[0].price < ob_crossed.asks[0].price);

    // Locked top-of-book (bid == ask == 100.0) is also repaired strictly so spread > 0
    let (ob_locked, was_locked) = sanitize_orderbook_snapshot(OrderBookSnapshot {
        symbol: "BTC".into(),
        ts_ns: 3,
        bids: vec![
            OrderBookLevel {
                price: 100.0,
                size: 1.0,
            },
            OrderBookLevel {
                price: 99.5,
                size: 2.0,
            },
        ],
        asks: vec![
            OrderBookLevel {
                price: 100.0,
                size: 1.0,
            },
            OrderBookLevel {
                price: 100.5,
                size: 2.0,
            },
        ],
    })
    .expect("valid outer levels exist");
    assert!(was_locked);
    assert_eq!(ob_locked.bids[0].price, 99.5);
    assert_eq!(ob_locked.asks[0].price, 100.5);
}

#[test]
fn empty_bars_and_ticks_parquet_round_trip_and_streaming_open() {
    let tmp = std::env::temp_dir().join(format!("ql_empty_pq_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();

    let empty_bars_path = tmp.join("empty_bars.parquet");
    write_bars_parquet(&empty_bars_path, &[]).unwrap();
    assert!(read_bars_parquet(&empty_bars_path).unwrap().is_empty());
    let streamed_bars: Vec<MarketEvent> =
        StreamingParquetEventIter::open(&empty_bars_path, DatasetSchemaKind::Bars, 1)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
    assert!(streamed_bars.is_empty());

    let empty_ticks_path = tmp.join("empty_ticks.parquet");
    write_ticks_parquet(&empty_ticks_path, &[]).unwrap();
    assert!(read_ticks_parquet(&empty_ticks_path).unwrap().is_empty());

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn streaming_l2_parquet_batch_size_one_matches_large_batch_bit_for_bit() {
    let tmp = std::env::temp_dir().join(format!("ql_l2_pq_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let l2_path = tmp.join("mixed_l2.parquet");

    let mut events = Vec::new();
    for i in 0..35 {
        let ts = 1_700_000_000_000_000_000 + i * 1_000_000;
        if i % 2 == 0 {
            events.push(MarketEvent::OrderBook(OrderBookSnapshot {
                symbol: "BTCUSDT".into(),
                ts_ns: ts,
                bids: vec![OrderBookLevel {
                    price: 50_000.0 - i as f64,
                    size: 1.5,
                }],
                asks: vec![OrderBookLevel {
                    price: 50_001.0 + i as f64,
                    size: 2.0,
                }],
            }));
        } else {
            events.push(MarketEvent::Tick(Tick {
                symbol: "BTCUSDT".into(),
                ts_ns: ts,
                price: 50_000.5,
                size: 0.25,
                bid: 50_000.0,
                ask: 50_001.0,
                bid_size: 1.5,
                ask_size: 2.0,
            }));
        }
    }
    write_l2_events_parquet(&l2_path, &events, None).unwrap();

    let s1: Vec<MarketEvent> =
        StreamingParquetEventIter::open(&l2_path, DatasetSchemaKind::OrderBookL2, 1)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
    let s4096: Vec<MarketEvent> =
        StreamingParquetEventIter::open(&l2_path, DatasetSchemaKind::OrderBookL2, 4096)
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
    assert_eq!(s1.len(), events.len());
    assert_eq!(s1.len(), s4096.len());
    for (a, b) in s1.iter().zip(s4096.iter()) {
        assert_eq!(a.ts_ns(), b.ts_ns());
        assert_eq!(a.symbol(), b.symbol());
        assert!((a.last_price() - b.last_price()).abs() < 1e-9);
    }

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn kway_streaming_merge_preserves_venue_alias_and_deterministic_tie_order() {
    let tmp = std::env::temp_dir().join(format!("ql_kway_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();
    let p_a = tmp.join("venue_a.parquet");
    let p_b = tmp.join("venue_b.parquet");

    let bars_a = vec![
        Bar {
            symbol: "BTCUSDT".into(),
            ts_ns: 100,
            open: 10.0,
            high: 10.0,
            low: 10.0,
            close: 10.0,
            volume: 1.0,
        },
        Bar {
            symbol: "BTCUSDT".into(),
            ts_ns: 200,
            open: 11.0,
            high: 11.0,
            low: 11.0,
            close: 11.0,
            volume: 1.0,
        },
    ];
    let bars_b = vec![
        Bar {
            symbol: "BTCUSDT".into(),
            ts_ns: 100,
            open: 10.5,
            high: 10.5,
            low: 10.5,
            close: 10.5,
            volume: 2.0,
        },
        Bar {
            symbol: "BTCUSDT".into(),
            ts_ns: 150,
            open: 10.8,
            high: 10.8,
            low: 10.8,
            close: 10.8,
            volume: 2.0,
        },
    ];
    write_bars_parquet(&p_a, &bars_a).unwrap();
    write_bars_parquet(&p_b, &bars_b).unwrap();

    let iter_a = StreamingParquetEventIter::open(&p_a, DatasetSchemaKind::Bars, 1).unwrap();
    let iter_b = StreamingParquetEventIter::open(&p_b, DatasetSchemaKind::Bars, 1).unwrap();
    let merged: Vec<MarketEvent> = KWayStreamingEventIter::new_with_aliases(
        vec![iter_a, iter_b],
        vec![Some("SPOT".to_string()), Some("PERP".to_string())],
    )
    .map(|r| r.unwrap())
    .collect();
    assert_eq!(merged.len(), 4);
    assert_eq!(merged[0].ts_ns(), 100);
    assert_eq!(merged[0].symbol(), "BTCUSDT@SPOT");
    assert_eq!(merged[1].ts_ns(), 100);
    assert_eq!(merged[1].symbol(), "BTCUSDT@PERP");
    assert_eq!(merged[2].ts_ns(), 150);
    assert_eq!(merged[3].ts_ns(), 200);

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn dataset_spec_alias_idempotence_and_csv_jsonl_orderbook_round_trips() {
    assert_eq!(
        parse_dataset_spec("btc-1m@BINANCE"),
        ("btc-1m", Some("BINANCE"))
    );
    assert_eq!(parse_dataset_spec("btc-1m@"), ("btc-1m@", None));
    assert_eq!(
        qualify_symbol_with_alias("BTCUSDT@SPOT", "SPOT"),
        "BTCUSDT@SPOT"
    );
    let sample_bar = Bar {
        symbol: "BTCUSDT".into(),
        ts_ns: 100,
        open: 10.0,
        high: 10.0,
        low: 10.0,
        close: 10.0,
        volume: 1.0,
    };
    let ev_q = qualify_event(MarketEvent::Bar(sample_bar.clone()), "spot");
    assert_eq!(ev_q.symbol(), "BTCUSDT@SPOT");
    assert_eq!(merge_event_streams_kway(vec![vec![], vec![ev_q]]).len(), 1);

    let csv_str = bars_to_csv(&[sample_bar]).unwrap();
    assert_eq!(
        parse_bars_csv(csv_str.as_bytes(), "BTCUSDT").unwrap().len(),
        1
    );

    let ticks_csv =
        "timestamp,price,size,bid,ask\n2026-01-01T00:00:00Z,50000.0,0.5,49999.0,50001.0\n";
    assert_eq!(
        parse_ticks_csv(ticks_csv.as_bytes(), "BTCUSDT")
            .unwrap()
            .len(),
        1
    );

    let books = vec![OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_700_000_000_000_000_000,
        bids: vec![OrderBookLevel {
            price: 50_000.0,
            size: 1.2,
        }],
        asks: vec![OrderBookLevel {
            price: 50_001.0,
            size: 0.8,
        }],
    }];
    let ob_csv = orderbooks_to_csv(&books).unwrap();
    assert_eq!(
        parse_orderbooks_csv(ob_csv.as_bytes(), "BTCUSDT")
            .unwrap()
            .len(),
        1
    );
    let ob_jsonl = orderbooks_to_jsonl(&books).unwrap();
    assert_eq!(
        parse_orderbooks_jsonl(ob_jsonl.as_bytes(), "BTCUSDT")
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn continuous_futures_stitcher_panama_and_ratio_roll_eliminate_contango_basis_jump() {
    let day_ns = 86_400_000_000_000_i64;
    let c1 = ContinuousContractInput {
        symbol: "ESH26".into(),
        dataset: "esh26".into(),
        expiry_ts_ns: 10 * day_ns,
        open_interest: Some(100_000.0),
    };
    let c2 = ContinuousContractInput {
        symbol: "ESM26".into(),
        dataset: "esm26".into(),
        expiry_ts_ns: 40 * day_ns,
        open_interest: Some(120_000.0),
    };
    let b1: Vec<Bar> = (1..=10)
        .map(|d| Bar {
            symbol: "ESH26".into(),
            ts_ns: d * day_ns,
            open: 5000.0 + d as f64 * 10.0,
            high: 5005.0 + d as f64 * 10.0,
            low: 4995.0 + d as f64 * 10.0,
            close: 5000.0 + d as f64 * 10.0,
            volume: if d >= 7 { 1_000.0 } else { 50_000.0 },
        })
        .collect();
    let b2: Vec<Bar> = (5..=15)
        .map(|d| Bar {
            symbol: "ESM26".into(),
            ts_ns: d * day_ns,
            open: 5050.0 + d as f64 * 10.0,
            high: 5055.0 + d as f64 * 10.0,
            low: 5045.0 + d as f64 * 10.0,
            close: 5050.0 + d as f64 * 10.0,
            volume: if d >= 7 { 80_000.0 } else { 5_000.0 },
        })
        .collect();

    assert!(stitch_contract_bars(
        "ES1!",
        &[(c1.clone(), b1.clone())],
        RollRule::default(),
        AdjustmentMethod::PanamaAdditive
    )
    .is_err());
    assert!(stitch_contract_bars(
        "   ",
        &[(c1.clone(), b1.clone()), (c2.clone(), b2.clone())],
        RollRule::default(),
        AdjustmentMethod::PanamaAdditive
    )
    .is_err());

    let (panama_bars, rolls, cas) = stitch_contract_bars(
        "ES1!",
        &[(c1.clone(), b1.clone()), (c2.clone(), b2.clone())],
        RollRule::VolumeCrossover {
            consecutive_bars: 1,
        },
        AdjustmentMethod::PanamaAdditive,
    )
    .unwrap();
    assert_eq!(rolls.len(), 1);
    assert_eq!(cas.len(), 0);
    let (_, _, unadj_cas) = stitch_contract_bars(
        "ES1!",
        &[(c1.clone(), b1.clone()), (c2.clone(), b2.clone())],
        RollRule::VolumeCrossover {
            consecutive_bars: 1,
        },
        AdjustmentMethod::Unadjusted,
    )
    .unwrap();
    assert_eq!(unadj_cas.len(), 1);
    assert!((panama_bars.last().unwrap().close - 5200.0).abs() < 1e-9);
    for w in panama_bars.windows(2) {
        assert!(
            ((w[1].close - w[0].close) - 10.0).abs() < 1e-6,
            "unexpected roll basis jump in Panama series: {} -> {}",
            w[0].close,
            w[1].close
        );
    }

    let (ratio_bars, _, _) = stitch_contract_bars(
        "ES1!",
        &[(c1, b1), (c2, b2)],
        RollRule::CalendarDaysBeforeExpiry { days: 3 },
        AdjustmentMethod::RatioMultiplicative,
    )
    .unwrap();
    assert!(ratio_bars.iter().all(|b| b.close > 0.0 && b.low > 0.0));
}

#[test]
fn three_contract_same_root_symbol_panama_back_adjustment_eliminates_both_roll_jumps() {
    let day_ns = 86_400_000_000_000_i64;
    // All three individual contract datasets carry raw symbol "ES" (differentiated by expiry_ts_ns)
    let c1 = ContinuousContractInput {
        symbol: "ES".into(),
        dataset: "es_h26".into(),
        expiry_ts_ns: 5 * day_ns,
        open_interest: None,
    };
    let c2 = ContinuousContractInput {
        symbol: "ES".into(),
        dataset: "es_m26".into(),
        expiry_ts_ns: 10 * day_ns,
        open_interest: None,
    };
    let c3 = ContinuousContractInput {
        symbol: "ES".into(),
        dataset: "es_u26".into(),
        expiry_ts_ns: 15 * day_ns,
        open_interest: None,
    };
    let mk_bars = |start_d: i64, end_d: i64, base: f64| -> Vec<Bar> {
        (start_d..=end_d)
            .map(|d| Bar {
                symbol: "ES".into(),
                ts_ns: d * day_ns,
                open: base + d as f64 * 5.0,
                high: base + d as f64 * 5.0 + 2.0,
                low: base + d as f64 * 5.0 - 2.0,
                close: base + d as f64 * 5.0,
                volume: 10_000.0,
            })
            .collect()
    };
    let (panama, rolls, _) = stitch_contract_bars(
        "ES1!",
        &[
            (c1, mk_bars(1, 5, 5000.0)),
            (c2, mk_bars(4, 10, 5040.0)),
            (c3, mk_bars(9, 15, 5095.0)),
        ],
        RollRule::CalendarDaysBeforeExpiry { days: 1 },
        AdjustmentMethod::PanamaAdditive,
    )
    .unwrap();
    assert_eq!(rolls.len(), 2);
    for w in panama.windows(2) {
        assert!(
            ((w[1].close - w[0].close) - 5.0).abs() < 1e-6,
            "multi-roll same-root-symbol Panama jump detected: {} -> {}",
            w[0].close,
            w[1].close
        );
    }
}
