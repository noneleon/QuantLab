use super::*;
use anyhow::Result;
use chrono::{TimeZone, Utc};
use quantlab_core::{Bar, DatasetSchemaKind, MarketEvent, OrderBookLevel, OrderBookSnapshot, Tick};
use std::sync::Arc;

#[test]
fn rejects_malformed_csv_missing_required_headers_and_skips_bad_rows() {
    let missing_open = b"timestamp,high,low,close\n2024-01-01,10,9,9.5\n";
    assert!(parse_bars_csv(missing_open, "SPY").is_err());

    let missing_ts = b"open,high,low,close\n10,11,9,10.5\n";
    assert!(parse_bars_csv(missing_ts, "SPY").is_err());

    let missing_tick_px = b"timestamp,size\n1700000000,5\n";
    assert!(parse_ticks_csv(missing_tick_px, "BTCUSDT").is_err());

    let mixed_rows = b"timestamp,symbol,open,high,low,close,volume\n\
        2024-01-02 09:30:00,spy,100,102,99,101,1500\n\
        not-a-date,spy,100,102,99,101,1500\n\
        2024-01-02 09:31:00,,101,bad_num,100,102,900\n\
        2024-01-02 09:32:00,  ,101,103,100,102.5,2500\n";
    let bars = parse_bars_csv(mixed_rows, "QQQ").unwrap();
    assert_eq!(bars.len(), 2);
    assert_eq!(bars[0].symbol, "SPY");
    assert_eq!(bars[1].symbol, "QQQ");
    assert!((bars[1].close - 102.5).abs() < 1e-9);
}

#[test]
fn rejects_corrupt_parquet_files_gracefully() {
    let tmp_path =
        std::env::temp_dir().join(format!("ql_corrupt_pq_{}.parquet", uuid::Uuid::new_v4()));
    std::fs::write(&tmp_path, b"NOT_A_VALID_PARQUET_MAGIC_PAYLOAD").unwrap();
    assert!(read_bars_parquet(&tmp_path).is_err());
    assert!(read_ticks_parquet(&tmp_path).is_err());
    assert!(read_orderbooks_parquet(&tmp_path).is_err());
    let _ = std::fs::remove_file(&tmp_path);
}

#[test]
fn sanitizes_csv_formula_injection_prefixes() {
    for dangerous in [
        "=CMD|' /C calc'!A0",
        "+SUM(A1:A2)",
        "-2+3",
        "@IMPORTXML()",
        "  =HYPERLINK(\"http://evil\")",
        "\t=1+1",
        "\r=1+1",
    ] {
        let safe = sanitize_csv_cell(dangerous);
        assert!(
            safe.starts_with('\''),
            "Expected leading apostrophe escape for {dangerous:?}, got {safe:?}"
        );
    }
    assert_eq!(sanitize_csv_cell("BTCUSDT"), "BTCUSDT");

    let csv_out = bars_to_csv(&[Bar {
        symbol: "=EVIL()".into(),
        ts_ns: 1_700_000_000_000_000_000,
        open: 10.0,
        high: 11.0,
        low: 9.0,
        close: 10.5,
        volume: 100.0,
    }])
    .unwrap();
    assert!(csv_out.contains("'=EVIL()"));
}

#[test]
fn roundtrips_l2_orderbook_snappy_parquet_csv_jsonl_and_interleaved_trades() {
    let tmp_path = std::env::temp_dir().join(format!("ql_l2_pq_{}.parquet", uuid::Uuid::new_v4()));
    let ob = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_700_000_000_100_000_000,
        bids: vec![
            OrderBookLevel {
                price: 68_500.0,
                size: 1.25,
            },
            OrderBookLevel {
                price: 68_499.5,
                size: 2.50,
            },
            OrderBookLevel {
                price: 68_499.0,
                size: 4.00,
            },
        ],
        asks: vec![
            OrderBookLevel {
                price: 68_500.5,
                size: 0.75,
            },
            OrderBookLevel {
                price: 68_501.0,
                size: 1.80,
            },
        ],
    };
    let tr = Tick {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_700_000_000_120_000_000,
        price: 68_500.5,
        size: 0.4,
        bid: 68_500.0,
        ask: 68_500.5,
        bid_size: 1.25,
        ask_size: 0.35,
    };
    let stream = vec![MarketEvent::OrderBook(ob.clone()), MarketEvent::Tick(tr)];
    write_l2_events_parquet(&tmp_path, &stream, Some(&[Some(101), Some(102)])).unwrap();

    let loaded_events = read_l2_events_parquet(&tmp_path).unwrap();
    assert_eq!(loaded_events.len(), 2);
    match &loaded_events[0] {
        MarketEvent::OrderBook(b) => {
            assert_eq!(b.bids.len(), 3);
            assert_eq!(b.asks.len(), 2);
            assert!((b.bids[1].price - 68_499.5).abs() < 1e-6);
        }
        _ => panic!("Expected OrderBook at index 0"),
    }
    assert!(matches!(loaded_events[1], MarketEvent::Tick(_)));

    let csv_str = orderbooks_to_csv(std::slice::from_ref(&ob)).unwrap();
    let parsed_csv = parse_orderbooks_csv(csv_str.as_bytes(), "BTCUSDT").unwrap();
    assert_eq!(parsed_csv.len(), 1);
    assert_eq!(parsed_csv[0].bids.len(), 3);
    assert_eq!(parsed_csv[0].asks.len(), 2);

    let jsonl_str = orderbooks_to_jsonl(std::slice::from_ref(&ob)).unwrap();
    let parsed_jsonl = parse_orderbooks_jsonl(jsonl_str.as_bytes(), "BTCUSDT").unwrap();
    assert_eq!(parsed_jsonl.len(), 1);

    let _ = std::fs::remove_file(&tmp_path);
}

#[test]
fn option_chain_parquet_round_trip_preserves_sorted_quotes() {
    let tmp_path =
        std::env::temp_dir().join(format!("ql_opt_chain_io_{}.parquet", uuid::Uuid::new_v4()));
    let exp_ts = quantlab_core::ymd_to_expiry_ts_ns(20261218, 21, 0).unwrap();
    let ch = quantlab_core::OptionChainSnapshot {
        underlying: "SPY".into(),
        ts_ns: 1_704_067_200_000_000_000,
        underlying_price: 500.0,
        risk_free_rate: 0.045,
        dividend_yield: 0.012,
        contracts: vec![
            quantlab_core::OptionContractQuote {
                symbol: "SPY-20261218-505-P".into(),
                underlying: "SPY".into(),
                expiry_ymd: 20261218,
                expiry_ts_ns: exp_ts,
                strike: 505.0,
                right: quantlab_core::OptionRight::Put,
                exercise_style: quantlab_core::ExerciseStyle::American,
                settlement: quantlab_core::SettlementKind::Physical,
                multiplier: 100.0,
                bid: 12.1,
                ask: 12.5,
                bid_size: 25.0,
                ask_size: 20.0,
                volume: 140.0,
                open_interest: 1200.0,
                mark_iv: 0.21,
                greeks: None,
            },
            quantlab_core::OptionContractQuote {
                symbol: "SPY-20261218-500-C".into(),
                underlying: "SPY".into(),
                expiry_ymd: 20261218,
                expiry_ts_ns: exp_ts,
                strike: 500.0,
                right: quantlab_core::OptionRight::Call,
                exercise_style: quantlab_core::ExerciseStyle::American,
                settlement: quantlab_core::SettlementKind::Physical,
                multiplier: 100.0,
                bid: 15.0,
                ask: 15.4,
                bid_size: 30.0,
                ask_size: 30.0,
                volume: 520.0,
                open_interest: 3400.0,
                mark_iv: 0.20,
                greeks: None,
            },
        ],
    };
    write_option_chains_parquet(&tmp_path, &[ch]).unwrap();
    let back = read_option_chains_parquet(&tmp_path).unwrap();
    assert_eq!(back.len(), 1);
    assert_eq!(back[0].underlying, "SPY");
    assert_eq!(back[0].contracts.len(), 2);
    assert!((back[0].contracts[0].strike - 500.0).abs() < 1e-6);
    assert_eq!(back[0].contracts[0].right, quantlab_core::OptionRight::Call);
    assert!((back[0].contracts[1].strike - 505.0).abs() < 1e-6);
    assert_eq!(back[0].contracts[1].right, quantlab_core::OptionRight::Put);
    let _ = std::fs::remove_file(&tmp_path);
}

#[test]
fn kway_merger_orders_heterogeneous_events_deterministically() {
    let s_bar = vec![MarketEvent::Bar(Bar {
        symbol: "BTCUSDT@SPOT".into(),
        ts_ns: 200,
        open: 100.0,
        high: 101.0,
        low: 99.0,
        close: 100.5,
        volume: 10.0,
    })];
    let s_tick = vec![
        MarketEvent::Tick(Tick {
            symbol: "BTCUSDT@PERP".into(),
            ts_ns: 100,
            price: 100.0,
            size: 1.0,
            bid: 99.9,
            ask: 100.1,
            bid_size: 5.0,
            ask_size: 5.0,
        }),
        MarketEvent::Tick(Tick {
            symbol: "BTCUSDT@PERP".into(),
            ts_ns: 200,
            price: 100.6,
            size: 2.0,
            bid: 100.5,
            ask: 100.7,
            bid_size: 5.0,
            ask_size: 5.0,
        }),
    ];
    let s_book = vec![MarketEvent::OrderBook(OrderBookSnapshot {
        symbol: "BTCUSDT@SPOT".into(),
        ts_ns: 200,
        bids: vec![OrderBookLevel {
            price: 100.4,
            size: 10.0,
        }],
        asks: vec![OrderBookLevel {
            price: 100.6,
            size: 10.0,
        }],
    })];
    let merged = merge_event_streams_kway(vec![s_tick, s_bar, s_book]);
    assert_eq!(merged.len(), 4);
    assert_eq!(merged[0].ts_ns(), 100);
    assert!(matches!(merged[1], MarketEvent::Bar(_)));
    assert!(matches!(merged[2], MarketEvent::Tick(_)));
    assert!(matches!(merged[3], MarketEvent::OrderBook(_)));
}

#[test]
fn streaming_parquet_and_kway_match_in_memory_loaders() {
    let uid = uuid::Uuid::new_v4();
    let bars_p = std::env::temp_dir().join(format!("ql_stream_bars_{uid}.parquet"));
    let ticks_p = std::env::temp_dir().join(format!("ql_stream_ticks_{uid}.parquet"));
    let l2_p = std::env::temp_dir().join(format!("ql_stream_l2_{uid}.parquet"));
    let opt_p = std::env::temp_dir().join(format!("ql_stream_opt_{uid}.parquet"));

    let bars: Vec<Bar> = (0..7)
        .map(|i| Bar {
            symbol: "SPY".into(),
            ts_ns: 1_000 + i * 100,
            open: 500.0 + i as f64,
            high: 501.0 + i as f64,
            low: 499.0 + i as f64,
            close: 500.5 + i as f64,
            volume: 100.0 + i as f64,
        })
        .collect();
    write_bars_parquet(&bars_p, &bars).unwrap();

    let ticks: Vec<Tick> = (0..6)
        .map(|i| Tick {
            symbol: "QQQ".into(),
            ts_ns: 1_000 + i * 100,
            price: 400.0 + i as f64,
            size: 5.0,
            bid: 399.9 + i as f64,
            ask: 400.1 + i as f64,
            bid_size: 10.0,
            ask_size: 10.0,
        })
        .collect();
    write_ticks_parquet(&ticks_p, &ticks).unwrap();

    let l2_events = vec![
        MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 1_050,
            bids: vec![OrderBookLevel {
                price: 60_000.0,
                size: 2.0,
            }],
            asks: vec![OrderBookLevel {
                price: 60_001.0,
                size: 1.5,
            }],
        }),
        MarketEvent::OrderBook(OrderBookSnapshot {
            symbol: "BTCUSDT".into(),
            ts_ns: 1_250,
            bids: vec![OrderBookLevel {
                price: 60_002.0,
                size: 3.0,
            }],
            asks: vec![OrderBookLevel {
                price: 60_003.0,
                size: 2.5,
            }],
        }),
    ];
    write_l2_events_parquet(&l2_p, &l2_events, None).unwrap();

    let exp_ts = quantlab_core::ymd_to_expiry_ts_ns(20261218, 21, 0).unwrap();
    let chains = vec![
        quantlab_core::OptionChainSnapshot {
            underlying: "SPY".into(),
            ts_ns: 1_000,
            underlying_price: 500.0,
            risk_free_rate: 0.045,
            dividend_yield: 0.0,
            contracts: vec![
                quantlab_core::OptionContractQuote {
                    symbol: "SPY-20261218-500-C".into(),
                    underlying: "SPY".into(),
                    expiry_ymd: 20261218,
                    expiry_ts_ns: exp_ts,
                    strike: 500.0,
                    right: quantlab_core::OptionRight::Call,
                    exercise_style: quantlab_core::ExerciseStyle::American,
                    settlement: quantlab_core::SettlementKind::Physical,
                    multiplier: 100.0,
                    bid: 10.0,
                    ask: 10.5,
                    bid_size: 10.0,
                    ask_size: 10.0,
                    volume: 50.0,
                    open_interest: 500.0,
                    mark_iv: 0.2,
                    greeks: None,
                },
                quantlab_core::OptionContractQuote {
                    symbol: "SPY-20261218-500-P".into(),
                    underlying: "SPY".into(),
                    expiry_ymd: 20261218,
                    expiry_ts_ns: exp_ts,
                    strike: 500.0,
                    right: quantlab_core::OptionRight::Put,
                    exercise_style: quantlab_core::ExerciseStyle::American,
                    settlement: quantlab_core::SettlementKind::Physical,
                    multiplier: 100.0,
                    bid: 9.0,
                    ask: 9.5,
                    bid_size: 10.0,
                    ask_size: 10.0,
                    volume: 40.0,
                    open_interest: 400.0,
                    mark_iv: 0.21,
                    greeks: None,
                },
            ],
        },
        quantlab_core::OptionChainSnapshot {
            underlying: "SPY".into(),
            ts_ns: 1_300,
            underlying_price: 503.0,
            risk_free_rate: 0.045,
            dividend_yield: 0.0,
            contracts: vec![quantlab_core::OptionContractQuote {
                symbol: "SPY-20261218-505-C".into(),
                underlying: "SPY".into(),
                expiry_ymd: 20261218,
                expiry_ts_ns: exp_ts,
                strike: 505.0,
                right: quantlab_core::OptionRight::Call,
                exercise_style: quantlab_core::ExerciseStyle::American,
                settlement: quantlab_core::SettlementKind::Physical,
                multiplier: 100.0,
                bid: 8.0,
                ask: 8.4,
                bid_size: 15.0,
                ask_size: 15.0,
                volume: 60.0,
                open_interest: 600.0,
                mark_iv: 0.19,
                greeks: None,
            }],
        },
    ];
    write_option_chains_parquet(&opt_p, &chains).unwrap();

    let s_bars: Vec<MarketEvent> =
        StreamingParquetEventIter::open(&bars_p, DatasetSchemaKind::Bars, 2)
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
    let mem_bars: Vec<MarketEvent> = read_bars_parquet(&bars_p)
        .unwrap()
        .into_iter()
        .map(MarketEvent::Bar)
        .collect();
    assert_eq!(s_bars.len(), mem_bars.len());
    assert_eq!(
        serde_json::to_string(&s_bars).unwrap(),
        serde_json::to_string(&mem_bars).unwrap()
    );

    let s_ticks: Vec<MarketEvent> =
        StreamingParquetEventIter::open(&ticks_p, DatasetSchemaKind::Ticks, 2)
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
    let mem_ticks: Vec<MarketEvent> = read_ticks_parquet(&ticks_p)
        .unwrap()
        .into_iter()
        .map(MarketEvent::Tick)
        .collect();
    assert_eq!(
        serde_json::to_string(&s_ticks).unwrap(),
        serde_json::to_string(&mem_ticks).unwrap()
    );

    let s_l2: Vec<MarketEvent> =
        StreamingParquetEventIter::open(&l2_p, DatasetSchemaKind::OrderBookL2, 1)
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
    let mem_l2 = read_l2_events_parquet(&l2_p).unwrap();
    assert_eq!(
        serde_json::to_string(&s_l2).unwrap(),
        serde_json::to_string(&mem_l2).unwrap()
    );

    let s_opt: Vec<MarketEvent> =
        StreamingParquetEventIter::open(&opt_p, DatasetSchemaKind::OptionChain, 1)
            .unwrap()
            .collect::<Result<_>>()
            .unwrap();
    let mem_opt: Vec<MarketEvent> = read_option_chains_parquet(&opt_p)
        .unwrap()
        .into_iter()
        .map(|c| MarketEvent::OptionChain(Arc::new(c)))
        .collect();
    assert_eq!(s_opt.len(), 2);
    assert_eq!(
        serde_json::to_string(&s_opt).unwrap(),
        serde_json::to_string(&mem_opt).unwrap()
    );

    let kway_stream: Vec<MarketEvent> = KWayStreamingEventIter::new(vec![
        StreamingParquetEventIter::open(&bars_p, DatasetSchemaKind::Bars, 2).unwrap(),
        StreamingParquetEventIter::open(&ticks_p, DatasetSchemaKind::Ticks, 2).unwrap(),
        StreamingParquetEventIter::open(&l2_p, DatasetSchemaKind::OrderBookL2, 1).unwrap(),
        StreamingParquetEventIter::open(&opt_p, DatasetSchemaKind::OptionChain, 1).unwrap(),
    ])
    .collect::<Result<_>>()
    .unwrap();
    let kway_mem = merge_event_streams_kway(vec![mem_bars, mem_ticks, mem_l2, mem_opt]);
    assert_eq!(
        serde_json::to_string(&kway_stream).unwrap(),
        serde_json::to_string(&kway_mem).unwrap()
    );

    for p in [bars_p, ticks_p, l2_p, opt_p] {
        let _ = std::fs::remove_file(p);
    }
}

#[test]
fn v360_hive_partitioned_parquet_o1_incremental_append_leaves_historical_partitions_untouched_and_prunes(
) {
    let dir = std::env::temp_dir().join(format!("ql_hive_lake_{}", uuid::Uuid::new_v4()));
    let mk_bar = |y: i32, m: u32, d: u32, close: f64| Bar {
        symbol: "SPY".into(),
        ts_ns: Utc
            .with_ymd_and_hms(y, m, d, 14, 30, 0)
            .single()
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap(),
        open: close - 1.0,
        high: close + 1.5,
        low: close - 1.5,
        close,
        volume: 1_000.0,
    };

    // Initial 4-month write: Jan, Feb, Mar, Apr 2026 (2 bars per month = 8 bars)
    let initial = vec![
        mk_bar(2026, 1, 5, 500.0),
        mk_bar(2026, 1, 20, 502.0),
        mk_bar(2026, 2, 4, 505.0),
        mk_bar(2026, 2, 18, 507.0),
        mk_bar(2026, 3, 4, 510.0),
        mk_bar(2026, 3, 18, 512.0),
        mk_bar(2026, 4, 2, 515.0),
        mk_bar(2026, 4, 15, 518.0),
    ];
    let (m1, _) = write_or_append_partitioned_bars(&dir, initial, false).unwrap();
    assert_eq!(m1.partitions.len(), 4);
    assert_eq!(m1.total_rows, 8);

    let jan_file = dir.join("year=2026/month=01/part-00000.parquet");
    let feb_file = dir.join("year=2026/month=02/part-00000.parquet");
    let mar_file = dir.join("year=2026/month=03/part-00000.parquet");
    let apr_file = dir.join("year=2026/month=04/part-00000.parquet");
    assert!(jan_file.is_file() && feb_file.is_file() && mar_file.is_file() && apr_file.is_file());

    let jan_mtime_before = std::fs::metadata(&jan_file).unwrap().modified().unwrap();
    let feb_mtime_before = std::fs::metadata(&feb_file).unwrap().modified().unwrap();
    let mar_mtime_before = std::fs::metadata(&mar_file).unwrap().modified().unwrap();
    let jan_bytes_before = std::fs::read(&jan_file).unwrap();

    // Sleep briefly so any accidental rewrite of Jan/Feb/Mar advances filesystem mtime.
    std::thread::sleep(std::time::Duration::from_millis(25));

    // Incremental append touching ONLY Apr 2026 (updating Apr 15 + adding Apr 28) and adding May 2026!
    let delta = vec![
        mk_bar(2026, 4, 15, 519.25),
        mk_bar(2026, 4, 28, 522.0),
        mk_bar(2026, 5, 6, 525.0),
    ];
    let (m2, _) = write_or_append_partitioned_bars(&dir, delta, true).unwrap();
    assert_eq!(m2.partitions.len(), 5);
    assert_eq!(m2.total_rows, 10);

    // Jan, Feb, and Mar partition files MUST NOT have been rewritten!
    assert_eq!(
        std::fs::metadata(&jan_file).unwrap().modified().unwrap(),
        jan_mtime_before,
        "Untouched January partition file must not be rewritten on April/May append"
    );
    assert_eq!(
        std::fs::metadata(&feb_file).unwrap().modified().unwrap(),
        feb_mtime_before
    );
    assert_eq!(
        std::fs::metadata(&mar_file).unwrap().modified().unwrap(),
        mar_mtime_before
    );
    assert_eq!(std::fs::read(&jan_file).unwrap(), jan_bytes_before);

    // Full read across Hive directory preserves chronological order & deduplicated Apr 15 update.
    let all_bars = read_bars_parquet(&dir).unwrap();
    assert_eq!(all_bars.len(), 10);
    assert!((all_bars[7].close - 519.25).abs() < 1e-9);
    assert!((all_bars[9].close - 525.0).abs() < 1e-9);

    // Bounded `[Feb 1, Feb 28]` streaming query MUST prune 4 of 5 partitions and scan ONLY month=02!
    let feb_lo = Utc
        .with_ymd_and_hms(2026, 2, 1, 0, 0, 0)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let feb_hi = Utc
        .with_ymd_and_hms(2026, 2, 28, 23, 59, 59)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let (stream, stats) = StreamingParquetEventIter::open_with_time_range(
        &dir,
        DatasetSchemaKind::Bars,
        64,
        Some(feb_lo),
        Some(feb_hi),
    )
    .unwrap();
    assert!(stats.is_partitioned);
    assert_eq!(stats.partitions_total, 5);
    assert_eq!(
        stats.partitions_scanned, 1,
        "Expected 4 untouched partitions pruned, scanned={}",
        stats.partitions_scanned
    );
    let feb_events: Vec<MarketEvent> = stream.collect::<Result<_>>().unwrap();
    assert_eq!(feb_events.len(), 2);

    let _ = std::fs::remove_dir_all(&dir);
}
