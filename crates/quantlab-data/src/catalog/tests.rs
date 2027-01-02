use super::*;
use anyhow::Result;
use chrono::{TimeZone, Utc};
use quantlab_core::{CorporateActionKind, MarketEvent, OrderBookLevel};

#[test]
fn roundtrip_csv_and_parquet() {
    let tmp = std::env::temp_dir().join(format!("quantlab_data_test_{}", uuid::Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp).unwrap();
    let csv_data = b"timestamp,symbol,open,high,low,close,volume\n2025-01-02T09:30:00Z,TEST,100,105,99,104,1200\n2025-01-02T09:31:00Z,TEST,104,106,103,105.5,1500\n";
    let (info, rep) = catalog
        .import_bytes(
            "unit-test-csv",
            "desc",
            "test.csv",
            "TEST",
            AssetClass::Equity,
            Resolution::Minute,
            DataProvenance::RealHistorical,
            false,
            csv_data,
        )
        .unwrap();
    assert_eq!(info.row_count, 2);
    assert_eq!(rep.valid_rows, 2);
    let (_, events) = catalog.load_events("unit-test-csv").unwrap();
    assert_eq!(events.len(), 2);
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn l2_orderbook_catalog_storage_incremental_append_provenance_and_contract_metadata_work() {
    let tmp = std::env::temp_dir().join(format!("quantlab_v26_cat_{}", uuid::Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp).unwrap();

    let ob = OrderBookSnapshot {
        symbol: "BTCUSDT".into(),
        ts_ns: 1_700_000_000_000_000_000,
        bids: vec![
            OrderBookLevel {
                price: 68_500.0,
                size: 1.5,
            },
            OrderBookLevel {
                price: 68_499.0,
                size: 3.0,
            },
        ],
        asks: vec![
            OrderBookLevel {
                price: 68_501.0,
                size: 0.8,
            },
            OrderBookLevel {
                price: 68_502.0,
                size: 2.2,
            },
        ],
    };
    let l2_info = catalog
        .store_orderbooks(
            "live-btcusdt-l2",
            "Recorded L2 depth",
            AssetClass::Crypto,
            DataProvenance::LiveRecorded,
            vec![ob],
            vec!["seq_gaps=0".into()],
        )
        .unwrap();
    assert_eq!(l2_info.schema_kind, DatasetSchemaKind::OrderBookL2);
    assert_eq!(l2_info.provenance, DataProvenance::LiveRecorded);
    let summary = catalog.summary("live-btcusdt-l2", 10).unwrap();
    assert_eq!(summary.preview_orderbooks.len(), 1);
    assert_eq!(summary.preview_orderbooks[0].bids.len(), 2);
    assert!(catalog
        .export_csv("live-btcusdt-l2")
        .unwrap()
        .contains("bid_px_2"));
    assert!(catalog
        .export_jsonl("live-btcusdt-l2")
        .unwrap()
        .contains("68500.0"));

    let b1 = Bar {
        symbol: "SPY".into(),
        ts_ns: 1_000,
        open: 500.0,
        high: 501.0,
        low: 499.0,
        close: 500.5,
        volume: 100.0,
    };
    let b2_partial = Bar {
        symbol: "SPY".into(),
        ts_ns: 2_000,
        open: 500.5,
        high: 501.0,
        low: 500.0,
        close: 500.8,
        volume: 50.0,
    };
    catalog
        .store_or_append_bars(
            "spy-inc",
            "SPY bars",
            AssetClass::Equity,
            Resolution::Minute,
            DataProvenance::RealHistorical,
            vec![b1, b2_partial],
            false,
        )
        .unwrap();

    let mut props = BTreeMap::new();
    props.insert("SPY".into(), SymbolProperties::preset_for("SPY"));
    catalog
        .update_contract_metadata(
            "spy-inc",
            props,
            vec![CorporateAction {
                symbol: "SPY".into(),
                ts_ns: 2_500,
                kind: CorporateActionKind::Dividend {
                    cash_per_share: 1.50,
                    pay_ts_ns: None,
                    withholding_tax_rate: 0.0,
                },
            }],
        )
        .unwrap();

    assert!(catalog
        .store_or_append_bars(
            "spy-inc",
            "bad synth merge",
            AssetClass::Equity,
            Resolution::Minute,
            DataProvenance::Synthetic,
            vec![Bar {
                symbol: "SPY".into(),
                ts_ns: 3_000,
                open: 501.0,
                high: 502.0,
                low: 500.0,
                close: 501.5,
                volume: 100.0,
            }],
            true,
        )
        .is_err());

    let updated = catalog
        .store_or_append_bars(
            "spy-inc",
            "SPY bars updated",
            AssetClass::Equity,
            Resolution::Minute,
            DataProvenance::RealHistorical,
            vec![
                Bar {
                    symbol: "SPY".into(),
                    ts_ns: 2_000,
                    open: 500.5,
                    high: 503.0,
                    low: 500.0,
                    close: 502.0,
                    volume: 250.0,
                },
                Bar {
                    symbol: "SPY".into(),
                    ts_ns: 3_000,
                    open: 502.0,
                    high: 504.0,
                    low: 501.5,
                    close: 503.5,
                    volume: 300.0,
                },
            ],
            true,
        )
        .unwrap();
    assert_eq!(updated.row_count, 3);
    assert_eq!(updated.corporate_actions.len(), 1);
    assert!(updated.symbol_properties.contains_key("SPY"));
    let bars = catalog.load_bars("spy-inc", None).unwrap();
    assert!((bars[1].close - 502.0).abs() < 1e-6);

    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn enforces_synthetic_bounds_and_tempfile_raii_cleanup() {
    let mut bad_bars = SyntheticBarSpec {
        symbols: vec!["SPY".into()],
        resolution: Resolution::Minute,
        count_per_symbol: 3_000_000,
        start_price: 100.0,
        annual_volatility: 0.2,
        annual_drift: 0.05,
        seed: 1,
    };
    assert!(bad_bars.validate().is_err());

    bad_bars.symbols = (0..51).map(|i| format!("SYM{i}")).collect();
    bad_bars.count_per_symbol = 100;
    assert!(bad_bars.validate().is_err());

    bad_bars.symbols = vec!["SPY".into(), "QQQ".into()];
    bad_bars.count_per_symbol = usize::MAX;
    assert!(bad_bars.validate().is_err());

    bad_bars.count_per_symbol = 100;
    bad_bars.start_price = f64::NAN;
    assert!(bad_bars.validate().is_err());

    let mut bad_ticks = SyntheticTickSpec {
        symbol: "BTCUSDT".into(),
        count: 2_500_000,
        interval_ms: 10,
        start_price: 50_000.0,
        spread_bps: 1.0,
        seed: 1,
    };
    assert!(bad_ticks.validate().is_err());
    bad_ticks.count = 100;
    bad_ticks.start_price = -10.0;
    assert!(bad_ticks.validate().is_err());

    let tmp = std::env::temp_dir().join(format!("quantlab_raii_test_{}", uuid::Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp).unwrap();
    let stage_path = tmp.join("staged_upload.csv");
    {
        let guard = TempFileGuard::new(stage_path.clone());
        fs::write(
            guard.path(),
            b"timestamp,symbol,open,high,low,close,volume\n2025-01-02T09:30:00Z,SPY,500,502,499,501,1000\n",
        )
        .unwrap();
        assert!(stage_path.exists());
        let (info, _) = catalog
            .import_file(
                "disk-import-test",
                "streamed disk import",
                "staged_upload.csv",
                "SPY",
                AssetClass::Equity,
                Resolution::Minute,
                DataProvenance::RealHistorical,
                false,
                guard.path(),
            )
            .unwrap();
        assert_eq!(info.row_count, 1);
    }
    assert!(
        !stage_path.exists(),
        "TempFileGuard must delete staged upload file on drop"
    );
    let _ = fs::remove_dir_all(&tmp);
}

#[test]
fn v360_catalog_hive_partitioned_dataset_crud_o1_append_and_pruned_stream_query() {
    let tmp = std::env::temp_dir().join(format!("quantlab_v36_hive_{}", uuid::Uuid::new_v4()));
    let catalog = DataCatalog::open(&tmp).unwrap();
    let mk_bar = |y: i32, m: u32, d: u32, px: f64| Bar {
        symbol: "AAPL".into(),
        ts_ns: Utc
            .with_ymd_and_hms(y, m, d, 16, 0, 0)
            .single()
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap(),
        open: px - 0.5,
        high: px + 1.0,
        low: px - 1.0,
        close: px,
        volume: 2_500.0,
    };

    let info1 = catalog
        .store_or_append_bars_partitioned(
            "aapl-lake",
            "AAPL Hive-partitioned lake",
            AssetClass::Equity,
            Resolution::Daily,
            DataProvenance::RealHistorical,
            vec![
                mk_bar(2025, 11, 10, 220.0),
                mk_bar(2025, 12, 12, 228.0),
                mk_bar(2026, 1, 14, 235.0),
            ],
            false,
        )
        .unwrap();
    assert!(info1.is_partitioned());
    assert_eq!(info1.partition_count(), 3);
    assert_eq!(info1.row_count, 3);
    assert!(info1.file_size_bytes > 0);

    let nov_part = Path::new(&info1.file_path).join("year=2025/month=11/part-00000.parquet");
    let nov_mtime = fs::metadata(&nov_part).unwrap().modified().unwrap();
    std::thread::sleep(std::time::Duration::from_millis(25));

    // Standard `store_or_append_bars(..., true)` auto-detects partitioned dataset and appends ONLY Jan/Feb 2026!
    let info2 = catalog
        .store_or_append_bars(
            "aapl-lake",
            "AAPL Hive-partitioned lake",
            AssetClass::Equity,
            Resolution::Daily,
            DataProvenance::RealHistorical,
            vec![mk_bar(2026, 1, 28, 239.0), mk_bar(2026, 2, 10, 244.0)],
            true,
        )
        .unwrap();
    assert_eq!(info2.partition_count(), 4);
    assert_eq!(info2.row_count, 5);
    assert_eq!(
        fs::metadata(&nov_part).unwrap().modified().unwrap(),
        nov_mtime,
        "2025-11 partition must not be rewritten when appending 2026-01 / 2026-02"
    );

    let dec_lo = Utc
        .with_ymd_and_hms(2025, 12, 1, 0, 0, 0)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let dec_hi = Utc
        .with_ymd_and_hms(2025, 12, 31, 23, 59, 59)
        .single()
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let (_info, stream, prune) = catalog
        .open_event_stream_with_range("aapl-lake", Some(dec_lo), Some(dec_hi))
        .unwrap();
    assert_eq!(prune.partitions_total, 4);
    assert_eq!(prune.partitions_scanned, 1);
    let dec_evs: Vec<MarketEvent> = stream.collect::<Result<_>>().unwrap();
    assert_eq!(dec_evs.len(), 1);

    catalog.delete("aapl-lake").unwrap();
    assert!(!Path::new(&info2.file_path).exists());
    let _ = fs::remove_dir_all(&tmp);
}
