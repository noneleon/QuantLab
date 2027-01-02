use chrono::{Datelike, TimeZone, Utc};
use quantlab_core::{
    BacktestMetrics, CorporateAction, CorporateActionKind, EquityPoint, Fill, MonthlyReturnCell,
    OrderSide, RollingMetricPoint, RoundTripTrade, SymbolPropertiesRegistry,
};
use std::collections::{BTreeMap, HashMap, VecDeque};

/// Deduplicates multi-symbol same-timestamp marks and buckets sub-minute/tick curves
/// into uniform time bars so Sharpe, Sortino, Volatility, Alpha/Beta, and VaR are not
/// distorted by duplicate timestamps or millisecond tick clustering.
pub(crate) fn resample_equity_for_returns(equity_curve: &[EquityPoint]) -> (Vec<EquityPoint>, f64) {
    if equity_curve.is_empty() {
        return (Vec::new(), 86_400.0);
    }
    let mut dedup: Vec<EquityPoint> = Vec::with_capacity(equity_curve.len());
    for pt in equity_curve {
        if let Some(last) = dedup.last_mut() {
            if last.ts_ns == pt.ts_ns {
                *last = pt.clone();
                continue;
            }
        }
        dedup.push(pt.clone());
    }
    if dedup.len() < 2 {
        return (dedup, 86_400.0);
    }

    let mut deltas: Vec<i64> = dedup
        .windows(2)
        .filter_map(|w| {
            let dt = w[1].ts_ns - w[0].ts_ns;
            if dt > 0 {
                Some(dt)
            } else {
                None
            }
        })
        .collect();
    if deltas.is_empty() {
        return (dedup, 86_400.0);
    }
    deltas.sort_unstable();
    let median_dt_ns = deltas[deltas.len() / 2];

    // Sub-minute / tick stream: bucket into 1-minute bars (if span >= 30m) or ~200 uniform clock slices
    if median_dt_ns < 60_000_000_000 {
        let first_ts = dedup.first().unwrap().ts_ns;
        let last_ts = dedup.last().unwrap().ts_ns;
        let span_ns = (last_ts - first_ts).max(1);
        let bucket_ns = if span_ns >= 30 * 60 * 1_000_000_000 {
            60_000_000_000_i64
        } else {
            (span_ns / 200).max(500_000_000)
        };
        let mut bucketed: Vec<EquityPoint> = Vec::with_capacity(256);
        let mut cur_bucket = i64::MIN;
        for pt in dedup {
            let b = (pt.ts_ns - first_ts) / bucket_ns;
            if b != cur_bucket {
                cur_bucket = b;
                bucketed.push(pt);
            } else if let Some(last) = bucketed.last_mut() {
                *last = pt;
            }
        }
        let dt_sec = (bucket_ns as f64 / 1e9).max(0.5);
        return (bucketed, dt_sec);
    }

    (dedup, (median_dt_ns as f64 / 1e9).max(1.0))
}

fn infer_periods_per_year(sampled_len: usize, span_days: f64, dt_sec: f64) -> f64 {
    if sampled_len < 2 {
        return 252.0;
    }
    if dt_sec >= 43_200.0 {
        // Daily or multi-day bars
        if span_days >= 20.0 {
            let real_years = (span_days / 365.25).max(1e-6);
            ((sampled_len - 1) as f64 / real_years).clamp(252.0, 365.25)
        } else {
            252.0
        }
    } else if dt_sec >= 60.0 {
        // Intraday bars (1m .. 12h): use trading-year density (252 * 6.5h = 5,896,800s) or actual multi-week density
        let equity_intraday = (5_896_800.0 / dt_sec).clamp(252.0, 252.0 * 390.0);
        if span_days >= 14.0 {
            let real_years = span_days / 365.25;
            let observed = (sampled_len - 1) as f64 / real_years;
            observed.clamp(252.0, 252.0 * 390.0)
        } else {
            equity_intraday
        }
    } else {
        // Sub-minute high-frequency tick buckets: cap annualization scale at 1-minute intraday equivalence
        252.0 * 390.0
    }
}

#[allow(clippy::too_many_arguments)]
pub fn compute_metrics(
    initial_cash: f64,
    equity_curve: &[EquityPoint],
    fills: &[Fill],
    round_trips: &[RoundTripTrade],
    total_fees: f64,
    total_slippage: f64,
    total_traded_notional: f64,
    events_processed: usize,
    invested_events: usize,
) -> BacktestMetrics {
    let final_equity = equity_curve
        .last()
        .map(|e| e.equity)
        .unwrap_or(initial_cash);
    let net_profit = final_equity - initial_cash;
    let total_return_pct = if initial_cash > 0.0 {
        (net_profit / initial_cash) * 100.0
    } else {
        0.0
    };

    let mut max_dd = 0.0_f64;
    let mut dd_sq_sum = 0.0_f64;
    for pt in equity_curve {
        let dd = pt.drawdown_pct;
        if dd > max_dd {
            max_dd = dd;
        }
        dd_sq_sum += dd * dd;
    }

    let (sampled_curve, dt_sec) = resample_equity_for_returns(equity_curve);
    let mut returns = Vec::with_capacity(sampled_curve.len());
    let mut paired_rb: Vec<(f64, f64)> = Vec::with_capacity(sampled_curve.len());

    for i in 1..sampled_curve.len() {
        if sampled_curve[i - 1].equity > 0.0 {
            let r = (sampled_curve[i].equity - sampled_curve[i - 1].equity)
                / sampled_curve[i - 1].equity;
            if r.is_finite() {
                returns.push(r);
                if let (Some(b0), Some(b1)) =
                    (sampled_curve[i - 1].benchmark, sampled_curve[i].benchmark)
                {
                    if b0 > 0.0 {
                        let br = (b1 - b0) / b0;
                        if br.is_finite() {
                            paired_rb.push((r, br));
                        }
                    }
                }
            }
        }
    }

    let ulcer_index = if !equity_curve.is_empty() {
        (dd_sq_sum / equity_curve.len() as f64).sqrt()
    } else {
        0.0
    };

    let span_days = if sampled_curve.len() >= 2 {
        let span_ns = (sampled_curve.last().unwrap().ts_ns - sampled_curve.first().unwrap().ts_ns)
            .max(0) as f64;
        span_ns / (86_400.0 * 1e9)
    } else {
        0.0
    };

    // Avoid compounding short sub-30-day intraday/tick horizons to absurd -99.99% or +10000% CAGR
    let cagr_pct = if span_days >= 30.0 && initial_cash > 0.0 && final_equity > 0.0 {
        let years = span_days / 365.25;
        ((final_equity / initial_cash).powf(1.0 / years) - 1.0) * 100.0
    } else {
        total_return_pct
    };

    let periods_per_year = infer_periods_per_year(sampled_curve.len(), span_days, dt_sec);

    let (
        sharpe_ratio,
        sortino_ratio,
        ann_vol_pct,
        skewness,
        kurtosis,
        var_95_pct,
        cvar_95_pct,
        var_99_pct,
        cvar_99_pct,
        tail_ratio,
    ) = if returns.len() >= 4 {
        let n = returns.len() as f64;
        let mean = returns.iter().sum::<f64>() / n;
        let var = returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0);
        let std = var.sqrt();
        let down_var = returns.iter().map(|r| r.min(0.0).powi(2)).sum::<f64>() / n;
        let down_std = down_var.sqrt();
        let scale = periods_per_year.sqrt();
        let sharpe = if std > 1e-12 {
            (mean / std) * scale
        } else {
            0.0
        };
        let sortino = if down_std > 1e-12 {
            (mean / down_std) * scale
        } else {
            0.0
        };
        let ann_vol = std * scale * 100.0;
        let (skew, kurt) = if std > 1e-12 {
            let m3 = returns
                .iter()
                .map(|r| ((r - mean) / std).powi(3))
                .sum::<f64>()
                / n;
            let m4 = returns
                .iter()
                .map(|r| ((r - mean) / std).powi(4))
                .sum::<f64>()
                / n
                - 3.0;
            (clamp_finite(m3), clamp_finite(m4))
        } else {
            (0.0, 0.0)
        };

        let mut sorted_r = returns.clone();
        sorted_r.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let idx5 = ((sorted_r.len() as f64 - 1.0) * 0.05).round() as usize;
        let idx1 = ((sorted_r.len() as f64 - 1.0) * 0.01).round() as usize;
        let idx95 = ((sorted_r.len() as f64 - 1.0) * 0.95).round() as usize;
        let p5 = sorted_r[idx5.min(sorted_r.len() - 1)];
        let p1 = sorted_r[idx1.min(sorted_r.len() - 1)];
        let p95 = sorted_r[idx95.min(sorted_r.len() - 1)];
        let tail_slice = &sorted_r[..=idx5.min(sorted_r.len() - 1)];
        let cvar = if !tail_slice.is_empty() {
            tail_slice.iter().sum::<f64>() / tail_slice.len() as f64
        } else {
            p5
        };
        let tail_slice_99 = &sorted_r[..=idx1.min(sorted_r.len() - 1)];
        let cvar99 = if !tail_slice_99.is_empty() {
            tail_slice_99.iter().sum::<f64>() / tail_slice_99.len() as f64
        } else {
            p1
        };
        let tr = if p5.abs() > 1e-12 {
            clamp_finite(p95.abs() / p5.abs())
        } else {
            1.0
        };
        (
            clamp_finite(sharpe),
            clamp_finite(sortino),
            clamp_finite(ann_vol),
            skew,
            kurt,
            clamp_finite(p5 * 100.0),
            clamp_finite(cvar * 100.0),
            clamp_finite(p1 * 100.0),
            clamp_finite(cvar99 * 100.0),
            tr,
        )
    } else {
        (0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0)
    };

    // Alpha, Beta, Information Ratio vs Benchmark (lockstep paired observations)
    let (alpha_pct, beta, information_ratio) = if paired_rb.len() >= 4 {
        let n = paired_rb.len() as f64;
        let mr = paired_rb.iter().map(|(r, _)| *r).sum::<f64>() / n;
        let mb = paired_rb.iter().map(|(_, b)| *b).sum::<f64>() / n;
        let mut cov = 0.0;
        let mut var_b = 0.0;
        let mut active_diff = Vec::with_capacity(paired_rb.len());
        for &(r, b) in &paired_rb {
            cov += (r - mr) * (b - mb);
            var_b += (b - mb).powi(2);
            active_diff.push(r - b);
        }
        let beta_val = if var_b > 1e-15 { cov / var_b } else { 0.0 };
        let alpha_per_period = mr - beta_val * mb;
        let alpha_ann = alpha_per_period * periods_per_year * 100.0;

        let mean_act = active_diff.iter().sum::<f64>() / n;
        let var_act = active_diff
            .iter()
            .map(|d| (d - mean_act).powi(2))
            .sum::<f64>()
            / (n - 1.0);
        let te = var_act.sqrt();
        let ir = if te > 1e-12 {
            (mean_act / te) * periods_per_year.sqrt()
        } else {
            0.0
        };
        (
            clamp_finite(alpha_ann),
            clamp_finite(beta_val),
            clamp_finite(ir),
        )
    } else {
        (0.0, 0.0, 0.0)
    };

    let calmar_ratio = if max_dd > 1e-6 {
        clamp_finite(cagr_pct / max_dd)
    } else {
        0.0
    };

    // Closed Round-Trip statistics
    let total_trades = fills.len();
    let closed_trades = round_trips.len();
    let mut wins = Vec::new();
    let mut losses = Vec::new();
    let mut cur_w = 0usize;
    let mut cur_l = 0usize;
    let mut max_w = 0usize;
    let mut max_l = 0usize;
    let mut total_dur = 0.0;

    for rt in round_trips {
        total_dur += rt.duration_secs;
        if rt.net_pnl > 0.0 {
            wins.push(rt.net_pnl);
            cur_w += 1;
            cur_l = 0;
            if cur_w > max_w {
                max_w = cur_w;
            }
        } else if rt.net_pnl < 0.0 {
            losses.push(rt.net_pnl);
            cur_l += 1;
            cur_w = 0;
            if cur_l > max_l {
                max_l = cur_l;
            }
        }
    }

    let winning_trades = wins.len();
    let losing_trades = losses.len();
    let wl_count = winning_trades + losing_trades;
    let win_rate_pct = if wl_count > 0 {
        (winning_trades as f64 / wl_count as f64) * 100.0
    } else {
        0.0
    };
    let gross_profit: f64 = wins.iter().sum();
    let gross_loss: f64 = losses.iter().map(|v| v.abs()).sum();
    let profit_factor = if gross_loss > 1e-9 {
        clamp_finite(gross_profit / gross_loss)
    } else if gross_profit > 0.0 {
        99.99
    } else {
        0.0
    };
    let avg_win = if !wins.is_empty() {
        gross_profit / wins.len() as f64
    } else {
        0.0
    };
    let avg_loss = if !losses.is_empty() {
        -gross_loss / losses.len() as f64
    } else {
        0.0
    };
    let payoff_ratio = if avg_loss.abs() > 1e-9 {
        clamp_finite(avg_win / avg_loss.abs())
    } else {
        0.0
    };
    let expectancy = if wl_count > 0 {
        (gross_profit - gross_loss) / wl_count as f64
    } else {
        0.0
    };
    let avg_trade_duration_secs = if closed_trades > 0 {
        total_dur / closed_trades as f64
    } else {
        0.0
    };

    let avg_equity = if !equity_curve.is_empty() {
        equity_curve.iter().map(|e| e.equity).sum::<f64>() / equity_curve.len() as f64
    } else {
        initial_cash
    };
    let turnover = if avg_equity > 0.0 {
        total_traded_notional / avg_equity
    } else {
        0.0
    };
    let exposure_pct = if events_processed > 0 {
        (invested_events as f64 / events_processed as f64) * 100.0
    } else {
        0.0
    };

    let benchmark_return_pct = match (
        equity_curve.first().and_then(|e| e.benchmark),
        equity_curve.last().and_then(|e| e.benchmark),
    ) {
        (Some(start), Some(end)) if start > 0.0 => Some(((end - start) / start) * 100.0),
        _ => None,
    };

    let maker_fills = fills.iter().filter(|f| f.is_maker).count();
    let taker_fills = fills.len().saturating_sub(maker_fills);
    let maker_ratio_pct = if !fills.is_empty() {
        (maker_fills as f64 / fills.len() as f64) * 100.0
    } else {
        0.0
    };

    BacktestMetrics {
        initial_cash,
        final_equity,
        net_profit,
        total_return_pct: clamp_finite(total_return_pct),
        cagr_pct: clamp_finite(cagr_pct),
        sharpe_ratio,
        sortino_ratio,
        calmar_ratio,
        max_drawdown_pct: clamp_finite(max_dd),
        annualized_volatility_pct: ann_vol_pct,
        total_trades,
        closed_trades,
        winning_trades,
        losing_trades,
        win_rate_pct: clamp_finite(win_rate_pct),
        profit_factor,
        avg_win,
        avg_loss,
        payoff_ratio,
        expectancy: clamp_finite(expectancy),
        max_consecutive_wins: max_w,
        max_consecutive_losses: max_l,
        avg_trade_duration_secs,
        total_fees,
        total_slippage,
        turnover: clamp_finite(turnover),
        exposure_pct: clamp_finite(exposure_pct),
        events_processed,
        benchmark_return_pct,
        alpha_pct,
        beta,
        information_ratio,
        var_95_pct,
        cvar_95_pct,
        var_99_pct,
        cvar_99_pct,
        portfolio_beta: beta,
        ulcer_index: clamp_finite(ulcer_index),
        skewness,
        kurtosis,
        tail_ratio,
        maker_fills,
        taker_fills,
        maker_ratio_pct: clamp_finite(maker_ratio_pct),
        order_to_trade_ratio: 0.0,
        total_carry_cost: 0.0,
        total_dividend_cash: 0.0,
        total_funding_cash: 0.0,
        base_currency: "USD".to_string(),
        cash_balances: std::collections::BTreeMap::new(),
        portfolio_greeks: None,
        stress_margin_req: 0.0,
        dividend_receivable: 0.0,
        short_term_realized_gains: 0.0,
        long_term_realized_gains: 0.0,
        disallowed_wash_sale_loss: 0.0,
        tax_lot_method: quantlab_core::TaxLotMethod::AverageCost,
        equity_attribution: None,
        margin_model: quantlab_core::MarginModel::RegTStandard,
        initial_margin_req: 0.0,
        maintenance_margin_req: 0.0,
        margin_utilization_pct: 0.0,
        liquidation_distance_pct: 100.0,
    }
}

#[derive(Clone)]
struct OpenLot {
    side: OrderSide,
    qty: f64,
    price: f64,
    fee_per_unit: f64,
    ts_ns: i64,
}

/// FIFO round-trip trade pairing across all fills using default contract presets.
pub fn extract_round_trips(fills: &[Fill]) -> Vec<RoundTripTrade> {
    let default_specs = SymbolPropertiesRegistry::default();
    extract_round_trips_with_specs(fills, &default_specs, &[])
}

/// Multiplier-, FX-, split-, and futures-roll-aware FIFO round-trip trade pairing.
pub fn extract_round_trips_with_specs(
    fills: &[Fill],
    symbol_specs: &SymbolPropertiesRegistry,
    corporate_actions: &[CorporateAction],
) -> Vec<RoundTripTrade> {
    let mut books: HashMap<String, VecDeque<OpenLot>> = HashMap::new();
    let mut out = Vec::new();
    let mut sorted_actions = corporate_actions.to_vec();
    sorted_actions.sort_by_key(|a| a.ts_ns);
    let mut ca_idx = 0usize;

    for f in fills {
        while ca_idx < sorted_actions.len() && sorted_actions[ca_idx].ts_ns <= f.ts_ns {
            let ca = &sorted_actions[ca_idx];
            ca_idx += 1;
            let ca_sym = ca.symbol.trim().to_uppercase();
            if let Some(queue) = books.get_mut(&ca_sym) {
                match &ca.kind {
                    CorporateActionKind::Split { ratio } if ratio.is_finite() && *ratio > 0.0 => {
                        for lot in queue.iter_mut() {
                            lot.qty *= *ratio;
                            lot.price /= *ratio;
                            lot.fee_per_unit /= *ratio;
                        }
                    }
                    CorporateActionKind::FuturesRoll { price_offset, .. }
                        if price_offset.is_finite() =>
                    {
                        for lot in queue.iter_mut() {
                            lot.price += *price_offset;
                        }
                    }
                    _ => {}
                }
            }
        }

        let sym = f.symbol.to_uppercase();
        let unit_scale = symbol_specs.unit_scale(&sym);
        let queue = books.entry(sym.clone()).or_default();
        let mut rem = f.quantity;
        let exit_fee_per_unit = if f.quantity > 0.0 {
            f.fee / f.quantity
        } else {
            0.0
        };

        while rem > 1e-12 {
            let Some(front_same_side) = queue.front().map(|l| l.side == f.side) else {
                queue.push_back(OpenLot {
                    side: f.side,
                    qty: rem,
                    price: f.price,
                    fee_per_unit: exit_fee_per_unit,
                    ts_ns: f.ts_ns,
                });
                break;
            };

            if front_same_side {
                queue.push_back(OpenLot {
                    side: f.side,
                    qty: rem,
                    price: f.price,
                    fee_per_unit: exit_fee_per_unit,
                    ts_ns: f.ts_ns,
                });
                break;
            }

            let mut lot = queue.pop_front().unwrap();
            let matched = rem.min(lot.qty);
            let gross = match lot.side {
                OrderSide::Buy => (f.price - lot.price) * matched * unit_scale,
                OrderSide::Sell => (lot.price - f.price) * matched * unit_scale,
            };
            let fees = matched * (lot.fee_per_unit + exit_fee_per_unit);
            let net = gross - fees;
            let entry_notional = (lot.price * matched * unit_scale).max(1e-9);

            out.push(RoundTripTrade {
                symbol: sym.clone(),
                direction: if lot.side == OrderSide::Buy {
                    "Long".into()
                } else {
                    "Short".into()
                },
                entry_ts_ns: lot.ts_ns,
                exit_ts_ns: f.ts_ns,
                duration_secs: ((f.ts_ns - lot.ts_ns).max(0) as f64) / 1e9,
                quantity: matched,
                entry_price: lot.price,
                exit_price: f.price,
                gross_pnl: gross,
                net_pnl: net,
                return_pct: (net / entry_notional) * 100.0,
                fees,
            });

            rem -= matched;
            lot.qty -= matched;
            if lot.qty > 1e-12 {
                queue.push_front(lot);
            }
        }
    }
    out
}

pub fn compute_monthly_returns(equity_curve: &[EquityPoint]) -> Vec<MonthlyReturnCell> {
    if equity_curve.len() < 2 {
        return Vec::new();
    }
    let mut month_bounds: BTreeMap<(i32, u32), (f64, f64)> = BTreeMap::new();
    let mut prev_month_end = equity_curve[0].equity;
    let mut last_ym: Option<(i32, u32)> = None;

    for pt in equity_curve {
        let dt = Utc.timestamp_nanos(pt.ts_ns);
        let ym = (dt.year(), dt.month());
        if last_ym != Some(ym) {
            if let Some(prev_key) = last_ym {
                if let Some((_, end_eq)) = month_bounds.get(&prev_key) {
                    prev_month_end = *end_eq;
                }
            }
            month_bounds.insert(ym, (prev_month_end, pt.equity));
            last_ym = Some(ym);
        } else if let Some(entry) = month_bounds.get_mut(&ym) {
            entry.1 = pt.equity;
        }
    }

    month_bounds
        .into_iter()
        .map(|((year, month), (start_eq, end_eq))| MonthlyReturnCell {
            year,
            month,
            return_pct: if start_eq > 0.0 {
                ((end_eq - start_eq) / start_eq) * 100.0
            } else {
                0.0
            },
        })
        .collect()
}

pub fn compute_rolling_metrics(
    equity_curve: &[EquityPoint],
    window: usize,
) -> Vec<RollingMetricPoint> {
    let (sampled, dt_sec) = resample_equity_for_returns(equity_curve);
    let win = window.max(10);
    if sampled.len() <= win {
        return Vec::new();
    }
    let span_days = {
        let span_ns =
            (sampled.last().unwrap().ts_ns - sampled.first().unwrap().ts_ns).max(0) as f64;
        span_ns / (86_400.0 * 1e9)
    };
    let scale = infer_periods_per_year(sampled.len(), span_days, dt_sec).sqrt();

    let mut rets = Vec::with_capacity(sampled.len());
    for i in 1..sampled.len() {
        let prev = sampled[i - 1].equity;
        let r = if prev > 0.0 {
            (sampled[i].equity - prev) / prev
        } else {
            0.0
        };
        rets.push((sampled[i].ts_ns, r));
    }

    let mut out = Vec::with_capacity(rets.len().saturating_sub(win));
    for idx in win..rets.len() {
        let slice = &rets[(idx - win)..idx];
        let n = slice.len() as f64;
        let mean = slice.iter().map(|x| x.1).sum::<f64>() / n;
        let var = slice.iter().map(|x| (x.1 - mean).powi(2)).sum::<f64>() / (n - 1.0);
        let std = var.sqrt();
        let sh = if std > 1e-12 {
            clamp_finite((mean / std) * scale)
        } else {
            0.0
        };
        let vol = clamp_finite(std * scale * 100.0);
        out.push(RollingMetricPoint {
            ts_ns: rets[idx].0,
            rolling_sharpe: sh,
            rolling_vol_pct: vol,
        });
    }
    downsample_slice(&out, 600)
}

fn clamp_finite(v: f64) -> f64 {
    if v.is_finite() {
        v.clamp(-10_000.0, 10_000.0)
    } else {
        0.0
    }
}

pub fn downsample_slice<T: Clone>(items: &[T], max_points: usize) -> Vec<T> {
    if items.len() <= max_points || max_points < 2 {
        return items.to_vec();
    }
    let step = (items.len() - 1) as f64 / (max_points - 1) as f64;
    let mut out = Vec::with_capacity(max_points);
    for i in 0..max_points {
        let idx = ((i as f64) * step).round() as usize;
        out.push(items[idx.min(items.len() - 1)].clone());
    }
    out
}

/// Computes exact Brinson-Fachler sector attribution rows from `(sector, w_p, w_b, r_p, r_b)`.
/// Returns `(rows, total_active_return_pct, active_share_pct)`.
pub fn compute_brinson_fachler(
    sectors: &[(String, f64, f64, f64, f64)],
) -> (Vec<quantlab_core::BrinsonSectorAttributionRow>, f64, f64) {
    let r_p_total: f64 = sectors.iter().map(|s| s.1 * s.3).sum();
    let r_b_total: f64 = sectors.iter().map(|s| s.2 * s.4).sum();
    let active_share = 0.5 * sectors.iter().map(|s| (s.1 - s.2).abs()).sum::<f64>();
    let rows = sectors
        .iter()
        .map(|(sec, wp, wb, rp, rb)| {
            let alloc = (wp - wb) * (rb - r_b_total);
            let sel = wb * (rp - rb);
            let inter = (wp - wb) * (rp - rb);
            let total = alloc + sel + inter;
            quantlab_core::BrinsonSectorAttributionRow {
                sector: sec.clone(),
                portfolio_weight_pct: wp * 100.0,
                benchmark_weight_pct: wb * 100.0,
                portfolio_return_pct: rp * 100.0,
                benchmark_return_pct: rb * 100.0,
                allocation_effect_pct: alloc * 100.0,
                selection_effect_pct: sel * 100.0,
                interaction_effect_pct: inter * 100.0,
                total_active_effect_pct: total * 100.0,
            }
        })
        .collect();
    (rows, (r_p_total - r_b_total) * 100.0, active_share * 100.0)
}

/// Computes institutional Long/Short leg decomposition, exposure summary, tracking error,
/// and Brinson-Fachler GICS sector attribution across a completed backtest.
#[allow(clippy::too_many_arguments)]
pub fn compute_equity_attribution(
    round_trips: &[RoundTripTrade],
    equity_curve: &[EquityPoint],
    initial_cash: f64,
    total_turnover: f64,
    avg_gross_exposure_pct: f64,
    avg_net_exposure_pct: f64,
    max_gross_exposure_pct: f64,
    symbol_sectors: &std::collections::HashMap<String, String>,
    symbol_returns: &std::collections::HashMap<String, f64>,
) -> quantlab_core::EquityAttributionReport {
    let empty_pos = std::collections::BTreeMap::new();
    let empty_mv = std::collections::HashMap::new();
    compute_equity_attribution_with_open(
        round_trips,
        &empty_pos,
        &empty_mv,
        equity_curve,
        initial_cash,
        total_turnover,
        avg_gross_exposure_pct,
        avg_net_exposure_pct,
        max_gross_exposure_pct,
        symbol_sectors,
        symbol_returns,
    )
}

/// Computes institutional Long/Short leg decomposition (realized + ending unrealized PnL),
/// time-averaged capital-weighted exposure summary, tracking error, and exact Brinson-Fachler
/// GICS sector attribution across a completed backtest.
#[allow(clippy::too_many_arguments)]
pub fn compute_equity_attribution_with_open(
    round_trips: &[RoundTripTrade],
    open_positions: &std::collections::BTreeMap<String, quantlab_core::Position>,
    symbol_avg_abs_mv: &std::collections::HashMap<String, f64>,
    equity_curve: &[EquityPoint],
    initial_cash: f64,
    total_turnover: f64,
    avg_gross_exposure_pct: f64,
    avg_net_exposure_pct: f64,
    max_gross_exposure_pct: f64,
    symbol_sectors: &std::collections::HashMap<String, String>,
    symbol_returns: &std::collections::HashMap<String, f64>,
) -> quantlab_core::EquityAttributionReport {
    let mut long_pnl = 0.0;
    let mut short_pnl = 0.0;
    let mut long_unrealized_pnl = 0.0;
    let mut short_unrealized_pnl = 0.0;
    let mut open_long_positions = 0usize;
    let mut open_short_positions = 0usize;
    let mut long_trades = 0usize;
    let mut short_trades = 0usize;
    let mut long_wins = 0usize;
    let mut short_wins = 0usize;
    let mut sec_pnl_p: std::collections::BTreeMap<String, f64> = std::collections::BTreeMap::new();
    let mut sec_fallback_notional: std::collections::BTreeMap<String, f64> =
        std::collections::BTreeMap::new();

    for rt in round_trips {
        let is_short = rt.direction.eq_ignore_ascii_case("short");
        if is_short {
            short_trades += 1;
            short_pnl += rt.net_pnl;
            if rt.net_pnl > 0.0 {
                short_wins += 1;
            }
        } else {
            long_trades += 1;
            long_pnl += rt.net_pnl;
            if rt.net_pnl > 0.0 {
                long_wins += 1;
            }
        }
        let sec = symbol_sectors
            .get(&rt.symbol.to_uppercase())
            .cloned()
            .unwrap_or_else(|| "unknown".into());
        let notional = (rt.quantity * rt.entry_price).abs().max(1.0);
        *sec_fallback_notional.entry(sec.clone()).or_insert(0.0) += notional;
        *sec_pnl_p.entry(sec).or_insert(0.0) += rt.net_pnl;
    }

    // Include open end-of-backtest positions (mark-to-market unrealized PnL and open leg counts).
    for (sym, pos) in open_positions {
        if pos.quantity.abs() <= 1e-12 {
            continue;
        }
        if pos.quantity > 0.0 {
            open_long_positions += 1;
            long_unrealized_pnl += pos.unrealized_pnl;
        } else {
            open_short_positions += 1;
            short_unrealized_pnl += pos.unrealized_pnl;
        }
        let sec = symbol_sectors
            .get(&sym.to_uppercase())
            .cloned()
            .unwrap_or_else(|| "unknown".into());
        let open_mv = pos.market_value.abs().max(1.0);
        *sec_fallback_notional.entry(sec.clone()).or_insert(0.0) += open_mv;
        *sec_pnl_p.entry(sec).or_insert(0.0) += pos.unrealized_pnl;
    }

    // Build time-averaged sector capital weights (falling back to entry/open notional if unavailable).
    let mut sec_capital_p: std::collections::BTreeMap<String, f64> =
        std::collections::BTreeMap::new();
    for (sym, &avg_mv) in symbol_avg_abs_mv {
        if avg_mv > 1e-9 {
            let sec = symbol_sectors
                .get(&sym.to_uppercase())
                .cloned()
                .unwrap_or_else(|| "unknown".into());
            *sec_capital_p.entry(sec).or_insert(0.0) += avg_mv;
        }
    }
    if sec_capital_p.is_empty() {
        sec_capital_p = sec_fallback_notional;
    }
    let total_capital_p: f64 = sec_capital_p.values().sum();

    let long_win_rate_pct = if long_trades > 0 {
        (long_wins as f64 / long_trades as f64) * 100.0
    } else {
        0.0
    };
    let short_win_rate_pct = if short_trades > 0 {
        (short_wins as f64 / short_trades as f64) * 100.0
    } else {
        0.0
    };

    // Annualize total turnover over elapsed curve span.
    let ann_turnover_pct = if equity_curve.len() >= 2 {
        let span_days = ((equity_curve.last().unwrap().ts_ns - equity_curve.first().unwrap().ts_ns)
            as f64
            / 86_400_000_000_000.0)
            .max(1.0);
        total_turnover * (365.0 / span_days) * 100.0
    } else {
        total_turnover * 100.0
    };

    // Tracking error vs benchmark series when present.
    let mut active_rets = Vec::new();
    for w in equity_curve.windows(2) {
        if let (Some(b0), Some(b1)) = (w[0].benchmark, w[1].benchmark) {
            if w[0].equity > 0.0 && b0 > 0.0 {
                let pr = (w[1].equity - w[0].equity) / w[0].equity;
                let br = (b1 - b0) / b0;
                if pr.is_finite() && br.is_finite() {
                    active_rets.push(pr - br);
                }
            }
        }
    }
    let tracking_error_pct = if active_rets.len() >= 3 {
        let m = active_rets.iter().sum::<f64>() / active_rets.len() as f64;
        let var = active_rets.iter().map(|r| (r - m).powi(2)).sum::<f64>()
            / (active_rets.len() - 1) as f64;
        Some(clamp_finite(var.sqrt() * 252.0_f64.sqrt() * 100.0))
    } else {
        None
    };

    // Brinson-Fachler decomposition across sectors observed in trades, open positions, or universe metadata.
    let mut all_sectors: std::collections::BTreeSet<String> =
        sec_capital_p.keys().cloned().collect();
    let mut bench_sec_rets: std::collections::BTreeMap<String, Vec<f64>> =
        std::collections::BTreeMap::new();
    for (sym, ret) in symbol_returns {
        let sec = symbol_sectors
            .get(&sym.to_uppercase())
            .cloned()
            .unwrap_or_else(|| "unknown".into());
        all_sectors.insert(sec.clone());
        bench_sec_rets.entry(sec).or_default().push(*ret);
    }
    let b_count = all_sectors.len().max(1) as f64;
    let brinson_inputs: Vec<(String, f64, f64, f64, f64)> = all_sectors
        .into_iter()
        .map(|sec| {
            let wp = if total_capital_p > 0.0 {
                sec_capital_p.get(&sec).copied().unwrap_or(0.0) / total_capital_p
            } else {
                0.0
            };
            let wb = 1.0 / b_count;
            let rp = match (sec_capital_p.get(&sec), sec_pnl_p.get(&sec)) {
                (Some(&cap), Some(&p)) if cap > 0.0 => p / cap,
                _ => 0.0,
            };
            let rb = bench_sec_rets
                .get(&sec)
                .map(|vs| vs.iter().sum::<f64>() / vs.len().max(1) as f64)
                .unwrap_or(0.0);
            (sec, wp, wb, rp, rb)
        })
        .collect();
    let (brinson_sectors, total_active_ret, active_share) =
        if brinson_inputs.is_empty() || (total_capital_p <= 0.0 && initial_cash >= 0.0) {
            (Vec::new(), None, None)
        } else {
            let (rows, act, ash) = compute_brinson_fachler(&brinson_inputs);
            (rows, Some(clamp_finite(act)), Some(clamp_finite(ash)))
        };

    quantlab_core::EquityAttributionReport {
        long_realized_pnl: clamp_finite(long_pnl),
        short_realized_pnl: clamp_finite(short_pnl),
        long_unrealized_pnl: clamp_finite(long_unrealized_pnl),
        short_unrealized_pnl: clamp_finite(short_unrealized_pnl),
        long_total_pnl: clamp_finite(long_pnl + long_unrealized_pnl),
        short_total_pnl: clamp_finite(short_pnl + short_unrealized_pnl),
        open_long_positions,
        open_short_positions,
        long_trades,
        short_trades,
        long_win_rate_pct: clamp_finite(long_win_rate_pct),
        short_win_rate_pct: clamp_finite(short_win_rate_pct),
        avg_gross_exposure_pct: clamp_finite(avg_gross_exposure_pct),
        avg_net_exposure_pct: clamp_finite(avg_net_exposure_pct),
        max_gross_exposure_pct: clamp_finite(max_gross_exposure_pct),
        annualized_turnover_pct: clamp_finite(ann_turnover_pct),
        tracking_error_pct,
        active_share_pct: active_share,
        total_active_return_pct: total_active_ret,
        brinson_sectors,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_fill(
        id: &str,
        symbol: &str,
        side: OrderSide,
        quantity: f64,
        price: f64,
        fee: f64,
        ts_ns: i64,
    ) -> Fill {
        Fill {
            fill_id: id.into(),
            order_id: format!("ord-{id}"),
            symbol: symbol.into(),
            side,
            quantity,
            price,
            fee,
            slippage: 0.0,
            ts_ns,
            realized_pnl: 0.0,
            is_maker: false,
        }
    }

    #[test]
    fn extract_round_trips_handles_partial_fills_and_long_to_short_flips() {
        // Partial Long buildup: Buy 6 @ 100 (fee 0.60), Buy 4 @ 105 (fee 0.40) -> 10 long
        // Position flip: Sell 15 @ 110 (fee 1.50, $0.10/sh) -> closes 6 + 4 Long, opens 5 Short @ 110
        // Close Short: Buy 5 @ 104 (fee 0.50, $0.10/sh) -> closes 5 Short
        let fills = vec![
            mk_fill("1", "SPY", OrderSide::Buy, 6.0, 100.0, 0.60, 1_000_000_000),
            mk_fill("2", "SPY", OrderSide::Buy, 4.0, 105.0, 0.40, 2_000_000_000),
            mk_fill(
                "3",
                "SPY",
                OrderSide::Sell,
                15.0,
                110.0,
                1.50,
                5_000_000_000,
            ),
            mk_fill("4", "SPY", OrderSide::Buy, 5.0, 104.0, 0.50, 9_000_000_000),
        ];

        let rts = extract_round_trips(&fills);
        assert_eq!(rts.len(), 3);

        // Lot 1: Long 6 from 100 -> 110: gross = +60, fees = 6*(0.10 + 0.10) = 1.20, net = 58.80
        assert_eq!(rts[0].direction, "Long");
        assert!((rts[0].quantity - 6.0).abs() < 1e-9);
        assert!((rts[0].gross_pnl - 60.0).abs() < 1e-9);
        assert!((rts[0].fees - 1.20).abs() < 1e-9);
        assert!((rts[0].net_pnl - 58.80).abs() < 1e-9);
        assert!((rts[0].duration_secs - 4.0).abs() < 1e-9);

        // Lot 2: Long 4 from 105 -> 110: gross = +20, fees = 4*(0.10 + 0.10) = 0.80, net = 19.20
        assert_eq!(rts[1].direction, "Long");
        assert!((rts[1].quantity - 4.0).abs() < 1e-9);
        assert!((rts[1].gross_pnl - 20.0).abs() < 1e-9);
        assert!((rts[1].net_pnl - 19.20).abs() < 1e-9);

        // Flipped Short 5 from 110 -> 104: gross = (110 - 104)*5 = +30, fees = 5*(0.10 + 0.10) = 1.00, net = 29.00
        assert_eq!(rts[2].direction, "Short");
        assert!((rts[2].quantity - 5.0).abs() < 1e-9);
        assert!((rts[2].gross_pnl - 30.0).abs() < 1e-9);
        assert!((rts[2].fees - 1.00).abs() < 1e-9);
        assert!((rts[2].net_pnl - 29.00).abs() < 1e-9);
    }

    #[test]
    fn compute_metrics_matches_analytical_beta_alpha_sharpe_and_var() {
        let day_ns = 86_400_000_000_000_i64;
        let t0 = 1_704_067_200_000_000_000_i64;
        // Benchmark daily returns: +1%, -0.5%, +1.5%, -1%, +2%, +0.5%, -0.8%, +1.2%, +0.9%, -0.4%
        // Strategy daily return = 2.0 * benchmark_return + 0.001 (exact Beta = 2.0, positive Alpha!)
        let bench_rets = [
            0.01, -0.005, 0.015, -0.01, 0.02, 0.005, -0.008, 0.012, 0.009, -0.004,
        ];
        let mut eq = 100_000.0;
        let mut bench = 100_000.0;
        let mut peak = eq;
        let mut curve = vec![EquityPoint {
            ts_ns: t0,
            equity: eq,
            cash: eq,
            drawdown_pct: 0.0,
            benchmark: Some(bench),
        }];

        for (i, &br) in bench_rets.iter().enumerate() {
            let sr = 2.0 * br + 0.001;
            eq *= 1.0 + sr;
            bench *= 1.0 + br;
            if eq > peak {
                peak = eq;
            }
            let dd = ((peak - eq) / peak) * 100.0;
            curve.push(EquityPoint {
                ts_ns: t0 + ((i as i64) + 1) * day_ns,
                equity: eq,
                cash: eq,
                drawdown_pct: dd,
                benchmark: Some(bench),
            });
        }

        let m = compute_metrics(
            100_000.0,
            &curve,
            &[],
            &[],
            0.0,
            0.0,
            0.0,
            curve.len(),
            curve.len(),
        );
        assert!(
            (m.beta - 2.0).abs() < 1e-6,
            "Expected Beta = 2.0, got {}",
            m.beta
        );
        // Alpha per period = 0.001 -> annualized over 252 days = 25.2%
        assert!(
            (m.alpha_pct - 25.2).abs() < 1e-4,
            "Expected annualized Alpha = 25.2%, got {}",
            m.alpha_pct
        );
        assert!(m.sharpe_ratio > 3.0);
        assert!(m.sortino_ratio > m.sharpe_ratio);
        assert!(m.var_95_pct < 0.0);
        assert!(m.cvar_95_pct <= m.var_95_pct);
    }

    #[test]
    fn brinson_fachler_sector_attribution_sums_to_total_active_return() {
        let sector_inputs = vec![
            ("Information Technology".to_string(), 0.60, 0.50, 0.10, 0.08),
            ("Financials".to_string(), 0.25, 0.30, 0.04, 0.06),
            ("Energy".to_string(), 0.15, 0.20, -0.02, -0.04),
        ];
        let (rows, active_ret_pct, active_share_pct) = compute_brinson_fachler(&sector_inputs);
        let total_p: f64 = sector_inputs.iter().map(|r| r.1 * r.3).sum();
        let total_b: f64 = sector_inputs.iter().map(|r| r.2 * r.4).sum();
        let sum_effects: f64 = rows.iter().map(|r| r.total_active_effect_pct).sum();
        assert!((active_ret_pct - (total_p - total_b) * 100.0).abs() < 1e-9);
        assert!((sum_effects - active_ret_pct).abs() < 1e-9);
        assert!((active_share_pct - 10.0).abs() < 1e-9);
    }

    #[test]
    fn v360_capacity_frontier_monotonically_decays_sharpe_and_reports_half_life_and_breakeven() {
        let day_ns = 86_400_000_000_000i64;
        let t0 = 1_704_067_200_000_000_000i64;
        let mut curve = Vec::with_capacity(61);
        let mut bars = Vec::with_capacity(61);
        let mut fills = Vec::new();
        let mut eq = 100_000.0;
        let mut peak = eq;
        curve.push(EquityPoint {
            ts_ns: t0,
            equity: eq,
            cash: eq,
            drawdown_pct: 0.0,
            benchmark: None,
        });
        for d in 1..=60 {
            let ts = t0 + d as i64 * day_ns;
            let r = 0.0020 + 0.004 * ((d as f64) * 0.6).sin();
            eq *= 1.0 + r;
            peak = peak.max(eq);
            let dd = ((peak - eq) / peak) * 100.0;
            curve.push(EquityPoint {
                ts_ns: ts,
                equity: eq,
                cash: 0.5 * eq,
                drawdown_pct: dd,
                benchmark: None,
            });
            let px = 100.0 * (1.0 + 0.002 * d as f64 + 0.012 * ((d as f64) * 0.5).cos());
            bars.push(quantlab_core::Bar {
                symbol: "SPY".into(),
                ts_ns: ts,
                open: px,
                high: px * 1.01,
                low: px * 0.99,
                close: px,
                volume: 15_000.0, // ~$1.5M daily ADV so $10M-$100M AUM hits meaningful impact
            });
            if d % 2 == 0 {
                fills.push(Fill {
                    fill_id: format!("f-{d}"),
                    order_id: format!("o-{d}"),
                    symbol: "SPY".into(),
                    side: if d % 4 == 0 {
                        OrderSide::Sell
                    } else {
                        OrderSide::Buy
                    },
                    quantity: 400.0,
                    price: px,
                    fee: 2.0,
                    slippage: 1.0,
                    ts_ns: ts,
                    realized_pnl: 0.0,
                    is_maker: false,
                });
            }
        }
        let metrics = compute_metrics(
            100_000.0,
            &curve,
            &fills,
            &[],
            60.0,
            30.0,
            1_200_000.0,
            60,
            60,
        );
        let rec = crate::backtest::BacktestRunRecord {
            id: "cap-test".into(),
            project_id: "p".into(),
            project_name: "CapTest".into(),
            language: quantlab_core::StrategyLanguage::Rhai,
            strategy_hash: String::new(),
            dataset_name: "ds".into(),
            dataset_hash: String::new(),
            provenance: quantlab_core::DataProvenance::Synthetic,
            status: crate::backtest::BacktestStatus::Completed,
            error: None,
            parameters: HashMap::new(),
            execution: quantlab_core::ExecutionConfig {
                initial_cash: 100_000.0,
                ..Default::default()
            },
            created_at: String::new(),
            metrics,
            latency: quantlab_core::LatencyReport::default(),
            equity_curve: curve,
            chart_bars: bars.clone(),
            orders: Vec::new(),
            fills,
            round_trips: Vec::new(),
            monthly_returns: Vec::new(),
            rolling_metrics: Vec::new(),
            logs: Vec::new(),
            plots: Vec::new(),
            algo_orders: Vec::new(),
            ipc_round_trips: 0,
            dirty_object_store_keys: Vec::new(),
        };
        let rep = compute_capacity_frontier(&rec, &bars, &CapacityFrontierRequest::default());
        assert_eq!(rep.points.len(), 13);
        for w in rep.points.windows(2) {
            assert!(w[1].aum_usd > w[0].aum_usd);
            assert!(
                w[1].net_sharpe_ratio <= w[0].net_sharpe_ratio + 1e-9,
                "Net Sharpe must be monotonically non-increasing across rising AUM: {} -> {}",
                w[0].net_sharpe_ratio,
                w[1].net_sharpe_ratio
            );
            assert!(w[1].avg_impact_slippage_bps >= w[0].avg_impact_slippage_bps - 1e-9);
        }
        assert!(rep.capacity_half_life_aum_usd.is_some());
        assert!(rep.breakeven_aum_usd.is_some());
    }
}

fn default_cap_min_aum() -> f64 {
    100_000.0
}
fn default_cap_max_aum() -> f64 {
    100_000_000.0
}
fn default_cap_steps() -> usize {
    13
}
fn default_cap_impact_coeff() -> f64 {
    0.35
}
fn default_cap_fallback_adv() -> f64 {
    25_000_000.0
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(default)]
pub struct CapacityFrontierRequest {
    #[serde(default = "default_cap_min_aum")]
    pub min_aum_usd: f64,
    #[serde(default = "default_cap_max_aum")]
    pub max_aum_usd: f64,
    #[serde(default = "default_cap_steps")]
    pub steps: usize,
    #[serde(default = "default_cap_impact_coeff")]
    pub impact_coeff: f64,
    #[serde(default = "default_cap_fallback_adv")]
    pub fallback_adv_usd: f64,
}

impl Default for CapacityFrontierRequest {
    fn default() -> Self {
        Self {
            min_aum_usd: default_cap_min_aum(),
            max_aum_usd: default_cap_max_aum(),
            steps: default_cap_steps(),
            impact_coeff: default_cap_impact_coeff(),
            fallback_adv_usd: default_cap_fallback_adv(),
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CapacityCurvePoint {
    pub aum_usd: f64,
    pub scale_vs_base: f64,
    pub net_sharpe_ratio: f64,
    pub net_cagr_pct: f64,
    pub net_total_return_pct: f64,
    pub avg_impact_slippage_bps: f64,
    pub max_adv_participation_pct: f64,
    pub annual_impact_drag_pct: f64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CapacityFrontierReport {
    pub run_id: String,
    pub base_initial_cash: f64,
    pub base_sharpe_ratio: f64,
    pub base_cagr_pct: f64,
    pub impact_coeff: f64,
    pub capacity_half_life_aum_usd: Option<f64>,
    pub breakeven_aum_usd: Option<f64>,
    pub symbol_adv_usd: BTreeMap<String, f64>,
    pub points: Vec<CapacityCurvePoint>,
}

/// Evaluates post-impact strategy Sharpe Ratio, CAGR, and implementation slippage across an
/// exponential AUM grid (`$100k -> $100M`) using realized backtest trade sizes against trailing
/// 20-day dataset dollar ADV and Almgren-Chriss square-root market impact.
pub fn compute_capacity_frontier(
    record: &crate::backtest::BacktestRunRecord,
    dataset_bars: &[quantlab_core::Bar],
    req: &CapacityFrontierRequest,
) -> CapacityFrontierReport {
    let min_aum = req.min_aum_usd.max(1_000.0);
    let max_aum = req.max_aum_usd.max(min_aum * 1.1);
    let n_pts = req.steps.clamp(3, 64);
    let eta = if req.impact_coeff.is_finite() && req.impact_coeff >= 0.0 {
        req.impact_coeff
    } else {
        default_cap_impact_coeff()
    };
    let fallback_adv = req.fallback_adv_usd.max(10_000.0);
    let base_cash = record
        .execution
        .initial_cash
        .max(record.metrics.initial_cash)
        .max(1.0);

    let mut symbols_reg = SymbolPropertiesRegistry::new(&record.execution.base_currency, None);
    symbols_reg.extend_overrides(&record.execution.symbol_properties);

    // 1. Aggregate daily dollar volume & daily close-to-close volatility per symbol (trailing 20 UTC days).
    let bars_src = if dataset_bars.is_empty() {
        record.chart_bars.as_slice()
    } else {
        dataset_bars
    };
    let mut daily_by_sym: HashMap<String, BTreeMap<i64, (f64, f64)>> = HashMap::new();
    for b in bars_src {
        let sym = b.symbol.to_uppercase();
        let props = symbols_reg.resolve(&sym);
        let mult = (props.contract_multiplier * props.fx_rate_to_base).max(1e-9);
        let utc_day = b.ts_ns.div_euclid(86_400_000_000_000);
        let dv = (b.close * b.volume * mult).max(0.0);
        let entry = daily_by_sym
            .entry(sym)
            .or_default()
            .entry(utc_day)
            .or_insert((0.0, b.close));
        entry.0 += dv;
        entry.1 = b.close;
    }

    // Symbol -> (sorted_days_with_trailing20_adv_and_vol, summary_median_adv, summary_vol)
    type SymAdvProfile = (Vec<(i64, f64, f64)>, f64, f64);
    let mut sym_profiles: HashMap<String, SymAdvProfile> = HashMap::new();
    let mut symbol_adv_usd: BTreeMap<String, f64> = BTreeMap::new();
    for (sym, day_map) in &daily_by_sym {
        let rows: Vec<(i64, f64, f64)> = day_map.iter().map(|(&d, &(dv, c))| (d, dv, c)).collect();
        let mut prof = Vec::with_capacity(rows.len());
        let mut adv_samples = Vec::new();
        let mut daily_rets = Vec::new();
        for i in 0..rows.len() {
            if i > 0 && rows[i - 1].2 > 1e-12 {
                daily_rets.push(((rows[i].2 / rows[i - 1].2) - 1.0).clamp(-0.90, 3.0));
            }
            let start = i.saturating_sub(19);
            let win = &rows[start..=i];
            let pos_dvs: Vec<f64> = win.iter().map(|x| x.1).filter(|&v| v > 0.0).collect();
            let adv20 = if !pos_dvs.is_empty() {
                pos_dvs.iter().sum::<f64>() / pos_dvs.len() as f64
            } else {
                fallback_adv
            };
            let r_start = daily_rets.len().saturating_sub(20);
            let r_win = &daily_rets[r_start..];
            let sigma20 = if r_win.len() >= 3 {
                let m = r_win.iter().sum::<f64>() / r_win.len() as f64;
                let v = r_win.iter().map(|x| (x - m).powi(2)).sum::<f64>() / r_win.len() as f64;
                v.sqrt().clamp(0.002, 0.25)
            } else {
                0.015
            };
            adv_samples.push(adv20);
            prof.push((rows[i].0, adv20.max(1.0), sigma20));
        }
        let summary_adv = if !adv_samples.is_empty() {
            adv_samples.sort_by(f64::total_cmp);
            adv_samples[adv_samples.len() / 2]
        } else {
            fallback_adv
        };
        let summary_vol = prof.last().map(|x| x.2).unwrap_or(0.015);
        symbol_adv_usd.insert(sym.clone(), summary_adv);
        sym_profiles.insert(sym.clone(), (prof, summary_adv, summary_vol));
    }

    // 2. Resample baseline equity curve into uniform return intervals.
    let (sampled, dt_sec) = resample_equity_for_returns(&record.equity_curve);
    let m_steps = sampled.len().saturating_sub(1);
    let span_days = if sampled.len() >= 2 {
        ((sampled.last().unwrap().ts_ns - sampled.first().unwrap().ts_ns).max(1) as f64)
            / (86_400.0 * 1e9)
    } else {
        1.0
    };
    let span_years = (span_days / 365.25).max(1.0 / 365.25);
    let periods_per_year = infer_periods_per_year(sampled.len(), span_days, dt_sec);

    let mut base_rets = vec![0.0_f64; m_steps];
    for k in 0..m_steps {
        let e0 = sampled[k].equity.max(1e-9);
        let e1 = sampled[k + 1].equity.max(1e-9);
        base_rets[k] = ((e1 - e0) / e0).clamp(-0.95, 5.0);
    }

    // 3. Map each fill to its step index k and compute square-root impact coefficient per sqrt($1 AUM):
    //    At AUM C, scaled notional N_f(C) = N_{0,f} * (C / C_0) = tau_f * E_norm * C,
    //    impact fraction of notional = eta * sigma_f * sqrt(N_f(C) / ADV_f) = k_imp_f * sqrt(C),
    //    portfolio return drag = tau_f * (k_imp_f * sqrt(C) - base_slip_frac_f).
    struct FillImpactMeta {
        step_idx: usize,
        notional_base: f64,
        turnover_frac: f64,
        adv_usd: f64,
        k_sqrt_c: f64,
        base_sqrt_imp: f64,
    }
    let mut fill_metas: Vec<FillImpactMeta> = Vec::with_capacity(record.fills.len());
    let mut step_drag_per_sqrt_c = vec![0.0_f64; m_steps.max(1)];
    let mut step_base_imp_credit = vec![0.0_f64; m_steps.max(1)];
    let base_sqrt = base_cash.sqrt();

    if m_steps > 0 {
        for f in &record.fills {
            if f.quantity.abs() <= 1e-12 || f.price <= 0.0 {
                continue;
            }
            let sym = f.symbol.to_uppercase();
            let props = symbols_reg.resolve(&sym);
            let mult = (props.contract_multiplier * props.fx_rate_to_base).max(1e-9);
            let notional_0 = f.quantity.abs() * f.price * mult;
            let pos_idx = sampled.partition_point(|pt| pt.ts_ns < f.ts_ns);
            let k = pos_idx.saturating_sub(1).min(m_steps - 1);
            let eq_at = sampled[k].equity.max(base_cash * 0.1).max(1.0);
            let tau_f = (notional_0 / eq_at).clamp(0.0, 20.0);
            let f_day = f.ts_ns.div_euclid(86_400_000_000_000);
            let (adv_u, sig_u) = if let Some((prof, med_adv, med_vol)) = sym_profiles.get(&sym) {
                let p_idx = prof.partition_point(|x| x.0 <= f_day);
                if p_idx > 0 {
                    (prof[p_idx - 1].1, prof[p_idx - 1].2)
                } else {
                    (*med_adv, *med_vol)
                }
            } else {
                symbol_adv_usd.entry(sym.clone()).or_insert(fallback_adv);
                (fallback_adv, 0.015)
            };
            let k_sqrt_c =
                eta * sig_u * ((notional_0 / base_cash) / adv_u.max(1.0)).max(0.0).sqrt();
            let base_sqrt_imp = k_sqrt_c * base_sqrt;
            step_drag_per_sqrt_c[k] += tau_f * k_sqrt_c;
            step_base_imp_credit[k] += tau_f * base_sqrt_imp;
            fill_metas.push(FillImpactMeta {
                step_idx: k,
                notional_base: notional_0,
                turnover_frac: tau_f,
                adv_usd: adv_u.max(1.0),
                k_sqrt_c,
                base_sqrt_imp,
            });
        }
    }
    let _ = fill_metas
        .first()
        .map(|m| (m.step_idx, m.turnover_frac, m.base_sqrt_imp));

    let base_mean = if m_steps > 0 {
        base_rets.iter().sum::<f64>() / m_steps as f64
    } else {
        0.0
    };
    let base_var = if m_steps >= 2 {
        base_rets
            .iter()
            .map(|r| (r - base_mean).powi(2))
            .sum::<f64>()
            / (m_steps - 1) as f64
    } else {
        1e-8
    };
    let base_std = base_var.max(1e-12).sqrt();
    let drag_mean_unit = if m_steps > 0 {
        step_drag_per_sqrt_c.iter().sum::<f64>() / m_steps as f64
    } else {
        0.0
    };
    let drag_var_unit = if m_steps >= 2 {
        step_drag_per_sqrt_c
            .iter()
            .map(|d| (d - drag_mean_unit).powi(2))
            .sum::<f64>()
            / (m_steps - 1) as f64
    } else {
        0.0
    };

    let total_base_notional: f64 = fill_metas.iter().map(|m| m.notional_base).sum();
    let ln_min = min_aum.ln();
    let ln_max = max_aum.ln();
    let mut points: Vec<CapacityCurvePoint> = Vec::with_capacity(n_pts);
    let mut prev_sharpe_ceiling = f64::INFINITY;

    for idx in 0..n_pts {
        let frac = if n_pts <= 1 {
            0.0
        } else {
            idx as f64 / (n_pts - 1) as f64
        };
        let aum = (ln_min + frac * (ln_max - ln_min)).exp();
        let scale = aum / base_cash;
        let sqrt_c = aum.sqrt();
        let delta_sqrt = sqrt_c - base_sqrt;

        let mut wealth = 1.0_f64;
        let mut net_mean_sum = 0.0_f64;
        for k in 0..m_steps {
            let r_net = (base_rets[k] + step_base_imp_credit[k] - step_drag_per_sqrt_c[k] * sqrt_c)
                .clamp(-0.99, 5.0);
            net_mean_sum += r_net;
            wealth *= (1.0 + r_net).max(1e-6);
        }
        let net_mean = if m_steps > 0 {
            net_mean_sum / m_steps as f64
        } else {
            0.0
        };
        // Ex-ante execution uncertainty grows monotonically with AUM impact dispersion above min_aum.
        let extra_var = 0.25 * drag_var_unit * (sqrt_c - min_aum.sqrt()).max(0.0).powi(2);
        let eff_std = (base_std * base_std + extra_var).sqrt().max(1e-9);
        let raw_sr = if m_steps >= 2 {
            (net_mean / eff_std) * periods_per_year.sqrt()
        } else {
            record.metrics.sharpe_ratio
        };
        // Enforce exact non-increasing monotonicity against negative-mean variance division edge cases.
        let net_sr = raw_sr.min(prev_sharpe_ceiling);
        prev_sharpe_ceiling = net_sr;

        let net_total_return_pct = (wealth - 1.0) * 100.0;
        let net_cagr_pct = if wealth > 1e-6 {
            (wealth.powf(1.0 / span_years) - 1.0) * 100.0
        } else {
            -100.0
        };

        let avg_imp_bps = if total_base_notional > 1e-9 {
            let weighted_imp: f64 = fill_metas
                .iter()
                .map(|m| m.notional_base * (m.k_sqrt_c * sqrt_c))
                .sum();
            (weighted_imp / total_base_notional) * 1e4
        } else {
            0.0
        };
        let max_adv_part_pct = fill_metas
            .iter()
            .map(|m| ((m.notional_base * scale) / m.adv_usd) * 100.0)
            .fold(0.0_f64, f64::max);
        let annual_impact_drag_pct = (drag_mean_unit * sqrt_c * periods_per_year * 100.0).max(0.0);
        let _ = delta_sqrt;

        points.push(CapacityCurvePoint {
            aum_usd: (aum * 100.0).round() / 100.0,
            scale_vs_base: scale,
            net_sharpe_ratio: net_sr,
            net_cagr_pct,
            net_total_return_pct,
            avg_impact_slippage_bps: avg_imp_bps,
            max_adv_participation_pct: max_adv_part_pct,
            annual_impact_drag_pct,
        });
    }

    // Interpolate half-life AUM (where net Sharpe drops to 50% of points[0]) and breakeven AUM (net Sharpe <= 0).
    let peak_sr = points.first().map(|p| p.net_sharpe_ratio).unwrap_or(0.0);
    let mut half_life_aum: Option<f64> = None;
    let mut breakeven_aum: Option<f64> = None;
    if peak_sr > 1e-6 {
        let half_target = 0.5 * peak_sr;
        for w in points.windows(2) {
            if half_life_aum.is_none()
                && w[0].net_sharpe_ratio >= half_target
                && w[1].net_sharpe_ratio <= half_target
            {
                let span = (w[0].net_sharpe_ratio - w[1].net_sharpe_ratio).max(1e-12);
                let t = ((w[0].net_sharpe_ratio - half_target) / span).clamp(0.0, 1.0);
                let ln_interp = w[0].aum_usd.ln() + t * (w[1].aum_usd.ln() - w[0].aum_usd.ln());
                half_life_aum = Some(ln_interp.exp());
            }
            if breakeven_aum.is_none()
                && w[0].net_sharpe_ratio >= 0.0
                && w[1].net_sharpe_ratio <= 0.0
            {
                let span = (w[0].net_sharpe_ratio - w[1].net_sharpe_ratio).max(1e-12);
                let t = (w[0].net_sharpe_ratio / span).clamp(0.0, 1.0);
                let ln_interp = w[0].aum_usd.ln() + t * (w[1].aum_usd.ln() - w[0].aum_usd.ln());
                breakeven_aum = Some(ln_interp.exp());
            }
        }
        // Analytical Almgren square-root projection when half-life or breakeven exceeds grid max_aum.
        if drag_mean_unit > 1e-12 && m_steps > 0 {
            let credit_mean = step_base_imp_credit.iter().sum::<f64>() / m_steps as f64;
            let gross_mean = base_mean + credit_mean;
            if gross_mean > 0.0 {
                if half_life_aum.is_none() {
                    let sqrt_hl = (0.5 * gross_mean) / drag_mean_unit;
                    let est = sqrt_hl * sqrt_hl;
                    if est.is_finite() && est > 0.0 {
                        half_life_aum = Some(est);
                    }
                }
                if breakeven_aum.is_none() {
                    let sqrt_be = gross_mean / drag_mean_unit;
                    let est = sqrt_be * sqrt_be;
                    if est.is_finite() && est > 0.0 {
                        breakeven_aum = Some(est);
                    }
                }
            }
        }
    }

    CapacityFrontierReport {
        run_id: record.id.clone(),
        base_initial_cash: base_cash,
        base_sharpe_ratio: record.metrics.sharpe_ratio,
        base_cagr_pct: record.metrics.cagr_pct,
        impact_coeff: eta,
        capacity_half_life_aum_usd: half_life_aum,
        breakeven_aum_usd: breakeven_aum,
        symbol_adv_usd,
        points,
    }
}
