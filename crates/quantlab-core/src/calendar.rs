use chrono::{Datelike, Duration, NaiveDate, NaiveTime, TimeZone, Timelike, Utc, Weekday};
use chrono_tz::America::{Chicago, New_York};
use chrono_tz::Asia::{Hong_Kong, Shanghai, Tokyo};
use chrono_tz::Europe::London;
use chrono_tz::Tz;
use serde::{Deserialize, Serialize};

use crate::types::{AssetClass, TimestampNs};

/// Supported exchange market-hours calendars with timezone-aware DST, holidays, lunch breaks,
/// and early closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum ExchangeCalendar {
    Nyse,
    Cme,
    Fx24x5,
    #[default]
    Crypto24x7,
    Hkex,
    SseSzse,
    Lse,
    Tse,
}

/// Intra-day US/multi-asset trading session classification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TradingSessionKind {
    PreMarket,
    Regular,
    PostMarket,
    Closed,
}

impl ExchangeCalendar {
    pub fn default_for_asset_class(asset_class: AssetClass) -> Self {
        match asset_class {
            AssetClass::Equity => Self::Nyse,
            AssetClass::Futures => Self::Cme,
            AssetClass::Forex => Self::Fx24x5,
            AssetClass::Crypto | AssetClass::Custom => Self::Crypto24x7,
            AssetClass::OptionContract => Self::Nyse,
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "nyse" | "nasdaq" | "us_equity" | "equity" | "arca" => Some(Self::Nyse),
            "cme" | "globex" | "cbot" | "nymex" | "comex" | "futures" => Some(Self::Cme),
            "fx" | "forex" | "fx_24x5" | "fx24x5" => Some(Self::Fx24x5),
            "crypto" | "crypto_24x7" | "crypto24x7" | "24x7" | "utc" => Some(Self::Crypto24x7),
            "hkex" | "hk" | "hke" | "hong_kong" => Some(Self::Hkex),
            "sse" | "szse" | "sse_szse" | "ashare" | "a_share" | "cn" | "china" => {
                Some(Self::SseSzse)
            }
            "lse" | "uk" | "london" => Some(Self::Lse),
            "tse" | "jpx" | "tokyo" | "jp" | "japan" => Some(Self::Tse),
            _ => None,
        }
    }

    pub fn tz(self) -> Tz {
        match self {
            Self::Nyse | Self::Fx24x5 => New_York,
            Self::Cme => Chicago,
            Self::Crypto24x7 => chrono_tz::UTC,
            Self::Hkex => Hong_Kong,
            Self::SseSzse => Shanghai,
            Self::Lse => London,
            Self::Tse => Tokyo,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Nyse => "nyse",
            Self::Cme => "cme",
            Self::Fx24x5 => "fx_24x5",
            Self::Crypto24x7 => "crypto_24x7",
            Self::Hkex => "hkex",
            Self::SseSzse => "sse_szse",
            Self::Lse => "lse",
            Self::Tse => "tse",
        }
    }

    /// Returns the intraday lunch break window `(start_local, end_local)` for exchanges with
    /// split morning/afternoon sessions (`Hkex`, `SseSzse`, `Tse`).
    pub fn lunch_break_local(self) -> Option<(NaiveTime, NaiveTime)> {
        match self {
            Self::Hkex => Some((
                NaiveTime::from_hms_opt(12, 0, 0).unwrap(),
                NaiveTime::from_hms_opt(13, 0, 0).unwrap(),
            )),
            Self::SseSzse => Some((
                NaiveTime::from_hms_opt(11, 30, 0).unwrap(),
                NaiveTime::from_hms_opt(13, 0, 0).unwrap(),
            )),
            Self::Tse => Some((
                NaiveTime::from_hms_opt(11, 30, 0).unwrap(),
                NaiveTime::from_hms_opt(12, 30, 0).unwrap(),
            )),
            _ => None,
        }
    }

    /// Returns the local exchange session date for a UTC timestamp.
    /// Overnight sessions (CME 17:00 CT open, FX 17:00 ET open) roll onto the next trade date.
    pub fn session_date(self, ts_ns: TimestampNs) -> NaiveDate {
        let dt_utc = Utc.timestamp_nanos(ts_ns);
        match self {
            Self::Crypto24x7 => dt_utc.date_naive(),
            Self::Nyse => dt_utc.with_timezone(&New_York).date_naive(),
            Self::Hkex => dt_utc.with_timezone(&Hong_Kong).date_naive(),
            Self::SseSzse => dt_utc.with_timezone(&Shanghai).date_naive(),
            Self::Lse => dt_utc.with_timezone(&London).date_naive(),
            Self::Tse => dt_utc.with_timezone(&Tokyo).date_naive(),
            Self::Cme => {
                let local = dt_utc.with_timezone(&Chicago);
                if local.hour() >= 17 {
                    local.date_naive() + Duration::days(1)
                } else {
                    local.date_naive()
                }
            }
            Self::Fx24x5 => {
                let local = dt_utc.with_timezone(&New_York);
                if local.hour() >= 17 {
                    local.date_naive() + Duration::days(1)
                } else {
                    local.date_naive()
                }
            }
        }
    }

    /// Integer session-day bucket key (days since Unix epoch) aligned to this exchange's timezone
    /// and rollover convention. Used by `BarConsolidator` and session-resetting `Vwap`.
    pub fn session_day_key(self, ts_ns: TimestampNs) -> i64 {
        let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
        (self.session_date(ts_ns) - epoch).num_days()
    }

    pub fn is_holiday(self, date: NaiveDate) -> bool {
        match self {
            Self::Nyse => is_nyse_holiday(date),
            Self::Cme => is_cme_holiday(date),
            Self::Fx24x5 => {
                matches!((date.month(), date.day()), (1, 1) | (12, 25))
            }
            Self::Crypto24x7 => false,
            Self::Hkex => {
                let y = date.year();
                let gf = easter_sunday(y) - Duration::days(2);
                let em = easter_sunday(y) + Duration::days(1);
                date == gf
                    || date == em
                    || matches!(
                        (date.month(), date.day()),
                        (1, 1) | (5, 1) | (7, 1) | (10, 1) | (12, 25) | (12, 26)
                    )
            }
            Self::SseSzse => {
                matches!(
                    (date.month(), date.day()),
                    (1, 1) | (5, 1) | (10, 1) | (10, 2) | (10, 3)
                )
            }
            Self::Lse => {
                let y = date.year();
                let gf = easter_sunday(y) - Duration::days(2);
                let em = easter_sunday(y) + Duration::days(1);
                date == gf
                    || date == em
                    || matches!((date.month(), date.day()), (1, 1) | (12, 25) | (12, 26))
            }
            Self::Tse => {
                matches!(
                    (date.month(), date.day()),
                    (1, 1)
                        | (1, 2)
                        | (1, 3)
                        | (2, 11)
                        | (2, 23)
                        | (4, 29)
                        | (5, 3)
                        | (5, 4)
                        | (5, 5)
                        | (11, 3)
                        | (11, 23)
                )
            }
        }
    }

    pub fn is_early_close(self, date: NaiveDate) -> bool {
        if !self.is_trading_day(date) {
            return false;
        }
        match self {
            Self::Nyse | Self::Cme => is_us_early_close(date),
            Self::Hkex | Self::Lse => matches!((date.month(), date.day()), (12, 24) | (12, 31)),
            Self::Fx24x5 | Self::Crypto24x7 | Self::SseSzse | Self::Tse => false,
        }
    }

    pub fn is_trading_day(self, date: NaiveDate) -> bool {
        match self {
            Self::Crypto24x7 => true,
            Self::Nyse
            | Self::Cme
            | Self::Fx24x5
            | Self::Hkex
            | Self::SseSzse
            | Self::Lse
            | Self::Tse => {
                !matches!(date.weekday(), Weekday::Sat | Weekday::Sun) && !self.is_holiday(date)
            }
        }
    }

    /// Next valid exchange trading day strictly after `date` (used for T+1 settlement).
    pub fn next_trading_day(self, date: NaiveDate) -> NaiveDate {
        let mut d = date + Duration::days(1);
        for _ in 0..14 {
            if self.is_trading_day(d) {
                return d;
            }
            d += Duration::days(1);
        }
        d
    }

    /// Previous valid exchange trading day strictly before `date`.
    pub fn prev_trading_day(self, date: NaiveDate) -> NaiveDate {
        let mut d = date - Duration::days(1);
        for _ in 0..14 {
            if self.is_trading_day(d) {
                return d;
            }
            d -= Duration::days(1);
        }
        d
    }

    /// Regular or extended session `(open_ts_ns, close_ts_ns)` in UTC nanoseconds for `date`.
    /// Returns `None` on weekends or full exchange holidays.
    pub fn session_bounds_utc(
        self,
        date: NaiveDate,
        extended: bool,
    ) -> Option<(TimestampNs, TimestampNs)> {
        if !self.is_trading_day(date) {
            return None;
        }
        let early = self.is_early_close(date);
        match self {
            Self::Nyse => {
                let open_t = if extended {
                    NaiveTime::from_hms_opt(4, 0, 0)?
                } else {
                    NaiveTime::from_hms_opt(9, 30, 0)?
                };
                let close_t = if early && extended {
                    NaiveTime::from_hms_opt(17, 0, 0)?
                } else if early {
                    NaiveTime::from_hms_opt(13, 0, 0)?
                } else if extended {
                    NaiveTime::from_hms_opt(20, 0, 0)?
                } else {
                    NaiveTime::from_hms_opt(16, 0, 0)?
                };
                let open = local_to_utc_ns(&New_York, date, open_t)?;
                let close = local_to_utc_ns(&New_York, date, close_t)?;
                Some((open, close))
            }
            Self::Hkex => {
                let open_t = if extended {
                    NaiveTime::from_hms_opt(9, 0, 0)?
                } else {
                    NaiveTime::from_hms_opt(9, 30, 0)?
                };
                let close_t = if early {
                    NaiveTime::from_hms_opt(12, 0, 0)?
                } else if extended {
                    NaiveTime::from_hms_opt(16, 10, 0)?
                } else {
                    NaiveTime::from_hms_opt(16, 0, 0)?
                };
                Some((
                    local_to_utc_ns(&Hong_Kong, date, open_t)?,
                    local_to_utc_ns(&Hong_Kong, date, close_t)?,
                ))
            }
            Self::SseSzse => {
                let open_t = if extended {
                    NaiveTime::from_hms_opt(9, 15, 0)?
                } else {
                    NaiveTime::from_hms_opt(9, 30, 0)?
                };
                let close_t = NaiveTime::from_hms_opt(15, 0, 0)?;
                Some((
                    local_to_utc_ns(&Shanghai, date, open_t)?,
                    local_to_utc_ns(&Shanghai, date, close_t)?,
                ))
            }
            Self::Lse => {
                let open_t = NaiveTime::from_hms_opt(8, 0, 0)?;
                let close_t = if early {
                    NaiveTime::from_hms_opt(12, 30, 0)?
                } else {
                    NaiveTime::from_hms_opt(16, 30, 0)?
                };
                Some((
                    local_to_utc_ns(&London, date, open_t)?,
                    local_to_utc_ns(&London, date, close_t)?,
                ))
            }
            Self::Tse => {
                let open_t = NaiveTime::from_hms_opt(9, 0, 0)?;
                let close_t = NaiveTime::from_hms_opt(15, 30, 0)?;
                Some((
                    local_to_utc_ns(&Tokyo, date, open_t)?,
                    local_to_utc_ns(&Tokyo, date, close_t)?,
                ))
            }
            Self::Cme => {
                let open_date = date - Duration::days(1);
                let open_t = NaiveTime::from_hms_opt(17, 0, 0)?;
                let close_t = if early {
                    NaiveTime::from_hms_opt(12, 15, 0)?
                } else if extended {
                    NaiveTime::from_hms_opt(16, 0, 0)?
                } else {
                    NaiveTime::from_hms_opt(15, 15, 0)?
                };
                let open = local_to_utc_ns(&Chicago, open_date, open_t)?;
                let close = local_to_utc_ns(&Chicago, date, close_t)?;
                Some((open, close))
            }
            Self::Fx24x5 => {
                let open_date = date - Duration::days(1);
                let open_t = NaiveTime::from_hms_opt(17, 0, 0)?;
                let close_t = NaiveTime::from_hms_opt(17, 0, 0)?;
                let open = local_to_utc_ns(&New_York, open_date, open_t)?;
                let close = local_to_utc_ns(&New_York, date, close_t)?;
                Some((open, close))
            }
            Self::Crypto24x7 => {
                let open = Utc
                    .from_utc_datetime(&date.and_hms_opt(0, 0, 0)?)
                    .timestamp_nanos_opt()?;
                let close = Utc
                    .from_utc_datetime(&(date + Duration::days(1)).and_hms_opt(0, 0, 0)?)
                    .timestamp_nanos_opt()?;
                Some((open, close))
            }
        }
    }

    /// Classifies a UTC nanosecond timestamp into `PreMarket`, `Regular`, `PostMarket`, or `Closed`.
    /// Accurately models `Hkex`, `SseSzse`, and `Tse` intraday lunch breaks as `Closed`.
    pub fn classify_session(self, ts_ns: TimestampNs) -> TradingSessionKind {
        let sdate = self.session_date(ts_ns);
        if !self.is_trading_day(sdate) {
            return TradingSessionKind::Closed;
        }
        match self {
            Self::Nyse => {
                let local_t = Utc.timestamp_nanos(ts_ns).with_timezone(&New_York).time();
                let pre_open = NaiveTime::from_hms_opt(4, 0, 0).unwrap();
                let rth_open = NaiveTime::from_hms_opt(9, 30, 0).unwrap();
                let early = self.is_early_close(sdate);
                let rth_close = if early {
                    NaiveTime::from_hms_opt(13, 0, 0).unwrap()
                } else {
                    NaiveTime::from_hms_opt(16, 0, 0).unwrap()
                };
                let post_close = if early {
                    NaiveTime::from_hms_opt(17, 0, 0).unwrap()
                } else {
                    NaiveTime::from_hms_opt(20, 0, 0).unwrap()
                };
                if local_t >= pre_open && local_t < rth_open {
                    TradingSessionKind::PreMarket
                } else if local_t >= rth_open && local_t < rth_close {
                    TradingSessionKind::Regular
                } else if local_t >= rth_close && local_t < post_close {
                    TradingSessionKind::PostMarket
                } else {
                    TradingSessionKind::Closed
                }
            }
            Self::Hkex => {
                let local_t = Utc.timestamp_nanos(ts_ns).with_timezone(&Hong_Kong).time();
                let early = self.is_early_close(sdate);
                let pre_open = NaiveTime::from_hms_opt(9, 0, 0).unwrap();
                let rth_open = NaiveTime::from_hms_opt(9, 30, 0).unwrap();
                let lunch_start = NaiveTime::from_hms_opt(12, 0, 0).unwrap();
                let lunch_end = NaiveTime::from_hms_opt(13, 0, 0).unwrap();
                let rth_close = NaiveTime::from_hms_opt(16, 0, 0).unwrap();
                let cas_end = NaiveTime::from_hms_opt(16, 10, 0).unwrap();
                if local_t >= pre_open && local_t < rth_open {
                    TradingSessionKind::PreMarket
                } else if (local_t >= rth_open && local_t < lunch_start)
                    || (!early && local_t >= lunch_end && local_t < rth_close)
                {
                    TradingSessionKind::Regular
                } else if !early && local_t >= rth_close && local_t < cas_end {
                    TradingSessionKind::PostMarket
                } else {
                    TradingSessionKind::Closed
                }
            }
            Self::SseSzse => {
                let local_t = Utc.timestamp_nanos(ts_ns).with_timezone(&Shanghai).time();
                let pre_open = NaiveTime::from_hms_opt(9, 15, 0).unwrap();
                let pre_close = NaiveTime::from_hms_opt(9, 25, 0).unwrap();
                let rth_open = NaiveTime::from_hms_opt(9, 30, 0).unwrap();
                let lunch_start = NaiveTime::from_hms_opt(11, 30, 0).unwrap();
                let lunch_end = NaiveTime::from_hms_opt(13, 0, 0).unwrap();
                let rth_close = NaiveTime::from_hms_opt(15, 0, 0).unwrap();
                if local_t >= pre_open && local_t < pre_close {
                    TradingSessionKind::PreMarket
                } else if (local_t >= rth_open && local_t < lunch_start)
                    || (local_t >= lunch_end && local_t < rth_close)
                {
                    TradingSessionKind::Regular
                } else {
                    TradingSessionKind::Closed
                }
            }
            Self::Tse => {
                let local_t = Utc.timestamp_nanos(ts_ns).with_timezone(&Tokyo).time();
                let am_open = NaiveTime::from_hms_opt(9, 0, 0).unwrap();
                let lunch_start = NaiveTime::from_hms_opt(11, 30, 0).unwrap();
                let lunch_end = NaiveTime::from_hms_opt(12, 30, 0).unwrap();
                let pm_close = NaiveTime::from_hms_opt(15, 30, 0).unwrap();
                if (local_t >= am_open && local_t < lunch_start)
                    || (local_t >= lunch_end && local_t < pm_close)
                {
                    TradingSessionKind::Regular
                } else {
                    TradingSessionKind::Closed
                }
            }
            Self::Lse => {
                let local_t = Utc.timestamp_nanos(ts_ns).with_timezone(&London).time();
                let open_t = NaiveTime::from_hms_opt(8, 0, 0).unwrap();
                let close_t = if self.is_early_close(sdate) {
                    NaiveTime::from_hms_opt(12, 30, 0).unwrap()
                } else {
                    NaiveTime::from_hms_opt(16, 30, 0).unwrap()
                };
                if local_t >= open_t && local_t < close_t {
                    TradingSessionKind::Regular
                } else {
                    TradingSessionKind::Closed
                }
            }
            _ => {
                if self.is_market_open(ts_ns, false) {
                    TradingSessionKind::Regular
                } else if self.is_market_open(ts_ns, true) {
                    TradingSessionKind::PostMarket
                } else {
                    TradingSessionKind::Closed
                }
            }
        }
    }

    /// Checks whether an intraday `Opg` (`09:28 ET`) or `Cls` (`15:50 ET`, or `12:50 ET` on early close)
    /// auction order submission is before the exchange imbalance cutoff deadline.
    pub fn is_before_auction_cutoff(self, ts_ns: TimestampNs, is_opening: bool) -> bool {
        let local_dt = Utc.timestamp_nanos(ts_ns).with_timezone(&self.tz());
        let date = local_dt.date_naive();
        if !self.is_trading_day(date) {
            return true;
        }
        let t = local_dt.time();
        match self {
            Self::Nyse => {
                if is_opening {
                    t <= NaiveTime::from_hms_opt(9, 28, 0).unwrap()
                } else {
                    let cutoff = if self.is_early_close(date) {
                        NaiveTime::from_hms_opt(12, 50, 0).unwrap()
                    } else {
                        NaiveTime::from_hms_opt(15, 50, 0).unwrap()
                    };
                    t <= cutoff
                }
            }
            Self::Hkex => {
                if is_opening {
                    t <= NaiveTime::from_hms_opt(9, 20, 0).unwrap()
                } else {
                    t <= NaiveTime::from_hms_opt(16, 6, 0).unwrap()
                }
            }
            Self::SseSzse => {
                if is_opening {
                    t <= NaiveTime::from_hms_opt(9, 25, 0).unwrap()
                } else {
                    t <= NaiveTime::from_hms_opt(14, 57, 0).unwrap()
                }
            }
            _ => true,
        }
    }

    pub fn is_market_open(self, ts_ns: TimestampNs, extended: bool) -> bool {
        let sdate = self.session_date(ts_ns);
        let Some((open, close)) = self.session_bounds_utc(sdate, extended) else {
            return false;
        };
        if ts_ns < open || ts_ns >= close {
            return false;
        }
        if let Some((ls, le)) = self.lunch_break_local() {
            let local_t = Utc.timestamp_nanos(ts_ns).with_timezone(&self.tz()).time();
            if local_t >= ls && local_t < le {
                return false;
            }
        }
        true
    }

    pub fn is_in_lunch_break(self, ts_ns: TimestampNs) -> bool {
        let Some((ls, le)) = self.lunch_break_local() else {
            return false;
        };
        let sdate = self.session_date(ts_ns);
        if !self.is_trading_day(sdate) {
            return false;
        }
        let local_t = Utc.timestamp_nanos(ts_ns).with_timezone(&self.tz()).time();
        local_t >= ls && local_t < le
    }

    pub fn is_week_start(self, date: NaiveDate) -> bool {
        if !self.is_trading_day(date) {
            return false;
        }
        let mut d = date - Duration::days(1);
        while d.iso_week() == date.iso_week() {
            if self.is_trading_day(d) {
                return false;
            }
            d -= Duration::days(1);
        }
        true
    }

    pub fn is_week_end(self, date: NaiveDate) -> bool {
        if !self.is_trading_day(date) {
            return false;
        }
        let mut d = date + Duration::days(1);
        while d.iso_week() == date.iso_week() {
            if self.is_trading_day(d) {
                return false;
            }
            d += Duration::days(1);
        }
        true
    }

    pub fn is_month_start(self, date: NaiveDate) -> bool {
        if !self.is_trading_day(date) {
            return false;
        }
        let mut d = date - Duration::days(1);
        while d.month() == date.month() && d.year() == date.year() {
            if self.is_trading_day(d) {
                return false;
            }
            d -= Duration::days(1);
        }
        true
    }

    pub fn is_month_end(self, date: NaiveDate) -> bool {
        if !self.is_trading_day(date) {
            return false;
        }
        let mut d = date + Duration::days(1);
        while d.month() == date.month() && d.year() == date.year() {
            if self.is_trading_day(d) {
                return false;
            }
            d += Duration::days(1);
        }
        true
    }
}

fn local_to_utc_ns(tz: &Tz, date: NaiveDate, time: NaiveTime) -> Option<TimestampNs> {
    let naive = date.and_time(time);
    tz.from_local_datetime(&naive)
        .earliest()
        .or_else(|| tz.from_local_datetime(&naive).latest())
        .and_then(|dt| dt.with_timezone(&Utc).timestamp_nanos_opt())
}

fn observed_date(date: NaiveDate) -> NaiveDate {
    match date.weekday() {
        Weekday::Sat => date - Duration::days(1),
        Weekday::Sun => date + Duration::days(1),
        _ => date,
    }
}

fn nth_weekday_of_month(year: i32, month: u32, weekday: Weekday, n: u32) -> NaiveDate {
    let first = NaiveDate::from_ymd_opt(year, month, 1).unwrap();
    let mut delta = (weekday.num_days_from_monday() as i64
        - first.weekday().num_days_from_monday() as i64)
        .rem_euclid(7);
    delta += (n.saturating_sub(1) as i64) * 7;
    first + Duration::days(delta)
}

fn last_weekday_of_month(year: i32, month: u32, weekday: Weekday) -> NaiveDate {
    let next_month_first = if month == 12 {
        NaiveDate::from_ymd_opt(year + 1, 1, 1).unwrap()
    } else {
        NaiveDate::from_ymd_opt(year, month + 1, 1).unwrap()
    };
    let last = next_month_first - Duration::days(1);
    let back = (last.weekday().num_days_from_monday() as i64
        - weekday.num_days_from_monday() as i64)
        .rem_euclid(7);
    last - Duration::days(back)
}

/// Anonymous Gregorian Computus algorithm for Easter Sunday.
fn easter_sunday(year: i32) -> NaiveDate {
    let a = year % 19;
    let b = year / 100;
    let c = year % 100;
    let d = b / 4;
    let e = b % 4;
    let f = (b + 8) / 25;
    let g = (b - f + 1) / 3;
    let h = (19 * a + b - d - g + 15) % 30;
    let i = c / 4;
    let k = c % 4;
    let l = (32 + 2 * e + 2 * i - h - k) % 7;
    let m = (a + 11 * h + 22 * l) / 451;
    let month = ((h + l - 7 * m + 114) / 31) as u32;
    let day = (((h + l - 7 * m + 114) % 31) + 1) as u32;
    NaiveDate::from_ymd_opt(year, month, day).unwrap()
}

fn is_nyse_holiday(date: NaiveDate) -> bool {
    let y = date.year();
    let new_years = observed_date(NaiveDate::from_ymd_opt(y, 1, 1).unwrap());
    // Dec 31 observed when Jan 1 of next year falls on Saturday (rare, e.g. 2021)
    let next_new_years_obs = observed_date(NaiveDate::from_ymd_opt(y + 1, 1, 1).unwrap());
    let mlk = nth_weekday_of_month(y, 1, Weekday::Mon, 3);
    let presidents = nth_weekday_of_month(y, 2, Weekday::Mon, 3);
    let good_friday = easter_sunday(y) - Duration::days(2);
    let memorial = last_weekday_of_month(y, 5, Weekday::Mon);
    let juneteenth = if y >= 2022 {
        Some(observed_date(NaiveDate::from_ymd_opt(y, 6, 19).unwrap()))
    } else {
        None
    };
    let july4 = observed_date(NaiveDate::from_ymd_opt(y, 7, 4).unwrap());
    let labor = nth_weekday_of_month(y, 9, Weekday::Mon, 1);
    let thanksgiving = nth_weekday_of_month(y, 11, Weekday::Thu, 4);
    let christmas = observed_date(NaiveDate::from_ymd_opt(y, 12, 25).unwrap());

    // NYSE rule: if Jan 1 falls on Saturday, Friday Dec 31 is NOT closed in NYSE Rule 7.2
    let _ = next_new_years_obs;
    date == new_years
        || (y >= 1998 && date == mlk)
        || date == presidents
        || date == good_friday
        || date == memorial
        || juneteenth == Some(date)
        || date == july4
        || date == labor
        || date == thanksgiving
        || date == christmas
}

fn is_cme_holiday(date: NaiveDate) -> bool {
    is_nyse_holiday(date)
}

fn is_us_early_close(date: NaiveDate) -> bool {
    let y = date.year();
    let thanksgiving = nth_weekday_of_month(y, 11, Weekday::Thu, 4);
    let black_friday = thanksgiving + Duration::days(1);
    let july3 = NaiveDate::from_ymd_opt(y, 7, 3).unwrap();
    let xmas_eve = NaiveDate::from_ymd_opt(y, 12, 24).unwrap();
    date == black_friday
        || (date == july3 && !matches!(date.weekday(), Weekday::Sat | Weekday::Sun))
        || (date == xmas_eve && !matches!(date.weekday(), Weekday::Sat | Weekday::Sun))
}

/// Declarative calendar date rule for scheduled strategy callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DateRule {
    EveryTradingDay,
    WeekStart,
    WeekEnd,
    MonthStart,
    MonthEnd,
}

impl DateRule {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "every_trading_day" | "every_day" | "daily" => Some(Self::EveryTradingDay),
            "week_start" | "weekly_start" => Some(Self::WeekStart),
            "week_end" | "weekly_end" => Some(Self::WeekEnd),
            "month_start" | "monthly_start" => Some(Self::MonthStart),
            "month_end" | "monthly_end" => Some(Self::MonthEnd),
            _ => None,
        }
    }

    pub fn matches(self, calendar: ExchangeCalendar, date: NaiveDate) -> bool {
        match self {
            Self::EveryTradingDay => calendar.is_trading_day(date),
            Self::WeekStart => calendar.is_week_start(date),
            Self::WeekEnd => calendar.is_week_end(date),
            Self::MonthStart => calendar.is_month_start(date),
            Self::MonthEnd => calendar.is_month_end(date),
        }
    }
}

/// Declarative exchange-local time rule relative to market open/close or wall-clock time.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum TimeRule {
    AfterMarketOpen { minutes: i64 },
    BeforeMarketClose { minutes: i64 },
    At { hour: u32, minute: u32 },
}

impl TimeRule {
    /// Parses compact string specifications: `"after_open:5"`, `"before_close:15"`, `"at:10:30"`.
    pub fn parse(raw: &str) -> Option<Self> {
        let s = raw.trim().to_ascii_lowercase();
        if let Some(rest) = s
            .strip_prefix("after_open:")
            .or_else(|| s.strip_prefix("after_market_open:"))
        {
            let m = rest.trim().parse::<i64>().ok()?;
            return Some(Self::AfterMarketOpen {
                minutes: m.clamp(0, 1440),
            });
        }
        if let Some(rest) = s
            .strip_prefix("before_close:")
            .or_else(|| s.strip_prefix("before_market_close:"))
        {
            let m = rest.trim().parse::<i64>().ok()?;
            return Some(Self::BeforeMarketClose {
                minutes: m.clamp(0, 1440),
            });
        }
        if let Some(rest) = s.strip_prefix("at:") {
            let mut parts = rest.split(':');
            let hour = parts.next()?.trim().parse::<u32>().ok()?;
            let minute = parts.next()?.trim().parse::<u32>().ok()?;
            if hour < 24 && minute < 60 {
                return Some(Self::At { hour, minute });
            }
        }
        None
    }

    pub fn trigger_ts_utc(
        self,
        calendar: ExchangeCalendar,
        date: NaiveDate,
    ) -> Option<TimestampNs> {
        let (open_ns, close_ns) = calendar.session_bounds_utc(date, false)?;
        match self {
            Self::AfterMarketOpen { minutes } => Some(open_ns + minutes * 60 * 1_000_000_000),
            Self::BeforeMarketClose { minutes } => Some(close_ns - minutes * 60 * 1_000_000_000),
            Self::At { hour, minute } => {
                let time = NaiveTime::from_hms_opt(hour, minute, 0)?;
                let tz = calendar.tz();
                local_to_utc_ns(&tz, date, time)
            }
        }
    }
}

/// Stateful calendar schedule rule that fires at most once per matching exchange trading day.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScheduledRule {
    pub name: String,
    pub calendar: ExchangeCalendar,
    pub date_rule: DateRule,
    pub time_rule: TimeRule,
    #[serde(skip)]
    last_fired_date: Option<NaiveDate>,
}

impl ScheduledRule {
    pub fn new(
        name: String,
        calendar: ExchangeCalendar,
        date_rule: DateRule,
        time_rule: TimeRule,
    ) -> Self {
        Self {
            name,
            calendar,
            date_rule,
            time_rule,
            last_fired_date: None,
        }
    }

    /// Returns `true` when `ts_ns` crosses this rule's target trigger time on a matching session
    /// date that has not yet fired.
    pub fn check_and_fire(&mut self, ts_ns: TimestampNs) -> bool {
        let date = self.calendar.session_date(ts_ns);
        if self.last_fired_date == Some(date) {
            return false;
        }
        if !self.date_rule.matches(self.calendar, date) {
            return false;
        }
        let Some(trigger) = self.time_rule.trigger_ts_utc(self.calendar, date) else {
            return false;
        };
        if ts_ns >= trigger {
            self.last_fired_date = Some(date);
            return true;
        }
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nyse_handles_dst_holidays_and_early_closes() {
        let cal = ExchangeCalendar::Nyse;
        // 2026-01-19 is MLK Day (holiday)
        let mlk = NaiveDate::from_ymd_opt(2026, 1, 19).unwrap();
        assert!(!cal.is_trading_day(mlk));
        assert!(cal.session_bounds_utc(mlk, false).is_none());

        // 2026-04-03 is Good Friday
        let gf = NaiveDate::from_ymd_opt(2026, 4, 3).unwrap();
        assert!(!cal.is_trading_day(gf));

        // 2026-11-27 is Black Friday (early close at 13:00 ET = 18:00 UTC in EST)
        let bf = NaiveDate::from_ymd_opt(2026, 11, 27).unwrap();
        assert!(cal.is_early_close(bf));
        let (open_bf, close_bf) = cal.session_bounds_utc(bf, false).unwrap();
        assert_eq!(Utc.timestamp_nanos(open_bf).hour(), 14);
        assert_eq!(Utc.timestamp_nanos(open_bf).minute(), 30);
        assert_eq!(Utc.timestamp_nanos(close_bf).hour(), 18);

        // Summer DST day: 2026-07-06 open 09:30 EDT = 13:30 UTC, close 16:00 EDT = 20:00 UTC
        let summer = NaiveDate::from_ymd_opt(2026, 7, 6).unwrap();
        let (open_s, close_s) = cal.session_bounds_utc(summer, false).unwrap();
        assert_eq!(Utc.timestamp_nanos(open_s).hour(), 13);
        assert_eq!(Utc.timestamp_nanos(close_s).hour(), 20);
    }

    #[test]
    fn scheduled_rule_fires_once_per_matching_trading_day() {
        let mut rule = ScheduledRule::new(
            "nyse_open_plus_5".into(),
            ExchangeCalendar::Nyse,
            DateRule::EveryTradingDay,
            TimeRule::AfterMarketOpen { minutes: 5 },
        );
        // 2026-07-06 13:34 UTC (09:34 EDT) -> not yet
        let t1 = Utc
            .with_ymd_and_hms(2026, 7, 6, 13, 34, 0)
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        // 2026-07-06 13:35 UTC (09:35 EDT) -> fires!
        let t2 = t1 + 60 * 1_000_000_000;
        // 2026-07-06 13:36 UTC -> already fired today
        let t3 = t2 + 60 * 1_000_000_000;
        assert!(!rule.check_and_fire(t1));
        assert!(rule.check_and_fire(t2));
        assert!(!rule.check_and_fire(t3));

        // Next day 2026-07-07 13:35 UTC -> fires again
        let t_next = t2 + 86_400 * 1_000_000_000;
        assert!(rule.check_and_fire(t_next));
    }

    #[test]
    fn week_and_month_boundary_rules_respect_holidays() {
        let cal = ExchangeCalendar::Nyse;
        // Jan 1 2026 is Thursday holiday; Jan 2 is Friday: first trading day of month & last of week (Dec 29-31 were Mon-Wed)
        assert!(cal.is_month_start(NaiveDate::from_ymd_opt(2026, 1, 2).unwrap()));
        assert!(!cal.is_week_start(NaiveDate::from_ymd_opt(2026, 1, 2).unwrap()));
        assert!(cal.is_week_end(NaiveDate::from_ymd_opt(2026, 1, 2).unwrap()));
        // Jan 19 2026 is MLK Day Monday; Tuesday Jan 20 is week_start
        assert!(cal.is_week_start(NaiveDate::from_ymd_opt(2026, 1, 20).unwrap()));
        // 2026-11-27 (Black Friday) is last trading day of that week
        assert!(cal.is_week_end(NaiveDate::from_ymd_opt(2026, 11, 27).unwrap()));
    }

    #[test]
    fn v330_nyse_sessions_early_close_and_auction_cutoffs() {
        let cal = ExchangeCalendar::Nyse;
        // Normal EDT day: 2026-07-06 (Monday)
        let pre = Utc
            .with_ymd_and_hms(2026, 7, 6, 12, 0, 0) // 08:00 ET
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let rth = Utc
            .with_ymd_and_hms(2026, 7, 6, 14, 0, 0) // 10:00 ET
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let post = Utc
            .with_ymd_and_hms(2026, 7, 6, 21, 0, 0) // 17:00 ET
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        assert_eq!(cal.classify_session(pre), TradingSessionKind::PreMarket);
        assert_eq!(cal.classify_session(rth), TradingSessionKind::Regular);
        assert_eq!(cal.classify_session(post), TradingSessionKind::PostMarket);

        // Black Friday 2026-11-27 (EST, early close 13:00 ET, post close 17:00 ET)
        let bf_post = Utc
            .with_ymd_and_hms(2026, 11, 27, 18, 30, 0) // 13:30 ET
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let bf_closed = Utc
            .with_ymd_and_hms(2026, 11, 27, 22, 30, 0) // 17:30 ET
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        assert_eq!(
            cal.classify_session(bf_post),
            TradingSessionKind::PostMarket
        );
        assert_eq!(cal.classify_session(bf_closed), TradingSessionKind::Closed);
        assert_eq!(
            cal.next_trading_day(NaiveDate::from_ymd_opt(2026, 11, 27).unwrap()),
            NaiveDate::from_ymd_opt(2026, 11, 30).unwrap()
        );

        // Auction cutoffs: Opg <= 09:28 ET, Cls <= 15:50 ET (12:50 ET early close)
        let opg_ok = Utc
            .with_ymd_and_hms(2026, 7, 6, 13, 27, 0) // 09:27 ET
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let opg_late = Utc
            .with_ymd_and_hms(2026, 7, 6, 13, 29, 0) // 09:29 ET
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        assert!(cal.is_before_auction_cutoff(opg_ok, true));
        assert!(!cal.is_before_auction_cutoff(opg_late, true));
        let bf_cls_ok = Utc
            .with_ymd_and_hms(2026, 11, 27, 17, 45, 0) // 12:45 ET
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let bf_cls_late = Utc
            .with_ymd_and_hms(2026, 11, 27, 17, 55, 0) // 12:55 ET
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        assert!(cal.is_before_auction_cutoff(bf_cls_ok, false));
        assert!(!cal.is_before_auction_cutoff(bf_cls_late, false));
    }

    #[test]
    fn v340_global_exchange_calendars_and_lunch_breaks() {
        // HKEX: 09:30-12:00 & 13:00-16:00 HKT (UTC+8)
        let hk = ExchangeCalendar::Hkex;
        let hk_am = Utc
            .with_ymd_and_hms(2026, 7, 6, 2, 0, 0) // 10:00 HKT
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let hk_lunch = Utc
            .with_ymd_and_hms(2026, 7, 6, 4, 30, 0) // 12:30 HKT
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let hk_pm = Utc
            .with_ymd_and_hms(2026, 7, 6, 6, 0, 0) // 14:00 HKT
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let hk_cas = Utc
            .with_ymd_and_hms(2026, 7, 6, 8, 5, 0) // 16:05 HKT
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        assert!(hk.is_market_open(hk_am, false));
        assert!(!hk.is_market_open(hk_lunch, false));
        assert!(hk.is_in_lunch_break(hk_lunch));
        assert_eq!(hk.classify_session(hk_lunch), TradingSessionKind::Closed);
        assert!(hk.is_market_open(hk_pm, false));
        assert_eq!(hk.classify_session(hk_cas), TradingSessionKind::PostMarket);

        // SSE/SZSE: 09:30-11:30 & 13:00-15:00 CST (UTC+8)
        let cn = ExchangeCalendar::SseSzse;
        let cn_lunch = Utc
            .with_ymd_and_hms(2026, 7, 6, 4, 0, 0) // 12:00 CST
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        assert!(cn.is_in_lunch_break(cn_lunch));
        assert!(!cn.is_market_open(cn_lunch, false));

        // TSE: 09:00-11:30 & 12:30-15:30 JST (UTC+9)
        let jp = ExchangeCalendar::Tse;
        let jp_am = Utc
            .with_ymd_and_hms(2026, 7, 6, 1, 0, 0) // 10:00 JST
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let jp_lunch = Utc
            .with_ymd_and_hms(2026, 7, 6, 3, 0, 0) // 12:00 JST
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let jp_pm = Utc
            .with_ymd_and_hms(2026, 7, 6, 6, 0, 0) // 15:00 JST
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        assert!(jp.is_market_open(jp_am, false));
        assert!(jp.is_in_lunch_break(jp_lunch));
        assert!(jp.is_market_open(jp_pm, false));

        // LSE: 08:00-16:30 Europe/London (BST UTC+1 in July)
        let lse = ExchangeCalendar::Lse;
        let lse_open = Utc
            .with_ymd_and_hms(2026, 7, 6, 7, 30, 0) // 08:30 BST
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        let lse_closed = Utc
            .with_ymd_and_hms(2026, 7, 6, 16, 0, 0) // 17:00 BST
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap();
        assert!(lse.is_market_open(lse_open, false));
        assert!(!lse.is_market_open(lse_closed, false));
    }
}
