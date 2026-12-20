//! A backtest from a config: data from the store (loaded once, shareable),
//! then engine + SimBroker over any window of it, then report files.

use std::{fmt::Write as _, fs, path::Path, sync::Arc, time::Duration};

use rust_decimal::Decimal;
use stratwright_core::{
    Event, Instrument, InstrumentId, Instruments, Money, Side, SliceFeed, Timestamp, VecFeed,
};
use stratwright_data::{Adjustment, Column, Store, session_feed, write_table};
use stratwright_engine::{Engine, EngineConfig};
use stratwright_sim::{
    Backtest, Finished, Merge, SimBroker,
    models::{
        BpsOfNotional, FeeModel, FillModel, FixedLatency, LimitTradeThrough, MidPlusSlippage,
        NextBarOpen, NoFees, QuoteTouch,
    },
};
use stratwright_strategies::SmaCross;

use crate::config::{Config, FeeSpec, FillSpec, StrategySpec};

/// A config's market data, loaded once and shared by every run over it
/// (a sweep's threads read the same events).
#[derive(Debug, Clone)]
pub struct Data {
    /// Symbol ids in the order of `Config::symbols`.
    pub instruments: Instruments,
    /// The symbols, in that order (a run's config must name the same).
    pub symbols: Vec<String>,
    /// Each stream in feed order.
    pub streams: Vec<Arc<[Event]>>,
    /// One line per stream loaded, for summaries.
    pub log: String,
    /// Where bar requests are answered from (`Ctx::request(Bars)`): the
    /// store the data came from. `None` (data from memory) answers them
    /// with an error.
    pub history: Option<History>,
}

/// The store a backtest answers bar requests from, with the run's venue
/// and price adjustment.
#[derive(Debug, Clone)]
pub struct History {
    pub store: Store,
    pub venue: String,
    pub adjustment: Adjustment,
}

/// The symbol a store files an instrument under (the inverse of
/// [`instrument_id`]); `None` for options.
pub fn store_symbol(id: &InstrumentId) -> Option<String> {
    match id {
        InstrumentId::Equity { ticker } => Some(ticker.clone()),
        InstrumentId::Crypto { base, quote } => Some(format!("{base}/{quote}")),
        InstrumentId::EquityOption { .. } => None,
    }
}

/// Answers `Bars` requests from the store, with the rule live trading
/// uses ([`stratwright_data::completed_bars`]): nothing completed after
/// the time of the request. Days read are kept for the run.
#[derive(Debug)]
pub struct StoreBars {
    h: History,
    days: std::collections::BTreeMap<
        (String, u32, Adjustment, jiff::civil::Date),
        Vec<stratwright_data::BarRow>,
    >,
}

impl StoreBars {
    pub fn new(h: History) -> Self {
        Self {
            h,
            days: Default::default(),
        }
    }
}

impl stratwright_sim::DataProvider for StoreBars {
    fn answer(
        &mut self,
        now: Timestamp,
        req: &stratwright_core::DataRequest,
        instruments: &Instruments,
    ) -> Option<stratwright_core::DataPayload> {
        use stratwright_core::{DataPayload, DataRequest};
        let DataRequest::Bars {
            sym,
            timeframe_secs,
            start,
            end,
            adjustment,
        } = req
        else {
            return None;
        };
        // As asked, else as the run's bars are.
        let adjustment = adjustment.unwrap_or(self.h.adjustment);
        let Some(symbol) = instruments.get(*sym).and_then(|i| store_symbol(&i.id)) else {
            return Some(DataPayload::Error(
                "no stored bars for this instrument".into(),
            ));
        };
        let last = (*end).min(now);
        if last <= *start {
            return Some(DataPayload::Bars(vec![]));
        }
        let mut rows = vec![];
        for d in stratwright_data::days(
            stratwright_data::utc_date(*start),
            stratwright_data::utc_date(last)
                .tomorrow()
                .unwrap_or(stratwright_data::utc_date(last)),
        ) {
            let key = (symbol.clone(), *timeframe_secs, adjustment, d);
            if !self.days.contains_key(&key) {
                // The downloader files empty days too: a missing file was
                // never downloaded, which the answer says rather than hides.
                let kind = stratwright_data::Kind::Bars {
                    span_secs: *timeframe_secs,
                    adjustment,
                };
                if !self.h.store.has(&self.h.venue, kind, &symbol, d) {
                    return Some(DataPayload::Error(format!(
                        "{symbol} {timeframe_secs}s {} bars for {d} are not in the store: run `stratwright download`",
                        adjustment.as_str()
                    )));
                }
                let got = match self.h.store.read_bars(
                    &self.h.venue,
                    &symbol,
                    *timeframe_secs,
                    adjustment,
                    d,
                ) {
                    Ok(r) => r,
                    Err(e) => return Some(DataPayload::Error(format!("{symbol} {d}: {e}"))),
                };
                self.days.insert(key.clone(), got);
            }
            rows.extend(self.days[&key].iter().copied());
        }
        Some(DataPayload::Bars(stratwright_data::completed_bars(
            rows, *sym, *start, *end, now,
        )))
    }
}

impl Data {
    /// Data from events already in memory (tests, Python): one stream.
    pub fn from_events(symbols: Vec<String>, events: Vec<Event>) -> Self {
        let mut instruments = Instruments::new();
        for s in &symbols {
            instruments.intern(Instrument::with_defaults(instrument_id(s)));
        }
        Self {
            instruments,
            symbols,
            streams: vec![VecFeed::new(events).into_events().into()],
            log: String::new(),
            history: None,
        }
    }

    /// The first and last event time.
    pub fn span(&self) -> Option<(Timestamp, Timestamp)> {
        let first = self
            .streams
            .iter()
            .filter_map(|s| s.first())
            .map(|e| e.ts)
            .min()?;
        let last = self
            .streams
            .iter()
            .filter_map(|s| s.last())
            .map(|e| e.ts)
            .max()?;
        Some((first, last))
    }
}

/// Reads everything `cfg` needs from the store.
pub fn load(cfg: &Config, store: &Store) -> Result<Data, String> {
    let venue = cfg.venue.as_str();
    let mut instruments = Instruments::new();
    let mut streams: Vec<Arc<[Event]>> = Vec::new();
    let mut log = String::new();
    for symbol in cfg.symbols() {
        let sym = instruments.intern(Instrument::with_defaults(instrument_id(&symbol)));
        let mut add = |name: &str, f: VecFeed| -> Result<(), String> {
            let _ = writeln!(log, "{symbol}: {} {name}", f.len());
            if f.is_empty() {
                return Err(format!(
                    "no cached {name} for {symbol} in {}..{} under {}: run `stratwright download` first",
                    cfg.start,
                    cfg.end,
                    store.root().display()
                ));
            }
            streams.push(f.into_events().into());
            Ok(())
        };
        if let Some(b) = &cfg.bars {
            let adj: Adjustment = b.adjustment.into();
            let (f, _missing) = store
                .bar_feed(venue, &symbol, sym, (b.span_secs, adj), cfg.start, cfg.end)
                .map_err(|e| e.to_string())?;
            add("bars", f)?;
        }
        if cfg.quotes {
            add(
                "quotes",
                store
                    .quote_feed(venue, &symbol, sym, cfg.start, cfg.end)
                    .map_err(|e| e.to_string())?,
            )?;
        }
        if cfg.trades {
            add(
                "trades",
                store
                    .trade_feed(venue, &symbol, sym, cfg.start, cfg.end)
                    .map_err(|e| e.to_string())?,
            )?;
        }
    }
    if cfg.sessions {
        let cal = store
            .read_calendar(venue)
            .map_err(|e| format!("sessions = true needs a cached calendar ({e}): run `stratwright download --calendar`"))?;
        streams.push(session_feed(&cal, cfg.start, cfg.end).into_events().into());
    }
    Ok(Data {
        instruments,
        symbols: cfg.symbols(),
        streams,
        log,
        history: cfg.bars.as_ref().map(|b| History {
            store: store.clone(),
            venue: venue.to_string(),
            adjustment: b.adjustment.into(),
        }),
    })
}

pub fn instrument_id(symbol: &str) -> InstrumentId {
    match symbol.split_once('/') {
        Some((base, quote)) => InstrumentId::crypto(base, quote),
        None => InstrumentId::equity(symbol),
    }
}

fn decimal(x: f64, what: &str) -> Result<Decimal, String> {
    // Config numbers are written in decimal, so their shortest f64 text is
    // what the user typed: parse that rather than the binary value.
    format!("{x}")
        .parse::<Decimal>()
        .map_err(|_| format!("{what}: {x} is not a finite number"))
}

/// Runs `cfg`'s strategies over `data`, restricted to `window` (`[from,
/// to)`) if given. Deterministic: the same inputs give the same result on
/// any thread.
pub fn simulate(
    cfg: &Config,
    data: &Data,
    window: Option<(Timestamp, Timestamp)>,
) -> Result<Finished, String> {
    simulate_with(cfg, data, window, None)
}

/// As [`simulate`], with `strategies` (when given) in place of the
/// config's own: the config still decides data, venue, fills and costs.
pub fn simulate_with(
    cfg: &Config,
    data: &Data,
    window: Option<(Timestamp, Timestamp)>,
    strategies: Option<Vec<Box<dyn stratwright_engine::Strategy>>>,
) -> Result<Finished, String> {
    if cfg.symbols() != data.symbols {
        return Err(format!(
            "config trades {:?}, data was loaded for {:?}",
            cfg.symbols(),
            data.symbols
        ));
    }
    let venue = cfg.venue.as_str();

    let (caps, fees): (_, Box<dyn FeeModel>) = match venue {
        "alpaca" => (
            stratwright_alpaca::capabilities(),
            Box::new(stratwright_alpaca::AlpacaFees::default()),
        ),
        "kraken" => (
            stratwright_kraken::capabilities(),
            Box::new(stratwright_kraken::fees()),
        ),
        v => return Err(format!("unknown venue {v:?} (known: alpaca, kraken)")),
    };
    let fees: Box<dyn FeeModel> = match &cfg.fees {
        FeeSpec::Venue => fees,
        FeeSpec::None => Box::new(NoFees),
        FeeSpec::Bps { bps } => Box::new(BpsOfNotional {
            bps: decimal(*bps, "fees.bps")?,
        }),
    };
    let fill: Box<dyn FillModel> = match cfg.fill {
        FillSpec::NextBarOpen => Box::new(NextBarOpen),
        FillSpec::QuoteTouch => Box::new(QuoteTouch),
        FillSpec::MidPlusSlippage { bps } => Box::new(MidPlusSlippage { bps }),
        FillSpec::LimitTradeThrough => Box::new(LimitTradeThrough),
    };

    let instruments = data.instruments.clone();
    let mut merge = Merge::new();
    for st in &data.streams {
        let f = match window {
            Some((from, to)) => SliceFeed::window(st.clone(), from, to),
            None => SliceFeed::all(st.clone()),
        };
        merge.add(Box::new(f));
    }

    let mut ec = EngineConfig::new(
        caps.clone(),
        Money(decimal(cfg.initial_cash, "initial_cash")?),
    );
    ec.seed = cfg.seed;
    let mut engine = Engine::new(ec, instruments.clone());
    let mut built = Vec::new();
    for s in strategies
        .is_none()
        .then_some(&cfg.strategies)
        .into_iter()
        .flatten()
    {
        let strat: Box<dyn stratwright_engine::Strategy> = match s {
            StrategySpec::SmaCross {
                symbol,
                fast,
                slow,
                weight,
            } => {
                if !(fast < slow && *fast > 0) {
                    return Err(format!("sma_cross {symbol}: need 0 < fast < slow"));
                }
                Box::new(SmaCross::new(
                    instrument_id(symbol),
                    *fast,
                    *slow,
                    decimal(*weight, "weight")?,
                ))
            }
        };
        built.push(strat);
    }
    for strat in strategies.unwrap_or(built) {
        engine.add_strategy(strat).map_err(|e| e.to_string())?;
    }
    let mut broker = SimBroker::new(caps, instruments.clone(), fill).with_fees(fees);
    if cfg.latency_ms > 0 {
        broker = broker.with_latency(Box::new(FixedLatency(Duration::from_millis(
            cfg.latency_ms,
        ))));
    }

    // Ends at the window's end (or the config's), exclusive, even for a
    // strategy whose timers would run on forever.
    let end = window.map_or_else(|| crate::sweep::midnight(cfg.end), |(_, to)| to);
    let mut bt = Backtest::new(engine, broker, merge)
        .until(Timestamp::from_nanos(end.as_nanos().saturating_sub(1)));
    if let Some(h) = &data.history {
        bt = bt.with_data(Box::new(StoreBars::new(h.clone())));
    }
    bt.run().map_err(|e| e.to_string())
}

/// Builds and runs the backtest; writes `summary.txt`, `report.html`,
/// `curve.parquet` and `fills.parquet` to `out`, and `decisions.jsonl`
/// when strategies recorded any. Returns the summary.
pub fn backtest(cfg: &Config, store: &Store, out: &Path) -> Result<String, String> {
    let data = load(cfg, store)?;
    let log = data.log.clone();
    let instruments = data.instruments.clone();
    let done = simulate(cfg, &data, None)?;
    let r = &done.report;
    let title = cfg.title.clone().unwrap_or_else(|| "backtest".into());
    let (es, bs) = (done.bt.engine().stats(), done.bt.broker().stats());
    let mut summary = format!("{title}\n{log}events {}\n", done.bt.events());
    summary.push_str(&r.summary());
    let _ = writeln!(
        summary,
        "orders accepted {}  rejected by risk {}  by venue {}  expired {}",
        bs.accepted, es.risk_rejects, bs.rejected, bs.expired
    );
    // Strategy warnings and errors are part of the result, not noise.
    let loud: Vec<_> = done
        .bt
        .logs()
        .iter()
        .filter(|l| l.level >= stratwright_core::LogLevel::Warn)
        .collect();
    for l in loud.iter().take(5) {
        let _ = writeln!(summary, "{:?} {}: {}", l.level, l.ts, l.msg);
    }
    if loud.len() > 5 {
        let _ = writeln!(summary, "… {} more warnings", loud.len() - 5);
    }

    fs::create_dir_all(out).map_err(|e| format!("{}: {e}", out.display()))?;
    fs::write(out.join("summary.txt"), &summary).map_err(|e| e.to_string())?;
    fs::write(out.join("report.html"), r.to_html(&title)).map_err(|e| e.to_string())?;
    let engine = done.bt.engine();
    let rows =
        crate::decisions::from_commands(done.bt.journal().iter().map(|(t, c)| (*t, c)), |id| {
            engine
                .strategy_name(id)
                .map_or_else(|| format!("s{}", id.0), str::to_owned)
        });
    if !rows.is_empty() {
        let f = fs::File::create(out.join("decisions.jsonl")).map_err(|e| e.to_string())?;
        crate::decisions::write_jsonl(&rows, std::io::BufWriter::new(f))
            .map_err(|e| e.to_string())?;
        let _ = writeln!(summary, "decisions {} (decisions.jsonl)", rows.len());
        fs::write(out.join("summary.txt"), &summary).map_err(|e| e.to_string())?;
    }
    write_table(
        &out.join("curve.parquet"),
        vec![
            (
                "ts_ns",
                Column::I64(r.curve.iter().map(|(t, _)| t.as_nanos()).collect()),
            ),
            (
                "equity",
                Column::F64(r.curve.iter().map(|(_, e)| *e).collect()),
            ),
        ],
    )
    .map_err(|e| e.to_string())?;
    let fills = done.bt.broker().fills();
    let name = |s| {
        instruments
            .get(s)
            .map(|i| i.id.to_string())
            .unwrap_or_default()
    };
    write_table(
        &out.join("fills.parquet"),
        vec![
            (
                "ts_ns",
                Column::I64(fills.iter().map(|f| f.ts.as_nanos()).collect()),
            ),
            (
                "symbol",
                Column::Str(fills.iter().map(|f| name(f.sym)).collect()),
            ),
            (
                "side",
                Column::Str(
                    fills
                        .iter()
                        .map(|f| {
                            match f.side {
                                Side::Buy => "buy",
                                Side::Sell => "sell",
                            }
                            .into()
                        })
                        .collect(),
                ),
            ),
            (
                "qty",
                Column::F64(fills.iter().map(|f| f.qty.to_f64()).collect()),
            ),
            (
                "price",
                Column::F64(fills.iter().map(|f| f.px.to_f64()).collect()),
            ),
            (
                "fee",
                Column::F64(fills.iter().map(|f| f.fee.to_f64()).collect()),
            ),
            (
                "maker",
                Column::Bool(fills.iter().map(|f| f.maker).collect()),
            ),
            (
                "mid",
                Column::F64(fills.iter().map(|f| f.mid.unwrap_or(f64::NAN)).collect()),
            ),
        ],
    )
    .map_err(|e| e.to_string())?;
    Ok(summary)
}
