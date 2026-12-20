//! The `stratwright` command line, as a library: the `stratwright` binary
//! is [`main_with`] and the built-in strategy kinds. A program of your own
//! can run the same command line with its own kinds (see [`registry`]).
//!
//! - `download`: fill the Parquet store from Alpaca (paper keys, via
//!   `scripts/paper-env.sh`).
//! - `backtest CONFIG.toml`, `sweep SPEC.toml`: research on the store.
//! - `paper CONFIG.toml`: the live runtime on the Alpaca **paper** account
//!   (under `scripts/paper-env.sh`); `--dry-run` fills in-process instead.
//!   `replay`, `shadow` and `decisions` read its journal.
//! - `live`: a real-money account, behind three gates; `--unattended`
//!   resumes a journal under the consent an attended start wrote
//!   ([`consent_path`], ADR-0012).

mod consent;
mod notify;
mod paper;
pub mod registry;

pub use consent::consent_path;
pub use registry::{Built, Factory, Registry};

use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};
use jiff::civil::Date;
use stratwright_data::{Store, download::Plan};

#[derive(Parser)]
#[command(name = "stratwright", version, about = "Broker-neutral trading engine")]
struct Cli {
    /// Store root. Default: $STRATWRIGHT_DATA, else ./data.
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Clone, Copy, ValueEnum)]
enum Adj {
    Raw,
    Split,
    All,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum DataVenue {
    Alpaca,
    Kraken,
}

#[derive(Clone, Copy, ValueEnum)]
enum Feed {
    Iex,
    Sip,
}

#[derive(Subcommand)]
enum Cmd {
    /// Download history into the store: Alpaca (paper keys) or Kraken
    /// (public data, no key). Days already cached are skipped; today (UTC)
    /// and later are never cached.
    Download {
        #[arg(long, value_enum, default_value = "alpaca")]
        venue: DataVenue,
        /// Comma-separated: SPY,QQQ,BTC/USD.
        #[arg(long, value_delimiter = ',', required = true)]
        symbols: Vec<String>,
        /// First UTC date.
        #[arg(long)]
        start: Date,
        /// Last UTC date, exclusive.
        #[arg(long)]
        end: Date,
        /// Bar span in seconds (60, 300, 3600, 86400). Needs --adjustment.
        #[arg(long, requires = "adjustment")]
        bars: Option<u32>,
        /// Price adjustment for bars; required with --bars, never defaulted.
        #[arg(long)]
        adjustment: Option<Adj>,
        #[arg(long)]
        quotes: bool,
        #[arg(long)]
        trades: bool,
        /// Also store the US equity session calendar for the range.
        #[arg(long)]
        calendar: bool,
        #[arg(long, value_enum, default_value = "iex")]
        feed: Feed,
        /// Days per bar request.
        #[arg(long, default_value_t = 20)]
        chunk_days: usize,
    },
    /// Run a backtest from a TOML config (see examples/).
    Backtest {
        config: PathBuf,
        /// Output directory. Default: `runs/<config file stem>`.
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Run a parameter grid over one loaded dataset, in parallel; with
    /// `[walk_forward]` in the sweep file, also rolling train/test folds.
    /// Writes `grid.md` (and `walk-forward.md`) to the output directory.
    Sweep {
        spec: PathBuf,
        /// Output directory. Default: `runs/sweep-<spec file stem>`.
        #[arg(long)]
        out: Option<PathBuf>,
        /// Worker threads. Default: one per core.
        #[arg(long)]
        threads: Option<usize>,
    },
    /// Trade on the Alpaca paper account (run under scripts/paper-env.sh).
    /// Resumes from the config's journal if it exists. Ctrl-C or SIGTERM
    /// stops it; open orders stay open.
    Paper {
        config: PathBuf,
        /// Alpaca market data, but orders fill in-process (SimBroker) and
        /// never reach the account. Journal: `<journal>.dry.jsonl`.
        #[arg(long)]
        dry_run: bool,
        /// With --dry-run, on the dry journal's first start: adopt (by the
        /// config's [[adopt]] rules) from this recorded account instead of
        /// the real one, and take its cash in place of budget_usd. JSON, as
        /// an account reply: `cash`, and `positions` with `id`, `qty` and
        /// `avg_entry_price`. A journal that already began ignores it.
        #[arg(long, value_name = "FILE", requires = "dry_run")]
        seed_account: Option<PathBuf>,
        /// On the journal's first start, the strategies start from these
        /// states. JSON: an object from a strategy, by id ("1") or name, to
        /// the text its `load` takes. Refused if a strategy saves no state
        /// or does not take it, and by a journal that began from other
        /// states (one that began from these ignores it).
        #[arg(long, value_name = "FILE")]
        seed_state: Option<PathBuf>,
    },
    /// Trade on a LIVE, real-money Alpaca account. Needs --live,
    /// STRATWRIGHT_MODE=live, a terminal, and a typed confirmation naming
    /// the account (and the caps, if SW_LIVE_CAPS raised them for the
    /// journal); or, with --unattended, the consent an attended start
    /// wrote. stratwright's own automation never runs this.
    Live {
        config: PathBuf,
        #[arg(long)]
        live: bool,
        /// With the confirmation, also consent to unattended starts of this
        /// journal on this account: writes `<journal>.live-consent`.
        #[arg(long, conflicts_with = "unattended")]
        allow_unattended: bool,
        /// Resume, with no terminal, a journal that began, under its
        /// consent: same journal, same account, the config it runs (or the
        /// one consented to), and never past the kill switch.
        #[arg(long, conflicts_with = "seed_state")]
        unattended: bool,
        /// As for `paper`.
        #[arg(long, value_name = "FILE")]
        seed_state: Option<PathBuf>,
    },
    /// Check a paper (or dry-run, or live) config as a start would, without
    /// starting: the registry's check, the config, every strategy's
    /// factory, the caps, and what a start on an existing journal changes.
    /// Reads no keys, opens no socket, writes nothing. Exits 1, with the
    /// start's own message, if a start would refuse it.
    Check {
        config: PathBuf,
        /// As `paper --dry-run` starts: the dry run's journal.
        #[arg(long, conflicts_with = "live")]
        dry_run: bool,
        /// As `live` starts: live caps.
        #[arg(long)]
        live: bool,
        /// As `live --unattended` starts: its consent, and the config the
        /// journal runs (all but the account, which needs keys, and the
        /// kill switch, which needs the replay).
        #[arg(long, requires = "live", conflicts_with = "seed_state")]
        unattended: bool,
        /// As a start takes it: each state tried on its strategy.
        #[arg(long, value_name = "FILE")]
        seed_state: Option<PathBuf>,
    },
    /// Replay a paper config's journal through a fresh engine and check that
    /// it reproduces every command, and every checkpoint's state.
    Replay {
        config: PathBuf,
        /// The dry run's journal.
        #[arg(long)]
        dry_run: bool,
        /// Also restore a fresh engine from each checkpoint and replay the
        /// rest of the journal from there: it must make the same commands
        /// and end in the same state as the replay from the start.
        #[arg(long)]
        verify_checkpoints: bool,
    },
    /// Shadow mode: send a paper journal's orders, at their live times, to
    /// SimBroker over the journaled market data, and report the gap
    /// between simulated and real fills (Markdown).
    Shadow {
        config: PathBuf,
        /// Another journal for the same config (e.g. an archived one).
        #[arg(long)]
        journal: Option<PathBuf>,
        /// The dry run's journal.
        #[arg(long, conflicts_with = "journal")]
        dry_run: bool,
        #[arg(long, value_enum, default_value = "quote-touch")]
        fill: ShadowFill,
        /// Order latency to the simulated venue.
        #[arg(long, default_value_t = 150)]
        latency_ms: u64,
        /// For `--fill mid-slippage`: bps paid against the mid.
        #[arg(long, default_value_t = 0.0)]
        slippage_bps: f64,
        /// Only orders sent on this UTC day (all market data is still used).
        #[arg(long)]
        day: Option<Date>,
        /// Write the report here instead of stdout.
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Decision logs (JSON lines): export a paper journal's recorded
    /// decisions, or diff two logs day by day.
    #[command(subcommand)]
    Decisions(DecisionsCmd),
    /// A paper config's journal.
    #[command(subcommand)]
    Journal(JournalCmd),
}

#[derive(Subcommand)]
enum JournalCmd {
    /// Move the journal's history, through its latest checkpoint, to a
    /// numbered archive file beside it; the journal then begins at that
    /// checkpoint, with a link to the archive and its hash. The session
    /// must be stopped (cleanly). `replay` still replays the whole history.
    Archive {
        config: PathBuf,
        /// The dry run's journal.
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Subcommand)]
enum DecisionsCmd {
    /// The decisions in a paper config's journal, as JSON lines.
    Export {
        config: PathBuf,
        /// Another journal for the same config (e.g. an archived one).
        #[arg(long)]
        journal: Option<PathBuf>,
        /// The dry run's journal.
        #[arg(long, conflicts_with = "journal")]
        dry_run: bool,
        /// Write here instead of stdout.
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Pair two logs' decisions (same key, nearest in time) and report
    /// agreement per day (Markdown).
    Diff {
        a: PathBuf,
        b: PathBuf,
        /// Pairing window.
        #[arg(long, default_value_t = 60)]
        window_secs: i64,
        /// Cut days at midnight of this UTC offset (e.g. -5).
        #[arg(long, default_value_t = 0, allow_hyphen_values = true)]
        day_offset_hours: i32,
        /// Mismatches listed in full.
        #[arg(long, default_value_t = 50)]
        max_listed: usize,
        /// Write the report here instead of stdout.
        #[arg(long)]
        out: Option<PathBuf>,
    },
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum ShadowFill {
    QuoteTouch,
    NextQuote,
    LimitTradeThrough,
    MidSlippage,
}

/// Runs the command line with `registry`'s strategy kinds; exits the
/// process with status 1 on an error.
pub fn main_with(registry: Registry) {
    registry::install(registry);
    if let Err(e) = real_main() {
        eprintln!("error: {e}");
        std::process::exit(1);
    }
}

fn store_for(flag: Option<PathBuf>, cfg: Option<PathBuf>) -> Store {
    Store::new(
        flag.or(cfg)
            .or_else(|| std::env::var_os("STRATWRIGHT_DATA").map(PathBuf::from))
            .unwrap_or_else(|| PathBuf::from("data")),
    )
}

fn sweep_cmd(
    spec_path: &std::path::Path,
    out: Option<PathBuf>,
    threads: Option<usize>,
    data_dir: Option<PathBuf>,
) -> Result<String, String> {
    use stratwright_research::sweep;
    if let Some(n) = threads {
        rayon::ThreadPoolBuilder::new()
            .num_threads(n)
            .build_global()
            .map_err(|e| e.to_string())?;
    }
    let (spec, base, cfg) = sweep::read_spec(spec_path)?;
    let points = sweep::expand(&base, &spec.grid)?;
    let store = store_for(data_dir, cfg.data_dir.clone());
    let started = std::time::Instant::now();
    let data = stratwright_research::load(&cfg, &store)?;
    let loaded = started.elapsed();
    let title = cfg.title.clone().unwrap_or_else(|| "sweep".into());
    let grid = sweep::run_grid(&points, &data, None);
    let ran = started.elapsed() - loaded;
    let out = out.unwrap_or_else(|| {
        PathBuf::from("runs").join(format!(
            "sweep-{}",
            spec_path.file_stem().unwrap_or_default().to_string_lossy()
        ))
    });
    std::fs::create_dir_all(&out).map_err(|e| format!("{}: {e}", out.display()))?;
    let md = sweep::grid_markdown(&title, &grid, spec.metric);
    std::fs::write(out.join("grid.md"), &md).map_err(|e| e.to_string())?;
    let mut s = format!(
        "{}{} points on {} threads: data {:.1}s, runs {:.1}s\n",
        data.log,
        points.len(),
        rayon::current_num_threads(),
        loaded.as_secs_f64(),
        ran.as_secs_f64()
    );
    if let Some(i) = sweep::best(&grid, spec.metric) {
        s.push_str(&format!("best by {:?}: {}\n", spec.metric, grid[i].label()));
    }
    s.push_str(&format!("grid: {}\n", out.join("grid.md").display()));
    if let Some(wf) = spec.walk_forward {
        let folds = sweep::walk_forward(&points, &data, cfg.start, cfg.end, wf, spec.metric)?;
        std::fs::write(
            out.join("walk-forward.md"),
            sweep::folds_markdown(&title, &folds, spec.metric),
        )
        .map_err(|e| e.to_string())?;
        s.push_str(&format!(
            "walk-forward: {} folds, {}\n",
            folds.len(),
            out.join("walk-forward.md").display()
        ));
    }
    Ok(s)
}

fn read_paper(path: &std::path::Path) -> Result<paper::PaperConfig, String> {
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    paper::PaperConfig::parse(&text).map_err(|e| format!("{}: {e}", path.display()))
}

fn real_main() -> Result<(), String> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Download {
            venue: DataVenue::Kraken,
            symbols,
            start,
            end,
            bars,
            adjustment,
            quotes,
            trades,
            calendar,
            chunk_days,
            ..
        } => {
            if calendar || quotes {
                return Err(
                    "Kraken: crypto has no session calendar and Kraken keeps no quote history"
                        .into(),
                );
            }
            let store = store_for(cli.data_dir, None);
            let mut src = stratwright_kraken::KrakenHistory::new()?;
            let adj = adjustment.map(|a| match a {
                Adj::Raw => stratwright_data::Adjustment::Raw,
                Adj::Split => stratwright_data::Adjustment::Split,
                Adj::All => stratwright_data::Adjustment::All,
            });
            let today = jiff::tz::Offset::UTC
                .to_datetime(jiff::Timestamp::now())
                .date();
            let plan = Plan {
                venue: "kraken".into(),
                symbols,
                start,
                end,
                bars: bars.zip(adj),
                quotes: false,
                trades,
                complete_before: today,
                bar_chunk_days: chunk_days,
            };
            let st =
                stratwright_data::download::download(&store, &mut src, &plan, |l| eprintln!("{l}"))
                    .map_err(|e| e.to_string())?;
            println!(
                "{} requests, {} days written, {} already cached, {} rows → {}",
                st.requests,
                st.days_written,
                st.days_cached,
                st.rows,
                store.root().display()
            );
        }
        Cmd::Download {
            venue: DataVenue::Alpaca,
            symbols,
            start,
            end,
            bars,
            adjustment,
            quotes,
            trades,
            calendar,
            feed,
            chunk_days,
        } => {
            let store = store_for(cli.data_dir, None);
            let creds = stratwright_alpaca::Credentials::from_env()?;
            if !creds.is_paper_key() {
                return Err("refusing: not a paper key (run under scripts/paper-env.sh)".into());
            }
            let feed = match feed {
                Feed::Iex => stratwright_alpaca::StockFeed::Iex,
                Feed::Sip => stratwright_alpaca::StockFeed::Sip,
            };
            let mut src = stratwright_alpaca::AlpacaHistory::new(&creds, feed)?;
            let adj = adjustment.map(|a| match a {
                Adj::Raw => stratwright_data::Adjustment::Raw,
                Adj::Split => stratwright_data::Adjustment::Split,
                Adj::All => stratwright_data::Adjustment::All,
            });
            if calendar {
                use stratwright_data::HistoricalSource;
                let mut days = store.read_calendar("alpaca").unwrap_or_default();
                let new = src.calendar(start, end).map_err(|e| e.to_string())?;
                days.retain(|d| d.date < start || d.date >= end);
                days.extend(new);
                days.sort_by_key(|d| d.date);
                store
                    .write_calendar("alpaca", &days)
                    .map_err(|e| e.to_string())?;
                eprintln!("calendar: {} sessions stored", days.len());
            }
            let today = jiff::tz::Offset::UTC
                .to_datetime(jiff::Timestamp::now())
                .date();
            let plan = Plan {
                venue: "alpaca".into(),
                symbols,
                start,
                end,
                bars: bars.zip(adj),
                quotes,
                trades,
                complete_before: today,
                bar_chunk_days: chunk_days,
            };
            let st =
                stratwright_data::download::download(&store, &mut src, &plan, |l| eprintln!("{l}"))
                    .map_err(|e| e.to_string())?;
            println!(
                "{} requests, {} days written, {} already cached, {} rows → {}",
                st.requests,
                st.days_written,
                st.days_cached,
                st.rows,
                store.root().display()
            );
        }
        Cmd::Backtest { config, out } => {
            let text = std::fs::read_to_string(&config)
                .map_err(|e| format!("{}: {e}", config.display()))?;
            let cfg = stratwright_research::Config::parse(&text)
                .map_err(|e| format!("{}: {e}", config.display()))?;
            let store = store_for(cli.data_dir, cfg.data_dir.clone());
            let out = out.unwrap_or_else(|| {
                PathBuf::from("runs").join(config.file_stem().unwrap_or_default())
            });
            let summary = stratwright_research::backtest(&cfg, &store, &out)?;
            print!("{summary}");
            println!("report: {}", out.join("report.html").display());
        }
        Cmd::Sweep { spec, out, threads } => {
            print!("{}", sweep_cmd(&spec, out, threads, cli.data_dir)?);
        }
        Cmd::Paper {
            config,
            dry_run,
            seed_account,
            seed_state,
        } => {
            let cfg = paper::read_checked(registry::registry(), &config)?;
            let seed_state = seed_state.as_deref();
            if dry_run {
                let seed_account = seed_account.as_deref();
                print!("{}", paper::dry_run(cfg, config, seed_account, seed_state)?);
            } else {
                print!("{}", paper::paper(cfg, config, seed_state)?);
            }
        }
        Cmd::Check {
            config,
            dry_run,
            live,
            unattended,
            seed_state,
        } => {
            let cfg = paper::read_checked(registry::registry(), &config)?;
            let seed_state = seed_state.as_deref();
            print!(
                "{}",
                paper::check(cfg, &config, dry_run, live, unattended, seed_state)?
            );
        }
        Cmd::Live {
            config,
            live,
            allow_unattended,
            unattended,
            seed_state,
        } => {
            // The flag is checked before the config is even read.
            paper::live_preflight(live, Some("live"), true)?;
            let cfg = paper::read_checked(registry::registry(), &config)?;
            let attend = match (allow_unattended, unattended) {
                (true, _) => paper::Attend::Consenting,
                (false, true) => paper::Attend::Unattended,
                (false, false) => paper::Attend::Attended,
            };
            println!(
                "{}",
                paper::live(cfg, live, config, seed_state.as_deref(), attend)?
            );
        }
        Cmd::Decisions(DecisionsCmd::Export {
            config,
            journal,
            dry_run,
            out,
        }) => {
            let mut cfg = read_paper(&config)?;
            if let Some(j) = journal {
                cfg.journal = j;
            }
            if dry_run {
                cfg.journal = paper::dry_journal(&cfg.journal);
            }
            let rows = paper::decisions(&cfg)?;
            let mut buf = vec![];
            stratwright_research::decisions::write_jsonl(&rows, &mut buf)
                .map_err(|e| e.to_string())?;
            match out {
                Some(p) => {
                    std::fs::write(&p, buf).map_err(|e| format!("{}: {e}", p.display()))?;
                    println!("{} decisions to {}", rows.len(), p.display());
                }
                None => print!("{}", String::from_utf8_lossy(&buf)),
            }
        }
        Cmd::Decisions(DecisionsCmd::Diff {
            a,
            b,
            window_secs,
            day_offset_hours,
            max_listed,
            out,
        }) => {
            use stratwright_research::decisions as dec;
            let read = |p: &std::path::Path| -> Result<Vec<dec::Row>, String> {
                let f = std::fs::File::open(p).map_err(|e| format!("{}: {e}", p.display()))?;
                dec::read_jsonl(std::io::BufReader::new(f))
                    .map_err(|e| format!("{}: {e}", p.display()))
            };
            let d = dec::diff(
                &read(&a)?,
                &read(&b)?,
                dec::DiffOptions {
                    window_secs,
                    day_offset_secs: day_offset_hours * 3600,
                },
            );
            let name = |p: &std::path::Path| {
                p.file_stem().map_or_else(
                    || p.display().to_string(),
                    |s| s.to_string_lossy().into_owned(),
                )
            };
            let (mut na, mut nb) = (name(&a), name(&b));
            if nb == na {
                // Same file name: tell them apart by their directories.
                let dir = |p: &std::path::Path| {
                    p.parent()
                        .and_then(|d| d.file_name())
                        .map(|d| d.to_string_lossy().into_owned())
                };
                if let (Some(da), Some(db)) = (dir(&a), dir(&b))
                    && da != db
                {
                    (na, nb) = (format!("{da}/{na}"), format!("{db}/{nb}"));
                } else {
                    nb = format!("{nb} (2)");
                }
            }
            let md = dec::markdown(&d, &na, &nb, max_listed);
            match out {
                Some(p) => {
                    std::fs::write(&p, &md).map_err(|e| format!("{}: {e}", p.display()))?;
                    println!("report: {}", p.display());
                }
                None => print!("{md}"),
            }
        }
        Cmd::Journal(JournalCmd::Archive { config, dry_run }) => {
            let mut cfg = read_paper(&config)?;
            if dry_run {
                cfg.journal = paper::dry_journal(&cfg.journal);
            }
            print!("{}", paper::archive(&cfg)?);
        }
        Cmd::Replay {
            config,
            dry_run,
            verify_checkpoints,
        } => {
            let mut cfg = read_paper(&config)?;
            if dry_run {
                cfg.journal = paper::dry_journal(&cfg.journal);
            }
            print!("{}", paper::replay(&cfg, verify_checkpoints)?);
        }
        Cmd::Shadow {
            config,
            journal,
            dry_run,
            fill,
            latency_ms,
            slippage_bps,
            day,
            out,
        } => {
            let mut cfg = read_paper(&config)?;
            if let Some(j) = journal {
                cfg.journal = j;
            }
            if dry_run {
                cfg.journal = paper::dry_journal(&cfg.journal);
            }
            use stratwright_sim::models::{
                FillModel, FixedLatency, LimitTradeThrough, MidPlusSlippage, NextQuote, QuoteTouch,
            };
            let model: Box<dyn FillModel> = match fill {
                ShadowFill::QuoteTouch => Box::new(QuoteTouch),
                ShadowFill::NextQuote => Box::new(NextQuote),
                ShadowFill::LimitTradeThrough => Box::new(LimitTradeThrough),
                ShadowFill::MidSlippage => Box::new(MidPlusSlippage { bps: slippage_bps }),
            };
            let day = match day {
                Some(d) => {
                    let at = |d: Date| {
                        d.at(0, 0, 0, 0)
                            .in_tz("UTC")
                            .ok()
                            .and_then(|z| stratwright_core::Timestamp::from_jiff(z.timestamp()))
                            .ok_or_else(|| format!("bad day {d}"))
                    };
                    Some((at(d)?, at(d.tomorrow().map_err(|e| e.to_string())?)?))
                }
                None => None,
            };
            let latency = Box::new(FixedLatency(std::time::Duration::from_millis(latency_ms)));
            let md = paper::shadow(&cfg, model, latency, day)?;
            match out {
                Some(p) => {
                    std::fs::write(&p, md).map_err(|e| format!("{}: {e}", p.display()))?;
                    eprintln!("wrote {}", p.display());
                }
                None => print!("{md}"),
            }
        }
    }
    Ok(())
}
