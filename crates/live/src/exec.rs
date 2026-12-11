//! The execution actor: carries order commands to the venue one at a time,
//! in the order the engine issued them, under a rate limit and a timeout
//! per call.
//!
//! Every failure comes back to the engine as an order report, never as
//! silence:
//! - refused (4xx) → `Rejected` (or `CancelRejected` / `ReplaceRejected`);
//! - rate limited (429) → retried with backoff, then `Rejected(RateLimited)`;
//! - timed out or transient → the outcome is unknown, so the actor asks the
//!   venue for the order's state (`resync`) in the background. A venue that
//!   never saw it gets `Rejected`; one that did re-reports it.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};

use stratwright_core::{ClientOrderId, Command, EventKind, OrderEvent, OrderUpdate, RejectReason};
use tokio::{
    sync::mpsc,
    time::{Instant, sleep, timeout},
};

use crate::venue::{OrderState, Venue, VenueError};

#[derive(Debug, Clone)]
pub struct ExecConfig {
    /// Sustained order calls per minute. Alpaca allows 200; the default
    /// keeps a margin for the adapter's own REST calls.
    pub per_minute: u32,
    /// Calls allowed back to back before the rate applies.
    pub burst: u32,
    /// Submit, replace and combo calls.
    pub submit_timeout: Duration,
    pub cancel_timeout: Duration,
    /// Retries after a 429, and resync attempts after an unknown outcome.
    pub max_retries: u32,
    /// First backoff; doubles per retry.
    pub backoff: Duration,
}

impl Default for ExecConfig {
    fn default() -> Self {
        Self {
            per_minute: 150,
            burst: 10,
            submit_timeout: Duration::from_secs(10),
            cancel_timeout: Duration::from_secs(5),
            max_retries: 4,
            backoff: Duration::from_millis(500),
        }
    }
}

/// What the actor does.
#[derive(Debug, Clone)]
pub enum ExecMsg {
    Cmd(Command),
    /// Ask the venue to re-report an order (after a restart or reconnect),
    /// saying what the engine is waiting to hear about it.
    Resync(ClientOrderId, Pending),
}

#[derive(Debug, Default)]
pub struct ExecStats {
    pub calls: AtomicU64,
    pub rejected: AtomicU64,
    pub rate_limited: AtomicU64,
    pub unknown_outcome: AtomicU64,
    /// Orders whose state could not be learned after every retry. The
    /// reconciler is the last line for these.
    pub unresolved: AtomicU64,
    /// New orders refused locally because the kill switch was on.
    pub refused_killed: AtomicU64,
    /// `Register` or `Subscribe` the venue failed to carry out.
    pub subscribe_failures: AtomicU64,
}

/// A token bucket on tokio's clock.
#[derive(Debug)]
pub struct TokenBucket {
    cap: f64,
    tokens: f64,
    per_sec: f64,
    last: Instant,
}

impl TokenBucket {
    pub fn new(per_minute: u32, burst: u32) -> Self {
        Self {
            cap: f64::from(burst.max(1)),
            tokens: f64::from(burst.max(1)),
            per_sec: f64::from(per_minute.max(1)) / 60.0,
            last: Instant::now(),
        }
    }

    /// Waits for a token and takes it.
    pub async fn take(&mut self) {
        loop {
            let now = Instant::now();
            let dt = now.duration_since(self.last).as_secs_f64();
            self.tokens = (self.tokens + dt * self.per_sec).min(self.cap);
            self.last = now;
            if self.tokens >= 1.0 {
                self.tokens -= 1.0;
                return;
            }
            sleep(Duration::from_secs_f64((1.0 - self.tokens) / self.per_sec)).await;
        }
    }
}

fn report(tx: &mpsc::UnboundedSender<EventKind>, cid: ClientOrderId, update: OrderUpdate) {
    // The runner is gone only at shutdown; nothing is waiting then.
    let _ = tx.send(EventKind::Order(OrderEvent { cid, update }));
}

/// Runs until the command channel closes.
pub async fn run<V: Venue>(
    venue: Arc<V>,
    cfg: ExecConfig,
    mut rx: mpsc::UnboundedReceiver<ExecMsg>,
    reports: mpsc::UnboundedSender<EventKind>,
    kill: Arc<AtomicBool>,
    stats: Arc<ExecStats>,
) {
    let mut bucket = TokenBucket::new(cfg.per_minute, cfg.burst);
    while let Some(msg) = rx.recv().await {
        let cmd = match msg {
            ExecMsg::Cmd(c) => c,
            ExecMsg::Resync(cid, why) => {
                tokio::spawn(resync(
                    venue.clone(),
                    cfg.clone(),
                    vec![(cid, why)],
                    reports.clone(),
                    stats.clone(),
                ));
                continue;
            }
        };
        let (is_new, limit) = match &cmd {
            Command::Submit { .. } | Command::SubmitCombo { .. } | Command::Replace { .. } => {
                (true, cfg.submit_timeout)
            }
            Command::Cancel { .. } => (false, cfg.cancel_timeout),
            // Local bookkeeping and stream subscriptions: no REST order
            // call, no token.
            Command::Register { .. } | Command::Subscribe { .. } => {
                if venue.execute(&cmd).await.is_err() {
                    stats.subscribe_failures.fetch_add(1, Relaxed);
                }
                continue;
            }
            _ => continue,
        };
        if is_new && kill.load(Relaxed) {
            stats.refused_killed.fetch_add(1, Relaxed);
            refuse(&cmd, &reports, RejectReason::Risk("kill switch".into()));
            continue;
        }
        let mut attempt = 0;
        let mut wait = cfg.backoff;
        let outcome = loop {
            bucket.take().await;
            stats.calls.fetch_add(1, Relaxed);
            let r = match timeout(limit, venue.execute(&cmd)).await {
                Ok(r) => r,
                Err(_) => Err(VenueError::Timeout),
            };
            match r {
                Err(VenueError::RateLimited) if attempt < cfg.max_retries => {
                    stats.rate_limited.fetch_add(1, Relaxed);
                    attempt += 1;
                    sleep(wait).await;
                    wait *= 2;
                }
                r => break r,
            }
        };
        match outcome {
            Ok(()) => {}
            Err(VenueError::Rejected(reason)) => {
                stats.rejected.fetch_add(1, Relaxed);
                refuse(&cmd, &reports, reason);
            }
            Err(VenueError::RateLimited) => {
                stats.rate_limited.fetch_add(1, Relaxed);
                refuse(&cmd, &reports, RejectReason::RateLimited);
            }
            Err(VenueError::Timeout | VenueError::Transient(_)) => {
                stats.unknown_outcome.fetch_add(1, Relaxed);
                tokio::spawn(resync(
                    venue.clone(),
                    cfg.clone(),
                    pending_of(&cmd),
                    reports.clone(),
                    stats.clone(),
                ));
            }
        }
    }
}

/// Reports a refusal the way the engine expects for this command.
fn refuse(cmd: &Command, reports: &mpsc::UnboundedSender<EventKind>, reason: RejectReason) {
    match cmd {
        Command::Submit { cid, .. } => report(reports, *cid, OrderUpdate::Rejected(reason)),
        Command::SubmitCombo { legs, .. } => {
            for (cid, _) in legs {
                report(reports, *cid, OrderUpdate::Rejected(reason.clone()));
            }
        }
        Command::Cancel { cid, .. } => report(reports, *cid, OrderUpdate::CancelRejected),
        Command::Replace { cid, .. } => report(reports, *cid, OrderUpdate::ReplaceRejected),
        _ => {}
    }
}

/// Why an order is being resynced: what the engine is waiting to hear.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pending {
    /// A submit with an unknown outcome, or a restart: report what is there.
    New,
    /// A cancel with an unknown outcome: if the order still works, the
    /// cancel failed.
    Cancel,
    /// A replace with an unknown outcome, on the old id: if it still works
    /// and the new id never arrived, the replace failed.
    Replace { new_cid: ClientOrderId },
}

fn pending_of(cmd: &Command) -> Vec<(ClientOrderId, Pending)> {
    match cmd {
        Command::Submit { cid, .. } => vec![(*cid, Pending::New)],
        Command::SubmitCombo { legs, .. } => legs.iter().map(|(c, _)| (*c, Pending::New)).collect(),
        Command::Cancel { cid, .. } => vec![(*cid, Pending::Cancel)],
        Command::Replace { cid, new_cid, .. } => {
            vec![
                (*cid, Pending::Replace { new_cid: *new_cid }),
                (*new_cid, Pending::New),
            ]
        }
        _ => vec![],
    }
}

/// Learns the state of orders whose last call had an unknown outcome and
/// reports it.
async fn resync<V: Venue>(
    venue: Arc<V>,
    cfg: ExecConfig,
    work: Vec<(ClientOrderId, Pending)>,
    reports: mpsc::UnboundedSender<EventKind>,
    stats: Arc<ExecStats>,
) {
    let mut seen = std::collections::BTreeMap::new();
    for (cid, why) in work {
        // Back off 0.5, 1, 2, 4, 8 s: a submit that timed out at the client
        // can still land at the venue a few seconds later, so "never seen"
        // is only final once every attempt has said so.
        let mut wait = cfg.backoff;
        let mut state: Option<Option<OrderState>> = None;
        for attempt in 0..=cfg.max_retries {
            sleep(wait).await;
            wait *= 2;
            if let Ok(Ok(s)) = timeout(cfg.cancel_timeout, venue.order_state(cid)).await {
                let last = attempt == cfg.max_retries;
                if s.is_some() || last || why != Pending::New {
                    state = Some(s);
                    break;
                }
                state = Some(None);
            }
        }
        let Some(state) = state else {
            stats.unresolved.fetch_add(1, Relaxed);
            continue;
        };
        seen.insert(cid, state.is_some());
        match (state, why) {
            (None, Pending::New) => report(
                &reports,
                cid,
                OrderUpdate::Rejected(RejectReason::Other("never reached the venue".into())),
            ),
            (None, _) => {}
            (Some(s), why) => {
                for u in s.updates {
                    report(&reports, cid, u);
                }
                match why {
                    Pending::Cancel if s.open => report(&reports, cid, OrderUpdate::CancelRejected),
                    Pending::Replace { new_cid } if s.open => {
                        // The old order still works. Unless the new one
                        // exists too (the venue is mid-replace), it failed.
                        let new_known = match seen.get(&new_cid) {
                            Some(k) => *k,
                            None => matches!(venue.order_state(new_cid).await, Ok(Some(_))),
                        };
                        if !new_known {
                            report(&reports, cid, OrderUpdate::ReplaceRejected);
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}
