//! Event sources for the backtest driver.

use crate::{Event, Timestamp};

/// A time-ordered source of events: one per data stream (a symbol's bars, a
/// day file, a calendar). The backtest merges many of them.
///
/// Contract: `next` yields events in non-decreasing `(ts, priority)` order,
/// and `peek` returns what `next` would return, without consuming it.
pub trait Feed {
    fn peek(&self) -> Option<&Event>;
    fn next(&mut self) -> Option<Event>;
}

/// A feed over events already in memory. Sorts them once on construction by
/// `(ts, priority)`, keeping the given order among equals.
#[derive(Debug, Clone, Default)]
pub struct VecFeed {
    events: Vec<Event>,
    at: usize,
}

impl VecFeed {
    pub fn new(mut events: Vec<Event>) -> Self {
        events.sort_by_key(|e| (e.ts, e.priority()));
        Self { events, at: 0 }
    }

    pub fn len(&self) -> usize {
        self.events.len() - self.at
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The time of the first and last event, if any.
    pub fn span(&self) -> Option<(Timestamp, Timestamp)> {
        Some((self.events.first()?.ts, self.events.last()?.ts))
    }
}

impl VecFeed {
    /// The events not yet taken, in feed order.
    pub fn into_events(mut self) -> Vec<Event> {
        self.events.drain(..self.at);
        self.events
    }
}

/// A feed over a window of events shared between runs (a sweep's threads
/// all read one copy). The events must be in feed order, as
/// [`VecFeed::into_events`] leaves them.
#[derive(Debug, Clone)]
pub struct SliceFeed {
    events: std::sync::Arc<[Event]>,
    at: usize,
    end: usize,
}

impl SliceFeed {
    /// The events with `from <= ts < to`.
    pub fn window(events: std::sync::Arc<[Event]>, from: Timestamp, to: Timestamp) -> Self {
        let at = events.partition_point(|e| e.ts < from);
        let end = events.partition_point(|e| e.ts < to).max(at);
        Self { events, at, end }
    }

    /// All of them.
    pub fn all(events: std::sync::Arc<[Event]>) -> Self {
        let end = events.len();
        Self { events, at: 0, end }
    }

    pub fn len(&self) -> usize {
        self.end - self.at
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl Feed for SliceFeed {
    fn peek(&self) -> Option<&Event> {
        (self.at < self.end).then(|| &self.events[self.at])
    }

    fn next(&mut self) -> Option<Event> {
        let e = self.peek().cloned();
        if e.is_some() {
            self.at += 1;
        }
        e
    }
}

impl Feed for VecFeed {
    fn peek(&self) -> Option<&Event> {
        self.events.get(self.at)
    }

    fn next(&mut self) -> Option<Event> {
        let e = self.events.get(self.at).cloned();
        if e.is_some() {
            self.at += 1;
        }
        e
    }
}

impl<F: Feed + ?Sized> Feed for Box<F> {
    fn peek(&self) -> Option<&Event> {
        (**self).peek()
    }
    fn next(&mut self) -> Option<Event> {
        (**self).next()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slice_feeds_window_shared_events() {
        let ev = |s: i64| {
            Event::new(
                Timestamp::from_secs(s),
                EventKind::Session(SessionEvent::new(SessionPhase::Open)),
            )
        };
        let all: std::sync::Arc<[Event]> = VecFeed::new(vec![ev(3), ev(1), ev(2), ev(5)])
            .into_events()
            .into();
        let mut f = SliceFeed::window(
            all.clone(),
            Timestamp::from_secs(2),
            Timestamp::from_secs(5),
        );
        assert_eq!(f.len(), 2);
        assert_eq!(f.next().unwrap().ts, Timestamp::from_secs(2));
        assert_eq!(f.next().unwrap().ts, Timestamp::from_secs(3));
        assert!(f.next().is_none());
        assert_eq!(SliceFeed::all(all.clone()).len(), 4);
        assert!(
            SliceFeed::window(all, Timestamp::from_secs(9), Timestamp::from_secs(1)).is_empty()
        );
    }
    use crate::{EventKind, SessionEvent, SessionPhase, SymbolId, Trade};

    #[test]
    fn sorts_by_time_then_priority_and_keeps_ties_stable() {
        let t = |s, p: f64| {
            Event::new(
                Timestamp::from_secs(s),
                EventKind::Trade(Trade {
                    sym: SymbolId(0),
                    price: p,
                    size: 1.0,
                }),
            )
        };
        let open = Event::new(
            Timestamp::from_secs(2),
            EventKind::Session(SessionEvent::new(SessionPhase::Open)),
        );
        let mut f = VecFeed::new(vec![t(2, 1.0), t(1, 0.0), t(2, 2.0), open]);
        assert_eq!(f.len(), 4);
        let got: Vec<Event> = std::iter::from_fn(|| f.next()).collect();
        assert_eq!(got[0].ts, Timestamp::from_secs(1));
        assert!(
            matches!(got[1].kind, EventKind::Session(_)),
            "session sorts before a trade at the same time"
        );
        assert!(matches!(got[2].kind, EventKind::Trade(t) if t.price == 1.0));
        assert!(matches!(got[3].kind, EventKind::Trade(t) if t.price == 2.0));
        assert!(f.peek().is_none() && f.is_empty());
    }
}
