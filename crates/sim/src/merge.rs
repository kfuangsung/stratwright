//! k-way merge over feeds, keyed on `(ts, priority, feed, seq)`.

use std::{cmp::Reverse, collections::BinaryHeap};

use stratwright_core::{Event, Feed, Timestamp};

type Key = (Timestamp, u8, usize, u64);

/// Merges any number of time-ordered [`Feed`]s into one. Ties on time break
/// by event priority (sessions, then order reports, quotes, trades, bars,
/// timers), then by feed index, then by each feed's own order, so the merged
/// order is a pure function of the inputs.
#[derive(Default)]
pub struct Merge {
    feeds: Vec<Box<dyn Feed>>,
    heap: BinaryHeap<Reverse<Key>>,
    seq: u64,
}

impl std::fmt::Debug for Merge {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Merge")
            .field("feeds", &self.feeds.len())
            .finish()
    }
}

impl Merge {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, feed: Box<dyn Feed>) {
        let i = self.feeds.len();
        self.feeds.push(feed);
        self.refill(i);
    }

    fn refill(&mut self, i: usize) {
        if let Some(e) = self.feeds[i].peek() {
            self.seq += 1;
            self.heap.push(Reverse((e.ts, e.priority(), i, self.seq)));
        }
    }

    /// `(ts, priority)` of the next event.
    pub fn peek_key(&self) -> Option<(Timestamp, u8)> {
        self.heap.peek().map(|Reverse((t, p, _, _))| (*t, *p))
    }

    pub fn peek(&self) -> Option<&Event> {
        let Reverse((_, _, i, _)) = self.heap.peek()?;
        self.feeds[*i].peek()
    }
}

impl Feed for Merge {
    fn peek(&self) -> Option<&Event> {
        Merge::peek(self)
    }

    fn next(&mut self) -> Option<Event> {
        let Reverse((ts, _, i, _)) = self.heap.pop()?;
        let e = self.feeds[i].next()?;
        debug_assert!(e.ts == ts, "feed {i} changed under peek");
        self.refill(i);
        Some(e)
    }
}

#[cfg(test)]
mod tests {
    use stratwright_core::{EventKind, SymbolId, Trade, VecFeed};

    use super::*;

    fn tr(s: i64, sym: u32) -> Event {
        Event::new(
            Timestamp::from_secs(s),
            EventKind::Trade(Trade {
                sym: SymbolId(sym),
                price: 1.0,
                size: 1.0,
            }),
        )
    }

    #[test]
    fn merges_in_time_then_feed_order() {
        let mut m = Merge::new();
        m.add(Box::new(VecFeed::new(vec![tr(1, 0), tr(3, 0), tr(5, 0)])));
        m.add(Box::new(VecFeed::new(vec![tr(2, 1), tr(3, 1), tr(4, 1)])));
        let got: Vec<(i64, u32)> = std::iter::from_fn(|| m.next())
            .map(|e| match e.kind {
                EventKind::Trade(t) => (e.ts.as_nanos() / 1_000_000_000, t.sym.0),
                _ => unreachable!(),
            })
            .collect();
        assert_eq!(got, [(1, 0), (2, 1), (3, 0), (3, 1), (4, 1), (5, 0)]);
    }

    #[test]
    fn peeks_by_priority_at_a_tie_and_says_how_many_feeds() {
        let mut m = Merge::new();
        assert!(m.peek().is_none() && m.peek_key().is_none());
        let open = Event::new(
            Timestamp::from_secs(3),
            EventKind::Session(stratwright_core::SessionEvent::new(
                stratwright_core::SessionPhase::Open,
            )),
        );
        m.add(Box::new(VecFeed::new(vec![tr(3, 0)])));
        m.add(Box::new(VecFeed::new(vec![open])));
        m.add(Box::new(VecFeed::new(vec![])));
        assert_eq!(format!("{m:?}"), "Merge { feeds: 3 }");
        // At one instant a session event goes before a trade, whatever the
        // feed order.
        assert_eq!(m.peek_key(), Some((Timestamp::from_secs(3), 0)));
        assert!(matches!(
            m.peek().map(|e| &e.kind),
            Some(EventKind::Session(_))
        ));
        assert!(matches!(
            Feed::peek(&m).map(|e| &e.kind),
            Some(EventKind::Session(_))
        ));
        assert!(matches!(
            m.next().map(|e| e.kind),
            Some(EventKind::Session(_))
        ));
        assert!(matches!(
            m.next().map(|e| e.kind),
            Some(EventKind::Trade(_))
        ));
        assert!(m.next().is_none());
    }
}
