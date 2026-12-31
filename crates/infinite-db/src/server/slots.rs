//! Connection slots, shared fairly between clients (D-050-82).
//!
//! A client may use every slot while nobody else wants one. When the server
//! is full and a new connection arrives, the client holding the most slots
//! gives one up: its connection that has been waiting on the client longest.
//! A request that is running is never cut off.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use tokio::sync::Notify;

/// Slots that connections without a `Hello` may keep from clients that have
/// said theirs, as a share of all slots.
const NAMELESS_SHARE: usize = 8;

/// Whose connection it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Holder {
    /// A server with tokens: this address has not said `Hello` yet.
    Nameless(IpAddr),
    /// A server without tokens knows clients by address.
    Address(IpAddr),
    /// Every connection that presented this token.
    Token(blake3::Hash),
}

impl Holder {
    fn is_nameless(&self) -> bool {
        matches!(self, Self::Nameless(_))
    }
}

/// The address a client is counted under. One IPv6 host commonly owns a
/// whole /64, so its last 64 bits say nothing.
pub(super) fn client_address(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(v6) => IpAddr::V6(Ipv6Addr::from(u128::from(v6) >> 64 << 64)),
        v4 => v4,
    }
}

struct Entry {
    holder: Holder,
    /// Since when the server waits on this client. `None` while a request
    /// of its runs.
    waiting_since: Option<Instant>,
    /// Tells the connection to close.
    close: Arc<Notify>,
}

#[derive(Default)]
struct Table {
    next: u64,
    entries: HashMap<u64, Entry>,
}

impl Table {
    /// The connection to close for a newcomer, if any can be.
    fn victim(&self, capacity: usize) -> Option<u64> {
        let nameless = self
            .entries
            .values()
            .filter(|entry| entry.holder.is_nameless())
            .count();
        // Silent connections must not push named clients out, and named
        // clients must not keep a newcomer from saying who it is.
        let from_nameless = nameless >= (capacity / NAMELESS_SHARE).max(1);
        self.pick(from_nameless)
            .or_else(|| self.pick(!from_nameless))
    }

    /// The longest-waiting connection of the holder with the most slots,
    /// among the holders that have one waiting.
    fn pick(&self, nameless: bool) -> Option<u64> {
        let mut held: HashMap<Holder, (usize, Option<(Instant, u64)>)> = HashMap::new();
        for (&id, entry) in &self.entries {
            if entry.holder.is_nameless() != nameless {
                continue;
            }
            let (count, oldest) = held.entry(entry.holder).or_default();
            *count += 1;
            if let Some(since) = entry.waiting_since {
                let this = (since, id);
                *oldest = Some(oldest.map_or(this, |best| best.min(this)));
            }
        }
        held.into_values()
            .filter_map(|(count, oldest)| oldest.map(|(since, id)| (count, since, id)))
            .max_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)).then(b.2.cmp(&a.2)))
            .map(|(_, _, id)| id)
    }
}

pub(super) struct Slots {
    capacity: usize,
    table: Mutex<Table>,
    /// A slot was freed, or a connection began to wait on its client.
    changed: Notify,
}

impl Slots {
    pub(super) fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity: capacity.max(1),
            table: Mutex::default(),
            changed: Notify::new(),
        })
    }

    fn table(&self) -> MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Take a slot for `holder`. When all are taken, one that waits on its
    /// client is closed; when every connection has a request running, this
    /// waits for the first to finish.
    pub(super) async fn take(self: &Arc<Self>, holder: Holder) -> Slot {
        loop {
            {
                let mut table = self.table();
                if table.entries.len() >= self.capacity {
                    let victim = table.victim(self.capacity);
                    if let Some(entry) = victim.and_then(|id| table.entries.remove(&id)) {
                        entry.close.notify_one();
                    }
                }
                if table.entries.len() < self.capacity {
                    let id = table.next;
                    table.next += 1;
                    let close = Arc::new(Notify::new());
                    table.entries.insert(
                        id,
                        Entry {
                            holder,
                            waiting_since: Some(Instant::now()),
                            close: Arc::clone(&close),
                        },
                    );
                    return Slot {
                        slots: Arc::clone(self),
                        id,
                        close,
                    };
                }
            }
            // `notify_one` keeps a permit, so a change since the check above
            // is not missed. The accept loop is the only waiter.
            self.changed.notified().await;
        }
    }
}

/// One connection's slot. Given back on drop.
pub(super) struct Slot {
    slots: Arc<Slots>,
    id: u64,
    close: Arc<Notify>,
}

impl Slot {
    /// The client said who it is.
    pub(super) fn name(&self, holder: Holder) {
        if let Some(entry) = self.slots.table().entries.get_mut(&self.id) {
            entry.holder = holder;
        }
    }

    /// A request arrived and is about to run. `false` when the slot was
    /// given away meanwhile: the request must not run.
    pub(super) fn begin(&self) -> bool {
        match self.slots.table().entries.get_mut(&self.id) {
            Some(entry) => {
                entry.waiting_since = None;
                true
            }
            None => false,
        }
    }

    /// The request is done; from here the server waits on the client, to
    /// take the answer and to send the next request.
    pub(super) fn wait(&self) {
        if let Some(entry) = self.slots.table().entries.get_mut(&self.id) {
            entry.waiting_since = Some(Instant::now());
        }
        self.slots.changed.notify_one();
    }

    /// Returns when the slot was given to another connection.
    pub(super) async fn closed(&self) {
        self.close.notified().await;
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.slots.table().entries.remove(&self.id);
        self.slots.changed.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn token(n: u8) -> Holder {
        Holder::Token(blake3::hash(&[n]))
    }

    fn nameless(n: u8) -> Holder {
        Holder::Nameless(IpAddr::from([10, 0, 0, n]))
    }

    fn alive(slot: &Slot) -> bool {
        slot.slots.table().entries.contains_key(&slot.id)
    }

    #[tokio::test]
    async fn a_newcomer_takes_from_the_client_with_the_most() {
        let slots = Slots::new(8);
        let mut busy_company = Vec::new();
        let small = slots.take(token(1)).await;
        for _ in 0..7 {
            busy_company.push(slots.take(token(2)).await);
        }
        let mut others = Vec::new();
        for n in 3..6 {
            others.push(slots.take(token(n)).await);
        }
        assert!(alive(&small), "the oldest, but its client holds one");
        assert!(others.iter().all(alive));
        let left: Vec<bool> = busy_company.iter().map(alive).collect();
        assert_eq!(
            left,
            [false, false, false, true, true, true, true],
            "the ones that waited longest go first"
        );
    }

    #[tokio::test]
    async fn a_running_request_is_not_cut_off() {
        let slots = Slots::new(2);
        let running = slots.take(token(1)).await;
        assert!(running.begin());
        let waiting = slots.take(token(1)).await;
        let new = slots.take(token(2)).await;
        assert!(alive(&running) && !alive(&waiting));
        assert!(!waiting.begin(), "its request must not run");
        assert!(new.begin());
        // Every slot runs a request: the next newcomer waits for one.
        let late = tokio::time::timeout(Duration::from_millis(50), slots.take(token(3))).await;
        assert!(late.is_err());
        running.wait();
        let late = tokio::time::timeout(Duration::from_secs(5), slots.take(token(3))).await;
        assert!(late.is_ok() && !alive(&running));
    }

    #[tokio::test]
    async fn silent_connections_cannot_push_named_clients_out() {
        let slots = Slots::new(16);
        let mut named = Vec::new();
        for n in 0..16 {
            named.push(slots.take(token(n)).await);
        }
        let mut silent = Vec::new();
        for n in 0..200 {
            silent.push(slots.take(nameless(n)).await);
        }
        let kept = named.iter().filter(|slot| alive(slot)).count();
        assert_eq!(kept, 14, "an eighth of the slots at most");
        assert_eq!(silent.iter().filter(|slot| alive(slot)).count(), 2);
        assert!(alive(silent.last().unwrap()), "the newest may say hello");
    }

    #[test]
    fn one_ipv6_network_is_one_client() {
        let ip = |text: &str| client_address(text.parse().unwrap());
        assert_eq!(ip("2001:db8:1:2::1"), ip("2001:db8:1:2:ffff::9"));
        assert_ne!(ip("2001:db8:1:2::1"), ip("2001:db8:1:3::1"));
        assert_eq!(ip("::ffff:10.0.0.1"), ip("10.0.0.1"));
        assert_ne!(ip("10.0.0.1"), ip("10.0.0.2"));
    }
}
