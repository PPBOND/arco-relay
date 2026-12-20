use super::*;

#[test]
fn bounded_reservations_and_generation_cleanup() -> Result<()> {
    let registry = Registry::new(2);
    let route = [2; 24];
    let host = registry.register([1; 16], route)?;
    assert!(registry.register([3; 16], route).is_err());
    let one = registry.reserve(&route, Purpose::Pair)?;
    let two = registry.reserve(&route, Purpose::Rpc)?;
    assert!(registry.reserve(&route, Purpose::Rpc).is_err());
    drop(host);
    assert!(one.stop.is_cancelled() && two.stop.is_cancelled());
    let _replacement = registry.register([1; 16], route)?;
    drop((one, two));
    assert!(registry.reserve(&route, Purpose::Rpc).is_ok());
    Ok(())
}
use arco_relay_wire::random_bytes;
use std::{collections::HashMap, sync::Mutex};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot};

type Permit = OwnedSemaphorePermit;

#[derive(Default)]
struct Tables {
    hosts: HashMap<[u8; 24], Arc<Host>>,
    pending: HashMap<[u8; 16], Pending>,
}

pub struct Registry {
    tables: Mutex<Tables>,
    circuits: Arc<Semaphore>,
    pending: Arc<Semaphore>,
    pairs: Arc<Semaphore>,
}
struct Host {
    slot: [u8; 16],
    notify: mpsc::Sender<Control>,
    stop: CancellationToken,
    pending: Arc<Semaphore>,
    circuits: Arc<Semaphore>,
    rate: Mutex<Bucket>,
}
pub struct Lease<'a> {
    owner: &'a Registry,
    route: [u8; 24],
    host: Arc<Host>,
    pub incoming: mpsc::Receiver<Control>,
}
struct Pending {
    host: Arc<Host>,
    ticket: [u8; 32],
    deadline: Instant,
    send: oneshot::Sender<Peer>,
    _capacity: [Permit; 2],
}
pub struct Match<'a> {
    owner: &'a Registry,
    pub id: [u8; 16],
    pub stop: CancellationToken,
    pub deadline: Instant,
    pub accepted: oneshot::Receiver<Peer>,
    _capacity: [Permit; 2],
    _pair: Option<Permit>,
}
impl Registry {
    pub fn new(max: usize) -> Self {
        Self {
            tables: Mutex::default(),
            circuits: Arc::new(Semaphore::new(max)),
            pending: Arc::new(Semaphore::new(8)),
            pairs: Arc::new(Semaphore::new(max.saturating_sub(8).max(1))),
        }
    }
    pub fn register(&self, slot: [u8; 16], route: [u8; 24]) -> Result<Lease<'_>> {
        let (notify, incoming) = mpsc::channel(4);
        let host = Arc::new(Host {
            slot,
            notify,
            stop: CancellationToken::new(),
            pending: Arc::new(Semaphore::new(2)),
            circuits: Arc::new(Semaphore::new(8)),
            rate: Mutex::new(Bucket::new(8)),
        });
        let mut tables = self.tables.lock().unwrap();
        ensure!(
            tables.hosts.len() < 16
                && !tables.hosts.contains_key(&route)
                && !tables.hosts.values().any(|h| h.slot == host.slot),
            "duplicate host"
        );
        tables.hosts.insert(route, host.clone());
        Ok(Lease {
            owner: self,
            route,
            host,
            incoming,
        })
    }
    pub fn reserve(&self, route: &[u8; 24], purpose: Purpose) -> Result<Match<'_>> {
        let id = random_bytes()?;
        let ticket = random_bytes()?;
        let hash = digest(&ticket);
        let (send, accepted) = oneshot::channel();
        let deadline = Instant::now() + Duration::from_secs(8);
        let mut tables = self.tables.lock().unwrap();
        let host = tables.hosts.get(route).context("offline")?.clone();
        ensure!(
            host.rate.lock().unwrap().take(8, 2) && !tables.pending.contains_key(&id),
            "busy"
        );
        let capacity = [
            self.circuits.clone().try_acquire_owned()?,
            host.circuits.clone().try_acquire_owned()?,
        ];
        let pair = (purpose == Purpose::Pair)
            .then(|| self.pairs.clone().try_acquire_owned())
            .transpose()?;
        let pending = Pending {
            host: host.clone(),
            ticket: hash,
            send,
            deadline,
            _capacity: [
                self.pending.clone().try_acquire_owned()?,
                host.pending.clone().try_acquire_owned()?,
            ],
        };
        tables.pending.insert(id, pending);
        drop(tables);
        let request = Match {
            owner: self,
            id,
            stop: host.stop.clone(),
            deadline,
            accepted,
            _capacity: capacity,
            _pair: pair,
        };
        host.notify
            .try_send(Control::Incoming {
                id,
                ticket,
                purpose,
            })
            .map_err(|_| anyhow!("busy"))?;
        Ok(request)
    }
    pub fn take(&self, id: &[u8; 16], ticket: &[u8; 32], peer: Peer) -> Result<()> {
        let hash = digest(ticket);
        let mut tables = self.tables.lock().unwrap();
        let pending = tables.pending.get(id).context("unknown match")?;
        ensure!(
            pending.deadline > Instant::now()
                && !pending.host.stop.is_cancelled()
                && bool::from(hash.ct_eq(&pending.ticket)),
            "invalid match"
        );
        let pending = tables.pending.remove(id).unwrap();
        drop(tables);
        pending.send.send(peer).map_err(|_| anyhow!("disconnected"))
    }
}
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut tables = self.owner.tables.lock().unwrap();
        if tables
            .hosts
            .get(&self.route)
            .is_some_and(|host| Arc::ptr_eq(host, &self.host))
        {
            tables.hosts.remove(&self.route);
            tables
                .pending
                .retain(|_, p| !Arc::ptr_eq(&p.host, &self.host));
        }
        drop(tables);
        self.host.stop.cancel();
    }
}
impl Drop for Match<'_> {
    fn drop(&mut self) {
        self.owner.tables.lock().unwrap().pending.remove(&self.id);
    }
}
