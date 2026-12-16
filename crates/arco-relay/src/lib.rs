#![forbid(unsafe_code)]

mod bridge;
mod config;
mod registry;
use anyhow::{Context, Result, anyhow, bail, ensure};
use arco_relay_wire::{Control, FRAME, Purpose, decode};
pub use config::Config;
use config::{Admission, Bucket};
use futures_util::{SinkExt, StreamExt};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicU64, Ordering};
use std::{sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore},
    task::JoinSet,
    time::{Instant, timeout, timeout_at},
};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};
use tokio_util::sync::CancellationToken;

type Socket = WebSocketStream<TcpStream>;
struct Peer {
    ws: Socket,
    _slot: OwnedSemaphorePermit,
}
struct Relay {
    public: Semaphore,
    registry: registry::Registry,
    admission: Admission,
    metrics: Metrics,
}

#[derive(Default)]
struct Metrics {
    admitted: AtomicU64,
    failed: AtomicU64,
    busy: AtomicU64,
    matched: AtomicU64,
    forwarded: AtomicU64,
}
impl Metrics {
    fn report(&self, active: usize) {
        eprintln!(
            "relay active_sockets={} admitted={} failures={} busy={} matched={} bytes={}",
            active,
            self.admitted.load(Ordering::Relaxed),
            self.failed.load(Ordering::Relaxed),
            self.busy.load(Ordering::Relaxed),
            self.matched.load(Ordering::Relaxed),
            self.forwarded.load(Ordering::Relaxed)
        );
    }
}
const STALL: Duration = Duration::from_secs(10);

fn digest(secret: &str) -> Result<[u8; 32]> {
    Ok(Sha256::digest(decode::<32>(secret)?).into())
}
async fn send(ws: &mut Socket, msg: &Control) -> Result<()> {
    timeout(
        STALL,
        ws.send(Message::Text(serde_json::to_string(msg)?.into())),
    )
    .await??;
    Ok(())
}

impl Relay {
    async fn handle(
        &self,
        tcp: TcpStream,
        slot: OwnedSemaphorePermit,
        upgrade: OwnedSemaphorePermit,
    ) -> Result<()> {
        let (ws, path) = timeout(Duration::from_secs(5), self.admission.upgrade(tcp)).await??;
        // Preserve room for host legs when a burst of connects waits for matching.
        let _public = (path != "/v2/accept")
            .then(|| self.public.try_acquire())
            .transpose()?;
        self.metrics.admitted.fetch_add(1, Ordering::Relaxed);
        drop(upgrade);
        let mut peer = Peer { ws, _slot: slot };
        let Some(Ok(Message::Text(text))) = timeout(Duration::from_secs(4), peer.ws.next()).await?
        else {
            bail!("expected control")
        };
        match (path.as_str(), Control::parse(&text)?) {
            (
                "/v2/control",
                Control::Register {
                    slot,
                    secret,
                    route,
                },
            ) => {
                self.admission.authenticate(&slot, &secret)?;
                let mut lease = self.registry.register(slot, route)?;
                send(&mut peer.ws, &lease.ack()).await?;
                bridge::control(&mut peer.ws, &mut lease.incoming).await
            }
            ("/v2/accept", Control::Accept { id, ticket }) => {
                self.registry.take(&id, &ticket, peer)
            }
            ("/v2/connect", Control::Connect { route, purpose }) => {
                let mut request = self.registry.reserve(&route, purpose)?;
                let ready = Control::Ready {
                    id: request.id.clone(),
                    purpose,
                };
                tokio::select! {
                    _=request.stop.cancelled()=>Ok(()),
                    result=async{
                        let mut other=timeout_at(request.deadline,async{
                            let mut other=tokio::select!{
                                incoming=&mut request.accepted=>incoming?,
                                _=peer.ws.next()=>bail!("early data"),
                            };
                            tokio::try_join!(send(&mut peer.ws,&ready),send(&mut other.ws,&ready))?;
                            Ok::<_,anyhow::Error>(other)
                        }).await??;
                        self.metrics.matched.fetch_add(1,Ordering::Relaxed);
                        bridge::run(&mut peer.ws,&mut other.ws,&self.metrics.forwarded).await
                    }=>result,
                }
            }
            _ => bail!("wrong endpoint"),
        }
    }
}

pub async fn serve(listener: TcpListener, config: Config, stop: CancellationToken) -> Result<()> {
    ensure!(
        listener.local_addr()?.ip().is_loopback(),
        "TLS proxy must be local"
    );
    let limit = config.max_sockets;
    let circuits = config.max_circuits;
    let management = config.management;
    let admission = Admission::load(config)?;
    let health = match management {
        Some(addr) => {
            ensure!(addr.ip().is_loopback(), "management must be private");
            Some(TcpListener::bind(addr).await?)
        }
        None => None,
    };
    let probes = Arc::new(Semaphore::new(2));
    let sockets = Arc::new(Semaphore::new(limit));
    let upgrades = Arc::new(Semaphore::new(8));
    let relay = Arc::new(Relay {
        public: Semaphore::new(limit - circuits.min(8)),
        registry: registry::Registry::new(circuits),
        admission,
        metrics: Metrics::default(),
    });
    let mut tasks = JoinSet::new();
    let mut summary = tokio::time::interval(Duration::from_secs(60));
    loop {
        tokio::select! {
            biased;
            _=stop.cancelled()=>break,
            _=summary.tick()=>relay.metrics.report(limit-sockets.available_permits()),
            Some(outcome)=tasks.join_next()=>if outcome.is_err(){relay.metrics.failed.fetch_add(1,Ordering::Relaxed);},
            incoming=probe_socket(health.as_ref())=>{
                let mut tcp=incoming?;
                if let Ok(permit)=probes.clone().try_acquire_owned(){
                    tasks.spawn(async move{
                        let _permit=permit;
                        let _=timeout(Duration::from_secs(2),probe(&mut tcp)).await;
                    });
                }
            },
            incoming=listener.accept()=>{
                let (tcp,_)=incoming?;
                let (Ok(slot),Ok(upgrade))=(sockets.clone().try_acquire_owned(),upgrades.clone().try_acquire_owned())else{relay.metrics.busy.fetch_add(1,Ordering::Relaxed);continue};
                let relay=relay.clone();
                tasks.spawn(async move{
                    // Error values can contain untrusted data. Never log them.
                    if relay.handle(tcp,slot,upgrade).await.is_err(){
                        relay.metrics.failed.fetch_add(1,Ordering::Relaxed);
                    }
                });
            }
        }
    }
    drop(listener);
    drop(health);
    let _ = timeout(STALL, async { while tasks.join_next().await.is_some() {} }).await;
    tasks.shutdown().await;
    relay.metrics.report(limit - sockets.available_permits());
    Ok(())
}

async fn probe_socket(health: Option<&TcpListener>) -> std::io::Result<TcpStream> {
    match health {
        Some(listener) => Ok(listener.accept().await?.0),
        None => std::future::pending().await,
    }
}

#[tokio::test]
async fn invalid_capacity_is_rejected_before_binding_or_allocating() -> Result<()> {
    let occupied = TcpListener::bind("127.0.0.1:0").await?;
    for (max_sockets, max_circuits) in [(0, 8), (1, 1), (usize::MAX, 1), (96, usize::MAX), (8, 4)] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let config = Config {
            listen: listener.local_addr()?,
            management: Some(occupied.local_addr()?),
            public_origin: "https://relay.example".into(),
            web_origins: vec![],
            host_verifiers_file: "missing".into(),
            max_sockets,
            max_circuits,
        };
        let error = serve(listener, config, CancellationToken::new())
            .await
            .unwrap_err();
        assert!(error.to_string().starts_with("max_"));
    }
    Ok(())
}

// Private probes are deliberately one-shot. A probe never reads a body or
// reaches the public upgrade handler, and draining drops the listener.
async fn probe(tcp: &mut TcpStream) -> std::io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut buf = [0; 1024];
    let mut used = 0;
    while used < buf.len() {
        let n = tcp.read(&mut buf[used..]).await?;
        if n == 0 {
            return Ok(());
        }
        used += n;
        if buf[..used].windows(4).any(|s| s == b"\r\n\r\n") {
            break;
        }
    }
    let request = &buf[..used];
    let status = if request.starts_with(b"GET /live HTTP/1.1\r\n")
        || request.starts_with(b"GET /ready HTTP/1.1\r\n")
    {
        "200 OK"
    } else {
        "404 Not Found"
    };
    tcp.write_all(
        format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes(),
    )
    .await
}
