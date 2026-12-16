use super::*;
use futures_util::stream::{SplitSink, SplitStream};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{Notify, mpsc};

struct Heartbeat {
    pong: AtomicU64,
    sent: u64,
    missed: u8,
    next: Instant,
}
impl Heartbeat {
    fn new() -> Result<Self> {
        let phase = u16::from_be_bytes(decode(&arco_relay_wire::random::<2>()?)?) % 25000;
        Ok(Self {
            pong: AtomicU64::new(0),
            sent: 0,
            missed: 0,
            next: Instant::now() + Duration::from_millis(phase.into()),
        })
    }
    fn receive(&self, payload: &[u8]) {
        if let Ok(bytes) = payload.try_into() {
            self.pong
                .store(u64::from_be_bytes(bytes), Ordering::Relaxed);
        }
    }
    fn tick(&mut self) -> Result<Option<Message>> {
        if self.sent > 0 && self.next <= Instant::now() && self.sent % 2 == 1 {
            if self.pong.load(Ordering::Relaxed) == self.sent {
                self.missed = 0
            } else {
                self.missed += 1;
            }
            ensure!(self.missed < 2, "pong timeout");
            self.sent += 1;
            self.next = Instant::now() + Duration::from_secs(15);
            return Ok(None);
        }
        self.sent += 1;
        self.next = Instant::now() + STALL;
        Ok(Some(Message::Ping(self.sent.to_be_bytes().to_vec().into())))
    }
}

pub async fn control(ws: &mut Socket, incoming: &mut mpsc::Receiver<Control>) -> Result<()> {
    let mut beat = Heartbeat::new()?;
    loop {
        tokio::select! {
            msg=ws.next()=>match msg{
                Some(Ok(Message::Ping(_)))=>timeout(STALL,ws.flush()).await??,
                Some(Ok(Message::Pong(p)))=>beat.receive(&p),
                _=>return Ok(()),
            },
            Some(msg)=incoming.recv()=>send(ws,&msg).await?,
            _=tokio::time::sleep_until(beat.next)=>if let Some(ping)=beat.tick()?{timeout(STALL,ws.send(ping)).await??;}
        }
    }
}

pub async fn run(left: &mut Socket, right: &mut Socket, forwarded: &AtomicU64) -> Result<()> {
    let (lw, lr) = left.split();
    let (rw, rr) = right.split();
    let a = Pulse::default();
    let b = Pulse::default();
    tokio::select! {
        result=pump(lr,rw,&a,&b,forwarded)=>result,
        result=pump(rr,lw,&b,&a,forwarded)=>result,
    }
}
#[derive(Default)]
struct Pulse {
    flush: Notify,
    pong: AtomicU64,
}

async fn pump(
    mut reader: SplitStream<&mut Socket>,
    mut writer: SplitSink<&mut Socket, Message>,
    src: &Pulse,
    dst: &Pulse,
    forwarded: &AtomicU64,
) -> Result<()> {
    let mut beat = Heartbeat::new()?;
    loop {
        let message = tokio::select! {
            next=reader.next()=>match next{
                Some(Ok(data@Message::Binary(_)))=>data,
                Some(Ok(Message::Ping(_)))=>{src.flush.notify_one();continue},
                Some(Ok(Message::Pong(p)))=>{if let Ok(bytes)=p.as_ref().try_into(){src.pong.store(u64::from_be_bytes(bytes),Ordering::Relaxed)} continue},
                _=>return Ok(()),
            },
            _=dst.flush.notified()=>{timeout(STALL,writer.flush()).await??;continue},
            _=tokio::time::sleep_until(beat.next)=>{
                beat.pong.store(dst.pong.load(Ordering::Relaxed),Ordering::Relaxed);
                let Some(msg)=beat.tick()? else{continue};
                msg
            }
        };
        let size = if message.is_binary() {
            message.len()
        } else {
            0
        };
        timeout(STALL, writer.send(message)).await??;
        forwarded.fetch_add(size as u64, Ordering::Relaxed);
    }
}
