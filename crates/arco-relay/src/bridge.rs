use super::*;
use arco_relay_wire::PAYLOAD;
use futures_util::stream::{SplitSink, SplitStream};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{Notify, mpsc};

/// The step of the heartbeat. Its own tests do not wait for real seconds.
const BEAT: Duration = Duration::from_millis(if cfg!(test) { 20 } else { 1000 });
/// A ping follows this much data to an end, see [`pump`].
const BULK: usize = 2 * PAYLOAD;

/// Pings an end every 25 seconds. One that then says nothing for ten, twice in a row, is gone.
/// Whatever arrives from it counts, because on a slow link its pong waits behind the data it sends
/// and the ping behind the data it is sent.
struct Heartbeat {
    pinged: bool,
    /// The frames heard from the end when it was pinged.
    heard: u64,
    missed: u8,
    next: Instant,
}
impl Heartbeat {
    fn new() -> Result<Self> {
        let phase = u16::from_be_bytes(arco_relay_wire::random_bytes()?);
        Ok(Self {
            pinged: false,
            heard: 0,
            missed: 0,
            next: Instant::now() + (25 * BEAT).mul_f64(f64::from(phase) / 65536.0),
        })
    }
    fn tick(&mut self, heard: u64) -> Result<Option<Message>> {
        self.pinged = !self.pinged;
        if self.pinged {
            self.heard = heard;
            self.next = Instant::now() + 10 * BEAT;
            return Ok(Some(ping()));
        }
        self.missed = if heard == self.heard {
            self.missed + 1
        } else {
            0
        };
        ensure!(self.missed < 2, "pong timeout");
        self.next = Instant::now() + 15 * BEAT;
        Ok(None)
    }
}

fn ping() -> Message {
    Message::Ping(Default::default())
}

pub async fn control(ws: &mut Socket, incoming: &mut mpsc::Receiver<Control>) -> Result<()> {
    let mut beat = Heartbeat::new()?;
    let mut heard = 0;
    loop {
        tokio::select! {
            msg = ws.next() => {
                match msg {
                    Some(Ok(Message::Ping(_))) => timeout(STALL, ws.flush()).await??,
                    Some(Ok(Message::Pong(_))) => (),
                    _ => return Ok(()),
                }
                heard += 1;
            }
            Some(msg) = incoming.recv() => send(ws, &msg).await?,
            _ = tokio::time::sleep_until(beat.next) => {
                if let Some(ping) = beat.tick(heard)? {
                    timeout(STALL, ws.send(ping)).await??;
                }
            }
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
    /// Frames received from this end.
    heard: AtomicU64,
}

/// Forwards what `src` sends to `dst`, and keeps the heartbeat of `dst`.
///
/// Everything goes on at once, and what `dst` cannot take yet waits in the TLS proxy and the
/// network, for minutes on a weak mobile network. Pings between the data come back at the pace of
/// the link and show all the while that the end is there.
async fn pump(
    mut reader: SplitStream<&mut Socket>,
    mut writer: SplitSink<&mut Socket, Message>,
    src: &Pulse,
    dst: &Pulse,
    forwarded: &AtomicU64,
) -> Result<()> {
    let mut beat = Heartbeat::new()?;
    let mut bulk = 0;
    loop {
        let message = tokio::select! {
            next = reader.next() => {
                let Some(Ok(message)) = next else {
                    return Ok(());
                };
                src.heard.fetch_add(1, Ordering::Relaxed);
                match message {
                    Message::Binary(_) => message,
                    Message::Ping(_) => {
                        src.flush.notify_one();
                        continue;
                    }
                    Message::Pong(_) => continue,
                    _ => return Ok(()),
                }
            }
            _ = dst.flush.notified() => {
                timeout(STALL, writer.flush()).await??;
                continue;
            }
            _ = tokio::time::sleep_until(beat.next) => {
                let Some(ping) = beat.tick(dst.heard.load(Ordering::Relaxed))? else {
                    continue;
                };
                ping
            }
        };
        let size = if message.is_binary() {
            message.len()
        } else {
            0
        };
        timeout(STALL, writer.send(message)).await??;
        forwarded.fetch_add(size as u64, Ordering::Relaxed);
        bulk += size;
        if bulk >= BULK {
            bulk = 0;
            timeout(STALL, writer.send(ping())).await??;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::tungstenite::protocol::Role;

    async fn leg() -> Result<(Socket, Socket)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let (peer, (relay, _)) = tokio::try_join!(
            TcpStream::connect(listener.local_addr()?),
            listener.accept()
        )?;
        Ok((
            Socket::from_raw_socket(peer, Role::Client, None).await,
            Socket::from_raw_socket(relay, Role::Server, Some(config::socket_config())).await,
        ))
    }

    async fn receive(socket: &mut Socket) -> Result<Message> {
        loop {
            match socket.next().await.context("closed")?? {
                Message::Ping(_) => socket.flush().await?,
                Message::Pong(_) => continue,
                message => return Ok(message),
            }
        }
    }

    #[tokio::test]
    async fn forwards_interleaved_binary_records_in_both_directions() -> Result<()> {
        let (mut host, mut left) = leg().await?;
        let (mut device, mut right) = leg().await?;
        let forwarded = AtomicU64::default();
        let tag = FRAME - PAYLOAD - 4;
        let first = Message::binary(vec![0xff; FRAME]);
        let request = Message::binary(vec![0x80; 10 + tag]);
        let reply = Message::binary(vec![0x81; 4096 + tag]);
        let next = Message::binary(vec![0xfe; PAYLOAD + tag]);
        let last = Message::binary(vec![0xfb; reply.len()]);
        let expected = first.len() + request.len() + reply.len() + next.len() + last.len();
        let exchange = async {
            host.send(first.clone()).await?;
            assert_eq!(receive(&mut device).await?, first);
            device.send(request.clone()).await?;
            assert_eq!(receive(&mut host).await?, request);
            for frame in [&reply, &next, &last] {
                host.send(frame.clone()).await?;
            }
            for frame in [&reply, &next, &last] {
                assert_eq!(&receive(&mut device).await?, frame);
            }
            Ok::<_, anyhow::Error>(())
        };
        tokio::select! {
            result = run(&mut left, &mut right, &forwarded) => {
                result?;
                bail!("bridge stopped during exchange");
            }
            result = timeout(Duration::from_secs(3), exchange) => result??,
        }
        assert_eq!(forwarded.load(Ordering::Relaxed), expected as u64);
        Ok(())
    }

    /// A leg whose far end sends and receives `rate` bytes a second. Like a mobile network it takes
    /// in at once whatever comes and holds it in a queue.
    async fn slow_leg(rate: f64) -> Result<(Socket, Socket)> {
        async fn carry(from: TcpStream, to: TcpStream, rate: f64) {
            async fn way(
                mut from: tokio::net::tcp::OwnedReadHalf,
                mut to: tokio::net::tcp::OwnedWriteHalf,
                rate: f64,
            ) {
                let (hold, mut held) = mpsc::unbounded_channel::<Vec<u8>>();
                let take = async {
                    loop {
                        let mut part = vec![0; 4096];
                        match from.read(&mut part).await {
                            Ok(size) if size > 0 => part.truncate(size),
                            _ => return,
                        }
                        let _ = hold.send(part);
                    }
                };
                let pass = async {
                    let mut free = Instant::now();
                    while let Some(part) = held.recv().await {
                        let idle = Instant::now() - Duration::from_millis(100);
                        free = free.max(idle) + Duration::from_secs_f64(part.len() as f64 / rate);
                        tokio::time::sleep_until(free).await;
                        if to.write_all(&part).await.is_err() {
                            return;
                        }
                    }
                };
                tokio::select! { _ = take => (), _ = pass => () }
            }
            let ((a, b), (c, d)) = (from.into_split(), to.into_split());
            tokio::select! { _ = way(a, d, rate) => (), _ = way(c, b, rate) => () }
        }
        let network = TcpListener::bind("127.0.0.1:0").await?;
        let relay = TcpListener::bind("127.0.0.1:0").await?;
        let (peer, near, far, accepted) = tokio::try_join!(
            TcpStream::connect(network.local_addr()?),
            network.accept(),
            TcpStream::connect(relay.local_addr()?),
            relay.accept(),
        )?;
        tokio::spawn(carry(near.0, far, rate));
        Ok((
            Socket::from_raw_socket(peer, Role::Client, None).await,
            Socket::from_raw_socket(accepted.0, Role::Server, Some(config::socket_config())).await,
        ))
    }

    /// 800 KiB in 160 beats, while the relay gives a silent end 35 to 60.
    #[tokio::test]
    async fn a_slow_end_stays_while_data_moves_either_way() -> Result<()> {
        const RATE: f64 = 800.0 * 1024.0 / (160.0 * 0.02);
        for up in [true, false] {
            let (mut host, mut left) = leg().await?;
            let (mut device, mut right) = slow_leg(RATE).await?;
            let forwarded = AtomicU64::default();
            let start = Instant::now();
            let exchange = async {
                let (from, to) = if up {
                    (&mut device, &mut host)
                } else {
                    (&mut host, &mut device)
                };
                let sending = async {
                    for _ in 0..50 {
                        from.send(Message::binary(vec![7; PAYLOAD])).await?;
                    }
                    // It says nothing more, but answers the pings.
                    receive(from).await
                };
                let receiving = async {
                    for _ in 0..50 {
                        receive(to).await?;
                    }
                    let took = start.elapsed();
                    to.send(Message::binary(vec![1])).await?;
                    Ok::<_, anyhow::Error>(took)
                };
                tokio::try_join!(sending, receiving)
            };
            tokio::select! {
                end = run(&mut left, &mut right, &forwarded) => {
                    bail!("up {up}: closed after {:?}: {end:?}", start.elapsed());
                }
                done = exchange => {
                    let (_, took) = done?;
                    ensure!(took > 100 * BEAT, "no test of that: {took:?}");
                }
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_silent_end_is_given_up_with_data_on_its_way() -> Result<()> {
        for size in [0, 100] {
            let (mut host, mut left) = leg().await?;
            let (_device, mut right) = leg().await?;
            let forwarded = AtomicU64::default();
            for _ in 0..size {
                host.send(Message::binary(vec![7; 1024])).await?;
            }
            let start = Instant::now();
            let end = tokio::select! {
                end = run(&mut left, &mut right, &forwarded) => end,
                never = async { loop { receive(&mut host).await?; } } => never,
            };
            assert!(end.unwrap_err().to_string().contains("pong timeout"));
            let took = start.elapsed();
            assert!(took > 34 * BEAT && took < 75 * BEAT, "{took:?}");
        }
        Ok(())
    }
}
