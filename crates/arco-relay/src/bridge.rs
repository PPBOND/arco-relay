use super::*;
use arco_relay_wire::PAYLOAD;
use futures_util::stream::{SplitSink, SplitStream};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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
    heard: Option<u64>,
    missed: u8,
    next: Instant,
}
impl Heartbeat {
    fn new() -> Result<Self> {
        let phase = u16::from_be_bytes(arco_relay_wire::random_bytes()?);
        Ok(Self {
            pinged: false,
            heard: None,
            missed: 0,
            next: Instant::now() + (25 * BEAT).mul_f64(f64::from(phase) / 65536.0),
        })
    }
    /// Returns the ping that is due. `heard` counts the frames from the end, and is `None` while
    /// nobody reads them.
    fn tick(&mut self, heard: Option<u64>) -> Result<Option<Message>> {
        self.pinged = !self.pinged;
        if self.pinged {
            self.heard = heard;
            self.next = Instant::now() + 10 * BEAT;
            return Ok(Some(ping()));
        }
        self.missed = if heard.is_some() && heard == self.heard {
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
                if let Some(ping) = beat.tick(Some(heard))? {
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
    /// Nothing is read from this end, because the other one has not taken the last frame yet.
    held: AtomicBool,
}

/// What goes to an end, and its heartbeat.
struct Way<'a, 's> {
    writer: SplitSink<&'s mut Socket, Message>,
    beat: Heartbeat,
    src: &'a Pulse,
    dst: &'a Pulse,
}
impl Way<'_, '_> {
    /// Sends a frame, or else what is still in the socket.
    ///
    /// Once the TLS proxy and the network hold all they can, a slow end takes a while to make room.
    /// It has that time as long as it answers the pings before this. Only what was read from it
    /// counts here: two ends that both wait for the other to read would wait forever.
    async fn write(&mut self, frame: Option<Message>) -> Result<()> {
        let writer = &mut self.writer;
        let work = async {
            match frame {
                Some(frame) => writer.send(frame).await,
                None => writer.flush().await,
            }
        };
        tokio::pin!(work);
        self.src.held.store(true, Ordering::Relaxed);
        loop {
            tokio::select! {
                biased;
                done = &mut work => {
                    done?;
                    break;
                }
                _ = tokio::time::sleep_until(self.beat.next) => {
                    self.beat.tick(Some(self.dst.heard.load(Ordering::Relaxed)))?;
                }
            }
        }
        self.src.held.store(false, Ordering::Relaxed);
        Ok(())
    }
}

/// Forwards what `src` sends to `dst`, and keeps the heartbeat of `dst`.
///
/// Everything goes on at once, and what `dst` cannot take yet waits in the TLS proxy and the
/// network, for minutes on a weak mobile network. Pings between the data come back at the pace of
/// the link and show all the while that the end is there.
async fn pump(
    mut reader: SplitStream<&mut Socket>,
    writer: SplitSink<&mut Socket, Message>,
    src: &Pulse,
    dst: &Pulse,
    forwarded: &AtomicU64,
) -> Result<()> {
    let mut way = Way {
        writer,
        beat: Heartbeat::new()?,
        src,
        dst,
    };
    let mut bulk = 0;
    loop {
        tokio::select! {
            next = reader.next() => {
                let Some(Ok(message)) = next else {
                    return Ok(());
                };
                src.heard.fetch_add(1, Ordering::Relaxed);
                match message {
                    Message::Binary(_) => {
                        let size = message.len();
                        way.write(Some(message)).await?;
                        forwarded.fetch_add(size as u64, Ordering::Relaxed);
                        bulk += size;
                        if bulk >= BULK {
                            bulk = 0;
                            way.write(Some(ping())).await?;
                        }
                    }
                    Message::Ping(_) => src.flush.notify_one(),
                    Message::Pong(_) => (),
                    _ => return Ok(()),
                }
            }
            _ = dst.flush.notified() => way.write(None).await?,
            _ = tokio::time::sleep_until(way.beat.next) => {
                let held = dst.held.load(Ordering::Relaxed);
                let heard = (!held).then(|| dst.heard.load(Ordering::Relaxed));
                if let Some(ping) = way.beat.tick(heard)? {
                    way.write(Some(ping)).await?;
                }
            }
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
    /// in at once what comes and holds up to `queue` bytes of it. The rest waits in the socket of
    /// the relay, which on Linux takes nothing more until a third of its buffer is free again.
    async fn slow_leg(rate: f64, queue: usize) -> Result<(Socket, Socket)> {
        async fn carry(from: TcpStream, to: TcpStream, rate: f64, queue: usize) {
            async fn way(
                mut from: tokio::net::tcp::OwnedReadHalf,
                mut to: tokio::net::tcp::OwnedWriteHalf,
                rate: f64,
                queue: usize,
            ) {
                let (hold, mut held) = mpsc::channel::<Vec<u8>>(queue / 4096);
                let take = async {
                    loop {
                        let mut part = vec![0; 4096];
                        match from.read(&mut part).await {
                            Ok(size) if size > 0 => part.truncate(size),
                            _ => return,
                        }
                        let _ = hold.send(part).await;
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
            tokio::select! { _ = way(a, d, rate, queue) => (), _ = way(c, b, rate, queue) => () }
        }
        let network = TcpListener::bind("127.0.0.1:0").await?;
        let relay = tokio::net::TcpSocket::new_v4()?;
        relay.set_send_buffer_size(256 * 1024)?;
        relay.bind("127.0.0.1:0".parse()?)?;
        let relay = relay.listen(1)?;
        let (peer, near, far, accepted) = tokio::try_join!(
            TcpStream::connect(network.local_addr()?),
            network.accept(),
            TcpStream::connect(relay.local_addr()?),
            relay.accept(),
        )?;
        tokio::spawn(carry(near.0, far, rate, queue));
        Ok((
            Socket::from_raw_socket(peer, Role::Client, None).await,
            Socket::from_raw_socket(accepted.0, Role::Server, Some(config::socket_config())).await,
        ))
    }

    /// Sends 800 KiB over a slow leg, from its far end or to it. That takes 160 beats, and the relay
    /// gives a silent end 35 to 60.
    async fn stays(up: bool, queue: usize) -> Result<()> {
        const RATE: f64 = 800.0 * 1024.0 / (160.0 * 0.02);
        let (mut host, mut left) = leg().await?;
        let (mut device, mut right) = slow_leg(RATE, queue).await?;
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
                bail!("closed after {:?}: {end:?}", start.elapsed());
            }
            done = exchange => {
                let (_, took) = done?;
                ensure!(took > 100 * BEAT, "no test of that: {took:?}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_slow_end_stays_while_it_sends() -> Result<()> {
        stays(true, 1 << 20).await
    }

    #[tokio::test]
    async fn a_slow_end_stays_while_it_receives() -> Result<()> {
        stays(false, 1 << 20).await
    }

    /// The relay cannot write for more than ten beats at a time.
    #[tokio::test]
    async fn a_slow_end_stays_when_no_more_fits_into_the_buffers() -> Result<()> {
        stays(false, 1 << 14).await
    }

    /// It may have answered long ago, behind data that the other end has no room for.
    #[tokio::test]
    async fn an_end_that_nobody_reads_is_not_given_up() -> Result<()> {
        let (_host, mut left) = leg().await?;
        let (_device, mut right) = leg().await?;
        let (to_host, _) = (&mut left).split();
        let (_, from_device) = (&mut right).split();
        let (host, device) = (Pulse::default(), Pulse::default());
        let forwarded = AtomicU64::default();
        let pump = pump(from_device, to_host, &device, &host, &forwarded);
        tokio::pin!(pump);
        host.held.store(true, Ordering::Relaxed);
        assert!(timeout(100 * BEAT, &mut pump).await.is_err());
        host.held.store(false, Ordering::Relaxed);
        let end = timeout(100 * BEAT, pump).await?;
        assert!(end.unwrap_err().to_string().contains("pong timeout"));
        Ok(())
    }

    /// It sends `size` KiB and reads nothing.
    async fn talk(end: &mut Socket, size: usize) -> Result<()> {
        for _ in 0..size {
            end.send(Message::binary(vec![7; 1024])).await?;
        }
        std::future::pending().await
    }

    #[tokio::test]
    async fn a_silent_end_is_given_up_whatever_the_other_one_sends() -> Result<()> {
        // The buffers hold the hundred, but not the many.
        for (from_host, from_device) in [(0, 0), (100, 0), (40_000, 0), (40_000, 40_000)] {
            let (mut host, mut left) = leg().await?;
            let (mut device, mut right) = leg().await?;
            let forwarded = AtomicU64::default();
            let start = Instant::now();
            let end = tokio::select! {
                end = run(&mut left, &mut right, &forwarded) => end,
                end = talk(&mut host, from_host) => end,
                end = talk(&mut device, from_device) => end,
                _ = tokio::time::sleep(100 * BEAT) => bail!("still there"),
            };
            assert!(end.unwrap_err().to_string().contains("pong timeout"));
            let took = start.elapsed();
            assert!(took > 34 * BEAT && took < 75 * BEAT, "{took:?}");
        }
        Ok(())
    }
}
