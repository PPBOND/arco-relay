use super::*;
use arco_relay_wire::PROTOCOL;
use serde::Deserialize;
use std::{
    collections::HashMap,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::Mutex,
};
use tokio_tungstenite::{
    accept_hdr_async_with_config,
    tungstenite::{
        handshake::server::{Request, Response},
        protocol::WebSocketConfig,
    },
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub listen: SocketAddr,
    pub management: Option<SocketAddr>,
    pub public_origin: String,
    pub web_origins: Vec<String>,
    pub host_verifiers_file: PathBuf,
    pub max_sockets: usize,
    pub max_circuits: usize,
}
impl Config {
    pub fn parse(text: &str) -> Result<Self> {
        toml::from_str(text).map_err(|_| anyhow!("invalid relay config"))
    }
}

pub struct Bucket {
    tokens: f64,
    last: Instant,
}
impl Bucket {
    pub fn new(cap: u8) -> Self {
        Self {
            tokens: cap.into(),
            last: Instant::now(),
        }
    }
    pub fn take(&mut self, cap: u8, rate: u8) -> bool {
        let now = Instant::now();
        self.tokens =
            (self.tokens + (now - self.last).as_secs_f64() * f64::from(rate)).min(cap.into());
        self.last = now;
        if self.tokens < 1.0 {
            return false;
        }
        self.tokens -= 1.0;
        true
    }
}
struct Limits {
    global: Bucket,
    overflow: Bucket,
    peers: HashMap<IpAddr, Bucket>,
}
impl Limits {
    fn allow(&mut self, mut ip: IpAddr) -> bool {
        if !self.global.take(64, 64) {
            return false;
        }
        if let IpAddr::V6(addr) = ip {
            ip = IpAddr::V6((u128::from(addr) & (u128::MAX << 64)).into());
        }
        if self.peers.len() >= 1024 && !self.peers.contains_key(&ip) {
            self.peers
                .retain(|_, bucket| bucket.last.elapsed() < Duration::from_secs(60));
            if self.peers.len() >= 1024 {
                return self.overflow.take(10, 1);
            }
        }
        self.peers
            .entry(ip)
            .or_insert_with(|| Bucket::new(10))
            .take(10, 1)
    }
}

pub struct Admission {
    config: Config,
    hosts: HashMap<[u8; 16], [u8; 32]>,
    limits: Mutex<Limits>,
}
impl Admission {
    pub fn load(config: Config) -> Result<Self> {
        ensure!(
            (3..=96).contains(&config.max_sockets),
            "max_sockets must be 3..96 (one control and two data legs minimum)"
        );
        ensure!(
            (1..=32).contains(&config.max_circuits) && config.max_circuits * 2 < config.max_sockets,
            "max_circuits must be 1..32 with room for two sockets each and a control"
        );
        for origin in config.web_origins.iter().chain([&config.public_origin]) {
            let url = url::Url::parse(origin)?;
            ensure!(
                url.scheme() == "https" && url.origin().ascii_serialization() == *origin,
                "expected canonical HTTPS origin"
            );
        }
        let data = std::fs::read_to_string(&config.host_verifiers_file)?;
        let raw: HashMap<String, String> =
            toml::from_str(&data).map_err(|_| anyhow!("invalid verifier file"))?;
        ensure!(!raw.is_empty(), "no hosts");
        let mut hosts = HashMap::new();
        for (slot, hash) in raw {
            hosts.insert(decode(&slot)?, decode(&hash)?);
        }
        Ok(Self {
            config,
            hosts,
            limits: Mutex::new(Limits {
                global: Bucket::new(64),
                overflow: Bucket::new(10),
                peers: HashMap::new(),
            }),
        })
    }
    pub fn authenticate(&self, slot: &[u8; 16], secret: &[u8; 32]) -> Result<()> {
        ensure!(
            bool::from(
                self.hosts
                    .get(slot)
                    .context("denied")?
                    .ct_eq(&digest(secret))
            ),
            "denied"
        );
        Ok(())
    }
    fn check(&self, req: &Request) -> Option<&'static str> {
        let path = match req.uri().path() {
            REGISTER_PATH => REGISTER_PATH,
            CONNECT_PATH => CONNECT_PATH,
            ACCEPT_PATH => ACCEPT_PATH,
            _ => return None,
        };
        let headers = req.headers();
        let one = |name: &str| headers.get_all(name).iter().count() == 1;
        if req.uri().query().is_some()
            || req.uri().authority().is_some()
            || !one("host")
            || headers["host"] != self.config.public_origin[8..]
            || !one("sec-websocket-protocol")
            || headers["sec-websocket-protocol"] != PROTOCOL
        {
            return None;
        }
        if let Some(origin) = headers.get("origin")
            && (!one("origin")
                || path != CONNECT_PATH
                || !self.config.web_origins.iter().any(|o| origin == o.as_str()))
        {
            return None;
        }
        // Only the trusted loopback TLS proxy may reach this listener. It must overwrite X-Real-IP.
        let ip = headers
            .get("x-real-ip")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse().ok())?;
        (one("x-real-ip") && self.limits.lock().unwrap().allow(ip)).then_some(path)
    }
    // tungstenite fixes the callback error type to an unboxed HTTP response.
    #[allow(clippy::result_large_err)]
    pub async fn upgrade(&self, tcp: TcpStream) -> Result<(Socket, &'static str)> {
        tcp.set_nodelay(true)?;
        let mut path = None;
        let ws = accept_hdr_async_with_config(
            tcp,
            |req: &Request, mut response: Response| {
                path = self.check(req);
                if path.is_none() {
                    let mut error = tokio_tungstenite::tungstenite::http::Response::new(None);
                    *error.status_mut() =
                        tokio_tungstenite::tungstenite::http::StatusCode::FORBIDDEN;
                    return Err(error);
                }
                response
                    .headers_mut()
                    .insert("sec-websocket-protocol", PROTOCOL.parse().unwrap());
                Ok(response)
            },
            Some(socket_config()),
        )
        .await?;
        Ok((ws, path.context("missing endpoint")?))
    }
}

pub(super) fn socket_config() -> WebSocketConfig {
    WebSocketConfig::default()
        .read_buffer_size(FRAME)
        .write_buffer_size(0)
        .max_write_buffer_size(FRAME * 3)
        .max_frame_size(Some(FRAME))
        .max_message_size(Some(FRAME))
}

#[test]
fn admission_checks_proxy_and_exact_origin() -> Result<()> {
    let config = Config {
        listen: "127.0.0.1:8787".parse()?,
        management: None,
        public_origin: "https://relay.example".into(),
        web_origins: vec!["https://web.example".into()],
        host_verifiers_file: PathBuf::new(),
        max_sockets: 3,
        max_circuits: 1,
    };
    let admission = Admission {
        config,
        hosts: HashMap::new(),
        limits: Mutex::new(Limits {
            global: Bucket::new(64),
            overflow: Bucket::new(10),
            peers: HashMap::new(),
        }),
    };
    for (path, origin, allowed) in [
        ("/v2/connect", None, false),
        ("/v3/control", None, true),
        ("/v3/connect", Some("https://web.example"), true),
        ("/v3/control", Some("https://web.example"), false),
        ("/v3/accept", Some("https://web.example"), false),
        ("/v3/connect", Some("null"), false),
        ("/v3/connect", Some("https://web.example.invalid"), false),
        ("/v3/connect?code=1", None, false),
    ] {
        let mut req = tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(path)
            .header("host", "relay.example")
            .header("sec-websocket-protocol", PROTOCOL)
            .body(())?;
        assert!(admission.check(&req).is_none());
        req.headers_mut().insert("x-real-ip", "192.0.2.1".parse()?);
        if let Some(origin) = origin {
            req.headers_mut().insert("origin", origin.parse()?);
        }
        assert_eq!(admission.check(&req), allowed.then_some(path));
        let mut old = req.clone();
        old.headers_mut()
            .insert("sec-websocket-protocol", "arco.relay.v2".parse()?);
        assert!(admission.check(&old).is_none());
        req.headers_mut().append("host", "relay.example".parse()?);
        assert!(admission.check(&req).is_none());
    }
    Ok(())
}
