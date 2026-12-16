#![forbid(unsafe_code)]

use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};
use serde::{Deserialize, Serialize};

pub const PROTOCOL: &str = "arco.relay.v2";
/// A full 16 KiB payload, a size prefix on the first multi-part record and the AEAD tag.
pub const PAYLOAD: usize = 16 * 1024;
pub const FRAME: usize = PAYLOAD + 4 + 16;
pub const FIRST: usize = 2048;

#[test]
fn reject_noncanonical_fields_unknown_types_and_duplicate_routes() -> Result<()> {
    let route = random::<24>()?;
    for message in [
        format!(r#"{{"type":"connect","route":"{route}","route":"{route}","purpose":"rpc"}}"#),
        format!(r#"{{"type":"connect","route":"{route}=","purpose":"rpc"}}"#),
        format!(r#"{{"type":"connect","route":"{route}","purpose":"rpc","extra":0}}"#),
        format!(r#"{{"type":"connect","route":"{route}","purpose":"admin"}}"#),
        " ".repeat(FIRST + 1),
    ] {
        assert!(Control::parse(&message).is_err());
    }
    Ok(())
}

pub fn encode(bytes: impl AsRef<[u8]>) -> String {
    B64.encode(bytes)
}
pub fn unpack(text: &str) -> Result<Vec<u8>> {
    Ok(B64.decode(text)?)
}
pub fn decode<const N: usize>(text: &str) -> Result<[u8; N]> {
    ensure!(text.len() == (N * 8).div_ceil(6), "incorrect length");
    let mut bytes = [0; N];
    B64.decode_slice(text, &mut bytes)?;
    Ok(bytes)
}
pub fn random<const N: usize>() -> Result<String> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|_| anyhow::anyhow!("entropy unavailable"))?;
    Ok(encode(bytes))
}

/// The two unpadded fields are encoded independently to match registration.
pub fn encode_access_key(slot: &str, secret: &str) -> Option<String> {
    decode::<16>(slot).ok()?;
    decode::<32>(secret).ok()?;
    Some(format!("ark_{slot}{secret}"))
}

pub fn decode_access_key(key: &str) -> Option<(&str, &str)> {
    let (slot, secret) = key.strip_prefix("ark_")?.split_at_checked(22)?;
    decode::<16>(slot).ok()?;
    decode::<32>(secret).ok()?;
    Some((slot, secret))
}

#[test]
fn access_keys_require_two_canonical_fields() {
    let slot = encode([255; 16]);
    let secret = encode([254; 32]);
    let key = encode_access_key(&slot, &secret).unwrap();
    assert_eq!(key.len(), 69);
    assert_eq!(
        decode_access_key(&key),
        Some((slot.as_str(), secret.as_str()))
    );
    assert!(encode_access_key(&secret, &slot).is_none());
    for invalid in [
        key[1..].to_owned(),
        format!("{key}="),
        format!(" {key}"),
        format!("ark_{}中{secret}", &slot[..21]),
        format!("ark_{}B{secret}", &slot[..21]),
        format!("ark_{slot}{}B", &secret[..42]),
        format!("ark_{slot}{}", &secret[..42]),
        key.replace('_', "/"),
    ] {
        assert!(decode_access_key(&invalid).is_none());
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
#[repr(u8)]
pub enum Purpose {
    Pair = 1,
    Rpc = 2,
    Read = 3,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum Control {
    Register {
        slot: String,
        secret: String,
        route: String,
    },
    Registered {
        epoch: String,
    },
    Connect {
        route: String,
        purpose: Purpose,
    },
    Incoming {
        id: String,
        ticket: String,
        purpose: Purpose,
    },
    Accept {
        id: String,
        ticket: String,
    },
    Ready {
        id: String,
        purpose: Purpose,
    },
}
impl Control {
    pub fn parse(text: &str) -> Result<Self> {
        ensure!(text.len() <= FIRST, "control frame too long");
        let msg: Self =
            serde_json::from_str(text).map_err(|_| anyhow::anyhow!("invalid control"))?;
        match &msg {
            Self::Register {
                slot,
                secret,
                route,
            } => {
                decode::<16>(slot)?;
                decode::<32>(secret)?;
                decode::<24>(route)?;
            }
            Self::Registered { epoch } => {
                decode::<16>(epoch)?;
            }
            Self::Connect { route, .. } => {
                decode::<24>(route)?;
            }
            Self::Incoming { id, ticket, .. } | Self::Accept { id, ticket } => {
                decode::<16>(id)?;
                decode::<32>(ticket)?;
            }
            Self::Ready { id, .. } => {
                decode::<16>(id)?;
            }
        }
        Ok(msg)
    }
}
