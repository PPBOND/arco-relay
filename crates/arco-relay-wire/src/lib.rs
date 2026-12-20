#![forbid(unsafe_code)]

use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD as B64};

pub const PROTOCOL: &str = "arco.relay.v3";
pub const REGISTER_PATH: &str = "/v3/control";
pub const CONNECT_PATH: &str = "/v3/connect";
pub const ACCEPT_PATH: &str = "/v3/accept";
/// A full 16 KiB payload, a size prefix on the first multi-part record and the AEAD tag.
pub const PAYLOAD: usize = 16 * 1024;
pub const FRAME: usize = PAYLOAD + 4 + 16;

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
    Ok(encode(random_bytes::<N>()?))
}
pub fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|_| anyhow::anyhow!("entropy unavailable"))?;
    Ok(bytes)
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

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Purpose {
    Pair = 1,
    Rpc = 2,
}

impl Purpose {
    fn parse(value: u8) -> Result<Self> {
        match value {
            1 => Ok(Self::Pair),
            2 => Ok(Self::Rpc),
            _ => anyhow::bail!("invalid purpose"),
        }
    }
}

/// One WebSocket binary message per control. Owned fields survive async handoff.
#[derive(PartialEq, Eq)]
pub enum Control {
    Register {
        slot: [u8; 16],
        secret: [u8; 32],
        route: [u8; 24],
    },
    Registered,
    Connect {
        route: [u8; 24],
        purpose: Purpose,
    },
    Incoming {
        id: [u8; 16],
        ticket: [u8; 32],
        purpose: Purpose,
    },
    Accept {
        id: [u8; 16],
        ticket: [u8; 32],
    },
    Ready {
        id: [u8; 16],
        purpose: Purpose,
    },
}
impl Control {
    pub fn encode(&self) -> Vec<u8> {
        match self {
            Self::Register {
                slot,
                secret,
                route,
            } => [&[1][..], slot, secret, route].concat(),
            Self::Registered => vec![2],
            Self::Connect { route, purpose } => [&[3, *purpose as u8][..], route].concat(),
            Self::Incoming {
                id,
                ticket,
                purpose,
            } => [&[4, *purpose as u8][..], id, ticket].concat(),
            Self::Accept { id, ticket } => [&[5][..], id, ticket].concat(),
            Self::Ready { id, purpose } => [&[6, *purpose as u8][..], id].concat(),
        }
    }

    pub fn parse(frame: &[u8]) -> Result<Self> {
        Ok(match frame {
            [1, fields @ ..] if fields.len() == 72 => Self::Register {
                slot: fields[..16].try_into()?,
                secret: fields[16..48].try_into()?,
                route: fields[48..].try_into()?,
            },
            [2] => Self::Registered,
            [3, purpose, route @ ..] => Self::Connect {
                purpose: Purpose::parse(*purpose)?,
                route: route.try_into()?,
            },
            [4, purpose, fields @ ..] if fields.len() == 48 => Self::Incoming {
                purpose: Purpose::parse(*purpose)?,
                id: fields[..16].try_into()?,
                ticket: fields[16..].try_into()?,
            },
            [5, fields @ ..] if fields.len() == 48 => Self::Accept {
                id: fields[..16].try_into()?,
                ticket: fields[16..].try_into()?,
            },
            [6, purpose, id @ ..] => Self::Ready {
                purpose: Purpose::parse(*purpose)?,
                id: id.try_into()?,
            },
            _ => anyhow::bail!("invalid relay control"),
        })
    }
}

#[test]
fn exact_v3_controls() -> Result<()> {
    use Control::*;
    use Purpose::*;
    let (slot, secret, route, id, ticket) = ([8; 16], [9; 32], [10; 24], [11; 16], [12; 32]);
    for (control, tag, size) in [
        (
            Register {
                slot,
                secret,
                route,
            },
            1,
            73,
        ),
        (Registered, 2, 1),
        (
            Connect {
                route,
                purpose: Rpc,
            },
            3,
            26,
        ),
        (
            Incoming {
                id,
                ticket,
                purpose: Pair,
            },
            4,
            50,
        ),
        (Accept { id, ticket }, 5, 49),
        (Ready { id, purpose: Rpc }, 6, 18),
    ] {
        let mut bytes = control.encode();
        assert_eq!((bytes[0], bytes.len()), (tag, size));
        assert!(Control::parse(&bytes)? == control);
        for n in 0..size {
            assert!(Control::parse(&bytes[..n]).is_err());
        }
        if matches!(tag, 3 | 4 | 6) {
            assert_eq!(bytes[1], if tag == 4 { 1 } else { 2 });
            for invalid in [0, 3, 255] {
                bytes[1] = invalid;
                assert!(Control::parse(&bytes).is_err());
            }
            bytes[1] = 1;
        }
        bytes.push(0);
        assert!(Control::parse(&bytes).is_err());
        bytes.pop();
        bytes[0] = 255;
        assert!(Control::parse(&bytes).is_err());
    }
    assert!(Control::parse(br#"{"type":"connect"}"#).is_err());
    Ok(())
}
