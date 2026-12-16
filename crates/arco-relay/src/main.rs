#![forbid(unsafe_code)]
use anyhow::{Context, Result, ensure};
use arco_relay::{Config, serve};
use arco_relay_wire::{decode, encode, random};
use sha2::{Digest, Sha256};
use std::io::IsTerminal;
use tokio_util::sync::CancellationToken;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let path = args.next().context("expected config path")?;
    if path == "generate-key" {
        ensure!(args.next().is_none(), "usage: arco-relay generate-key");
        let (line, key) = generate_key(std::io::stdout().is_terminal())?;
        println!("Relay server — add this line to hosts.toml:\n{line}");
        println!(
            "Private access key — paste only this key into Arco Settings → Remote access:\n{key}"
        );
        return Ok(());
    }
    if path == "generate-slot" {
        ensure!(std::io::stdout().is_terminal(), "use a private terminal");
        return generate_slot(&args.collect::<Vec<_>>());
    }
    let config = Config::parse(&std::fs::read_to_string(path)?)?;
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let stop = CancellationToken::new();
    let task = serve(listener, config, stop.clone());
    tokio::pin!(task);
    tokio::select! {
        result=&mut task=>return result,
        signal=shutdown()=>signal?,
    }
    stop.cancel();
    task.await
}

fn generate_key(terminal: bool) -> Result<(String, String)> {
    ensure!(terminal, "use a private terminal");
    let slot = random::<16>()?;
    let secret = random::<32>()?;
    let hash = encode(Sha256::digest(decode::<32>(&secret)?));
    let key = arco_relay_wire::encode_access_key(&slot, &secret).context("invalid access key")?;
    Ok((format!(r#"{slot} = "{hash}""#), key))
}

const USAGE: &str = "usage: arco-relay generate-slot [--origin https://relay.example.org]";

fn generate_slot(args: &[std::ffi::OsString]) -> Result<()> {
    let origin = match args {
        [] => None,
        [flag, value] if flag == "--origin" => Some(value.to_str().context(USAGE)?),
        _ => anyhow::bail!(USAGE),
    };
    let slot = random::<16>()?;
    let secret = random::<32>()?;
    let hash = encode(Sha256::digest(decode::<32>(&secret)?));
    if let Some(origin) = origin {
        let private = host_json(origin, &slot, &secret)?;
        println!("Relay server — add this line to hosts.toml:");
        println!("{slot} = \"{hash}\"");
        println!("Private host setup — paste only the JSON line in Arco Settings → Remote access:");
        println!("{private}");
    } else {
        println!("Private host fields: slot={slot} secret={secret}");
        println!("Verifier file line: {slot} = \"{hash}\"");
    }
    Ok(())
}

fn host_json(origin: &str, slot: &str, secret: &str) -> Result<String> {
    let url = url::Url::parse(origin).map_err(|_| anyhow::anyhow!(USAGE))?;
    let canonical = url.origin().ascii_serialization();
    let without_slash = origin.strip_suffix('/').unwrap_or(origin);
    let cleaned = without_slash.strip_suffix(":443").unwrap_or(without_slash);
    ensure!(
        url.scheme() == "https" && canonical.eq_ignore_ascii_case(cleaned),
        "use an HTTPS origin without credentials, path, query or fragment"
    );
    Ok(serde_json::json!({
        "profileId": format!("host-{}", slot.get(..12).context("invalid slot")?),
        "origin": canonical,
        "slot": slot,
        "secret": secret,
    })
    .to_string())
}

async fn shutdown() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        tokio::select! {_=term.recv()=>(),result=tokio::signal::ctrl_c()=>result?,}
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_key_matches_server_verifier_and_requires_terminal() -> Result<()> {
        assert!(generate_key(false).is_err());
        let (line, key) = generate_key(true)?;
        let (slot, secret) = arco_relay_wire::decode_access_key(&key).unwrap();
        let expected = encode(Sha256::digest(decode::<32>(secret)?));
        assert_eq!(line, format!(r#"{slot} = "{expected}""#));
        assert!(!line.contains(secret));
        assert_ne!(generate_key(true)?.1, key);
        Ok(())
    }

    #[test]
    fn host_setup_is_one_line_and_rejects_non_origins() {
        let origin = "https://relay.example.org:8443";
        let slot = "AAAAAAAAAAAAAAAAAAAAAA";
        let line = host_json(origin, slot, "synthetic").unwrap();
        assert_eq!(line.lines().count(), 1);
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["profileId"], "host-AAAAAAAAAAAA");
        assert_eq!(value["origin"], origin);
        assert_eq!(value["slot"], slot);
        assert_eq!(value["secret"], "synthetic");
        for allowed in [
            "https://Relay.Example.org",
            "https://relay.example.org:443",
            "https://RELAY.example.org:443/",
        ] {
            let line = host_json(allowed, slot, "synthetic").unwrap();
            let value: serde_json::Value = serde_json::from_str(&line).unwrap();
            assert_eq!(value["origin"], "https://relay.example.org");
        }
        for bad in [
            "http://a",
            "https://a//",
            "https://a\\",
            " https://a",
            "https://a\t",
            "https://@a",
            "https://a/foo/..",
            "https://a?x",
            "https://a#x",
            "https://user:password@a",
        ] {
            assert!(host_json(bad, slot, "synthetic").is_err());
        }
    }
}
