//! HTTPS requests to endpoints chosen by external parties.

use reqwest::{Client, Url};
use std::{
    net::{IpAddr, SocketAddr},
    time::Duration,
};

fn public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, c, _] = ip.octets();
            !(a == 0
                || a == 10
                || a == 127
                || a >= 224
                || (a == 100 && (64..=127).contains(&b))
                || (a == 169 && b == 254)
                || (a == 172 && (16..=31).contains(&b))
                || (a == 192 && (b == 168 || (b == 0 && (c == 0 || c == 2))))
                || (a == 192 && b == 88 && c == 99)
                || (a == 198 && (b == 18 || b == 19 || (b == 51 && c == 100)))
                || (a == 203 && b == 0 && c == 113))
        }
        IpAddr::V6(ip) => {
            // Only globally routed unicast; mapped IPv4 and local ranges are excluded.
            let s = ip.segments();
            (s[0] & 0xe000) == 0x2000
                && !(s[0] == 0x2001 && (s[1] <= 0x01ff || s[1] == 0x0db8))
                && s[0] != 0x2002
                && !(s[0] == 0x3fff && s[1] <= 0x0fff)
        }
    }
}

pub async fn client_for(url: &str) -> Result<(Client, Url), String> {
    let url = Url::parse(url).map_err(|_| "Invalid HTTPS URL")?;
    if url.scheme() != "https"
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err("Invalid HTTPS URL".into());
    }
    let host = url.host_str().ok_or("Missing URL host")?;
    let host = host.trim_matches(['[', ']']);
    let lower = host.trim_end_matches('.').to_ascii_lowercase();
    if lower == "localhost"
        || lower.ends_with(".localhost")
        || lower.ends_with(".local")
        || lower.ends_with(".internal")
    {
        return Err("Endpoint host is not public".into());
    }
    let port = url.port_or_known_default().ok_or("Missing URL port")?;
    let addresses: Vec<SocketAddr> = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::net::lookup_host((host, port)),
    )
    .await
    .map_err(|_| "Endpoint DNS lookup timed out")?
    .map_err(|_| "Endpoint DNS lookup failed")?
    .collect();
    if addresses.is_empty() || addresses.iter().any(|a| !public_ip(a.ip())) {
        return Err("Endpoint has a non-public address".into());
    }
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(10))
        .resolve_to_addrs(host, &addresses)
        .build()
        .map_err(|_| "Failed to create HTTP client")?;
    Ok((client, url))
}

pub async fn json_response(mut response: reqwest::Response) -> Result<serde_json::Value, String> {
    if !response.status().is_success() {
        return Err(format!("Endpoint returned {}", response.status()));
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|_| "Failed to read endpoint response")?
    {
        if bytes.len() + chunk.len() > 1024 * 1024 {
            return Err("Endpoint response is too large".into());
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| "Invalid JSON response".into())
}

pub async fn get_json(url: &str) -> Result<serde_json::Value, String> {
    let (client, url) = client_for(url).await?;
    let response = client
        .get(url)
        .header("Accept", "application/json")
        .send()
        .await
        .map_err(|_| "Endpoint request failed")?;
    json_response(response).await
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rejects_non_public_addresses() {
        for value in [
            "127.0.0.1",
            "10.1.2.3",
            "100.64.1.1",
            "169.254.169.254",
            "::1",
            "fc00::1",
            "::ffff:127.0.0.1",
            "2001:0:1234::1",
            "2001:db8::1",
            "2002:7f00:1::1",
            "3fff::1",
            "192.88.99.1",
        ] {
            assert!(!public_ip(value.parse().unwrap()), "{value}");
        }
        assert!(public_ip("8.8.8.8".parse().unwrap()));
        assert!(public_ip("2606:4700:4700::1111".parse().unwrap()));
    }
}
