//! Pure-Rust userspace TLS ClientHello splitting SOCKS5 proxy (RFC 1928).
//!
//! Runs completely in userspace on `127.0.0.1` — NO Administrator privileges, NO WinDivert kernel
//! driver, and 100% safe for competitive game anti-cheats (Vanguard, FACEIT, EAC, BattlEye).
//!
//! Only processes explicitly pointed at this loopback SOCKS5 address (our own `yt-dlp`, `mpv`,
//! and diagnostic probe) pass through it; games, OBS, and Twitch stay completely untouched.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Semaphore};
use tracing::{debug, info, warn};

const SOCKS5_VERSION: u8 = 0x05;
const AUTH_NONE: u8 = 0x00;
const CMD_CONNECT: u8 = 0x01;
const ATYP_IPV4: u8 = 0x01;
const ATYP_DOMAIN: u8 = 0x03;
const ATYP_IPV6: u8 = 0x04;
const MAX_CONCURRENT_CONNS: usize = 64;
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

fn is_allowed_target_port(port: u16) -> bool {
    port == 80 || port == 443
}

fn is_public_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let oct = v4.octets();
            let is_cgnat = oct[0] == 100 && (64..=127).contains(&oct[1]);
            !v4.is_loopback()
                && !v4.is_private()
                && !v4.is_link_local()
                && !v4.is_unspecified()
                && !v4.is_multicast()
                && !v4.is_broadcast()
                && !v4.is_documentation()
                && !is_cgnat
        }
        IpAddr::V6(v6) => {
            if let Some(v4) = v6.to_ipv4_mapped() {
                return is_public_ip(IpAddr::V4(v4));
            }
            let seg0 = v6.segments()[0];
            let is_unique_local = (seg0 & 0xfe00) == 0xfc00;
            let is_link_local = (seg0 & 0xffc0) == 0xfe80;
            !v6.is_loopback()
                && !v6.is_unspecified()
                && !v6.is_multicast()
                && !is_unique_local
                && !is_link_local
        }
    }
}

/// Running instance of the local Userspace TLS-Split SOCKS5 / HTTP CONNECT proxy.
pub struct TlsSplitProxy {
    addr: SocketAddr,
    stop_tx: Option<oneshot::Sender<()>>,
}

impl TlsSplitProxy {
    /// Start the proxy on `127.0.0.1:port` (pass `0` for an OS-assigned free port).
    /// Restricts outbound connections to public IPs on ports 80/443.
    pub async fn start(port: u16, force_ipv4: bool) -> std::io::Result<Self> {
        Self::start_inner(port, force_ipv4, false).await
    }

    #[cfg(test)]
    async fn start_for_tests(port: u16, force_ipv4: bool) -> std::io::Result<Self> {
        Self::start_inner(port, force_ipv4, true).await
    }

    async fn start_inner(
        port: u16,
        force_ipv4: bool,
        allow_local_targets: bool,
    ) -> std::io::Result<Self> {
        let listener = TcpListener::bind(("127.0.0.1", port)).await?;
        let addr = listener.local_addr()?;
        let (stop_tx, mut stop_rx) = oneshot::channel();
        let conn_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_CONNS));

        info!("Userspace TLS-Split SOCKS5 прокси запущен на socks5h://{addr}");

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => {
                        info!("Userspace TLS-Split SOCKS5 прокси остановлен ({addr})");
                        break;
                    }
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, peer)) => {
                                let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                                    debug!("TLS-Split connection limit reached; dropping {peer}");
                                    continue;
                                };
                                tokio::spawn(async move {
                                    let _permit = permit;
                                    if let Err(err) = handle_client(stream, force_ipv4, allow_local_targets).await {
                                        debug!("TLS-Split SOCKS5 session ({peer}) ended: {err}");
                                    }
                                });
                            }
                            Err(err) => {
                                warn!("TLS-Split accept error: {err}");
                            }
                        }
                    }
                }
            }
        });

        Ok(Self {
            addr,
            stop_tx: Some(stop_tx),
        })
    }

    #[allow(dead_code)]
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// SOCKS5h URL (DNS resolved on proxy side so IPv4 preference & SNI stay consistent).
    pub fn socks5h_url(&self) -> String {
        format!("socks5h://{}", self.addr)
    }

    /// HTTP CONNECT proxy URL (natively supported by `mpv --http-proxy`, `yt-dlp`, and `reqwest`).
    pub fn http_proxy_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn stop(mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
    }
}

impl Drop for TlsSplitProxy {
    fn drop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
    }
}

async fn handle_client(
    mut client: TcpStream,
    force_ipv4: bool,
    allow_local_targets: bool,
) -> std::io::Result<()> {
    let _ = client.set_nodelay(true);

    let mut upstream = match tokio::time::timeout(
        HANDSHAKE_TIMEOUT,
        negotiate_upstream(&mut client, force_ipv4, allow_local_targets),
    )
    .await
    {
        Ok(res) => res?,
        Err(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "proxy handshake timeout",
            ));
        }
    };

    let _ = upstream.set_nodelay(true);

    // 3. Intercept the very first outbound chunk: if it's a TLS ClientHello, split it across
    //    two separate TCP segments right inside the SNI hostname (or offset 2 as fallback).
    let mut first_buf = vec![0u8; 4096];
    let n = tokio::time::timeout(Duration::from_secs(10), client.read(&mut first_buf))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "initial read timeout"))??;
    if n == 0 {
        return Ok(());
    }
    let first = &first_buf[..n];

    if let Some(split_at) = compute_tls_split_offset(first) {
        let (part1, part2) = first.split_at(split_at);
        upstream.write_all(part1).await?;
        upstream.flush().await?;
        // Tiny yield encourages the OS TCP stack to push part1 and part2 as distinct segments.
        tokio::time::sleep(Duration::from_millis(2)).await;
        upstream.write_all(part2).await?;
        upstream.flush().await?;
    } else {
        upstream.write_all(first).await?;
        upstream.flush().await?;
    }

    // 4. Full-speed zero-overhead bidirectional relay for the rest of the connection.
    let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
    Ok(())
}

enum TargetAddr {
    Ip(SocketAddr),
    Domain(String, u16),
}

async fn negotiate_upstream(
    client: &mut TcpStream,
    force_ipv4: bool,
    allow_local_targets: bool,
) -> std::io::Result<TcpStream> {
    let mut first_byte = [0u8; 1];
    client.read_exact(&mut first_byte).await?;

    if first_byte[0] == SOCKS5_VERSION {
        // 1. SOCKS5 Greeting: [VER(already read), NMETHODS, METHODS...]
        let mut nmethods_buf = [0u8; 1];
        client.read_exact(&mut nmethods_buf).await?;
        let mut methods = vec![0u8; nmethods_buf[0] as usize];
        client.read_exact(&mut methods).await?;

        if !methods.contains(&AUTH_NONE) {
            client.write_all(&[SOCKS5_VERSION, 0xFF]).await?;
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "no acceptable SOCKS5 auth method",
            ));
        }
        client.write_all(&[SOCKS5_VERSION, AUTH_NONE]).await?;

        // 2. SOCKS5 Request: [VER, CMD, RSV, ATYP, DST.ADDR, DST.PORT]
        let mut req = [0u8; 4];
        client.read_exact(&mut req).await?;
        if req[0] != SOCKS5_VERSION || req[1] != CMD_CONNECT {
            send_socks_reply(client, 0x07).await?;
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "only SOCKS5 CONNECT is supported",
            ));
        }

        let target = match req[3] {
            ATYP_IPV4 => {
                let mut octets = [0u8; 4];
                client.read_exact(&mut octets).await?;
                let port = read_port(client).await?;
                TargetAddr::Ip(SocketAddr::from((Ipv4Addr::from(octets), port)))
            }
            ATYP_DOMAIN => {
                let mut len_buf = [0u8; 1];
                client.read_exact(&mut len_buf).await?;
                let mut domain_buf = vec![0u8; len_buf[0] as usize];
                client.read_exact(&mut domain_buf).await?;
                let domain = String::from_utf8(domain_buf).map_err(|_| {
                    std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid domain UTF-8")
                })?;
                let port = read_port(client).await?;
                TargetAddr::Domain(domain, port)
            }
            ATYP_IPV6 => {
                let mut octets = [0u8; 16];
                client.read_exact(&mut octets).await?;
                let port = read_port(client).await?;
                TargetAddr::Ip(SocketAddr::from((Ipv6Addr::from(octets), port)))
            }
            _ => {
                send_socks_reply(client, 0x08).await?;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "unsupported ATYP",
                ));
            }
        };

        let upstream = match connect_upstream(&target, force_ipv4, allow_local_targets).await {
            Ok(stream) => stream,
            Err(err) => {
                let code = if err.kind() == std::io::ErrorKind::PermissionDenied {
                    0x02
                } else {
                    0x05
                };
                let _ = send_socks_reply(client, code).await;
                return Err(err);
            }
        };
        send_socks_reply(client, 0x00).await?;
        Ok(upstream)
    } else if first_byte[0] == b'C' {
        // HTTP CONNECT proxy tunnel: "CONNECT host:port HTTP/1.1\r\n...\r\n\r\n"
        let mut req_buf = vec![b'C'];
        let mut byte = [0u8; 1];
        while req_buf.len() < 8192 {
            client.read_exact(&mut byte).await?;
            req_buf.push(byte[0]);
            if req_buf.ends_with(b"\r\n\r\n") {
                break;
            }
        }
        if !req_buf.ends_with(b"\r\n\r\n") {
            let _ = client
                .write_all(b"HTTP/1.1 431 Request Header Fields Too Large\r\n\r\n")
                .await;
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "HTTP CONNECT headers too large",
            ));
        }

        let req_str = std::str::from_utf8(&req_buf).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid HTTP CONNECT UTF-8")
        })?;
        let first_line = req_str.lines().next().unwrap_or("");
        let mut parts = first_line.split_whitespace();
        let method = parts.next().unwrap_or("");
        let authority = parts.next().unwrap_or("");
        if method != "CONNECT" || authority.is_empty() {
            let _ = client
                .write_all(b"HTTP/1.1 405 Method Not Allowed\r\n\r\n")
                .await;
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "only HTTP CONNECT is supported",
            ));
        }

        let target = parse_connect_authority(authority)?;
        let upstream = match connect_upstream(&target, force_ipv4, allow_local_targets).await {
            Ok(stream) => stream,
            Err(err) => {
                let status_line = if err.kind() == std::io::ErrorKind::PermissionDenied {
                    b"HTTP/1.1 403 Forbidden\r\n\r\n".as_slice()
                } else {
                    b"HTTP/1.1 502 Bad Gateway\r\n\r\n".as_slice()
                };
                let _ = client.write_all(status_line).await;
                return Err(err);
            }
        };
        client
            .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            .await?;
        Ok(upstream)
    } else {
        Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "unsupported proxy protocol",
        ))
    }
}

fn parse_connect_authority(authority: &str) -> std::io::Result<TargetAddr> {
    if let Ok(addr) = authority.parse::<SocketAddr>() {
        return Ok(TargetAddr::Ip(addr));
    }
    let (host, port_str) = authority.rsplit_once(':').ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "missing port in CONNECT")
    })?;
    let port: u16 = port_str.parse().map_err(|_| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid port in CONNECT")
    })?;
    let clean_host = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = clean_host.parse::<std::net::IpAddr>() {
        Ok(TargetAddr::Ip(SocketAddr::new(ip, port)))
    } else {
        Ok(TargetAddr::Domain(clean_host.to_string(), port))
    }
}

async fn connect_upstream(
    target: &TargetAddr,
    force_ipv4: bool,
    allow_local_targets: bool,
) -> std::io::Result<TcpStream> {
    let connect_timeout = Duration::from_secs(6);
    match target {
        TargetAddr::Ip(addr) => {
            if !allow_local_targets
                && (!is_allowed_target_port(addr.port()) || !is_public_ip(addr.ip()))
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "target IP or port blocked by proxy policy",
                ));
            }
            tokio::time::timeout(connect_timeout, TcpStream::connect(*addr))
                .await
                .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "connect timeout"))?
        }
        TargetAddr::Domain(host, port) => {
            if !allow_local_targets && !is_allowed_target_port(*port) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "target port blocked by proxy policy",
                ));
            }
            let addrs: Vec<SocketAddr> =
                tokio::net::lookup_host((host.as_str(), *port)).await?.collect();
            let ordered: Vec<SocketAddr> = if force_ipv4 {
                let mut v4: Vec<SocketAddr> = addrs.iter().copied().filter(|a| a.is_ipv4()).collect();
                if v4.is_empty() {
                    addrs
                } else {
                    v4.extend(addrs.into_iter().filter(|a| a.is_ipv6()));
                    v4
                }
            } else {
                addrs
            };

            let filtered: Vec<SocketAddr> = if allow_local_targets {
                ordered
            } else {
                ordered
                    .into_iter()
                    .filter(|a| is_public_ip(a.ip()))
                    .collect()
            };
            if filtered.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "no allowed public target addresses",
                ));
            }

            let mut last_err = None;
            for addr in filtered {
                match tokio::time::timeout(connect_timeout, TcpStream::connect(addr)).await {
                    Ok(Ok(stream)) => return Ok(stream),
                    Ok(Err(e)) => last_err = Some(e),
                    Err(_) => {
                        last_err = Some(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "connect timeout",
                        ));
                    }
                }
            }
            Err(last_err.unwrap_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::AddrNotAvailable, "no resolved addresses")
            }))
        }
    }
}

async fn read_port(stream: &mut TcpStream) -> std::io::Result<u16> {
    let mut port_buf = [0u8; 2];
    stream.read_exact(&mut port_buf).await?;
    Ok(u16::from_be_bytes(port_buf))
}

async fn send_socks_reply(stream: &mut TcpStream, reply_code: u8) -> std::io::Result<()> {
    let resp = [
        SOCKS5_VERSION,
        reply_code,
        0x00,
        ATYP_IPV4,
        0,
        0,
        0,
        0,
        0,
        0,
    ];
    stream.write_all(&resp).await?;
    stream.flush().await
}

/// If `data` looks like a TLS Handshake ClientHello record (`0x16 0x03 ..`), compute a safe split
/// offset — ideally right in the middle of the SNI hostname, or byte offset `2` as fallback.
pub fn compute_tls_split_offset(data: &[u8]) -> Option<usize> {
    // TLS record header (5 bytes): ContentType=22 (Handshake), Version=0x03xx, Length
    if data.len() < 10 || data[0] != 0x16 || data[1] != 0x03 {
        return None;
    }
    // Handshake type 0x01 = ClientHello
    if data[5] != 0x01 {
        return None;
    }

    if let Some((sni_start, sni_len)) = find_sni_hostname_range(data)
        && sni_len >= 2
    {
        let mid = sni_start + sni_len / 2;
        if mid > 0 && mid < data.len() {
            return Some(mid);
        }
    }

    // Fallback: split inside TLS record header / early bytes
    Some(2)
}

/// Walk a TLS ClientHello to find the `(offset, len)` of the SNI `host_name` bytes.
fn find_sni_hostname_range(data: &[u8]) -> Option<(usize, usize)> {
    // Record header (5) + Handshake header (4) + ClientVersion (2) + Random (32) = 43
    let mut pos = 5 + 4 + 2 + 32;
    if pos >= data.len() {
        return None;
    }

    // Session ID
    let session_id_len = *data.get(pos)? as usize;
    pos += 1 + session_id_len;

    // Cipher Suites
    let cs_len = u16::from_be_bytes([*data.get(pos)?, *data.get(pos + 1)?]) as usize;
    pos += 2 + cs_len;

    // Compression Methods
    let comp_len = *data.get(pos)? as usize;
    pos += 1 + comp_len;

    // Extensions total length
    let ext_total = u16::from_be_bytes([*data.get(pos)?, *data.get(pos + 1)?]) as usize;
    pos += 2;
    let ext_end = (pos + ext_total).min(data.len());

    while pos + 4 <= ext_end {
        let ext_type = u16::from_be_bytes([data[pos], data[pos + 1]]);
        let ext_len = u16::from_be_bytes([data[pos + 2], data[pos + 3]]) as usize;
        pos += 4;
        if pos + ext_len > ext_end {
            break;
        }
        // Extension 0x0000 = server_name (SNI)
        if ext_type == 0x0000 && ext_len >= 5 {
            // server_name_list_length (2) + name_type (1, 0x00=host_name) + host_name_length (2)
            let name_type = data[pos + 2];
            let name_len = u16::from_be_bytes([data[pos + 3], data[pos + 4]]) as usize;
            let name_start = pos + 5;
            if name_type == 0x00 && name_start + name_len <= pos + ext_len {
                return Some((name_start, name_len));
            }
        }
        pos += ext_len;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_synthetic_client_hello(hostname: &str) -> Vec<u8> {
        let name = hostname.as_bytes();
        // SNI extension payload: list_len(2) + type(1) + name_len(2) + name
        let mut sni_payload = Vec::new();
        sni_payload.extend_from_slice(&((name.len() + 3) as u16).to_be_bytes());
        sni_payload.push(0x00);
        sni_payload.extend_from_slice(&(name.len() as u16).to_be_bytes());
        sni_payload.extend_from_slice(name);

        // Extensions block
        let mut exts = Vec::new();
        exts.extend_from_slice(&0x0000u16.to_be_bytes());
        exts.extend_from_slice(&(sni_payload.len() as u16).to_be_bytes());
        exts.extend_from_slice(&sni_payload);

        // ClientHello body
        let mut body = Vec::new();
        body.extend_from_slice(&[0x03, 0x03]); // TLS 1.2
        body.extend_from_slice(&[0xAB; 32]); // Random
        body.push(0x00); // Session ID len = 0
        body.extend_from_slice(&2u16.to_be_bytes()); // Cipher suites len = 2
        body.extend_from_slice(&[0x13, 0x01]); // TLS_AES_128_GCM_SHA256
        body.push(0x01); // Compression len = 1
        body.push(0x00); // null compression
        body.extend_from_slice(&(exts.len() as u16).to_be_bytes());
        body.extend_from_slice(&exts);

        // Handshake header
        let mut handshake = Vec::new();
        handshake.push(0x01); // ClientHello
        let hs_len = body.len() as u32;
        handshake.extend_from_slice(&[
            ((hs_len >> 16) & 0xFF) as u8,
            ((hs_len >> 8) & 0xFF) as u8,
            (hs_len & 0xFF) as u8,
        ]);
        handshake.extend_from_slice(&body);

        // TLS record header
        let mut record = Vec::new();
        record.push(0x16); // Handshake
        record.extend_from_slice(&[0x03, 0x01]);
        record.extend_from_slice(&(handshake.len() as u16).to_be_bytes());
        record.extend_from_slice(&handshake);
        record
    }

    #[test]
    fn finds_split_offset_inside_sni_hostname() {
        let hello = build_synthetic_client_hello("www.youtube.com");
        let split = compute_tls_split_offset(&hello).expect("must detect TLS ClientHello");
        let (left, right) = hello.split_at(split);
        assert!(left.ends_with(b"www.you"));
        assert!(right.starts_with(b"tube.com"));
    }

    #[test]
    fn non_tls_traffic_is_not_split() {
        assert_eq!(compute_tls_split_offset(b"GET / HTTP/1.1\r\n"), None);
    }

    #[tokio::test]
    async fn socks5_proxy_splits_client_hello_and_relays_intact() {
        // 1. Start mock upstream echo server
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();

        let hello = build_synthetic_client_hello("www.youtube.com");
        let expected_len = hello.len();

        let server_task = tokio::spawn(async move {
            let (mut sock, _) = upstream_listener.accept().await.unwrap();
            let mut received = vec![0u8; expected_len];
            sock.read_exact(&mut received).await.unwrap();
            sock.write_all(b"OK_ECHO").await.unwrap();
            received
        });

        // 2. Start our Userspace TLS-Split SOCKS5 proxy on an ephemeral port (local test target allowed)
        let proxy = TlsSplitProxy::start_for_tests(0, true).await.unwrap();

        // 3. Connect client via SOCKS5 to upstream_addr
        let mut client = TcpStream::connect(proxy.addr()).await.unwrap();
        client.write_all(&[0x05, 0x01, 0x00]).await.unwrap();
        let mut greeting_resp = [0u8; 2];
        client.read_exact(&mut greeting_resp).await.unwrap();
        assert_eq!(greeting_resp, [0x05, 0x00]);

        let port_bytes = upstream_addr.port().to_be_bytes();
        client
            .write_all(&[
                0x05, 0x01, 0x00, 0x01, 127, 0, 0, 1, port_bytes[0], port_bytes[1],
            ])
            .await
            .unwrap();
        let mut connect_resp = [0u8; 10];
        client.read_exact(&mut connect_resp).await.unwrap();
        assert_eq!(connect_resp[1], 0x00);

        // Send synthetic TLS ClientHello through the proxy
        client.write_all(&hello).await.unwrap();
        let mut reply = [0u8; 7];
        client.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"OK_ECHO");

        let received = server_task.await.unwrap();
        assert_eq!(received, hello);
        proxy.stop();
    }

    #[tokio::test]
    async fn http_connect_proxy_splits_client_hello_and_relays_intact() {
        let upstream_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();

        let hello = build_synthetic_client_hello("www.youtube.com");
        let expected_len = hello.len();

        let server_task = tokio::spawn(async move {
            let (mut sock, _) = upstream_listener.accept().await.unwrap();
            let mut received = vec![0u8; expected_len];
            sock.read_exact(&mut received).await.unwrap();
            sock.write_all(b"OK_HTTP").await.unwrap();
            received
        });

        let proxy = TlsSplitProxy::start_for_tests(0, true).await.unwrap();
        assert!(proxy.http_proxy_url().starts_with("http://127.0.0.1:"));

        let mut client = TcpStream::connect(proxy.addr()).await.unwrap();
        let connect_req = format!(
            "CONNECT {upstream_addr} HTTP/1.1\r\nHost: {upstream_addr}\r\n\r\n"
        );
        client.write_all(connect_req.as_bytes()).await.unwrap();

        let mut resp_buf = Vec::new();
        let mut b = [0u8; 1];
        while !resp_buf.ends_with(b"\r\n\r\n") {
            client.read_exact(&mut b).await.unwrap();
            resp_buf.push(b[0]);
        }
        let resp_str = std::str::from_utf8(&resp_buf).unwrap();
        assert!(resp_str.starts_with("HTTP/1.1 200"));

        client.write_all(&hello).await.unwrap();
        let mut reply = [0u8; 7];
        client.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"OK_HTTP");

        let received = server_task.await.unwrap();
        assert_eq!(received, hello);
        proxy.stop();
    }

    #[tokio::test]
    async fn production_proxy_blocks_loopback_private_and_non_web_ports() {
        let proxy = TlsSplitProxy::start(0, true).await.unwrap();

        for target in ["127.0.0.1:4455", "192.168.1.1:443", "example.com:22"] {
            let mut client = TcpStream::connect(proxy.addr()).await.unwrap();
            let req = format!("CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n");
            client.write_all(req.as_bytes()).await.unwrap();
            let mut resp = Vec::new();
            let mut b = [0u8; 1];
            while !resp.ends_with(b"\r\n\r\n") && resp.len() < 512 {
                if client.read_exact(&mut b).await.is_err() {
                    break;
                }
                resp.push(b[0]);
            }
            let text = std::str::from_utf8(&resp).unwrap_or("");
            assert!(
                text.starts_with("HTTP/1.1 403"),
                "expected 403 for {target}, got: {text:?}"
            );
        }

        assert!(is_public_ip("142.250.74.110".parse().unwrap()));
        assert!(!is_public_ip("127.0.0.1".parse().unwrap()));
        assert!(!is_public_ip("100.64.0.1".parse().unwrap()));
        assert!(!is_public_ip("192.168.0.10".parse().unwrap()));
        assert!(!is_public_ip("fc00::1".parse().unwrap()));
        assert!(!is_public_ip("::1".parse().unwrap()));
        proxy.stop();
    }
}
