#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![doc = include_str!("../README.md")]

use std::io::{Error, ErrorKind, Result};
use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::{TcpStream, ToSocketAddrs};
use tokio::time;

/// Happy Eyeballs connection delay (RFC 8305).
const DELAY: Duration = Duration::from_millis(250);

/// Connect to a host using the Happy Eyeballs algorithm (RFC 8305).
///
/// When DNS returns both IPv6 and IPv4 addresses, tries the preferred family
/// first and starts the other family after a 250ms delay if the first hasn't
/// connected yet. Uses whichever connection succeeds first.
pub async fn connect<T>(host: T) -> Result<TcpStream>
where
    T: ToSocketAddrs,
{
    let addrs: Vec<SocketAddr> = tokio::net::lookup_host(host).await?.collect();

    if addrs.is_empty() {
        return Err(Error::new(
            ErrorKind::AddrNotAvailable,
            "DNS resolution returned no addresses",
        ));
    }

    // Separate into IPv6 and IPv4, preserving order within each group
    let mut ipv6: Vec<SocketAddr> = Vec::new();
    let mut ipv4: Vec<SocketAddr> = Vec::new();
    for addr in addrs {
        if addr.is_ipv6() {
            ipv6.push(addr);
        } else {
            ipv4.push(addr);
        }
    }

    // If only one family, try addresses sequentially
    if ipv4.is_empty() {
        return try_addrs_sequential(&ipv6).await;
    }
    if ipv6.is_empty() {
        return try_addrs_sequential(&ipv4).await;
    }

    // Both families available: Happy Eyeballs
    // Try first IPv6 address, after delay start first IPv4 in parallel
    let ipv6_first: SocketAddr = ipv6[0];
    let ipv4_first: SocketAddr = ipv4[0];

    // Pin the IPv6 future so it survives across select boundaries
    let ipv6_fut = TcpStream::connect(ipv6_first);
    tokio::pin!(ipv6_fut);

    // Phase 1: Give IPv6 a 250ms head start
    tokio::select! {
        result = &mut ipv6_fut => {
            return match result {
                Ok(stream) => Ok(stream),
                // IPv6 failed fast, try IPv4 directly
                Err(_) => try_addrs_sequential(&ipv4).await,
            }
        }
        _ = time::sleep(DELAY) => {
            // Timer fired, IPv6 still pending. Start IPv4 and race both.
        }
    }

    // Phase 2: Race the still-pending IPv6 against a new IPv4 attempt.
    // Use a loop so that if one fails, we keep waiting for the other.
    let ipv4_fut = TcpStream::connect(ipv4_first);
    tokio::pin!(ipv4_fut);

    let mut ipv6_done: bool = false;
    let mut ipv4_done: bool = false;

    loop {
        tokio::select! {
            result = &mut ipv6_fut, if !ipv6_done => {
                match result {
                    Ok(stream) => return Ok(stream),
                    Err(_) => { ipv6_done = true; }
                }
            }
            result = &mut ipv4_fut, if !ipv4_done => {
                match result {
                    Ok(stream) => return Ok(stream),
                    Err(_) => { ipv4_done = true; }
                }
            }
        }
        if ipv6_done && ipv4_done {
            break;
        }
    }

    // Both initial attempts failed, try remaining addresses sequentially
    // Interleave remaining IPv4 and IPv6 per RFC 8305
    let mut remaining: Vec<SocketAddr> = Vec::new();
    let ipv4_remaining = ipv4.iter().skip(1);
    let ipv6_remaining = ipv6.iter().skip(1);

    let mut ipv4_iter = ipv4_remaining.peekable();
    let mut ipv6_iter = ipv6_remaining.peekable();

    // Interleave: take one from ipv4, then one from ipv6, alternating
    while ipv4_iter.peek().is_some() || ipv6_iter.peek().is_some() {
        if let Some(addr) = ipv4_iter.next() {
            remaining.push(*addr);
        }
        if let Some(addr) = ipv6_iter.next() {
            remaining.push(*addr);
        }
    }

    try_addrs_sequential(&remaining).await
}

/// Try connecting to addresses sequentially, returning the first success.
async fn try_addrs_sequential(addrs: &[SocketAddr]) -> Result<TcpStream> {
    let mut last_err: Option<Error> = None;

    for addr in addrs {
        match TcpStream::connect(addr).await {
            Ok(stream) => return Ok(stream),
            Err(e) => last_err = Some(e),
        }
    }

    Err(last_err
        .unwrap_or_else(|| Error::new(ErrorKind::AddrNotAvailable, "no addresses to connect to")))
}
