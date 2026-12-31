//! Name lookup for every connection to a source or a target.
//!
//! The released binary is linked against musl, which gives up on the whole DNS
//! search list when one of its names is answered with SERVFAIL. A cluster whose
//! upstream does that for one suffix then never resolves a name that exists.
//! This resolver goes on to the next name, and otherwise keeps to the system:
//! `/etc/hosts` first, then the servers, search list and options of
//! `/etc/resolv.conf`. A configuration that cannot be read is an error; there is
//! no public server to fall back to.

use std::io;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use hickory_resolver::TokioResolver;
use hickory_resolver::config::{LookupIpStrategy, ResolveHosts};
use tokio::net::TcpStream;

/// How long the AAAA answer may take once the addresses of IPv4 are there, so
/// that a network which drops these questions does not slow every connection.
const AAAA_GRACE: Duration = Duration::from_millis(50);

/// Limit for opening a connection.
const CONNECT_LIMIT: Duration = Duration::from_secs(30);

/// Limit for one lookup, over all names of the search list.
const LOOKUP_LIMIT: Duration = Duration::from_secs(30);

/// The addresses of `host`, those of IPv4 first. Never empty.
pub async fn resolve(host: &str) -> io::Result<Vec<IpAddr>> {
    let host = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(address) = host.parse() {
        return Ok(vec![address]);
    }
    let fail = |cause: String| io::Error::other(format!("cannot resolve {host}: {cause}"));
    let listed = match std::fs::read_to_string("/etc/hosts") {
        Ok(hosts) => listed_in(&hosts, host),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(fail(format!("cannot read /etc/hosts: {e}"))),
    };
    if !listed.is_empty() {
        return Ok(listed);
    }
    match tokio::time::timeout(LOOKUP_LIMIT, ask(host)).await {
        Ok(Ok(found)) if !found.is_empty() => Ok(found),
        Ok(Ok(_)) => Err(fail("the name has no address".into())),
        Ok(Err(cause)) => Err(fail(cause)),
        Err(_) => Err(fail(format!("no answer within {LOOKUP_LIMIT:?}"))),
    }
}

/// Whether the system's DNS configuration can be read and names a server.
pub fn system_configured() -> io::Result<()> {
    system(LookupIpStrategy::Ipv4Only)
        .map(drop)
        .map_err(io::Error::other)
}

/// Connect to the first address of `host` that accepts.
pub async fn connect(host: &str, port: u16) -> io::Result<TcpStream> {
    let addresses: Vec<SocketAddr> = resolve(host)
        .await?
        .into_iter()
        .map(|ip| SocketAddr::new(ip, port))
        .collect();
    let stream = tokio::time::timeout(CONNECT_LIMIT, TcpStream::connect(&addresses[..]))
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??;
    notice_dead_peer(&stream)?;
    Ok(stream)
}

/// Have the kernel notice a peer that is gone without closing. Keepalive probes
/// find it while nothing is under way, `TCP_USER_TIMEOUT` while data waits to be
/// acknowledged; the latter is Linux's alone.
fn notice_dead_peer(stream: &TcpStream) -> io::Result<()> {
    let socket = socket2::SockRef::from(stream);
    let keepalive = socket2::TcpKeepalive::new()
        .with_time(Duration::from_secs(30))
        .with_interval(Duration::from_secs(10))
        .with_retries(3);
    socket.set_tcp_keepalive(&keepalive)?;
    #[cfg(target_os = "linux")]
    socket.set_tcp_user_timeout(Some(Duration::from_secs(60)))?;
    Ok(())
}

/// The entries of a hosts file for a name, those of IPv4 first.
fn listed_in(hosts: &str, host: &str) -> Vec<IpAddr> {
    let host = host.trim_end_matches('.');
    let mut found: Vec<IpAddr> = hosts
        .lines()
        .filter_map(|line| {
            let mut words = line.split('#').next()?.split_whitespace();
            let address: IpAddr = words.next()?.parse().ok()?;
            words
                .any(|name| name.trim_end_matches('.').eq_ignore_ascii_case(host))
                .then_some(address)
        })
        .collect();
    found.sort_by_key(IpAddr::is_ipv6);
    found
}

/// A resolver of the system configuration as it is now: the file may change
/// while the process runs, and a connection is rare enough to read it again.
fn system(strategy: LookupIpStrategy) -> Result<TokioResolver, String> {
    let unusable = |e| format!("cannot use the system's DNS configuration: {e}");
    let mut builder = TokioResolver::builder_tokio().map_err(unusable)?;
    builder.options_mut().ip_strategy = strategy;
    // read above, ahead of the search list
    builder.options_mut().use_hosts_file = ResolveHosts::Never;
    builder.build().map_err(unusable)
}

async fn ask(host: &str) -> Result<Vec<IpAddr>, String> {
    let ipv6 = system(LookupIpStrategy::Ipv6Only)?;
    match system(LookupIpStrategy::Ipv4Only)?.lookup_ip(host).await {
        Ok(found) => {
            let mut addresses: Vec<IpAddr> = found.iter().collect();
            // the same name of the search list, not a second search
            let name = found.query().name().clone();
            if let Ok(Ok(more)) = tokio::time::timeout(AAAA_GRACE, ipv6.lookup_ip(name)).await {
                addresses.extend(more.iter());
            }
            Ok(addresses)
        }
        Err(none) => match ipv6.lookup_ip(host).await {
            Ok(found) => Ok(found.iter().collect()),
            Err(_) => Err(none.to_string()),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_hosts_file_is_read_as_the_system_reads_it() {
        let hosts = "# comment\n::1 db\n10.0.0.1\tDB.internal db # 10.0.0.9 old\n10.0.0.2 other\n";
        let address = |text: &str| text.parse::<IpAddr>().unwrap();
        assert_eq!(
            listed_in(hosts, "db"),
            [address("10.0.0.1"), address("::1")]
        );
        assert_eq!(listed_in(hosts, "db.internal."), [address("10.0.0.1")]);
        assert!(listed_in(hosts, "old").is_empty());
    }
}
