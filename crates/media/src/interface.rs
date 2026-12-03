use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use anyhow::Context;
use connect_core::DeclaredTopology;
use socket2::{Domain, Protocol, Socket, Type};

#[cfg(test)]
pub(crate) const LOOPBACK: &str = if cfg!(target_os = "macos") {
    "lo0"
} else {
    "lo"
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DialInterfaces {
    by_network: BTreeMap<String, String>,
}

impl DialInterfaces {
    pub fn resolve(
        topology: &DeclaredTopology,
        interfaces: &BTreeMap<String, String>,
        present: impl Fn(&str) -> bool,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            interfaces.is_empty() || cfg!(any(target_os = "linux", target_os = "macos")),
            "media.interfaces needs Linux or macOS to bind a socket to an interface"
        );
        let mut by_network = BTreeMap::new();
        for (id, interface) in interfaces {
            anyhow::ensure!(
                !interface.trim().is_empty(),
                "media.interfaces.{id} must name an interface"
            );
            let attachment = topology
                .attachments
                .iter()
                .find(|attachment| attachment.id == *id)
                .with_context(|| {
                    format!("media.interfaces names attachment {id}, which node.topology does not declare")
                })?;
            anyhow::ensure!(
                attachment.dial,
                "media.interfaces names attachment {id}, which does not dial"
            );
            let others: Vec<_> = topology
                .attachments
                .iter()
                .filter(|other| {
                    other.dial && other.network == attachment.network && other.id != *id
                })
                .map(|other| other.id.as_str())
                .collect();
            anyhow::ensure!(
                others.is_empty(),
                "media.interfaces.{id} is ambiguous: attachments {} also dial network {}, so a socket dialing that network could leave through any of them",
                others.join(", "),
                attachment.network
            );
            anyhow::ensure!(
                present(interface),
                "media.interfaces.{id} names interface {interface}, which this host does not have"
            );
            by_network.insert(attachment.network.clone(), interface.clone());
        }
        Ok(Self { by_network })
    }

    #[must_use]
    pub fn for_network(&self, network: Option<&str>) -> Option<&str> {
        network
            .and_then(|network| self.by_network.get(network))
            .map(String::as_str)
    }
}

#[must_use]
pub fn host_has_interface(name: &str) -> bool {
    netdev::get_interfaces()
        .iter()
        .any(|interface| interface.name == name)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bind {
    pub ip: IpAddr,
    pub interface: Option<String>,
}

impl Bind {
    #[must_use]
    pub fn ip(ip: IpAddr) -> Self {
        Self {
            ip,
            interface: None,
        }
    }

    pub fn listening(&self, port: u16) -> anyhow::Result<Socket> {
        udp_socket(SocketAddr::new(self.ip, port), None)
    }

    pub fn dialing(&self, peer: SocketAddr) -> anyhow::Result<Socket> {
        let ip = match (&self.interface, peer) {
            (Some(_), SocketAddr::V4(_)) => IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            (Some(_), SocketAddr::V6(_)) => IpAddr::V6(Ipv6Addr::UNSPECIFIED),
            (None, SocketAddr::V6(_)) if self.ip.is_unspecified() => {
                IpAddr::V6(Ipv6Addr::UNSPECIFIED)
            }
            (None, _) => self.ip,
        };
        udp_socket(SocketAddr::new(ip, 0), self.interface.as_deref())
    }
}

fn udp_socket(local: SocketAddr, interface: Option<&str>) -> anyhow::Result<Socket> {
    let socket = Socket::new(Domain::for_address(local), Type::DGRAM, Some(Protocol::UDP))?;
    if let Some(interface) = interface {
        bind_interface(&socket, local, interface)
            .with_context(|| format!("binding a socket to interface {interface}"))?;
    }
    socket.set_nonblocking(true)?;
    socket.bind(&local.into())?;
    Ok(socket)
}

#[cfg(target_os = "linux")]
fn bind_interface(socket: &Socket, _local: SocketAddr, interface: &str) -> anyhow::Result<()> {
    Ok(socket.bind_device(Some(interface.as_bytes()))?)
}

#[cfg(target_os = "macos")]
fn bind_interface(socket: &Socket, local: SocketAddr, interface: &str) -> anyhow::Result<()> {
    let index = netdev::get_interfaces()
        .into_iter()
        .find(|candidate| candidate.name == interface)
        .and_then(|candidate| std::num::NonZeroU32::new(candidate.index))
        .with_context(|| format!("this host has no interface {interface}"))?;
    match local {
        SocketAddr::V4(_) => socket.bind_device_by_index_v4(Some(index))?,
        SocketAddr::V6(_) => socket.bind_device_by_index_v6(Some(index))?,
    }
    Ok(())
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn bind_interface(_socket: &Socket, _local: SocketAddr, _interface: &str) -> anyhow::Result<()> {
    anyhow::bail!("binding a socket to an interface needs Linux or macOS")
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_core::{NetworkAttachment, NetworkListeners};

    fn attachment(id: &str, network: &str, dial: bool) -> NetworkAttachment {
        NetworkAttachment {
            id: id.into(),
            network: network.into(),
            dial,
            listeners: NetworkListeners::default(),
        }
    }

    fn venue() -> DeclaredTopology {
        DeclaredTopology {
            site: None,
            attachments: vec![
                attachment("wifi", "uplink-a", true),
                attachment("tether", "uplink-b", true),
                attachment("studio", "studio-lan", false),
            ],
        }
    }

    fn named(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(id, interface)| ((*id).to_string(), (*interface).to_string()))
            .collect()
    }

    fn resolve(
        topology: &DeclaredTopology,
        pairs: &[(&str, &str)],
    ) -> anyhow::Result<DialInterfaces> {
        DialInterfaces::resolve(topology, &named(pairs), |name| {
            ["en0", "en7"].contains(&name)
        })
    }

    #[test]
    fn a_socket_dialing_a_network_leaves_through_the_interface_its_attachment_names() {
        let interfaces = resolve(&venue(), &[("wifi", "en0"), ("tether", "en7")]).unwrap();
        assert_eq!(interfaces.for_network(Some("uplink-a")), Some("en0"));
        assert_eq!(interfaces.for_network(Some("uplink-b")), Some("en7"));
        assert_eq!(interfaces.for_network(Some("studio-lan")), None);
        assert_eq!(interfaces.for_network(None), None);

        let unnamed = resolve(&venue(), &[]).unwrap();
        assert_eq!(unnamed.for_network(Some("uplink-a")), None);
    }

    #[test]
    fn an_interface_shared_by_another_dialing_attachment_on_its_network_is_refused() {
        let mut topology = venue();
        topology
            .attachments
            .push(attachment("ethernet", "uplink-a", true));
        let error = resolve(&topology, &[("wifi", "en0")])
            .unwrap_err()
            .to_string();
        assert!(error.contains("ambiguous"), "{error}");
        assert!(error.contains("ethernet"), "{error}");

        topology.attachments.last_mut().unwrap().dial = false;
        assert!(resolve(&topology, &[("wifi", "en0")]).is_ok());
    }

    #[test]
    fn an_unknown_interface_or_attachment_is_refused() {
        let error = resolve(&venue(), &[("wifi", "en9")])
            .unwrap_err()
            .to_string();
        assert!(error.contains("does not have"), "{error}");

        let error = resolve(&venue(), &[("cellular", "en0")])
            .unwrap_err()
            .to_string();
        assert!(error.contains("does not declare"), "{error}");

        let error = resolve(&venue(), &[("studio", "en0")])
            .unwrap_err()
            .to_string();
        assert!(error.contains("does not dial"), "{error}");

        let error = resolve(&venue(), &[("wifi", " ")]).unwrap_err().to_string();
        assert!(error.contains("must name an interface"), "{error}");
    }

    #[test]
    fn the_host_lookup_knows_its_loopback_and_not_a_made_up_interface() {
        assert!(host_has_interface(LOOPBACK));
        assert!(!host_has_interface("connect-none0"));
    }

    #[test]
    fn a_socket_bound_to_a_missing_interface_fails_instead_of_using_the_default_route() {
        let bind = Bind {
            ip: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            interface: Some("connect-none0".into()),
        };
        assert!(bind.dialing("127.0.0.1:9".parse().unwrap()).is_err());
    }

    #[tokio::test]
    async fn a_socket_bound_to_the_loopback_interface_reaches_a_loopback_peer() {
        let peer = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let bind = Bind {
            ip: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            interface: Some(LOOPBACK.into()),
        };
        let socket = bind.dialing(peer.local_addr().unwrap()).unwrap();
        #[cfg(target_os = "macos")]
        assert!(socket.device_index_v4().unwrap().is_some());
        #[cfg(target_os = "linux")]
        assert_eq!(
            socket.device().unwrap().as_deref(),
            Some(LOOPBACK.as_bytes())
        );
        let socket = tokio::net::UdpSocket::from_std(socket.into()).unwrap();
        socket
            .send_to(b"dial", peer.local_addr().unwrap())
            .await
            .unwrap();
        let mut buffer = [0_u8; 8];
        let (length, from) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            peer.recv_from(&mut buffer),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(&buffer[..length], b"dial");
        assert_eq!(from.port(), socket.local_addr().unwrap().port());
    }
}
