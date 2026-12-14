//! Neutral server TUN pump. Host routing, firewall, DNS, and NAT stay outside
//! this packet copy boundary.

use super::ServerIpTunnelDevice;
use crate::platform::PacketDevice;
use crate::runtime::error::RuntimeError;
use bytes::BytesMut;
use std::sync::Arc;

pub(in crate::runtime) async fn run_server_tun_l3(
    inbound: String,
    service: ServerIpTunnelDevice,
    device: PacketDevice,
) -> Result<(), RuntimeError> {
    let interface = service
        .interface_name()
        .unwrap_or("host-selected interface")
        .to_string();
    let recv_buf_len = usize::from(service.mtu())
        .saturating_add(128)
        .clamp(2048, 65_536);
    let (device, mut managed) = device.into_parts();
    let device = Arc::new(device);
    let device_tx = device.clone();
    let (service, mut peer_packets) = service.into_parts();
    let mut tun_writer = tokio::task::JoinSet::new();
    tun_writer.spawn(async move {
        while let Some(packet) = peer_packets.recv().await {
            device_tx.send(&packet.payload).await?;
        }
        Err::<(), RuntimeError>(RuntimeError::Protocol("TUN-L3 peer packet source closed"))
    });
    if let Some(managed) = managed.as_mut() {
        managed.signal_ready();
    }
    crate::observability::emit_lifecycle(
        crate::config::LogLevel::Info,
        "inbound",
        "ready",
        format_args!("{inbound}: TUN-L3 packet service ready on {interface}"),
    );
    let mut recv_scratch = vec![0u8; recv_buf_len];
    let slab_cap = (64 * 1024).max(recv_buf_len);
    let mut recv_slab = BytesMut::with_capacity(slab_cap);
    loop {
        tokio::select! {
            packet = device.recv(&mut recv_scratch) => {
                let len = packet?;
                if len == 0 {
                    return Err(RuntimeError::Protocol("TUN-L3 device packet source closed"));
                }
                if recv_slab.capacity() - recv_slab.len() < len {
                    recv_slab = BytesMut::with_capacity(slab_cap);
                }
                recv_slab.extend_from_slice(&recv_scratch[..len]);
                let packet = recv_slab.split_to(len).freeze();
                let _ = service.try_send_to_peer(packet)?;
            }
            result = tun_writer.join_next() => {
                return match result {
                    Some(Ok(result)) => result,
                    Some(Err(error)) => Err(RuntimeError::TaskJoin(error)),
                    None => Err(RuntimeError::Protocol("TUN-L3 device writer stopped")),
                };
            }
        }
    }
}
