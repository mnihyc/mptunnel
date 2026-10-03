//! Management composition and endpoint-local path controls.
//!
//! The sampler publishes immutable typed snapshots, while `http` owns browser
//! transport details. Peer diagnostic exchange remains on authenticated MPP
//! carrier control channels and is only initiated here on an explicit request.

mod config;
mod control;
mod dns;
mod gateway;
mod http;
mod projection;
mod schema;
mod snapshot;

#[cfg(test)]
use self::http::{ManagementRequest, management_auth_ok};
use self::schema::ManagementSnapshot;
use self::snapshot::ManagementState;
#[cfg(test)]
use super::*;
use crate::config::{
    LocalIngressConfig, ManagementConfig, MppInboundConfig, NamedTunL3Config, OutboundLeafConfig,
};
use crate::dns::DnsGeneration;
use crate::ingress::IngressConfig;
use crate::outbound::OutboundConfig;
use crate::product::{Network, OutboundId, ProductAdmission};
use crate::runtime::config_control::RuntimeConfigControl;
use crate::runtime::error::RuntimeError;
use crate::runtime::outbound_registry::GatewayRuntimeControl;
use crate::runtime::path::{ClientPathContext, ServerPathContext};
use crate::runtime::readiness::{RequiredServiceReadiness, RuntimeGenerationControl};
use crate::runtime::telemetry::RuntimeTelemetry;
use crate::runtime::webhook::WebhookStatusHandle;
use std::sync::Arc;
use std::time::Duration;

const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

#[allow(
    clippy::too_many_arguments,
    reason = "the generation composition boundary explicitly transfers each independent runtime owner"
)]
pub(super) async fn spawn_node_management_services(
    config: ManagementConfig,
    clients: Vec<ClientPathContext>,
    servers: Vec<ServerPathContext>,
    inventory: ProductRuntimeInventory,
    tun_l3_inventory: TunL3RuntimeInventory,
    product_telemetry: RuntimeTelemetry,
    config_control: Option<RuntimeConfigControl>,
    gateway_control: Option<GatewayRuntimeControl>,
    dns: Option<DnsGeneration>,
    product_admission: ProductAdmission,
    generation: RuntimeGenerationControl,
    webhooks: WebhookStatusHandle,
    readiness: RequiredServiceReadiness,
    services: &mut tokio::task::JoinSet<Result<(), RuntimeError>>,
) -> Result<(), RuntimeError> {
    let state = ManagementState::new("node");
    let target = ManagementTarget {
        clients,
        servers,
        inventory,
        tun_l3_inventory,
        product_telemetry,
        state,
        config_control,
        gateway_control,
        dns,
        product_admission,
        generation,
        webhooks,
    };
    spawn_management_services(config, target, readiness, services).await
}

async fn spawn_management_services(
    config: ManagementConfig,
    target: ManagementTarget,
    readiness: RequiredServiceReadiness,
    services: &mut tokio::task::JoinSet<Result<(), RuntimeError>>,
) -> Result<(), RuntimeError> {
    target.refresh_sample_snapshot();
    http::spawn_listeners(config, target.clone(), readiness, services).await?;
    services.spawn(run_sampler(target));
    Ok(())
}

async fn run_sampler(target: ManagementTarget) -> Result<(), RuntimeError> {
    let start = tokio::time::Instant::now() + SAMPLE_INTERVAL;
    let mut ticker = tokio::time::interval_at(start, SAMPLE_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticker.tick().await;
        target.refresh_sample_snapshot();
    }
}

#[derive(Clone)]
struct ManagementTarget {
    clients: Vec<ClientPathContext>,
    servers: Vec<ServerPathContext>,
    inventory: ProductRuntimeInventory,
    tun_l3_inventory: TunL3RuntimeInventory,
    product_telemetry: RuntimeTelemetry,
    state: ManagementState,
    config_control: Option<RuntimeConfigControl>,
    gateway_control: Option<GatewayRuntimeControl>,
    dns: Option<DnsGeneration>,
    product_admission: ProductAdmission,
    generation: RuntimeGenerationControl,
    webhooks: WebhookStatusHandle,
}

#[derive(Debug, Clone, Default)]
pub(super) struct ProductRuntimeInventory {
    local_inbounds: Arc<Vec<ProductInboundInventory>>,
    outbounds: Arc<Vec<ProductOutboundInventory>>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct TunL3RuntimeInventory {
    services: Arc<Vec<TunL3ServiceInventory>>,
}

#[derive(Debug, Clone, Copy)]
enum TunL3ServiceRole {
    Client,
    Server,
}

impl TunL3ServiceRole {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Client => "client",
            Self::Server => "server",
        }
    }
}

#[derive(Debug, Clone)]
struct TunL3ServiceInventory {
    role: TunL3ServiceRole,
    name: String,
    interface_name: Option<String>,
    mpp_binding: String,
    mtu: Option<u16>,
    allocation_count: Option<usize>,
}

#[derive(Debug, Clone)]
struct ProductInboundInventory {
    name: String,
    protocol: &'static str,
    listen: Vec<String>,
    interface_name: Option<String>,
    target: Option<String>,
    auth_required: bool,
    udp_enabled: Option<bool>,
}

#[derive(Debug, Clone)]
struct ProductOutboundInventory {
    id: OutboundId,
    protocol: &'static str,
    networks: Vec<Network>,
}

impl ProductRuntimeInventory {
    pub(super) fn from_config(
        local_inbounds: &[LocalIngressConfig],
        outbounds: &[OutboundLeafConfig],
    ) -> Self {
        let local_inbounds = local_inbounds
            .iter()
            .map(|inbound| {
                let (protocol, listen, interface_name, target, auth_required) =
                    match &inbound.config {
                        IngressConfig::Socks5 {
                            listen, proxy_auth, ..
                        } => (
                            "socks5",
                            listen.iter().map(ToString::to_string).collect(),
                            None,
                            None,
                            proxy_auth.is_required(),
                        ),
                        IngressConfig::HttpConnect {
                            listen, proxy_auth, ..
                        } => (
                            "http-connect",
                            listen.iter().map(ToString::to_string).collect(),
                            None,
                            None,
                            proxy_auth.is_required(),
                        ),
                        IngressConfig::Mixed {
                            listen, proxy_auth, ..
                        } => (
                            "mixed",
                            listen.iter().map(ToString::to_string).collect(),
                            None,
                            None,
                            proxy_auth.is_required(),
                        ),
                        IngressConfig::TcpForward(config) => (
                            "tcp-forward",
                            config.listen().iter().map(ToString::to_string).collect(),
                            None,
                            Some(config.target().to_string()),
                            false,
                        ),
                        IngressConfig::UdpForward(config) => (
                            "udp-forward",
                            config.listen().iter().map(ToString::to_string).collect(),
                            None,
                            Some(config.target().to_string()),
                            false,
                        ),
                        IngressConfig::MixedForward(config) => (
                            "mixed-forward",
                            config.listen().iter().map(ToString::to_string).collect(),
                            None,
                            Some(config.target().to_string()),
                            false,
                        ),
                        IngressConfig::TunL4(tun) => {
                            ("tun", Vec::new(), tun.interface_name.clone(), None, false)
                        }
                    };
                ProductInboundInventory {
                    name: inbound.name.clone(),
                    protocol,
                    listen,
                    interface_name,
                    target,
                    auth_required,
                    udp_enabled: match &inbound.config {
                        IngressConfig::Socks5 { udp, .. } | IngressConfig::Mixed { udp, .. } => {
                            Some(*udp)
                        }
                        _ => None,
                    },
                }
            })
            .collect();
        let outbounds = outbounds
            .iter()
            .map(|outbound| match outbound {
                OutboundLeafConfig::Mpp { id, .. } => ProductOutboundInventory {
                    id: id.clone(),
                    protocol: "mpp",
                    networks: vec![Network::Tcp, Network::Udp],
                },
                OutboundLeafConfig::Local { id, config, .. } => ProductOutboundInventory {
                    id: id.clone(),
                    protocol: match config {
                        OutboundConfig::Direct => "direct",
                        OutboundConfig::BindSourceIp(_) | OutboundConfig::BindSourceIps { .. } => {
                            "bind-source"
                        }
                        OutboundConfig::Socks5(_) => "socks5",
                        OutboundConfig::HttpConnect(_) => "http-connect",
                        OutboundConfig::HttpsConnect(_) => "https-connect",
                    },
                    networks: if config.supports_udp_targets() {
                        vec![Network::Tcp, Network::Udp]
                    } else {
                        vec![Network::Tcp]
                    },
                },
            })
            .collect();
        Self {
            local_inbounds: Arc::new(local_inbounds),
            outbounds: Arc::new(outbounds),
        }
    }
}

impl TunL3RuntimeInventory {
    pub(super) fn from_config(
        client_ingresses: &[NamedTunL3Config],
        mpp_inbounds: &[MppInboundConfig],
    ) -> Self {
        let mut services = Vec::with_capacity(
            client_ingresses.len()
                + mpp_inbounds
                    .iter()
                    .filter(|inbound| inbound.tun_l3.is_some())
                    .count(),
        );
        services.extend(
            client_ingresses
                .iter()
                .map(|ingress| TunL3ServiceInventory {
                    role: TunL3ServiceRole::Client,
                    name: ingress.name.clone(),
                    interface_name: ingress.config.interface_name.clone(),
                    mpp_binding: ingress.config.outbound.as_str().to_string(),
                    mtu: None,
                    allocation_count: None,
                }),
        );
        services.extend(mpp_inbounds.iter().filter_map(|inbound| {
            let plan = inbound.tun_l3.as_ref()?;
            Some(TunL3ServiceInventory {
                role: TunL3ServiceRole::Server,
                name: inbound.name.clone(),
                interface_name: plan.interface_name().map(ToOwned::to_owned),
                mpp_binding: inbound.name.clone(),
                mtu: Some(plan.mtu()),
                allocation_count: Some(plan.peers().count()),
            })
        }));
        Self {
            services: Arc::new(services),
        }
    }
}

impl ManagementTarget {
    fn state(&self) -> &ManagementState {
        &self.state
    }

    fn refresh_sample_snapshot(&self) {
        self.state().refresh(self, true);
    }

    fn refresh_current_snapshot(&self) {
        self.state().refresh(self, false);
    }

    fn snapshot(&self) -> Arc<ManagementSnapshot> {
        self.state().snapshot()
    }

    fn config_control(&self) -> Option<&RuntimeConfigControl> {
        self.config_control.as_ref()
    }

    fn generation(&self) -> &RuntimeGenerationControl {
        &self.generation
    }
}

#[cfg(test)]
#[path = "tests_management.rs"]
mod tests;
