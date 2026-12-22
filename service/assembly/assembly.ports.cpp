#include <memory>
#include <optional>
#include <string_view>

#include <ruvia/app.h>
#include <ruvia/context.h>
#include <ruvia/stop_token.h>
#include <ruvia/web_worker.h>

#include "service/assembly/assembly.workers.h"
#include "service/common/access/access.port.h"
#include "service/common/alert/alert.port.h"
#include "service/common/command/command.message.h"
#include "service/common/command/command.port.h"
#include "service/common/edge/edge.message.h"
#include "service/common/edge/operations.port.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/gb28181/gb28181.message.h"
#include "service/common/gb28181/gb28181.port.h"
#include "service/common/http/http.h"
#include "service/common/live/live.port.h"
#include "service/common/live/session.port.h"
#include "service/common/security/secret_key.h"
#include "service/common/sync/sync.port.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/vpn.port.h"
#include "service/common/worker/identity.h"
#include "service/features/access/access.processor.h"
#include "service/features/alert/alert.processor.h"
#include "service/features/collector/mqtt/mqtt.protocol.h"
#include "service/features/command/command.processor.h"
#include "service/features/derived/derived.protocol.h"
#include "service/features/edge/config_snapshot/config_snapshot.processor.h"
#include "service/features/edge/control/control.processor.h"
#include "service/features/edge/gateway/gateway.processor.h"
#include "service/features/edge/gateway/gateway.runtime.h"
#include "service/features/edge/gateway/gateway.transport.h"
#include "service/features/edge/serial_debug/serial_debug.processor.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/edge/terminal/terminal.processor.h"
#include "service/features/gb28181/gb28181.processor.h"
#include "service/features/live/session/session.processor.h"
#include "service/features/sync/sync.processor.h"
#include "service/features/telemetry/telemetry.processor.h"
#include "service/features/vpn/vpn.processor.h"
#include "service/modules/edge_node/edge_node.types.h"
#include "service/modules/link/public_ip/public_ip.service.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::assembly {
namespace {

template <typename Context>
service::vpn::VpnHubProcessor& requireVpnHub(Context& context) {
    const auto& hub = context.template worker_state<std::shared_ptr<service::vpn::VpnHubProcessor>>();
    if (!hub) {
        service::common::fail(service::common::kServiceUnavailableErrorCode, "VPN hub service is not initialized", 503);
    }
    return *hub;
}

} // namespace

void installWorkerState(ruvia::application& app, const config::ProcessConfig& process, const edge::config::Config& edgeConfig) {
    app.use_worker_state<ruvia::web_worker_ref>()
        .use_worker_state<std::optional<service::common::WorkerIdentity>>()
        .use_worker_state<std::shared_ptr<service::common::LivePort>>()
        .use_worker_state<std::shared_ptr<service::auth::AuthSessionCache>>()
        .use_worker_state<std::shared_ptr<service::vpn::VpnHubProcessor>>()
        .use_worker_state<service::common::DerivedPointPort>(&service::derived::pointPort)
        .use_worker_state<service::common::MqttReportPort>(&service::collector::mqtt::reportPort)
        .use_worker_state<service::common::TelemetryPort>([] {
            return service::common::TelemetryPort{
                .initializeDevice = &service::telemetry::TelemetryProcessor::initializeDevice<ruvia::context>,
                .projectDevice = &service::telemetry::TelemetryProcessor::projectDevice<ruvia::context>,
                .projectProtocol = &service::telemetry::TelemetryProcessor::projectProtocol<ruvia::context>,
                .eraseDevice = &service::telemetry::TelemetryProcessor::eraseDevice<ruvia::context>,
            };
        })
        .use_worker_state<service::common::AlertControlPort>([] {
            return service::common::AlertControlPort{
                .refresh = &service::alert::metadata::refresh<ruvia::context>,
            };
        })
        .use_worker_state<service::common::SyncControlPort>([] {
            return service::common::SyncControlPort{
                .refresh = &service::sync::projection::refresh<ruvia::context>,
            };
        })
        .use_worker_state<service::common::AccessControlPort>([] {
            return service::common::AccessControlPort{
                .refresh = [](ruvia::context& c) {
                    return service::access::session::refresh(c);
                },
                .audit = &service::access::AccessAuditor::audit<ruvia::context>,
            };
        })
        .use_worker_state<service::common::CommandDispatchPort>([] {
            return service::common::CommandDispatchPort{
                .submit = [](ruvia::context& c, const service::message::command::SubmitRequest& req) {
                    return service::command::CommandSubmitter::submitRequest(c, req, c.stop_token());
                },
            };
        })
        .use_worker_state<service::common::EdgeSnapshotPort>([] {
            return service::common::EdgeSnapshotPort{
                .stageSnapshot = &service::edge::ConfigSnapshotPublisher::stageSnapshot,
                .queueSnapshot = &service::edge::ConfigSnapshotPublisher::queueSnapshot<ruvia::context>,
                .queueSnapshotFromWorker = &service::edge::ConfigSnapshotPublisher::queueSnapshot<ruvia::web_worker_context>,
            };
        })
        .use_worker_state<service::common::EdgeNodePort>([] {
            return service::common::EdgeNodePort{
                .executeNodeOperation = [](ruvia::context& c, service::message::edge::NodeOperation op, std::string_view nodeId, std::string_view payload) {
                    return service::edge::NodeCommandDispatcher::executeOperation(c, op, nodeId, payload, c.stop_token());
                },
            };
        })
        .use_worker_state<service::common::EdgeSerialPort>([] {
            return service::common::EdgeSerialPort{
                .executeSerialOperation = [](ruvia::upgraded_context& c, std::string_view op, const service::message::serial_debug::Request& req) {
                    return service::edge::serial_debug::SerialDebugProcessor::executeBrowserOperation(c, op, req, c.stop_token());
                },
            };
        })
        .use_worker_state<service::common::EdgeTerminalPort>([] {
            return service::common::EdgeTerminalPort{
                .executeTerminalOperation = [](ruvia::upgraded_context& c, std::string_view op, const service::message::terminal::Request& req) {
                    return service::edge::terminal_state::TerminalProcessor::executeBrowserOperation(c, op, req, c.stop_token());
                },
            };
        })
        .use_worker_state<service::common::EdgeFirmwarePort>([] {
            return service::common::EdgeFirmwarePort{
                .scheduleFirmwareCleanup = &service::edge::gateway::GatewayProcessor::requestFirmwareCleanup<ruvia::context>,
            };
        })
        .use_worker_state<service::common::VpnControlPort>([] {
            return service::common::VpnControlPort{
                .queueEdgeConfig = [](ruvia::context& c, std::string_view peerId, std::string_view actorId) {
                    return requireVpnHub(c).queueEdgeConfig(c, peerId, actorId, c.stop_token());
                },
                .syncEdgeRoutes = [](ruvia::context& c, const service::message::vpn::EdgeRouteSync& req) {
                    return requireVpnHub(c).syncEdgeRoutes(c, req, c.stop_token());
                },
                .reconcile = [](ruvia::context& c) {
                    return requireVpnHub(c).reconcileStatus(c, c.stop_token());
                },
                .reconcileFromWorker = [](ruvia::web_worker_context& c) {
                    return requireVpnHub(c).reconcileStatus(c, c.stop_token());
                },
                .notifyEdgeCapability = [](ruvia::web_worker_context& c, const service::message::vpn::EdgeCapability& req) {
                    return requireVpnHub(c).notifyEdgeCapability(c, req, c.stop_token());
                },
                .notifyEdgeConfigResult = [](ruvia::web_worker_context& c, const service::message::vpn::EdgeConfigResult& req) {
                    return requireVpnHub(c).notifyEdgeConfigResult(c, req, c.stop_token());
                },
            };
        })
        .use_worker_state<service::common::Gb28181ControlPort>([] {
            return service::common::Gb28181ControlPort{
                .health = [](ruvia::context& c) {
                    return service::gb28181::GbControlProcessor::health(c, c.stop_token());
                },
                .devices = [](ruvia::context& c) {
                    return service::gb28181::GbControlProcessor::devices(c, c.stop_token());
                },
                .streamResolve = [](ruvia::context& c, std::string_view streamId) {
                    return service::gb28181::GbControlProcessor::streamResolve(c, streamId, c.stop_token());
                },
                .executeControl = [](ruvia::context& c, std::string_view op, const service::message::gb28181::ControlRequest& req) {
                    return service::gb28181::GbControlProcessor::executeControl(c, op, req, c.stop_token());
                },
            };
        })
        .use_worker_state<ruvia::stop_token>()
        .use_worker_state<service::common::UuidV7State>()
        .use_worker_state<service::link::PublicIpCache>()
        .use_worker_state<service::common::MasterSecretKey>(
            [secret = process.secretKey] {
                return service::common::MasterSecretKey{ secret };
            }
        )
        .use_worker_state<service::edge::config::PlatformIdentity>(
            [platformId = edgeConfig.platformId] {
                return service::edge::config::PlatformIdentity{ platformId };
            }
        )
        .use_worker_state<service::edge_node::FirmwareStorageConfig>(
            [directory = edgeConfig.firmwareDirectory] {
                return service::edge_node::FirmwareStorageConfig{ directory };
            }
        )
        .use_worker_state<service::edge::gateway::transport::ConnectionDriver>([] {
            return service::edge::gateway::transport::ConnectionDriver{
                &service::edge::gateway::GatewayRuntime::runConnection
            };
        })
        .use_worker_state<service::edge::SessionDispatcher>()
        .use_worker_state<service::edge::gateway::FirmwareCleanupSignal>()
        .use_worker_state<service::common::InternalMetricsConfig>([token = process.internalMetricsToken] {
            return service::common::InternalMetricsConfig{ .token = token };
        })
        .use_worker_state<service::common::LiveSessionPort>(&service::live::session::port);
}

} // namespace service::assembly
