#include <memory>
#include <optional>

#include <ruvia/app.h>
#include <ruvia/context.h>
#include <ruvia/stop_token.h>
#include <ruvia/web_worker.h>

#include "service/assembly/workers.h"
#include "service/common/access/access.port.h"
#include "service/common/command/command.port.h"
#include "service/common/edge/operations.port.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/gb28181/gb28181.port.h"
#include "service/common/http/http.h"
#include "service/common/live/live.port.h"
#include "service/common/live/session.port.h"
#include "service/common/security/secret_key.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.port.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/mqtt/mqtt.protocol.h"
#include "service/features/command/submission/command_submitter.h"
#include "service/features/derived/derived.protocol.h"
#include "service/features/edge/config_snapshot/config_snapshot.processor.h"
#include "service/features/edge/control/control.processor.h"
#include "service/features/edge/gateway/gateway.processor.h"
#include "service/features/edge/gateway/gateway.runtime.h"
#include "service/features/edge/gateway/gateway.transport.h"
#include "service/features/edge/serial_debug/serial_debug.processor.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/edge/terminal/terminal.processor.h"
#include "service/features/gb28181/control/control_port.h"
#include "service/features/ingest/ingest.processor.h"
#include "service/features/live/session/session.processor.h"
#include "service/features/messaging/outbox/outbox.processor.h"
#include "service/features/open_access/access_control.h"
#include "service/features/telemetry/frame/frame.processor.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/features/vpn/vpn.processor.h"
#include "service/modules/edge_node/edge_node.types.h"
#include "service/modules/link/public_ip/public_ip.service.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::assembly {

void installWorkerState(ruvia::application& app, const config::ProcessConfig& process, const edge::config::Config& edgeConfig) {
    app.use_worker_state<ruvia::web_worker_ref>()
        .use_worker_state<std::optional<service::common::WorkerIdentity>>()
        .use_worker_state<std::shared_ptr<service::common::LivePort>>()
        .use_worker_state<std::shared_ptr<messaging::outbox::Reports>>([reports = std::make_shared<messaging::outbox::Reports>()] {
            return reports;
        })
        .use_worker_state<std::shared_ptr<service::auth::AuthSessionCache>>()
        .use_worker_state<std::shared_ptr<service::vpn::VpnHubProcessor>>()
        .use_worker_state<service::common::DerivedPointPort>(&service::derived::pointPort)
        .use_worker_state<service::common::MqttReportPort>(&service::collector::mqtt::reportPort)
        .use_worker_state<std::shared_ptr<const service::telemetry::Router>>()
        .use_worker_state<service::telemetry::LayoutCache>()
        .use_worker_state<service::telemetry::latest::LiveView>()
        .use_worker_state<service::common::TelemetryPort>(&service::telemetry::latest::projectionPort)
        .use_worker_state<service::common::AccessControlPort>(&service::access::controlPort)
        .use_worker_state<service::common::CommandDispatchPort>(&service::command::dispatchPort)
        .use_worker_state<service::common::EdgeSnapshotPort>(&service::edge::snapshotPort)
        .use_worker_state<service::common::EdgeNodePort>(&service::edge::nodePort)
        .use_worker_state<service::common::EdgeSerialPort>(&service::edge::serial_debug::serialPort)
        .use_worker_state<service::common::EdgeTerminalPort>(&service::edge::terminal_state::terminalPort)
        .use_worker_state<service::common::EdgeFirmwarePort>(&service::edge::gateway::firmwarePort)
        .use_worker_state<service::common::VpnControlPort>(&service::vpn::controlPort)
        .use_worker_state<service::common::Gb28181ControlPort>(&service::gb28181::controlPort)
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
