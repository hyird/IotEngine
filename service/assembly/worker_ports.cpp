#include <memory>
#include <optional>

#include <ruvia/app.h>
#include <ruvia/context.h>
#include <ruvia/stop_token.h>
#include <ruvia/web_worker.h>
#include <ruvia/worker_capability.h>

#include "service/assembly/workers.h"
#include "service/common/access/access.port.h"
#include "service/common/collector/collector.port.h"
#include "service/common/command/command.port.h"
#include "service/common/edge/operations.port.h"
#include "service/common/edge/snapshot.port.h"
#include "service/common/gb28181/gb28181.port.h"
#include "service/common/http/http.h"
#include "service/common/live/change.port.h"
#include "service/common/live/live.port.h"
#include "service/common/live/session.port.h"
#include "service/common/observability/observability.port.h"
#include "service/common/security/secret_key.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/common/types/uuid.h"
#include "service/common/vpn/vpn.port.h"
#include "service/common/worker/identity.h"
#include "service/features/collector/collector.processor.h"
#include "service/features/collector/command/inbox.h"
#include "service/features/collector/mqtt/mqtt.protocol.h"
#include "service/features/collector/state/state.processor.h"
#include "service/features/command/submission/command_submitter.h"
#include "service/features/derived/derived.protocol.h"
#include "service/features/edge/config_snapshot/config_snapshot.processor.h"
#include "service/features/edge/control/control.processor.h"
#include "service/features/edge/gateway/gateway.runtime.h"
#include "service/features/edge/gateway/gateway.transport.h"
#include "service/features/edge/serial_debug/serial_debug.processor.h"
#include "service/features/edge/session/session.processor.h"
#include "service/features/edge/terminal/terminal.processor.h"
#include "service/features/gb28181/control/control_port.h"
#include "service/features/gb28181/directory.h"
#include "service/features/ingest/ingest.processor.h"
#include "service/features/live/session/session.processor.h"
#include "service/features/messaging/outbox/outbox.processor.h"
#include "service/features/observability/runtime_diagnostics.h"
#include "service/features/open_access/access_audit.h"
#include "service/features/open_access/access_control.h"
#include "service/features/telemetry/frame/frame.processor.h"
#include "service/features/telemetry/latest/latest.processor.h"
#include "service/features/telemetry_flow/owner.processor.h"
#include "service/features/vpn/vpn.processor.h"
#include "service/modules/edge_node/edge_node.types.h"
#include "service/modules/link/public_ip/public_ip.service.h"
#include "service/modules/system/auth/auth.service.h"

namespace service::assembly {

WorkerLinks::WorkerLinks(std::size_t count, bool enableGb)
    : routes(std::make_shared<collector::Directory>(count)),
      snapshots(std::make_shared<collector::SnapshotStore>(count)),
      commands(std::make_shared<collector::Commands>(count)),
      policies(std::make_shared<telemetry::Policies>()),
      outbox(std::make_shared<messaging::outbox::Queues>()),
      gb(std::make_shared<gb28181::Directory>(enableGb)),
      diagnostics(std::make_shared<std::vector<observability::RuntimeDiagnostics>>(count)) {}

void installWorkerState(ruvia::application& app, const config::ProcessConfig& process, const edge::config::Config& edgeConfig, const vpn::config::Config& vpnConfig, const WorkerLinks& links) {
    ruvia::update_worker_capabilities(app, [](ruvia::worker_capability_catalog& catalog) {
        catalog.provide<DeviceLoop>([](const ruvia::worker_capability_context& context) {
            return std::make_unique<DeviceLoop>(context.loop_);
        });
    });
    const auto sessions = std::make_shared<edge::SessionDirectory>();
    app.use_worker_state<ruvia::web_worker_ref>()
        .use_worker_state<std::optional<service::common::WorkerIdentity>>()
        .use_worker_state<std::shared_ptr<service::common::LivePort>>()
        .use_worker_state<common::DiagnosticsPort>([workers = links.diagnostics, queues = links.outbox] {
            return common::DiagnosticsPort{
                .health = [workers, queues](common::DiagnosticsPort::Workers& result) {
                    const auto sample = queues->sample.load();
                    result.reserve(workers->size());
                    for (const auto& worker : *workers) {
                        result.insert_or_assign(worker.workerIndex(), worker.health(sample.get()));
                    }
                },
                .metrics = [workers, queues] {
                    return observability::RuntimeDiagnostics::prometheus(*workers, queues->sample.load().get());
                }
            };
        })
        .use_worker_state<common::ChangePort>()
        .use_worker_state<std::shared_ptr<live::session::Directory>>([directory = std::make_shared<live::session::Directory>()] {
            return directory;
        })
        .use_worker_state<std::shared_ptr<edge::ControlAdmissions>>([admissions = std::make_shared<edge::ControlAdmissions>()] {
            return admissions;
        })
        .use_worker_state<std::shared_ptr<service::auth::AuthSessionCache>>()
        .use_worker_state<std::shared_ptr<service::vpn::VpnHubProcessor>>()
        .use_worker_state<service::common::DerivedPointPort>(&service::derived::pointPort)
        .use_worker_state<service::common::MqttReportPort>(&service::collector::mqtt::reportPort)
        .use_worker_state<telemetry::Buffer>()
        .use_worker_state<std::shared_ptr<telemetry::WriteDirectory>>([directory = std::make_shared<telemetry::WriteDirectory>()] {
            return directory;
        })
        .use_worker_state<service::telemetry::LayoutCache>()
        .use_worker_state<service::telemetry::latest::LiveView>()
        .use_worker_state<service::common::TelemetryPort>(&service::telemetry::latest::projectionPort)
        .use_worker_state<std::shared_ptr<collector::SnapshotStore>>([store = links.snapshots] {
            return store;
        })
        .use_worker_state<std::shared_ptr<collector::Commands>>([commands = links.commands] {
            return commands;
        })
        .use_worker_state<std::shared_ptr<gb28181::Directory>>([directory = links.gb] {
            return directory;
        })
        .use_worker_state<std::shared_ptr<edge::SessionDirectory>>([sessions] {
            return sessions;
        })
        .use_worker_state<common::CollectorPort>([routes = links.routes, snapshots = links.snapshots] {
            auto port = routes->port();
            port.realtimeDevice = [snapshots](std::string_view id) {
                return snapshots->realtimeDevice(id);
            };
            return port;
        })
        .use_worker_state<access::AccessWorker>([allow = process.allowPrivateOutbound] {
            return access::AccessWorker{ .allowPrivateOutbound = allow };
        })
        .use_worker_state<service::common::AccessControlPort>(&service::access::controlPort)
        .use_worker_state<service::common::CommandDispatchPort>(&service::command::dispatchPort)
        .use_worker_state<service::common::EdgeSnapshotPort>(&service::edge::snapshotPort)
        .use_worker_state<service::common::EdgeNodePort>([sessions] {
            return edge::nodePort(sessions);
        })
        .use_worker_state<service::common::EdgeSerialPort>(&service::edge::serial_debug::serialPort)
        .use_worker_state<service::common::EdgeTerminalPort>(&service::edge::terminal_state::terminalPort)
        .use_worker_state<common::EdgeFirmwarePort>([signals = links.signals] {
            return common::EdgeFirmwarePort{ .scheduleFirmwareCleanup = [signals] {
                signals->firmware.request();
            } };
        })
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
        .use_worker_state<service::common::AuthTokenConfig>(
            [config = service::common::AuthTokenConfig{
                 .accessSecret = process.jwtAccessSecret,
                 .refreshSecret = process.jwtRefreshSecret,
                 .accessExpiresIn = process.jwtExpiresIn,
                 .refreshExpiresIn = process.jwtRefreshExpiresIn,
             }] {
                return config;
            }
        )
        .use_worker_state<service::message::vpn::VpnHubDefaults>([defaults = service::message::vpn::VpnHubDefaults{
                                                                      .publicKey = vpnConfig.hub.publicKey,
                                                                      .endpoint = vpnConfig.hub.endpoint,
                                                                      .listenPort = vpnConfig.hub.listenPort,
                                                                  }] {
            return defaults;
        })
        .use_worker_state<service::edge::config::PlatformIdentity>([platformId = edgeConfig.platformId] {
            return service::edge::config::PlatformIdentity{ platformId };
        })
        .use_worker_state<service::edge_node::FirmwareStorageConfig>([directory = edgeConfig.firmwareDirectory] {
            return service::edge_node::FirmwareStorageConfig{ directory };
        })
        .use_worker_state<service::edge::gateway::transport::ConnectionDriver>([] {
            return service::edge::gateway::transport::ConnectionDriver{
                &service::edge::gateway::GatewayRuntime::runConnection
            };
        })
        .use_worker_state<service::edge::SessionDispatcher>()
        .use_worker_state<service::common::InternalMetricsConfig>([token = process.internalMetricsToken] {
            return service::common::InternalMetricsConfig{ .token = token };
        })
        .use_worker_state<service::common::LiveSessionPort>(&service::live::session::port);
}

} // namespace service::assembly
