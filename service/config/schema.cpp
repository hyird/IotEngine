#include "service/config/schema.h"

#include <string>
#include <utility>

#include "service/config/migrations/0001_initial/acquisition.h"
#include "service/config/migrations/0001_initial/alerts.h"
#include "service/config/migrations/0001_initial/bindings.h"
#include "service/config/migrations/0001_initial/command.h"
#include "service/config/migrations/0001_initial/database.h"
#include "service/config/migrations/0001_initial/debug_expiry.h"
#include "service/config/migrations/0001_initial/devices.h"
#include "service/config/migrations/0001_initial/edge.h"
#include "service/config/migrations/0001_initial/external_io.h"
#include "service/config/migrations/0001_initial/gb28181.h"
#include "service/config/migrations/0001_initial/identity.h"
#include "service/config/migrations/0001_initial/live.h"
#include "service/config/migrations/0001_initial/open_access.h"
#include "service/config/migrations/0001_initial/outbox.h"
#include "service/config/migrations/0001_initial/sync.h"
#include "service/config/migrations/0001_initial/telemetry.h"
#include "service/config/migrations/0001_initial/vpn.h"
#include "service/config/migrations/0002_binary_packets.h"
#include "service/config/migrations/0003_outbox_wake.h"
#include "service/config/migrations/0004_single_process.h"
#include "service/config/migrations/0005_local_reports.h"
#include "service/config/migrations/0006_local_delivery.h"
#include "service/config/migrations/0007_local_commands.h"
#include "service/config/migrations/0008_local_gb.h"
#include "service/config/migrations/0009_local_changes.h"
#include "service/config/migrations/0010_policy_recovery.h"
#include "service/config/migrations/0011_vpn_config_intent.h"
#include "service/config/migrations/0012_edge_task_delivery.h"
#include "service/config/migrations/0013_command_order.h"
#include "service/config/migrations/0014_local_edge_tasks.h"
#include "service/config/migrations/0015_io_ownership.h"

namespace service::config {

namespace {

// One statement and checksum. Create referenced tables before their dependants,
// then install the triggers after all initial rows are in place.
ruvia::db_migration initialMigration() {
    using namespace migrations::initial;
    std::string sql;
    sql.reserve(96 * 1024);
    sql.append("DO $initial$\nBEGIN\n");
    sql.append(kDatabase);
    sql.append(kIdentity);
    sql.append(kEdge);
    sql.append(kAcquisition);
    sql.append(kDevices);
    sql.append(kTelemetry);
    sql.append(kAlerts);
    sql.append(kSync);
    sql.append(kOpenAccess);
    sql.append(kGb28181);
    sql.append(kCommand);
    sql.append(kOutbox);
    sql.append(kVpn);
    sql.append(kBindings);
    appendExternalIo(sql);
    sql.append(kDebugExpiry);
    sql.append(kLive);
    sql.append("END;\n$initial$;");
    return ruvia::db_migration({ .id_ = "0001_initial", .sql_ = std::move(sql) });
}

} // namespace

const std::vector<ruvia::db_migration> kSchemaMigrations{
    initialMigration(),
    ruvia::db_migration({ .id_ = "0002_binary_packets", .sql_ = std::string(migrations::kBinaryPackets) }),
    ruvia::db_migration({ .id_ = "0003_outbox_wake", .sql_ = std::string(migrations::kOutboxWake) }),
    ruvia::db_migration({ .id_ = "0004_single_process", .sql_ = std::string(migrations::kSingleProcess) }),
    ruvia::db_migration({ .id_ = "0005_local_reports", .sql_ = std::string(migrations::kLocalReports) }),
    ruvia::db_migration({ .id_ = "0006_local_delivery", .sql_ = std::string(migrations::kLocalDelivery) }),
    ruvia::db_migration({ .id_ = "0007_local_commands", .sql_ = std::string(migrations::kLocalCommands) }),
    ruvia::db_migration({ .id_ = "0008_local_gb", .sql_ = std::string(migrations::kLocalGb) }),
    ruvia::db_migration({ .id_ = "0009_local_changes", .sql_ = std::string(migrations::kLocalChanges) }),
    ruvia::db_migration({ .id_ = "0010_policy_recovery", .sql_ = std::string(migrations::kPolicyRecovery) }),
    ruvia::db_migration({ .id_ = "0011_vpn_config_intent", .sql_ = std::string(migrations::kVpnConfigIntent) }),
    ruvia::db_migration({ .id_ = "0012_edge_task_delivery", .sql_ = std::string(migrations::kEdgeTaskDelivery) }),
    ruvia::db_migration({ .id_ = "0013_command_order", .sql_ = std::string(migrations::kCommandOrder) }),
    ruvia::db_migration({ .id_ = "0014_local_edge_tasks", .sql_ = std::string(migrations::kLocalEdgeTasks) }),
    ruvia::db_migration({ .id_ = "0015_io_ownership", .sql_ = std::string(migrations::kIoOwnership) })
};

} // namespace service::config
