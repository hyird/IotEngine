#include "service/config/schema.h"

#include <string>
#include <utility>

#include "service/config/migrations/0001_initial/acquisition.h"
#include "service/config/migrations/0001_initial/acquisition_epoch.h"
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
#include "service/config/migrations/0002_database_paths/replay.h"
#include "service/config/migrations/0002_database_paths/storage.h"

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
    appendAcquisitionEpoch(sql);
    sql.append(kDebugExpiry);
    appendLive(sql);
    sql.append("END;\n$initial$;");
    return ruvia::db_migration({ .id_ = "0001_initial", .sql_ = std::move(sql) });
}

ruvia::db_migration databasePathsMigration() {
    using namespace migrations::database_paths;
    std::string sql("DO $paths$\nBEGIN\n");
    sql.append(kReplay);
    sql.append(kStorage);
    sql.append("END;\n$paths$;");
    return ruvia::db_migration({ .id_ = "0002_database_paths", .sql_ = std::move(sql) });
}

} // namespace

const std::vector<ruvia::db_migration> kSchemaMigrations = [] {
    std::vector<ruvia::db_migration> migrations;
    migrations.push_back(initialMigration());
    migrations.push_back(databasePathsMigration());
    return migrations;
}();

} // namespace service::config
