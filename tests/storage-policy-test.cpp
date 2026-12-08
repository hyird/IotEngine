#include <algorithm>
#include <asio.hpp>
#include <iostream>
#include <span>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <ruvia/db_migration.h>

#include "service/config/schema.h"
#include "service/config/storage.h"

namespace storage = service::config;

// The public migrator validates the complete plan before attempting a connection.
// Reserve a non-listening port so that a valid plan deterministically reaches
// connection failure, while invalid SQL or duplicate IDs still fail validation.
void validateMigrations(std::span<const ruvia::db_migration> migrations) {
    asio::io_context io;
    asio::ip::tcp::acceptor reserved(io);
    reserved.open(asio::ip::tcp::v4());
    reserved.bind({ asio::ip::address_v4::loopback(), 0 });
    ruvia::db_config config;
    config.driver_ = ruvia::db_driver::postgresql;
    config.tls_.mode_ = ruvia::client_tls_mode::disabled;
    config.port_ = reserved.local_endpoint().port();
    config.connect_timeout_ = std::chrono::milliseconds(10);
    try {
        (void)ruvia::db_migrator::run(config, migrations);
    } catch (const ruvia::db_error& error) {
        if (error.code() == ruvia::backend_error_code::connect_failed ||
            error.code() == ruvia::backend_error_code::timeout) {
            return;
        }
        throw;
    }
    throw std::runtime_error("reserved database port unexpectedly accepted a connection");
}

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename Action>
void requireInvalid(Action&& action, const char* message) {
    try {
        action();
    } catch (const std::invalid_argument&) {
        return;
    }
    throw std::runtime_error(message);
}

int main() {
    try {
        storage::DeviceDataStoragePolicy defaults;
        storage::validateDeviceDataStoragePolicy(defaults);
        require(defaults.compressionEnabled, "compression must default to enabled");
        require(defaults.chunkIntervalHours == 168, "device_data chunks must default to seven days");
        require(defaults.compressionAfterHours == 168, "device_data compression must default to seven days");
        require(defaults.mutableWindowHours == 48, "device_data mutable window must default to two days");

        require(storage::parseStoragePolicyFlag("flag", "ON"), "case-insensitive true flag parsing failed");
        require(!storage::parseStoragePolicyFlag("flag", "false"), "false flag parsing failed");
        require(storage::parseStoragePolicyHours("hours", "168") == 168, "hour parsing failed");
        requireInvalid(
            [] {
                (void)storage::parseStoragePolicyHours("hours", "7d");
            },
            "hour parsing must reject unit suffixes"
        );

        auto unsafe = defaults;
        unsafe.compressionAfterHours = unsafe.mutableWindowHours;
        requireInvalid(
            [&unsafe] {
                storage::validateDeviceDataStoragePolicy(unsafe);
            },
            "compression must not overlap the mutable write-back window"
        );

        unsafe.compressionEnabled = false;
        storage::validateDeviceDataStoragePolicy(unsafe);

        require(!storage::deviceDataStoragePolicyStatement(defaults, {}), "a matching installation must not be changed");

        const auto enabled = storage::deviceDataStoragePolicyStatement(defaults, { .chunkInterval = true, .compression = true }).value();
        require(enabled.starts_with("DO "), "storage policy operations must compile into one transaction");
        require(enabled.find("remove_compression_policy") != std::string::npos, "policy replacement must remove the previous job");
        require(enabled.find("set_chunk_time_interval") != std::string::npos, "configured chunk interval was not rendered");
        require(enabled.find("device_data_acquisition") != std::string::npos, "storage policy must also cover device_data_acquisition");
        require(enabled.find("make_interval") != std::string::npos && enabled.find("168") != std::string::npos, "configured policy intervals were not rendered");
        require(enabled.find("add_compression_policy") != std::string::npos, "enabled policy must add the compression job");
        require(enabled.find(storage::kSchemaMigrationTable) == std::string::npos, "storage policy must not touch schema migration history");

        const auto chunkOnly = storage::deviceDataStoragePolicyStatement(defaults, { .chunkInterval = true }).value();
        require(chunkOnly.find("set_chunk_time_interval") != std::string::npos, "chunk change must set the chunk interval");
        require(chunkOnly.find("compression_policy") == std::string::npos, "chunk change must keep the installed compression job");

        const auto compressionOnly = storage::deviceDataStoragePolicyStatement(defaults, { .compression = true }).value();
        require(compressionOnly.find("set_chunk_time_interval") == std::string::npos, "compression change must keep the chunk interval");
        require(compressionOnly.find("add_compression_policy") != std::string::npos, "compression change must replace the job");

        auto disabled = defaults;
        disabled.compressionEnabled = false;
        const auto disabledStatement = storage::deviceDataStoragePolicyStatement(disabled, { .chunkInterval = true, .compression = true }).value();
        require(disabledStatement.find("remove_compression_policy") != std::string::npos, "disabled policy must remove the compression job");
        require(disabledStatement.find("set_chunk_time_interval") != std::string::npos, "disabled policy must still configure the chunk interval");
        require(disabledStatement.find("add_compression_policy") == std::string::npos, "disabled policy must not add a compression job");

        auto alternate = defaults;
        alternate.chunkIntervalHours = 24;
        alternate.compressionAfterHours = 72;
        alternate.mutableWindowHours = 12;
        const auto alternateStatement = storage::deviceDataStoragePolicyStatement(alternate, { .chunkInterval = true, .compression = true }).value();
        require(alternateStatement.find("24") != std::string::npos && alternateStatement.find("72") != std::string::npos, "storage policy SQL must use configured interval values");

        const std::span<const ruvia::db_migration> migrations(storage::kSchemaMigrations);
        for (const auto& migration : migrations) {
            try {
                validateMigrations(
                    std::span<const ruvia::db_migration>(&migration, 1)
                );
            } catch (const std::invalid_argument& error) {
                throw std::runtime_error("invalid migration " + std::string(migration.id()) + ": " + error.what());
            }
        }
        validateMigrations(migrations);
        const std::vector<ruvia::db_migration> duplicateMigrations{
            ruvia::db_migration({ .id_ = "duplicate", .sql_ = "SELECT 1" }),
            ruvia::db_migration({ .id_ = "DUPLICATE", .sql_ = "SELECT 2" })
        };
        requireInvalid([&] {
            validateMigrations(duplicateMigrations);
        },
                       "public migrator accepted case-insensitive duplicate IDs");
        const std::vector<ruvia::db_migration> multiStatementMigration{
            ruvia::db_migration({ .id_ = "multiple", .sql_ = "SELECT 1; SELECT 2" })
        };
        requireInvalid([&] {
            validateMigrations(multiStatementMigration);
        },
                       "public migrator accepted multiple SQL statements");

        std::cout << "storage policy tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "storage policy test failed: " << error.what() << '\n';
        return 1;
    }
}
