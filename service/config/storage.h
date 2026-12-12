#pragma once

#include <algorithm>
#include <array>
#include <cctype>
#include <charconv>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/db_executor.h>
#include <ruvia/db_pg.h>
#include <ruvia/env.h>
#include <ruvia/task.h>

#include "service/common/advisory_lock.h"

namespace service::config {

struct DeviceDataStoragePolicy final {
    bool compressionEnabled{ true };
    std::int64_t chunkIntervalHours{ 7 * 24 };
    std::int64_t compressionAfterHours{ 7 * 24 };
    std::int64_t mutableWindowHours{ 2 * 24 };
};

inline constexpr std::int64_t kMaximumStoragePolicyHours = 10 * 365 * 24;

inline bool parseStoragePolicyFlag(std::string_view name, std::string_view value) {
    std::string normalized(value);
    std::transform(normalized.begin(), normalized.end(), normalized.begin(), [](unsigned char ch) {
        return static_cast<char>(std::tolower(ch));
    });
    if (normalized == "1" || normalized == "true" || normalized == "yes" ||
        normalized == "on") {
        return true;
    }
    if (normalized == "0" || normalized == "false" || normalized == "no" ||
        normalized == "off") {
        return false;
    }
    throw std::invalid_argument(std::string(name) + " must be true/false, yes/no, on/off, or 1/0");
}

inline std::int64_t parseStoragePolicyHours(std::string_view name, std::string_view value, bool allowZero = false) {
    std::int64_t hours{};
    const auto [end, error] =
        std::from_chars(value.data(), value.data() + value.size(), hours);
    const auto minimum = allowZero ? 0 : 1;
    if (error != std::errc{} || end != value.data() + value.size() ||
        hours < minimum || hours > kMaximumStoragePolicyHours) {
        throw std::invalid_argument(std::string(name) + " must be an integer between " + std::to_string(minimum) + " and " + std::to_string(kMaximumStoragePolicyHours));
    }
    return hours;
}

inline void validateDeviceDataStoragePolicy(const DeviceDataStoragePolicy& policy) {
    if (policy.chunkIntervalHours <= 0 ||
        policy.chunkIntervalHours > kMaximumStoragePolicyHours) {
        throw std::invalid_argument(
            "DEVICE_DATA_CHUNK_INTERVAL_HOURS is outside the supported range"
        );
    }
    if (policy.compressionAfterHours <= 0 ||
        policy.compressionAfterHours > kMaximumStoragePolicyHours) {
        throw std::invalid_argument(
            "DEVICE_DATA_COMPRESSION_AFTER_HOURS is outside the supported range"
        );
    }
    if (policy.mutableWindowHours < 0 ||
        policy.mutableWindowHours > kMaximumStoragePolicyHours) {
        throw std::invalid_argument(
            "DEVICE_DATA_MUTABLE_WINDOW_HOURS is outside the supported range"
        );
    }
    if (policy.compressionEnabled &&
        policy.compressionAfterHours <= policy.mutableWindowHours) {
        throw std::invalid_argument(
            "DEVICE_DATA_COMPRESSION_AFTER_HOURS must be greater than "
            "DEVICE_DATA_MUTABLE_WINDOW_HOURS while compression is enabled"
        );
    }
}

inline DeviceDataStoragePolicy deviceDataStoragePolicy(const ruvia::env& env) {
    DeviceDataStoragePolicy policy;
    if (const auto value = env.get("DEVICE_DATA_COMPRESSION_POLICY_ENABLED")) {
        policy.compressionEnabled =
            parseStoragePolicyFlag("DEVICE_DATA_COMPRESSION_POLICY_ENABLED", *value);
    }
    if (const auto value = env.get("DEVICE_DATA_CHUNK_INTERVAL_HOURS")) {
        policy.chunkIntervalHours =
            parseStoragePolicyHours("DEVICE_DATA_CHUNK_INTERVAL_HOURS", *value);
    }
    if (const auto value = env.get("DEVICE_DATA_COMPRESSION_AFTER_HOURS")) {
        policy.compressionAfterHours =
            parseStoragePolicyHours("DEVICE_DATA_COMPRESSION_AFTER_HOURS", *value);
    }
    if (const auto value = env.get("DEVICE_DATA_MUTABLE_WINDOW_HOURS")) {
        policy.mutableWindowHours =
            parseStoragePolicyHours("DEVICE_DATA_MUTABLE_WINDOW_HOURS", *value, true);
    }
    validateDeviceDataStoragePolicy(policy);
    return policy;
}

inline ruvia::db_expr storagePolicyHours(std::int64_t hours) {
    const std::array arguments{ ruvia::pg_named_argument{ "hours", ruvia::db_expr::value(hours) } };
    return ruvia::pg_expr::call("make_interval", {}, arguments);
}

// Which parts of the installed device_data policy differ from the configuration.
struct DeviceDataStoragePolicyChanges final {
    bool chunkInterval{};
    bool compression{};
};

// One atomic DO statement applying only the differing parts, or none when the
// installed policy already matches.
inline std::optional<std::string> deviceDataStoragePolicyStatement(
    const DeviceDataStoragePolicy& policy,
    DeviceDataStoragePolicyChanges changes
) {
    validateDeviceDataStoragePolicy(policy);
    if (!changes.chunkInterval && !changes.compression) {
        return std::nullopt;
    }
    ruvia::pg_schema schema;
    auto timescale = schema.timescale();
    if (changes.compression) {
        timescale.remove_compression_policy("device_data", { .if_exists_ = true });
        timescale.remove_compression_policy("device_data_acquisition", { .if_exists_ = true });
    }
    if (changes.chunkInterval) {
        timescale.set_chunk_time_interval("device_data", storagePolicyHours(policy.chunkIntervalHours));
        timescale.set_chunk_time_interval("device_data_acquisition", storagePolicyHours(policy.chunkIntervalHours));
    }
    if (changes.compression && policy.compressionEnabled) {
        timescale.add_compression_policy("device_data", storagePolicyHours(policy.compressionAfterHours), { .if_not_exists_ = true });
        timescale.add_compression_policy("device_data_acquisition", storagePolicyHours(policy.compressionAfterHours), { .if_not_exists_ = true });
    }
    auto statements = schema.compile("device_data_storage_policy");
    if (statements.size() != 1) {
        throw std::logic_error("device_data storage policy must compile to one statement");
    }
    return std::string(statements.front().sql());
}

// Reconciles device_data with the configured policy in one transaction.
// A matching installation is left untouched, so restarts keep the compression
// job; any failure rolls the whole change back. Returns whether it changed.
inline ruvia::task<bool> applyDeviceDataStoragePolicy(
    const ruvia::db_executor& database,
    const DeviceDataStoragePolicy& policy
) {
    validateDeviceDataStoragePolicy(policy);
    return database.in_transaction([policy](ruvia::db_transaction& transaction) -> ruvia::task<bool> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kDeviceDataStoragePolicy);

        const auto hypertables = ruvia::db_expr::list({ ruvia::db_expr::value("device_data"), ruvia::db_expr::value("device_data_acquisition") });
        ruvia::db_query dimension;
        dimension
            .select({ ruvia::pg_expr::filter(ruvia::db_expr::count(), ruvia::db_expr::column("time_interval") == storagePolicyHours(policy.chunkIntervalHours)).as("matching") })
            .from("timescaledb_information.dimensions")
            .where(ruvia::db_expr::column("hypertable_schema") == ruvia::db_expr::value("public"))
            .and_where(ruvia::db_expr::binary(ruvia::db_expr::column("hypertable_name"), ruvia::db_binary_operator::in, hypertables).is_true())
            .and_where(ruvia::db_expr::column("column_name") == ruvia::db_expr::value("report_time"));
        const auto dimensionStatement = dimension.compile(ruvia::db_driver::postgresql);
        const auto dimensions = co_await transaction.query(dimensionStatement.sql(), dimensionStatement.params());

        const auto compressAfter = ruvia::pg_expr::json_get_text(ruvia::db_expr::column("config"), "compress_after").cast(ruvia::db_data_type::interval);
        ruvia::db_query jobs;
        jobs
            .select({ ruvia::db_expr::count().as("jobs"), ruvia::pg_expr::filter(ruvia::db_expr::count(), compressAfter == storagePolicyHours(policy.compressionAfterHours)).as("matching") })
            .from("timescaledb_information.jobs")
            .where(ruvia::db_expr::column("hypertable_schema") == ruvia::db_expr::value("public"))
            .and_where(ruvia::db_expr::binary(ruvia::db_expr::column("hypertable_name"), ruvia::db_binary_operator::in, hypertables).is_true())
            .and_where(ruvia::db_expr::column("proc_name") == ruvia::db_expr::value("policy_compression"));
        const auto jobStatement = jobs.compile(ruvia::db_driver::postgresql);
        const auto installedJobs = co_await transaction.query(jobStatement.sql(), jobStatement.params());

        const auto jobCount = installedJobs.front()[0].as<std::int64_t>().value();
        const auto matchingJobs = installedJobs.front()[1].as<std::int64_t>().value();
        const DeviceDataStoragePolicyChanges changes{
            .chunkInterval = dimensions.front()[0].as<std::int64_t>().value() != 2,
            .compression = policy.compressionEnabled ? jobCount != 2 || matchingJobs != 2 : jobCount != 0,
        };
        const auto statement = deviceDataStoragePolicyStatement(policy, changes);
        if (statement) {
            (void)co_await transaction.execute(*statement);
        }
        co_return statement.has_value();
    });
}

} // namespace service::config
