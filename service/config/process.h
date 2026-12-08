#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <ruvia/db_config.h>
#include <ruvia/env.h>
#include <ruvia/http_client_ip.h>
#include <ruvia/ip_address.h>
#include <ruvia/redis_config.h>

#include "service/utils/network.h"
#include "service/utils/text.h"

namespace service::config {

struct ProcessConfig final {
    ruvia::db_config database;
    ruvia::redis_config redis;
    std::string host{ "0.0.0.0" };
    std::uint16_t port{ 1102 };
    std::optional<unsigned> serviceWorkers;
    std::optional<unsigned> collectorWorkers;
    // 每个已提交响应记一行访问日志（方法、路径、状态、耗时）；集成测试夹具开启用于排查请求时序。
    bool accessLog{ false };
    std::vector<std::string> trustedProxies;
    bool allowPrivateOutbound{ false };
    std::string publicIpEndpoint;
    std::string internalMetricsToken;
    std::string secretKey;
    std::optional<std::string> initialAdminPassword;

    static std::string requiredSecret(const ruvia::env& env, std::string_view name, std::size_t minLength = 32) {
        const auto value = env.get(name);
        if (!value || value->size() < minLength) {
            throw std::invalid_argument(std::string(name) + " must contain at least " + std::to_string(minLength) + " characters");
        }
        return std::string(*value);
    }

    static std::vector<std::string> parseTrustedProxies(std::string_view raw) {
        std::vector<std::string> result;
        std::size_t pos = 0;
        while (pos < raw.size()) {
            const auto comma = raw.find(',', pos);
            const auto piece = comma == std::string_view::npos ? raw.substr(pos) : raw.substr(pos, comma - pos);
            auto trimmed = service::utils::trim(piece);
            if (!trimmed.empty()) {
                result.push_back(std::move(trimmed));
            }
            if (comma == std::string_view::npos) {
                break;
            }
            pos = comma + 1;
        }
        if (!result.empty()) {
            ruvia::http_client_ip_options options;
            options.enabled_ = true;
            options.trusted_proxies_ = result;
            (void)ruvia::http_client_ip_extractor(options);
        }
        return result;
    }

    static std::string validatePublicIpEndpoint(std::string_view raw, bool allowPrivateOutbound) {
        auto trimmed = service::utils::trim(raw);
        if (trimmed.empty()) {
            return {};
        }
        for (const unsigned char ch : trimmed) {
            if (ch <= 0x20 || ch == 0x7f) {
                throw std::invalid_argument("PUBLIC_IP_ENDPOINT contains invalid whitespace or control characters");
            }
        }
        bool isHttps = false;
        std::string_view rest;
        if (trimmed.starts_with("https://")) {
            isHttps = true;
            rest = std::string_view(trimmed).substr(8);
        } else if (trimmed.starts_with("http://")) {
            if (!allowPrivateOutbound) {
                throw std::invalid_argument("PUBLIC_IP_ENDPOINT requires https:// unless IOT_ALLOW_PRIVATE_OUTBOUND=true");
            }
            rest = std::string_view(trimmed).substr(7);
        } else {
            throw std::invalid_argument("PUBLIC_IP_ENDPOINT must use https:// scheme");
        }
        if (rest.find('?') != std::string_view::npos || rest.find('#') != std::string_view::npos) {
            throw std::invalid_argument("PUBLIC_IP_ENDPOINT must not include query or fragment");
        }
        const auto slash = rest.find('/');
        const auto authority = slash == std::string_view::npos ? rest : rest.substr(0, slash);
        service::utils::network::HostPort hostPort;
        if (service::utils::network::parseAuthority(authority, isHttps ? "443" : "80", hostPort) !=
            service::utils::network::AuthorityError::None) {
            throw std::invalid_argument("PUBLIC_IP_ENDPOINT has invalid host or port");
        }
        if (const auto ip = ruvia::ip_address::try_parse(hostPort.host)) {
            if (!service::utils::network::isAllowedOutboundAddress(*ip, allowPrivateOutbound)) {
                throw std::invalid_argument("PUBLIC_IP_ENDPOINT target IP is forbidden by outbound SSRF policy");
            }
        }
        return trimmed;
    }

    static ProcessConfig fromEnv(const ruvia::env& env, bool requireRuntimeSecrets = true) {
        ProcessConfig config;
        config.database.driver_ = ruvia::db_driver::postgresql;
        config.database.tls_.mode_ = ruvia::client_tls_mode::disabled;
        if (const auto value = env.get("DB_HOST")) {
            config.database.host_.assign(*value);
        }
        if (const auto value = env.get("DB_USERNAME")) {
            config.database.username_.assign(*value);
        }
        if (const auto value = env.get("DB_PASSWORD")) {
            config.database.password_.assign(*value);
        }
        if (const auto value = env.get("DB_DATABASE")) {
            config.database.database_.assign(*value);
        }
        config.database.port_ = env.get<std::uint16_t>("DB_PORT").value_or(5432);
        config.database.acquire_timeout_ = std::chrono::seconds(5);
        config.database.connect_timeout_ = std::chrono::seconds(5);
        config.database.command_timeout_ = std::chrono::seconds(30);
        // 保留逐语句超时，不为大型事务和历史迁移新增整段截止时间。
        config.database.transaction_timeout_ = std::nullopt;
        config.redis.tls_.mode_ = ruvia::client_tls_mode::disabled;
        if (const auto value = env.get("REDIS_HOST")) {
            config.redis.host_.assign(*value);
        }
        if (const auto value = env.get("REDIS_PASSWORD")) {
            config.redis.password_.assign(*value);
        }
        config.redis.port_ = env.get<std::uint16_t>("REDIS_PORT").value_or(6379);
        config.redis.database_ = env.get<std::uint32_t>("REDIS_DATABASE").value_or(0);
        const auto poolSize = env.get<unsigned>("REDIS_POOL_SIZE_PER_WORKER").value_or(2U);
        if (poolSize == 0 || poolSize > 16) {
            throw std::invalid_argument("REDIS_POOL_SIZE_PER_WORKER must be between 1 and 16");
        }
        config.redis.pool_size_per_worker_ = poolSize;
        config.host = std::string(env.get("HOST").value_or("0.0.0.0"));
        config.port = env.get<std::uint16_t>("PORT").value_or(1102);
        config.serviceWorkers = env.get<unsigned>("SERVICE_WORKERS");
        config.collectorWorkers = env.get<unsigned>("COLLECTOR_WORKERS");
        config.accessLog = env.get<bool>("HTTP_ACCESS_LOG").value_or(false);
        config.trustedProxies = parseTrustedProxies(env.get("TRUSTED_PROXIES").value_or(""));
        config.allowPrivateOutbound = env.get<bool>("IOT_ALLOW_PRIVATE_OUTBOUND").value_or(false);
        config.publicIpEndpoint = validatePublicIpEndpoint(env.get("PUBLIC_IP_ENDPOINT").value_or(""), config.allowPrivateOutbound);
        if (const auto token = env.get("INTERNAL_METRICS_TOKEN")) {
            const auto trimmed = service::utils::trim(*token);
            if (!trimmed.empty()) {
                if (trimmed.size() < 16) {
                    throw std::invalid_argument("INTERNAL_METRICS_TOKEN must contain at least 16 characters");
                }
                config.internalMetricsToken = trimmed;
            }
        }
        if (const auto initialPassword = env.get("IOT_INITIAL_ADMIN_PASSWORD")) {
            if (!initialPassword->empty()) {
                if (initialPassword->size() < 12) {
                    throw std::invalid_argument("IOT_INITIAL_ADMIN_PASSWORD must contain at least 12 characters");
                }
                config.initialAdminPassword = std::string(*initialPassword);
            }
        }
        if (requireRuntimeSecrets) {
            const auto accessSecret = requiredSecret(env, "JWT_SECRET", 32);
            const auto refreshSecret = requiredSecret(env, "JWT_REFRESH_SECRET", 32);
            if (accessSecret == refreshSecret) {
                throw std::invalid_argument("JWT_REFRESH_SECRET must differ from JWT_SECRET");
            }
            config.secretKey = requiredSecret(env, "IOT_SECRET_KEY", 32);
            if (const auto expires = env.get("JWT_EXPIRES_IN"); expires && !expires->empty()) {
                (void)service::utils::parsePositiveDuration(*expires, "JWT_EXPIRES_IN");
            }
            if (const auto refreshExpires = env.get("JWT_REFRESH_EXPIRES_IN"); refreshExpires && !refreshExpires->empty()) {
                (void)service::utils::parsePositiveDuration(*refreshExpires, "JWT_REFRESH_EXPIRES_IN");
            }
        } else if (const auto key = env.get("IOT_SECRET_KEY"); key && !key->empty()) {
            if (key->size() < 32) {
                throw std::invalid_argument("IOT_SECRET_KEY must contain at least 32 characters");
            }
            config.secretKey = std::string(*key);
        }
        return config;
    }
};

struct WorkerBudget final {
    unsigned cpu{};
    unsigned gb28181{};
    std::size_t service{};
    std::size_t collector{};

    static WorkerBudget resolve(const ProcessConfig& config, bool mediaEnabled, unsigned mediaThreads) {
        const auto cpu = std::max(2U, std::thread::hardware_concurrency());
        const auto reserved = mediaEnabled ? 2U * std::max(1U, mediaThreads) : 0U;
        const auto business = std::max(2U, cpu > reserved ? cpu - reserved : 0U);
        const auto count = [](std::optional<unsigned> configured, unsigned automatic, const char* name) {
            const auto value = configured.value_or(automatic);
            if (value == 0 || value > 64) {
                throw std::invalid_argument(std::string(name) + " must be between 1 and 64");
            }
            return static_cast<std::size_t>(value);
        };
        return { cpu, reserved, count(config.serviceWorkers, (business + 1U) / 2U, "SERVICE_WORKERS"), count(config.collectorWorkers, business / 2U, "COLLECTOR_WORKERS") };
    }
};

} // namespace service::config
