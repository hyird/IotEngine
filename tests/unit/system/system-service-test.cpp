#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <iostream>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/controller.h>
#include <ruvia/env.h>
#include <ruvia/model_json.h>
#include <ruvia/test_app.h>

#include "service/common/command/command.message.h"
#include "service/common/database/entity_patch.h"
#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/observability/observability.message.h"
#include "service/common/observability/observability.port.h"
#include "service/common/vpn/vpn.message.h"
#include "service/config/process.h"
#include "service/entities/identity.entity.h"
#include "service/features/live/hub/hub.processor.h"
#include "service/features/observability/runtime_diagnostics.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/modules/alert/alert.types.h"
#include "service/modules/system/auth/auth.controller.h"
#include "service/modules/system/auth/auth.service.h"
#include "service/modules/system/dept/dept.types.h"
#include "service/modules/system/operations/operations.controller.h"
#include "service/modules/system/role/role.types.h"
#include "service/modules/system/user/user.types.h"
#include "service/utils/crypto.h"
#include "service/utils/network.h"
#include "service/utils/text.h"

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

std::atomic<int> permissionChecks{ 0 };

service::middleware::AccessTokenCheck verifyProbeToken(ruvia::context&, std::string_view token) {
    if (token == "valid") {
        return { service::middleware::AccessTokenState::valid, "user-1" };
    }
    if (token == "revoked" || token == "stale") {
        return { service::middleware::AccessTokenState::valid, std::string(token) };
    }
    if (token == "expired") {
        return { service::middleware::AccessTokenState::expired, {} };
    }
    return { service::middleware::AccessTokenState::invalid, {} };
}

ruvia::task<service::common::Result<void>> requireProbePermission(service::middleware::RequestContext&, std::string_view userId, std::string_view permission) {
    ++permissionChecks;
    if (userId != "user-1" || permission != "probe:allowed") {
        co_return service::common::err(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    co_return service::common::Result<void>{};
}

RUVIA_MODEL(ProbeSnapshot, RUVIA_REQUIRED_FIELD(user, ruvia::model_string));

ruvia::task<service::common::Result<std::string>> probeUserSnapshot(service::middleware::RequestContext& request) {
    ProbeSnapshot snapshot;
    snapshot.set<"user">(request.userId);
    co_return ruvia::to_json(snapshot);
}

ruvia::task<ruvia::http_response> renderError(ruvia::context& c, ruvia::http_error_view info) {
    co_return c.text(std::string(info.code()) + ":" + std::string(info.message()), { .status_ = info.status() });
}

class AuthProbeController final {
  public:
    RUVIA_CONTROLLER_GROUP("/probe", service::middleware::AuthMiddleware)
    RUVIA_ROUTES_BEGIN(AuthProbeController)
    RUVIA_GET("/me", me);
    RUVIA_GET("/allowed", me, service::middleware::PermissionMiddleware<"probe:allowed">);
    RUVIA_GET("/denied", me, service::middleware::PermissionMiddleware<"probe:denied">);
    RUVIA_GET("/snapshot", snapshot);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> me(ruvia::buffered_context& c) {
        const auto user = service::middleware::requireAuth(c);
        co_return c.text(std::string_view(user.userId));
    }

    ruvia::task<ruvia::http_response> snapshot(ruvia::buffered_context& c) {
        const auto* user = &c.state().get<service::middleware::AuthenticatedUserSnapshot>();
        if (user->query == nullptr) {
            co_return c.text(std::string_view("none"));
        }
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto payload = co_await user->query(request);
        if (!payload) {
            co_return service::common::errorResponse(c, payload.error());
        }
        co_return c.text(std::string_view(*payload));
    }
};

ruvia::test_request probe(std::string_view path, std::optional<std::string_view> token) {
    auto request = ruvia::test_request::get(path);
    if (token) {
        request.set_header("Authorization", "Bearer " + std::string(*token));
    }
    return request;
}

void requireResponse(ruvia::test_app& app, const ruvia::test_request& request, std::uint16_t status, std::string_view body, const char* message) {
    const auto response = app.dispatch(request);
    if (response.status().value() != status || response.body() != body) {
        std::cerr << "status=" << response.status().value() << " body=" << response.body() << '\n';
        throw std::runtime_error(message);
    }
}

void requireErrorJson(ruvia::test_app& app, const ruvia::test_request& request, std::uint16_t status, std::int64_t code, std::string_view messageText, const char* message) {
    const auto response = app.dispatch(request);
    const auto parsed = ruvia::parse_json<service::common::ErrorResponse>(response.body());
    if (response.status().value() != status || !parsed || parsed->get<"code">() != code || !parsed->get<"message">() || parsed->get<"message">()->view() != messageText) {
        std::cerr << "status=" << response.status().value() << " body=" << response.body() << '\n';
        throw std::runtime_error(message);
    }
}

void requireInjectedAuthentication() {
    ruvia::test_app app;
    app.controllers<AuthProbeController, service::auth::AuthController>();
    app.use_worker_state<service::middleware::AuthPort>([] {
        return service::middleware::AuthPort{
            .verifyAccessToken = &verifyProbeToken,
            .requirePermission = &requireProbePermission,
            .currentUserSnapshot = &probeUserSnapshot,
            .verifySession = [](ruvia::context&, service::middleware::AccessTokenCheck& check) -> ruvia::task<service::common::Result<void>> {
                if (check.userId == "stale") {
                    co_return service::common::err(service::common::kTokenInvalidErrorCode, "Token 已失效", 401);
                }
                co_return service::common::Result<void>{};
            },
            .isRevoked = [](ruvia::context&, const service::middleware::AuthenticatedUser& user) {
                return user.userId == "revoked";
            }
        };
    });
    app.on_error(&renderError);

    requireErrorJson(app, probe("/probe/me", std::nullopt), 401, 11004, "未登录", "missing token must be rejected as not logged in");
    requireErrorJson(app, probe("/probe/me", "expired"), 401, 11005, "Token 已过期", "expired token must be rejected");
    requireErrorJson(app, probe("/probe/me", "forged"), 401, 11006, "Token 无效", "invalid token must be rejected");
    requireErrorJson(app, probe("/probe/me", "revoked"), 401, 11006, "Token 已失效", "revoked token reached handler");
    requireErrorJson(app, probe("/probe/me", "stale"), 401, 11006, "Token 已失效", "stale session reached handler");
    requireResponse(app, probe("/probe/me", "valid"), 200, "user-1", "valid token must reach the handler");

    permissionChecks = 0;
    requireErrorJson(app, probe("/probe/denied", std::nullopt), 401, 11004, "未登录", "authentication must run before permission");
    requireErrorJson(app, probe("/probe/allowed", "forged"), 401, 11006, "Token 无效", "invalid token must not reach permission");
    auto duplicate = probe("/probe/allowed", "valid");
    duplicate.append_header("authorization", "Bearer valid");
    // Ruvia rejects repeated singleton fields before dispatching to the middleware.
    require(app.dispatch(duplicate).status().value() == 400, "duplicate credentials reached permission middleware");
    auto logout = ruvia::test_request::post("/v1/auth/logout");
    logout.set_header("Authorization", "Bearer expired").append_header("authorization", "Bearer valid");
    require(app.dispatch(logout).status().value() == 400, "logout accepted ambiguous credentials");
    require(permissionChecks == 0, "permission ran for an unauthenticated request");
    requireErrorJson(app, probe("/probe/denied", "valid"), 403, 11007, "无权限", "missing permission must be forbidden");
    requireResponse(app, probe("/probe/allowed", "valid"), 200, "user-1", "granted permission must reach the handler");
    require(permissionChecks == 2, "permission middleware did not check each protected request once");

    requireResponse(app, probe("/probe/snapshot", "valid"), 200, "none", "user snapshot bound without X-SSE-User");
    auto sse = probe("/probe/snapshot", "valid");
    sse.set_header("X-SSE-User", "1");
    requireResponse(app, sse, 200, "{\"user\":\"user-1\"}", "X-SSE-User did not bind the injected user snapshot");
}

void requireUnwiredAuthenticationFailsClosed() {
    ruvia::test_app app;
    app.controllers<AuthProbeController>();
    app.use_worker_state<service::middleware::AuthPort>([] {
        return service::middleware::AuthPort{ &verifyProbeToken, &requireProbePermission, &probeUserSnapshot };
    });
    app.on_error(&renderError);
    requireErrorJson(app, probe("/probe/me", std::nullopt), 401, 11004, "未登录", "missing token must still be rejected");
    requireErrorJson(app, probe("/probe/me", "valid"), 500, 10004, "认证能力未装配", "unwired authentication must fail closed");
    requireErrorJson(app, probe("/probe/allowed", "valid"), 500, 10004, "认证能力未装配", "unwired permission must fail closed");
}

ruvia::model_array<ruvia::model_string> permissionList(std::initializer_list<std::string_view> values) {
    ruvia::model_array<ruvia::model_string> result;
    for (const auto value : values) {
        result.emplace_back(value);
    }
    return result;
}

void requirePermissionRejected(std::initializer_list<std::string_view> values, std::string_view message) {
    const auto result = service::role::permissionsJson(permissionList(values));
    require(!result.has_value(), "role permission validation accepted an invalid code");
    require(result.error().status == 400 && result.error().code == 13005 && result.error().message == message, "role permission rejection changed code or message");
}

void requirePublicOptions() {
    const auto users = [] {
        ruvia::entity_rows<service::entities::UserEntity> rows;
        service::entities::UserEntity user;
        user.set<"id">("u1").set<"username">("a\"b").set<"nickname">("").set<"password_hash">("private").set<"token_version">(7).set<"email">("private");
        rows.push_back(std::move(user));
        return service::common::ok<service::user::UserOptionsResponse>(ruvia::project_as<service::identity::UserOptionDto>(std::move(rows)));
    }();
    require(ruvia::to_json(users) == R"({"code":0,"message":"ok","data":[{"id":"u1","username":"a\"b"}]})", "user options exposed private columns or lost the public name");

    ruvia::entity_rows<service::entities::RoleEntity> rows;
    service::entities::RoleEntity role;
    role.set<"id">("r1").set<"name">("Viewer").set<"code">("viewer").set<"permissions">(R"(["*"])").set<"description">("private");
    rows.push_back(std::move(role));
    const auto roles = service::common::ok<service::role::RoleOptionsResponse>(ruvia::project_as<service::role::RoleOptionView>(std::move(rows)));
    require(ruvia::to_json(roles) == R"({"code":0,"message":"ok","data":[{"id":"r1","name":"Viewer","code":"viewer"}]})", "role options must not expose permission details");
}

void requireRolePermissionValidation() {
    const auto emptyJson = service::role::permissionsJson(std::nullopt);
    require(emptyJson && *emptyJson == "[]", "missing permissions must store an empty array");
    const auto encoded = service::role::permissionsJson(permissionList({ "iot:device:query", "a\"b" }));
    require(encoded && *encoded == R"(["iot:device:query","a\"b"])", "role permissions are not encoded as a JSON string array");
    const std::string longest(128, 'p');
    const auto longestJson = service::role::permissionsJson(permissionList({ longest }));
    require(longestJson.has_value(), "128-character permission code rejected on encode");
    const auto roundtrip = service::role::parsePermissions(*longestJson);
    require(roundtrip && roundtrip->size() == 1 && (*roundtrip)[0].view() == longest, "128-character permission code rejected");
    requirePermissionRejected({ "" }, "权限编码不能为空且不能超过 128 个字符");
    requirePermissionRejected({ std::string(129, 'p') }, "权限编码不能为空且不能超过 128 个字符");
    requirePermissionRejected({ "iot:device:query", "bad,permission" }, "权限编码不能包含逗号");
    const auto parsed = service::role::parsePermissions(R"(["iot:device:query","*"])");
    require(parsed && parsed->size() == 2 && (*parsed)[1].view() == "*", "valid stored permissions were lost");
    for (const auto* corrupt : { "{", R"({"*":true})", R"(["*",2])", R"(["read",""])", R"(["read,write"])" }) {
        const auto bad = service::role::parsePermissions(corrupt);
        require(!bad && bad.error().status == 403, "invalid permissions must fail closed");
    }
}

void requireWorkerDiagnostics() {
    using namespace std::chrono_literals;
    using service::observability::RuntimeDiagnostics;
    std::array<RuntimeDiagnostics, 2> workers;
    auto& diagnostics = workers[0];
    diagnostics.identifyWorker(0);
    workers[1].identifyWorker(1);
    workers[1].setComponentStatus("collector", service::observability::ComponentState::Ready);
    const auto missing = workers[1].health();
    require(missing.get<"status">().view() == "not_ready", "missing heartbeat reported ready");
    const auto now = std::chrono::steady_clock::now();
    diagnostics.heartbeat(now);
    workers[1].heartbeat(now - 16s);
    workers[1].incrementCounter("iot_engine_telemetry_samples_total", 7);
    const auto expired = workers[1].health();
    const auto stale = RuntimeDiagnostics::prometheus(workers);
    require(expired.get<"status">().view() == "not_ready" && expired.get<"components">().empty(), "stale Worker published healthy components");
    require(stale.find("iot_engine_ready{worker=\"1\"} 0") != std::string::npos && stale.find("iot_engine_telemetry_samples_total") == std::string::npos, "stale Worker exported live telemetry");
    workers[1].heartbeat(now);
    workers[1].incrementCounter("iot_engine_telemetry_samples_total", 2);
    const auto recovered = RuntimeDiagnostics::prometheus(workers);
    require(recovered.find("iot_engine_ready{worker=\"1\"} 1") != std::string::npos && recovered.find("iot_engine_telemetry_samples_total{worker=\"1\"} 9") != std::string::npos, "recovered Worker lost its counters");
    require(recovered.find("iot_engine_ready{worker=\"0\"} 0") != std::string::npos, "healthy sibling made an unstarted Worker ready");
    const std::string component = "collector\t\"primary\"";
    const std::string alert = "disk\\full\r";
    std::string detail = "line\r\n\t\b\f";
    detail.push_back('\0');
    detail += "可用";
    diagnostics.setComponentStatus(component, service::observability::ComponentState::Ready, detail);
    service::observability::OutboxSample queue{ .worker = "0", .pending = 7 };
    queue.alerts["outbox_pending"] = { true, "queued", 100 };
    const auto earlier = diagnostics.health(&queue);
    queue.worker = "1";
    const auto moved = RuntimeDiagnostics::prometheus(workers, &queue);
    const auto formerSampler = diagnostics.health(&queue);
    const auto currentSampler = workers[1].health(&queue);
    require(earlier.get<"status">().view() == "degraded" && formerSampler.get<"status">().view() == "ready" && currentSampler.get<"status">().view() == "degraded", "queue alert was lost or retained by the previous sampler");
    require(moved.find("iot_engine_outbox_pending{worker=\"1\"} 7") != std::string::npos && moved.find("iot_engine_outbox_pending{worker=\"0\"}") == std::string::npos, "outbox totals were double-counted after a Worker change");
    queue.alerts.at("outbox_pending").active = false;
    const auto cleared = workers[1].health(&queue);
    require(cleared.get<"status">().view() == "ready", "a cleared queue alert left the sampler degraded");
    diagnostics.setAlertState(alert, true, detail);
    const auto snapshot = ruvia::parse_json<service::message::worker_metrics::WorkerHealth>(ruvia::to_json(diagnostics.health()));
    require(snapshot && snapshot->get<"status">().view() == "degraded", "active alert did not produce valid degraded health JSON");
    const auto& entry = snapshot->get<"components">().at(component);
    require(entry.get<"state">().view() == "ready" && entry.get<"detail">().view() == detail, "worker health lost component details");
    require(snapshot->has_value<"alerts">(), "worker health omitted alerts");
    const auto& issue = snapshot->get<"alerts">()->at(alert);
    require(issue.get<"active">() && issue.get<"detail">().view() == detail, "worker health lost alert details");
}

void requireAeadEncryption() {
    const std::string masterKey = "0123456789abcdef0123456789abcdef";
    const std::string otherKey = "abcdef0123456789abcdef0123456789";

    const auto c1 = service::utils::encryptSecret(masterKey, "webhook:1", "secret-token-xyz");
    const auto c2 = service::utils::encryptSecret(masterKey, "webhook:1", "secret-token-xyz");
    require(c1.starts_with("v1:") && c1 != c2, "AEAD ciphertexts must be versioned and non-deterministic");
    require(service::utils::decryptSecret(masterKey, "webhook:1", c1) == "secret-token-xyz", "AEAD decrypt round-trip failed");
    require(service::utils::decryptSecret(masterKey, "webhook:2", c1) == std::nullopt, "wrong AAD must fail AEAD verification");
    require(service::utils::decryptSecret(otherKey, "webhook:1", c1) == std::nullopt, "wrong master key must fail AEAD verification");

    auto tampered = c1;
    tampered.back() = tampered.back() == 'A' ? 'B' : 'A';
    require(service::utils::decryptSecret(masterKey, "webhook:1", tampered) == std::nullopt, "tampered ciphertext must be rejected");
    require(service::utils::decryptSecret(masterKey, "webhook:1", "plain-legacy") == std::nullopt, "unversioned ciphertext must be rejected");

    const auto emptyEnc = service::utils::encryptSecret(masterKey, "sync:1", "");
    require(service::utils::decryptSecret(masterKey, "sync:1", emptyEnc) == "", "empty plaintext AEAD round-trip failed");

    bool rejectedWeakKey = false;
    try {
        (void)service::utils::encryptSecret("short-key", "ctx", "val");
    } catch (const std::invalid_argument&) {
        rejectedWeakKey = true;
    }
    require(rejectedWeakKey, "AEAD must reject master keys shorter than 32 bytes");
}

void requireOutboundSsrfPolicy() {
    using service::utils::network::isAllowedOutboundAddress;
    // Public unicast IPv4/IPv6 allowed regardless of private setting.
    require(isAllowedOutboundAddress("8.8.8.8", false), "public IPv4 rejected");
    require(isAllowedOutboundAddress("2606:4700:4700::1111", false), "public IPv6 rejected");

    // Loopback, RFC1918, CGNAT and ULA denied by default, allowed only with allowPrivate=true.
    for (const auto* priv : { "127.0.0.1", "10.0.0.1", "172.16.5.4", "192.168.1.10", "100.64.0.1", "::1", "::ffff:127.0.0.1", "fc00::1" }) {
        require(!isAllowedOutboundAddress(priv, false), "private/loopback destination must be blocked by default");
        require(isAllowedOutboundAddress(priv, true), "private/loopback destination must be permitted when allowPrivate=true");
    }

    // Metadata, link-local, unspecified and multicast are ALWAYS forbidden.
    for (const auto* never : { "0.0.0.0", "::", "169.254.169.254", "::ffff:169.254.169.254", "fe80::1", "224.0.0.1", "ff02::1", "not-an-ip" }) {
        require(!isAllowedOutboundAddress(never, false), "dangerous address must be blocked when allowPrivate=false");
        require(!isAllowedOutboundAddress(never, true), "dangerous address must remain blocked even when allowPrivate=true");
    }
}

void requireTextAndProcessValidation() {
    using service::config::ProcessConfig;
    require(ProcessConfig::validatePublicIpEndpoint("  https://ip.example.com/ip  ", false) == "https://ip.example.com/ip", "public IP endpoint path or trimming changed");
    require(ProcessConfig::validatePublicIpEndpoint("https://[2606:4700:4700::1111]:443", false) == "https://[2606:4700:4700::1111]:443", "public IPv6 endpoint rejected");
    require(ProcessConfig::validatePublicIpEndpoint("http://[::1]:8080", true) == "http://[::1]:8080", "private HTTP endpoint override failed");
    const auto rejectsEndpoint = [](std::string_view url, bool allowPrivate) {
        try {
            (void)ProcessConfig::validatePublicIpEndpoint(url, allowPrivate);
        } catch (const std::invalid_argument&) {
            return true;
        }
        return false;
    };
    for (const auto url : { "https://[::1]", "https://[::ffff:127.0.0.1]:443", "https://192.168.1.1" }) {
        require(rejectsEndpoint(url, false), "private public-IP lookup host escaped the default outbound policy");
    }
    for (const auto url : { "ws://host", "wss://host", "https://user@host", "https://host/?", "https://host/#", "https://host/bad%2", "https://host:", "https://host:0", "https://host:0443", "https://host:65536", "https://[host]", "https://::1", "https://[::1]:", "https://[::1]junk", "https://bad..example", "https://[::ffff:169.254.169.254]" }) {
        require(rejectsEndpoint(url, true), "private override accepted an invalid or forbidden public-IP endpoint");
    }

    require(service::utils::parsePositiveDuration("30s", "TTL") == std::chrono::seconds(30), "30s failed");
    require(service::utils::parsePositiveDuration("5m", "TTL") == std::chrono::minutes(5), "5m failed");
    require(service::utils::parsePositiveDuration("2h", "TTL") == std::chrono::hours(2), "2h failed");
    require(service::utils::parsePositiveDuration("7d", "TTL") == std::chrono::hours(24 * 7), "7d failed");
    for (const auto* bad : { "", "0s", "-5m", "1w", "abc" }) {
        bool threw = false;
        try {
            (void)service::utils::parsePositiveDuration(bad, "TTL");
        } catch (const std::invalid_argument&) {
            threw = true;
        }
        require(threw, "invalid duration was accepted");
    }

    const std::filesystem::path envPath = std::filesystem::path(IOT_TEST_BUILD_DIRECTORY) / "system-service-test.env";
    auto loadEnv = [&](ruvia::env& loaded, std::string_view content) {
        std::ofstream out(envPath, std::ios::binary | std::ios::trunc);
        out << content;
        out.close();
        loaded.load_dotenv(envPath, { .missing_file_ = ruvia::dotenv_missing_file_policy::require });
    };

    {
        ruvia::env base;
        loadEnv(
            base,
            "JWT_SECRET=01234567890123456789012345678901\n"
            "JWT_REFRESH_SECRET=abcdefghijklmnopqrstuvwxyz012345\n"
            "IOT_SECRET_KEY=secret-key-0123456789abcdef01234\n"
            "TRUSTED_PROXIES=127.0.0.1, 10.0.0.0/8\n"
        );
        const auto okConfig = service::config::ProcessConfig::fromEnv(base, true);
        require(okConfig.trustedProxies.size() == 2 && okConfig.secretKey.size() == 32, "valid ProcessConfig rejected");
        for (const auto count : { 1U, 2U, 64U }) {
            base.set("WORKERS", std::to_string(count));
            const auto budget = service::config::WorkerBudget::resolve(ProcessConfig::fromEnv(base), true, 2);
            require(budget.count == count, "media changed the explicit worker count");
        }
        for (const auto count : { "0", "65", "-1", "1x", "" }) {
            base.set("WORKERS", count);
            bool rejected = false;
            try {
                (void)ProcessConfig::fromEnv(base);
            } catch (const std::invalid_argument&) {
                rejected = true;
            }
            require(rejected, "invalid worker count was accepted");
        }
        base.set("WORKERS", "2");
        for (const auto size : { 2U, 3U, 4U }) {
            base.set("DB_POOL_SIZE_PER_WORKER", std::to_string(size));
            require(ProcessConfig::fromEnv(base).databasePoolSize == size, "PostgreSQL worker budget was ignored");
        }
        for (const auto size : { "1", "5", "-1", "3x", "" }) {
            base.set("DB_POOL_SIZE_PER_WORKER", size);
            bool rejected = false;
            try {
                (void)ProcessConfig::fromEnv(base);
            } catch (const std::invalid_argument&) {
                rejected = true;
            }
            require(rejected, "invalid PostgreSQL worker budget was accepted");
        }
        base.set("DB_POOL_SIZE_PER_WORKER", "2");
        for (const auto key : { "SERVICE_WORKERS", "COLLECTOR_WORKERS" }) {
            ruvia::env legacy;
            legacy.set("JWT_SECRET", "01234567890123456789012345678901");
            legacy.set("JWT_REFRESH_SECRET", "abcdefghijklmnopqrstuvwxyz012345");
            legacy.set("IOT_SECRET_KEY", "secret-key-0123456789abcdef01234");
            legacy.set("WORKERS", "2");
            legacy.set(key, "4");
            bool rejected = false;
            try {
                (void)ProcessConfig::fromEnv(legacy);
            } catch (const std::invalid_argument&) {
                rejected = true;
            }
            require(rejected, "split worker settings were silently ignored");
        }
    }
    {
        ruvia::env sameJwt;
        loadEnv(
            sameJwt,
            "JWT_SECRET=01234567890123456789012345678901\n"
            "JWT_REFRESH_SECRET=01234567890123456789012345678901\n"
            "IOT_SECRET_KEY=secret-key-0123456789abcdef01234\n"
        );
        bool rejected = false;
        try {
            (void)service::config::ProcessConfig::fromEnv(sameJwt, true);
        } catch (const std::invalid_argument&) {
            rejected = true;
        }
        require(rejected, "ProcessConfig must reject identical JWT access and refresh secrets");
    }
    {
        ruvia::env httpEndpoint;
        loadEnv(
            httpEndpoint,
            "JWT_SECRET=01234567890123456789012345678901\n"
            "JWT_REFRESH_SECRET=abcdefghijklmnopqrstuvwxyz012345\n"
            "IOT_SECRET_KEY=secret-key-0123456789abcdef01234\n"
            "PUBLIC_IP_ENDPOINT=http://ip.example.com\n"
        );
        bool rejected = false;
        try {
            (void)service::config::ProcessConfig::fromEnv(httpEndpoint, true);
        } catch (const std::invalid_argument&) {
            rejected = true;
        }
        require(rejected, "ProcessConfig must reject plaintext http PUBLIC_IP_ENDPOINT by default");
    }
    {
        ruvia::env migrateOnly;
        loadEnv(migrateOnly, "DB_DATABASE=iot\n");
        (void)service::config::ProcessConfig::fromEnv(migrateOnly, false);
    }
    std::error_code removeError;
    std::filesystem::remove(envPath, removeError);
}

void requireInternalEndpointGuard() {
    using service::observability::RuntimeDiagnostics;
    std::array<RuntimeDiagnostics, 2> workers;
    for (std::size_t index = 0; index < workers.size(); ++index) {
        workers[index].identifyWorker(index);
        workers[index].setComponentStatus("collector", service::observability::ComponentState::Ready);
        workers[index].heartbeat(std::chrono::steady_clock::now());
    }
    ruvia::test_app app;
    app.controllers<service::system::OperationsController>()
        .set_trusted_proxies(ruvia::trusted_proxy_config{ .cidrs_ = { "127.0.0.1" } })
        .use_worker_state<service::common::DiagnosticsPort>([&workers] {
            return service::common::DiagnosticsPort{
                .health = [&workers](service::common::DiagnosticsPort::Workers& result) {
                    for (const auto& worker : workers) {
                        result.insert_or_assign(worker.workerIndex(), worker.health());
                    }
                },
                .metrics = [&workers] {
                    return RuntimeDiagnostics::prometheus(workers);
                }
            };
        })
        .use_worker_state<service::common::InternalMetricsConfig>([] {
            return service::common::InternalMetricsConfig{ .token = "metrics-token-123456" };
        })
        .on_error(&renderError);

    requireResponse(app, ruvia::test_request::get("/internal/health/live").remote("127.0.0.1"), 200, "{\"status\":\"alive\"}", "direct loopback live check failed");

    auto proxiedExternal = ruvia::test_request::get("/internal/health/live").remote("127.0.0.1");
    proxiedExternal.set_header("X-Forwarded-For", "203.0.113.9");
    require(app.dispatch(proxiedExternal).status().value() == 403, "proxied external /internal request without token must be forbidden");

    require(app.dispatch(ruvia::test_request::get("/internal/health/live").remote("203.0.113.9")).status().value() == 403, "direct external /internal request without token must be forbidden");

    auto wrongToken = ruvia::test_request::get("/internal/health/live").remote("127.0.0.1");
    wrongToken.set_header("Authorization", "Bearer wrong-token");
    require(app.dispatch(wrongToken).status().value() == 401, "invalid internal token must be rejected with 401");

    auto validToken = ruvia::test_request::get("/internal/health/live").remote("203.0.113.9");
    validToken.set_header("Authorization", "Bearer metrics-token-123456");
    requireResponse(app, validToken, 200, "{\"status\":\"alive\"}", "valid internal bearer token must be permitted");

    validToken.remote("127.0.0.1").append_header("authorization", "Bearer wrong-token");
    require(app.dispatch(validToken).status().value() == 400, "duplicate internal credentials fell back to loopback access");

    const auto unavailable = app.dispatch(ruvia::test_request::get("/internal/health/ready").remote("127.0.0.1"));
    const auto health = ruvia::parse_json<service::system::OperationsReadiness>(unavailable.body());
    require(unavailable.status().value() == 503 && health && health->get<"status">().view() == "not_ready", "a healthy Worker masked missing storage");
    require(health->get<"workers">().at("0").get<"status">().view() == "ready" && health->get<"components">().at("collector").get<"state">().view() == "ready", "storage failure hid Worker diagnostics");
    workers[1].setComponentStatus("collector", service::observability::ComponentState::Failed, "connection lost");
    workers[1].setAlertState("backlog", true, "queue full");
    workers[0].setAlertState("backlog", false);
    const auto failure = app.dispatch(ruvia::test_request::get("/internal/health/ready").remote("127.0.0.1"));
    const auto summary = ruvia::parse_json<service::system::OperationsReadiness>(failure.body());
    require(summary && summary->get<"components">().at("collector").get<"detail">().view() == "connection lost", "healthy sibling masked a Worker failure");
    require(summary->get<"alerts">().at("backlog").get<"active">() && summary->get<"workers">().at("0").get<"status">().view() == "ready", "rollup lost the active alert or changed sibling health");
    const auto metrics = app.dispatch(ruvia::test_request::get("/internal/metrics").remote("127.0.0.1"));
    require(metrics.status().value() == 200 && metrics.body().find("iot_engine_ready{worker=\"0\"} 1") != std::string_view::npos, "metrics required a storage connection");
}

void requireJwtSessionRoundtrip() {
    const service::common::AuthTokenConfig tokenConfig{
        .accessSecret = "01234567890123456789012345678901",
        .refreshSecret = "abcdefghijklmnopqrstuvwxyz012345",
        .accessExpiresIn = std::chrono::hours(1),
        .refreshExpiresIn = std::chrono::hours(24 * 30),
    };

    const service::auth::JwtPayload payload{
        .userId = "01950000-0000-7000-8000-000000000001",
        .username = "ali\"ce\\测试",
        .sessionId = "01950000-0000-7000-8000-000000000002",
        .tokenVersion = 3,
    };
    const auto accessToken = service::auth::AuthTokenService::signAccessToken(tokenConfig, payload);
    const auto verified = service::auth::AuthTokenService::verifyAccessToken(tokenConfig, accessToken);
    require(verified.userId == payload.userId, "verified access token lost userId");
    require(verified.username == payload.username, "verified access token lost username");
    require(verified.sessionId == payload.sessionId, "verified access token lost sessionId");
    require(verified.tokenVersion == payload.tokenVersion, "verified access token lost tokenVersion");
    require(verified.expiresAt.has_value(), "verified access token lost its expiration");

    auto tampered = accessToken;
    tampered.back() = tampered.back() == 'a' ? 'b' : 'a';
    bool rejectedTampered = false;
    try {
        (void)service::auth::AuthTokenService::verifyAccessToken(tokenConfig, tampered);
    } catch (const service::auth::JwtInvalidError&) {
        rejectedTampered = true;
    }
    require(rejectedTampered, "tampered JWT signature must fail verification");

    const auto refreshToken = service::auth::AuthTokenService::signRefreshToken(tokenConfig, payload);
    const auto rotated = service::auth::AuthTokenService::signRefreshToken(tokenConfig, payload);
    require(rotated != refreshToken, "refresh rotation must not reissue the same credential");
    require(service::auth::AuthTokenService::verifyRefreshToken(tokenConfig, rotated).sessionId == payload.sessionId, "rotation changed the session identity");
    const auto requireInvalidAccess = [&tokenConfig](std::string_view token, const char* message) {
        try {
            (void)service::auth::AuthTokenService::verifyAccessToken(tokenConfig, token);
        } catch (const service::auth::JwtInvalidError&) {
            return;
        }
        throw std::runtime_error(message);
    };
    requireInvalidAccess(refreshToken, "refresh token must not verify as access token");
    const auto wrongType = service::auth::AuthTokenService::sign(tokenConfig, payload, tokenConfig.accessSecret, "refresh", std::chrono::minutes(5));
    requireInvalidAccess(wrongType, "correct signature cannot override the token type");
    auto negative = payload;
    negative.tokenVersion = -1;
    requireInvalidAccess(service::auth::AuthTokenService::signAccessToken(tokenConfig, negative), "negative token version was accepted");

    ruvia::jwt_sign_options missingSid;
    missingSid.key_ = ruvia::jwt_signing_key::hs256("01234567890123456789012345678901");
    missingSid.issuer_ = "iot-engine";
    missingSid.audience_ = "iot-engine-web";
    missingSid.subject_ = payload.userId;
    missingSid.expires_in_ = std::chrono::minutes(5);
    const std::array<ruvia::jwt_claim_view, 4> noSidClaims{ {
        { .name_ = "user_id", .value_ = payload.userId },
        { .name_ = "username", .value_ = payload.username },
        { .name_ = "token_type", .value_ = "access" },
        { .name_ = "ver", .value_ = "3" },
    } };
    missingSid.claims_ = noSidClaims;
    const auto withoutSid = ruvia::sign_jwt(missingSid).value();
    requireInvalidAccess(withoutSid, "access token without sid must fail verification");
}

void requireAuthSessionCacheAndLiveHub() {
    service::auth::AuthSessionCache cache;
    const std::string userA = "01950000-0000-7000-8000-000000000011";
    const std::string userB = "01950000-0000-7000-8000-000000000012";
    const std::string sessionA1 = "01950000-0000-7000-8000-000000000101";
    const std::string sessionA2 = "01950000-0000-7000-8000-000000000102";
    const std::string sessionB1 = "01950000-0000-7000-8000-000000000201";

    const auto verification = cache.beginVerification();
    cache.applyRevocation("session", sessionA1);
    require(cache.isKnownRevoked(sessionA1, verification.authEpoch), "a late database result could resurrect a logged-out session");
    require(!cache.isKnownRevoked(sessionA2, verification.authEpoch), "logout revoked a sibling session");
    cache.applyRevocation("user", userA);
    require(!cache.isKnownRevoked(sessionA2, verification.authEpoch), "a legacy user event revoked a newer principal");
    require(!cache.isKnownRevoked(sessionB1, verification.authEpoch), "a different user's session was revoked");
    require(cache.needsRecheck(verification), "legacy user event admitted an in-flight stale verification");
    const auto beforeDisconnect = cache.beginVerification();
    cache.applyRevocation("invalidate", {});
    require(cache.needsRecheck(beforeDisconnect), "reconnection admitted a pre-disconnect verification");
    require(!cache.isKnownRevoked(sessionB1, verification.authEpoch), "reconnection revoked a valid principal");
    const auto recovered = cache.beginVerification();
    cache.applyRevocation("all", {});
    require(cache.isKnownRevoked(sessionA2, recovered.authEpoch) && cache.isKnownRevoked(sessionB1, recovered.authEpoch), "global revocation did not reach all users");

    auto hub = std::make_shared<service::live::LiveHub>();
    service::common::LivePort& port = *hub;
    hub->configureChannels("auth:revoke", { "topic:static" });
    int staticConfirmations = 0;
    std::string lastRevokeKind;
    std::string lastRevokeTarget;
    const auto fixed = port.watch({ "topic:static" }, {}, [&staticConfirmations](bool ready) {
        if (ready) {
            ++staticConfirmations;
        }
    });
    hub->onChannelConfirmed("topic:static");
    hub->setAuthRevoke([&](std::string_view kind, std::string_view targetId) {
        lastRevokeKind = kind;
        lastRevokeTarget = targetId;
    });

    int wakes = 0;
    const auto subA = port.subscribe(
        { "topic:device" },
        userA,
        sessionA1,
        [&] {
            ++wakes;
        }
    );
    const auto subB = port.subscribe(
        { "topic:device" },
        userB,
        sessionB1,
        [&] {
        }
    );

    hub->dispatch("topic:device", "dev-1");
    require(wakes == 1, "LiveHub dispatch must wake the matching subscriber");
    const auto drained = subA->drain();
    require(drained.size() == 1 && drained.front().first == "topic:device" && drained.front().second == "dev-1", "drained message mismatch");
    require(!subA->consumeOverflow(), "normal delivery must not set overflow");

    for (std::size_t i = 0; i <= service::live::LiveHub::kMaxQueueDepth; ++i) {
        hub->dispatch("topic:device", "flood");
    }
    require(subA->consumeOverflow() && subA->drain().empty(), "overflow beyond kMaxQueueDepth must collapse queue to overflow");

    {
        const auto scopedHub = std::make_shared<service::live::LiveHub>();
        std::string active = "dev-1";
        int notifications = 0;
        const auto scoped = scopedHub->subscribe({ "topic:packet-debug", "topic:command" }, userA, sessionA1, [&] {
            ++notifications;
        },
                                                 [&active](std::size_t index, std::string_view id) {
                                                     return index == 0 && (id.empty() || id == active);
                                                 });
        scopedHub->dispatch("topic:packet-debug", active);
        active = "dev-2";
        for (std::size_t i = 0; i <= service::live::LiveHub::kMaxQueueDepth; ++i) {
            scopedHub->dispatch("topic:packet-debug", "dev-1");
            scopedHub->dispatch("topic:command", "disabled");
        }
        scopedHub->dispatch("topic:packet-debug", active);
        scopedHub->dispatch("topic:packet-debug", {});
        const auto messages = scoped->drain();
        require(!scoped->consumeOverflow() && notifications == 3 && messages.size() == 3 && messages[0].second == "dev-1" && messages[1].second == "dev-2" && messages[2].second.empty(), "unrelated traffic evicted the current debug scope");
        scopedHub->onSubscriptionLost();
        scopedHub->onSubscriptionReady(true);
        require(scoped->consumeOverflow(), "a scoped subscription skipped recovery");
        scopedHub->dispatch("topic:packet-debug", "dev-1");
        scopedHub->dispatch("topic:packet-debug", active);
        const auto resumed = scoped->drain();
        require(resumed.size() == 1 && resumed[0].second == active, "recovery lost the latest debug scope");
    }
    const auto beforeScope = wakes;
    hub->dispatch("live:session:" + sessionA1, "scope");
    require(wakes == beforeScope && subA->drain().empty() && subB->drain().empty(), "a Pub/Sub message must not impersonate a directed scope update");

    hub->onSubscriptionReady(true);
    require(fixed->confirmed() && staticConfirmations == 1 && lastRevokeKind == "invalidate" && subA->consumeOverflow(), "recovered Pub/Sub subscription must trigger channel, auth and overflow recovery");

    require(subB->consumeOverflow(), "recovery skipped the other subscriber");
    const auto sibling = port.subscribe({}, userA, sessionA2, {});
    int debugRechecks = 0;
    const auto debugWatcher = port.watch({ "auth:revoke" }, [&](std::string_view, std::string_view payload) {
        if (service::message::live::decodeAuthRevoke(payload).matches(userA, sessionA1)) {
            ++debugRechecks;
        }
    });
    hub->dispatch("auth:revoke", service::message::live::encodeAuthRevoke("session", sessionA1));
    require(subA->revoked() && !sibling->revoked() && !subB->revoked(), "session revocation did not isolate the exact login");
    require(debugRechecks == 1, "an open debug connection did not receive the logout");
    hub->dispatch("auth:revoke", service::message::live::encodeAuthRevoke("user", userA));
    require(!sibling->revoked() && sibling->consumeOverflow(), "legacy user events must revalidate rather than close a new login");
    require(!subB->revoked() && !subB->consumeOverflow(), "legacy user events woke an unrelated subscriber");
    require(debugRechecks == 2 && lastRevokeKind == "user" && lastRevokeTarget == userA, "legacy user recheck missed an authorization listener");
    hub->dispatch("auth:revoke", "all");
    require(sibling->revoked() && subB->revoked(), "global revocation must reach every subscriber");
}

void requireResourceAclContracts() {
    constexpr std::array<std::string_view, 10> kExpectedTypes{
        "device",
        "device_group",
        "link",
        "edge_node",
        "open_access_key",
        "open_webhook",
        "sync_task",
        "alert_rule",
        "gb_device",
        "vpn_network",
    };
    for (const auto type : kExpectedTypes) {
        require(service::auth::ResourceAcl::isSupportedResourceType(type), "supported ACL resource type rejected");
    }
    require(!service::auth::ResourceAcl::isSupportedResourceType("tenant"), "unsupported ACL resource type must be rejected");
    require(!service::auth::ResourceAcl::isSupportedResourceType(""), "empty ACL resource type must be rejected");

    ruvia::model_array<ruvia::model_string> validActions;
    validActions.emplace_back("read");
    validActions.emplace_back("write");
    validActions.emplace_back("read");
    require(service::auth::ResourceAcl::normalizeActionsJson(validActions) == "[\"read\",\"write\"]", "normalizeActionsJson must deduplicate actions");

    ruvia::model_array<ruvia::model_string> emptyActions;
    require(!service::auth::ResourceAcl::normalizeActionsJson(emptyActions).has_value(), "empty actions must be rejected");

    ruvia::model_array<ruvia::model_string> badActions;
    badActions.emplace_back("delete");
    require(!service::auth::ResourceAcl::normalizeActionsJson(badActions).has_value(), "unsupported action must be rejected");
}

void requireDomainStateMachinesAndPatchDedup() {
    using namespace service::message::command;
    const auto claimed = CommandStateMachine::transition(CommandStatus::Accepted, CommandAction::Claim);
    require(claimed && *claimed == CommandStatus::Dispatching, "command claim transition failed");
    const auto awaiting = CommandStateMachine::transition(*claimed, CommandAction::DispatchSucceeded);
    require(awaiting && *awaiting == CommandStatus::AwaitingResult, "command dispatch transition failed");
    const auto timedOut = CommandStateMachine::transition(*awaiting, CommandAction::Expire);
    require(timedOut && *timedOut == CommandStatus::Unknown, "in-flight command expiry must become UNKNOWN");
    const auto lateOk = CommandStateMachine::transition(*timedOut, CommandAction::ConfirmSucceeded);
    require(lateOk && *lateOk == CommandStatus::Succeeded, "late receipt must settle UNKNOWN command");
    require(!CommandStateMachine::transition(CommandStatus::Succeeded, CommandAction::Reject).has_value(), "terminal command accepted illegal reject");
    require(terminalState("READBACK_MISMATCH") && !terminalState("AWAITING_RESULT"), "command terminalState predicate broken");

    using namespace service::message::edge;
    const auto running = EdgeTaskStateMachine::transition(EdgeTaskStatus::Pending, EdgeTaskAction::Dispatch);
    require(running && *running == EdgeTaskStatus::Running, "edge task dispatch transition failed");
    const auto accepted = EdgeTaskStateMachine::transition(*running, EdgeTaskAction::Accept);
    require(accepted && *accepted == EdgeTaskStatus::Accepted, "edge task accept transition failed");
    const auto done = EdgeTaskStateMachine::transition(*accepted, EdgeTaskAction::Succeed);
    require(done && *done == EdgeTaskStatus::Succeeded && EdgeTaskStateMachine::isTerminal(*done), "edge task succeed transition failed");
    require(!EdgeTaskStateMachine::transition(*done, EdgeTaskAction::Fail).has_value(), "terminal edge task accepted overwrite");

    using namespace service::message::vpn;
    const auto revoking = VpnPeerStateMachine::transition(VpnPeerStatus::Active, VpnPeerAction::RequestRevoke);
    require(revoking && *revoking == VpnPeerStatus::PendingRevoke, "vpn peer revoke request failed");
    const auto revoked = VpnPeerStateMachine::transition(*revoking, VpnPeerAction::CompleteRevoke);
    require(revoked && *revoked == VpnPeerStatus::Revoked, "vpn peer revoke completion failed");
    const auto reactivated = VpnPeerStateMachine::transition(*revoked, VpnPeerAction::Reactivate);
    require(reactivated && *reactivated == VpnPeerStatus::Active, "vpn peer reactivation failed");

    using namespace service::alert;
    const auto acked = AlertRecordStateMachine::transition(AlertRecordStatus::Active, AlertRecordAction::Acknowledge);
    require(acked && *acked == AlertRecordStatus::Acknowledged, "alert acknowledge transition failed");
    const auto resolved = AlertRecordStateMachine::transition(*acked, AlertRecordAction::Resolve);
    require(resolved && *resolved == AlertRecordStatus::Resolved, "alert resolve transition failed");
    require(!AlertRecordStateMachine::transition(*resolved, AlertRecordAction::Acknowledge).has_value(), "resolved alert accepted acknowledge");

    service::entities::DeptEntity current;
    current.set<"name">("研发部").set<"sort_order">(10).set_null<"code">();
    auto changes = ruvia::parse_json<service::dept::UpdateDeptBody>(R"({"name":"研发部","sort_order":10,"code":null})");
    require(changes.has_value(), "department update rejected an explicit null code");
    changes->set<"status">("disabled");
    service::entities::DeptEntity patch;
    ruvia::apply_model_patch(patch, *changes);
    require(patch.is_null<"code">() && !patch.is_set<"status">(), "department patch confused a missing field with an explicit null");
    service::common::discardUnchangedColumns(patch, current);
    require(!patch.is_dirty(), "discardUnchangedColumns left unchanged columns dirty");
    changes->set<"name">("平台部");
    ruvia::apply_model_patch(patch, *changes);
    service::common::discardUnchangedColumns(patch, current);
    require(patch.get<"name">() == "平台部" && !patch.is_set<"sort_order">(), "discardUnchangedColumns failed to keep changed column only");
}

class RequestAclProbeController final {
  public:
    RUVIA_CONTROLLER_GROUP("/acl-probe")
    RUVIA_ROUTES_BEGIN(RequestAclProbeController)
    RUVIA_GET("/reuse", reuse);
    RUVIA_ROUTES_END

  private:
    ruvia::task<ruvia::http_response> reuse(ruvia::buffered_context& c) {
        const service::middleware::RequestAclSlot aclSlot{};
        const auto aclBinding = c.state().bind(aclSlot);
        service::middleware::RequestContext first(c, "018f0000-0000-7000-8000-000000000001");
        require(first.requestAcl(first.userId) == nullptr, "fresh HTTP request must not carry stale ACL");
        first.bindRequestAcl({
            .userId = first.userId,
            .departmentId = "dept-1",
            .departmentPath = "/dept-1/",
            .superadmin = true,
        });
        first.bindRequestDeviceActor({
            .userId = first.userId,
            .departmentPath = "/dept-1/",
            .superadmin = false,
            .canEdit = true,
            .canDelete = false,
            .canShare = true,
            .canCommand = true,
            .canGroupShare = false,
        });
        service::middleware::RequestContext second(c, "018f0000-0000-7000-8000-000000000001");
        const auto* reused = second.requestAcl(second.userId);
        require(reused != nullptr && reused->departmentId == "dept-1" && reused->departmentPath == "/dept-1/" && reused->superadmin, "single-request ACL snapshot was not reused");
        require(second.requestAcl("018f0000-0000-7000-8000-000000000002") == nullptr, "request ACL leaked to a different user");
        const auto* reusedDevice = second.requestDeviceActor(second.userId);
        require(reusedDevice != nullptr && reusedDevice->departmentPath == "/dept-1/" && !reusedDevice->superadmin && reusedDevice->canEdit && !reusedDevice->canDelete && reusedDevice->canShare && reusedDevice->canCommand && !reusedDevice->canGroupShare, "single-request DeviceActor snapshot was not reused");
        require(second.requestDeviceActor("018f0000-0000-7000-8000-000000000002") == nullptr, "request DeviceActor leaked to a different user");

        service::middleware::AuthorizationCache liveCache;
        service::middleware::RequestContext sse(c, "018f0000-0000-7000-8000-000000000001");
        sse.shareAuthorization(liveCache);
        require(sse.requestAcl(sse.userId) == nullptr && sse.requestDeviceActor(sse.userId) == nullptr, "SSE context must bypass plain HTTP request ACL snapshot");
        co_return c.text("ok");
    }
};

void requireRequestAclAndCompressionConfig() {
    ruvia::env defaults;
    defaults.set("IOT_SECRET_KEY", "0123456789abcdef0123456789abcdef");
    defaults.set("JWT_SECRET", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    defaults.set("JWT_REFRESH_SECRET", "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
    require(service::config::ProcessConfig::fromEnv(defaults).httpCompression, "HTTP_COMPRESSION must default to enabled");
    defaults.set("HTTP_COMPRESSION", "false");
    require(!service::config::ProcessConfig::fromEnv(defaults).httpCompression, "HTTP_COMPRESSION=false was ignored");

    ruvia::test_app app;
    app.controllers<RequestAclProbeController>();
    const auto response = app.dispatch(ruvia::test_request::get("/acl-probe/reuse"));
    require(response.status().value() == 200 && response.body() == "ok", "request ACL reuse test route failed");
}

} // namespace

int main() {
    try {
        requireInjectedAuthentication();
        requireUnwiredAuthenticationFailsClosed();
        requirePublicOptions();
        requireRolePermissionValidation();
        requireWorkerDiagnostics();
        requireAeadEncryption();
        requireOutboundSsrfPolicy();
        requireTextAndProcessValidation();
        requireInternalEndpointGuard();
        requireJwtSessionRoundtrip();
        requireAuthSessionCacheAndLiveHub();
        requireResourceAclContracts();
        requireDomainStateMachinesAndPatchDedup();
        requireRequestAclAndCompressionConfig();
        std::cout << "system service tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "system service test failed: " << error.what() << '\n';
        return 1;
    }
}
