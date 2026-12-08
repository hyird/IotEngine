#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

#include <ruvia/controller.h>
#include <ruvia/env.h>
#include <ruvia/test_app.h>

#include "service/common/http.h"
#include "service/common/message_collector.h"
#include "service/config/process.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/modules/system/operations/operations.controller.h"
#include "service/modules/system/role/role.types.h"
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
    if (token == "expired") {
        return { service::middleware::AccessTokenState::expired, {} };
    }
    return { service::middleware::AccessTokenState::invalid, {} };
}

ruvia::task<void> requireProbePermission(service::middleware::RequestContext&, std::string_view userId, std::string_view permission) {
    ++permissionChecks;
    if (userId != "user-1" || permission != "probe:allowed") {
        service::common::fail(service::common::kPermissionDeniedErrorCode, "无权限", 403);
    }
    co_return;
}

ruvia::task<std::string> probeUserSnapshot(service::middleware::RequestContext& request) {
    co_return "{\"user\":\"" + request.userId + "\"}";
}

ruvia::task<ruvia::http_response> renderError(ruvia::context& c, ruvia::http_error_info info) {

    const auto body = std::string(info.code()) + ":" + std::string(info.message());
    co_return c.text(std::string_view(body), { .status_ = info.status() });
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
    ruvia::task<ruvia::http_response> me(ruvia::context& c) {
        const auto user = service::middleware::requireAuth(c);
        co_return c.text(std::string_view(user.userId));
    }

    ruvia::task<ruvia::http_response> snapshot(ruvia::context& c) {
        const auto* user = &c.request_state<service::middleware::AuthenticatedUserSnapshot>();
        if (user->query == nullptr) {
            co_return c.text(std::string_view("none"));
        }
        service::middleware::RequestContext request(c, service::middleware::requireAuth(c).userId);
        const auto payload = co_await user->query(request);
        co_return c.text(std::string_view(payload));
    }
};

ruvia::test_request probe(std::string_view path, std::optional<std::string_view> token) {
    auto request = ruvia::test_request::get(path);
    if (token) {
        request.header("Authorization", "Bearer " + std::string(*token));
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

void requireInjectedAuthentication() {
    ruvia::test_app app;
    app.controllers<AuthProbeController>();
    app.use_worker_state<service::middleware::AuthPort>([] {
        return service::middleware::AuthPort{ &verifyProbeToken, &requireProbePermission, &probeUserSnapshot };
    });
    app.on_error(&renderError);

    requireResponse(app, probe("/probe/me", std::nullopt), 401, "11004:未登录", "missing token must be rejected as not logged in");
    requireResponse(app, probe("/probe/me", "expired"), 401, "11005:Token 已过期", "expired token must be rejected");
    requireResponse(app, probe("/probe/me", "forged"), 401, "11006:Token 无效", "invalid token must be rejected");
    requireResponse(app, probe("/probe/me", "valid"), 200, "user-1", "valid token must reach the handler");

    permissionChecks = 0;
    requireResponse(app, probe("/probe/denied", std::nullopt), 401, "11004:未登录", "authentication must run before permission");
    requireResponse(app, probe("/probe/allowed", "forged"), 401, "11006:Token 无效", "invalid token must not reach permission");
    require(permissionChecks == 0, "permission ran for an unauthenticated request");
    requireResponse(app, probe("/probe/denied", "valid"), 403, "11007:无权限", "missing permission must be forbidden");
    requireResponse(app, probe("/probe/allowed", "valid"), 200, "user-1", "granted permission must reach the handler");
    require(permissionChecks == 2, "permission middleware did not check each protected request once");

    requireResponse(app, probe("/probe/snapshot", "valid"), 200, "none", "user snapshot bound without X-SSE-User");
    auto sse = probe("/probe/snapshot", "valid");
    sse.header("X-SSE-User", "1");
    requireResponse(app, sse, 200, "{\"user\":\"user-1\"}", "X-SSE-User did not bind the injected user snapshot");
}

void requireUnwiredAuthenticationFailsClosed() {
    ruvia::test_app app;
    app.controllers<AuthProbeController>();
    app.use_worker_state<service::middleware::AuthPort>();
    app.on_error(&renderError);
    requireResponse(app, probe("/probe/me", std::nullopt), 401, "11004:未登录", "missing token must still be rejected");
    requireResponse(app, probe("/probe/me", "valid"), 500, "10004:认证能力未装配", "unwired authentication must fail closed");
    requireResponse(app, probe("/probe/allowed", "valid"), 500, "10004:认证能力未装配", "unwired permission must fail closed");
}

ruvia::array<ruvia::string> permissionList(std::initializer_list<std::string_view> values) {
    ruvia::array<ruvia::string> result;
    for (const auto value : values) {
        result.emplace_back(value);
    }
    return result;
}

void requirePermissionRejected(std::initializer_list<std::string_view> values, std::string_view message) {
    try {
        (void)service::role::permissionsJson(permissionList(values));
    } catch (const ruvia::http_error& error) {
        const auto info = error.info();
        require(info.status().value() == 400 && info.code() == "13005" && info.message() == message, "role permission rejection changed code or message");
        return;
    }
    throw std::runtime_error("role permission validation accepted an invalid code");
}

void requireRolePermissionValidation() {
    require(service::role::permissionsJson(std::nullopt) == "[]", "missing permissions must store an empty array");
    require(service::role::permissionsJson(permissionList({ "iot:device:query", "a\"b" })) == R"(["iot:device:query","a\"b"])", "role permissions are not encoded as a JSON string array");
    const std::string longest(128, 'p');
    require(service::role::permissionsJson(permissionList({ longest })) == "[\"" + longest + "\"]", "128-character permission code rejected");
    requirePermissionRejected({ "" }, "权限编码不能为空且不能超过 128 个字符");
    requirePermissionRejected({ std::string(129, 'p') }, "权限编码不能为空且不能超过 128 个字符");
    requirePermissionRejected({ "iot:device:query", "bad,permission" }, "权限编码不能包含逗号");
}

void requireWorkerMetricSnapshotContract() {
    const auto worker0 = service::message::worker_metrics::snapshotId(0, "test");
    const auto worker1 = service::message::worker_metrics::snapshotId(1, "test");
    require(worker0 != worker1, "worker snapshots share an identity");
    require(worker0 == "test:worker:0", "snapshot omits process and worker identity");
    require(worker0 != service::message::worker_metrics::snapshotId(0, "other"), "snapshots from different processes share an identity");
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
    require(service::utils::escapeLikePattern(R"(a%b_c\d)") == R"(a\%b\_c\\d)", "LIKE pattern escaping failed");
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
    ruvia::test_app app;
    app.controllers<service::system::OperationsController>();
    app.use_worker_state<service::common::ClientIpResolver>([] {
        ruvia::http_client_ip_options options;
        options.enabled_ = true;
        options.trusted_proxies_ = { "127.0.0.1" };
        return service::common::ClientIpResolver(std::move(options), "metrics-token-123456");
    });
    app.on_error(&renderError);

    requireResponse(app, ruvia::test_request::get("/internal/health/live").remote("127.0.0.1"), 200, "{\"status\":\"alive\"}", "direct loopback live check failed");

    auto proxiedExternal = ruvia::test_request::get("/internal/health/live").remote("127.0.0.1");
    proxiedExternal.header("X-Forwarded-For", "203.0.113.9");
    require(app.dispatch(proxiedExternal).status().value() == 403, "proxied external /internal request without token must be forbidden");

    require(app.dispatch(ruvia::test_request::get("/internal/health/live").remote("203.0.113.9")).status().value() == 403, "direct external /internal request without token must be forbidden");

    auto wrongToken = ruvia::test_request::get("/internal/health/live").remote("127.0.0.1");
    wrongToken.header("Authorization", "Bearer wrong-token");
    require(app.dispatch(wrongToken).status().value() == 401, "invalid internal token must be rejected with 401");

    auto validToken = ruvia::test_request::get("/internal/health/live").remote("203.0.113.9");
    validToken.header("Authorization", "Bearer metrics-token-123456");
    requireResponse(app, validToken, 200, "{\"status\":\"alive\"}", "valid internal bearer token must be permitted");
}

} // namespace

int main() {
    try {
        requireInjectedAuthentication();
        requireUnwiredAuthenticationFailsClosed();
        requireRolePermissionValidation();
        requireWorkerMetricSnapshotContract();
        requireAeadEncryption();
        requireOutboundSsrfPolicy();
        requireTextAndProcessValidation();
        requireInternalEndpointGuard();
        std::cout << "system service tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "system service test failed: " << error.what() << '\n';
        return 1;
    }
}
