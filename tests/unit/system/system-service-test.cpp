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

#include <ruvia/controller.h>
#include <ruvia/env.h>
#include <ruvia/test_app.h>

#include "service/common/http.h"
#include "service/common/live/live.message.h"
#include "service/common/observability/observability.message.h"
#include "service/config/process.h"
#include "service/features/live/hub/hub.processor.h"
#include "service/middleware/auth.h"
#include "service/middleware/permission.h"
#include "service/modules/system/auth/auth.service.h"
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

ruvia::task<ruvia::http_response> renderError(ruvia::context& c, ruvia::http_error_view info) {
    const auto resolved = service::common::resolveError(c, info);
    const auto body = std::string(resolved.code()) + ":" + std::string(resolved.message());
    co_return c.text(std::string_view(body), { .status_ = resolved.status() });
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
        const auto* user = &c.state().get<service::middleware::AuthenticatedUserSnapshot>();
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
    sse.set_header("X-SSE-User", "1");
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

ruvia::model_array<ruvia::model_string> permissionList(std::initializer_list<std::string_view> values) {
    ruvia::model_array<ruvia::model_string> result;
    for (const auto value : values) {
        result.emplace_back(value);
    }
    return result;
}

void requirePermissionRejected(std::initializer_list<std::string_view> values, std::string_view message) {
    try {
        (void)service::role::permissionsJson(permissionList(values));
    } catch (const service::common::HttpError& error) {
        const auto info = error.view();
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
    const auto parsed = service::role::parsePermissions(R"(["iot:device:query","*"])");
    require(parsed.size() == 2 && parsed[1].view() == "*", "valid stored permissions were lost");
    for (const auto* corrupt : { "{", R"({"*":true})", R"(["*",2])", R"(["read",""])", R"(["read,write"])" }) {
        try {
            (void)service::role::parsePermissions(corrupt);
        } catch (const service::common::HttpError& error) {
            require(error.view().status().value() == 403, "invalid permissions must fail closed");
            continue;
        }
        throw std::runtime_error("malformed stored permissions were accepted");
    }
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
    app.controllers<service::system::OperationsController>()
        .set_trusted_proxies(ruvia::trusted_proxy_config{ .cidrs_ = { "127.0.0.1" } })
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
}

void requireJwtSessionRoundtrip() {
    struct EnvContext final {
        ruvia::env envData;

        [[nodiscard]] const ruvia::env& env() const noexcept { return envData; }
    };

    const std::filesystem::path envPath = std::filesystem::path(IOT_TEST_BUILD_DIRECTORY) / "system-service-jwt.env";
    {
        std::ofstream out(envPath, std::ios::binary | std::ios::trunc);
        out << "JWT_SECRET=01234567890123456789012345678901\n"
            << "JWT_REFRESH_SECRET=abcdefghijklmnopqrstuvwxyz012345\n";
    }
    EnvContext ctx;
    ctx.envData.load_dotenv(envPath, { .missing_file_ = ruvia::dotenv_missing_file_policy::require });
    std::error_code removeError;
    std::filesystem::remove(envPath, removeError);

    const service::auth::JwtPayload payload{
        .userId = "01950000-0000-7000-8000-000000000001",
        .username = "alice",
        .sessionId = "01950000-0000-7000-8000-000000000002",
        .tokenVersion = 3,
    };
    const auto accessToken = service::auth::AuthTokenService::signAccessToken(ctx, payload);
    const auto verified = service::auth::AuthTokenService::verifyAccessToken(ctx, accessToken);
    require(verified.userId == payload.userId, "verified access token lost userId");
    require(verified.username == payload.username, "verified access token lost username");
    require(verified.sessionId == payload.sessionId, "verified access token lost sessionId");
    require(verified.tokenVersion == payload.tokenVersion, "verified access token lost tokenVersion");

    auto tampered = accessToken;
    tampered.back() = tampered.back() == 'a' ? 'b' : 'a';
    bool rejectedTampered = false;
    try {
        (void)service::auth::AuthTokenService::verifyAccessToken(ctx, tampered);
    } catch (const service::auth::JwtInvalidError&) {
        rejectedTampered = true;
    }
    require(rejectedTampered, "tampered JWT signature must fail verification");

    const auto refreshToken = service::auth::AuthTokenService::signRefreshToken(ctx, payload);
    const auto rotated = service::auth::AuthTokenService::signRefreshToken(ctx, payload);
    require(rotated != refreshToken, "refresh rotation must not reissue the same credential");
    require(service::auth::AuthTokenService::verifyRefreshToken(ctx, rotated).sessionId == payload.sessionId, "rotation changed the session identity");
    bool rejectedWrongType = false;
    try {
        (void)service::auth::AuthTokenService::verifyAccessToken(ctx, refreshToken);
    } catch (const service::auth::JwtInvalidError&) {
        rejectedWrongType = true;
    }
    require(rejectedWrongType, "refresh token must not verify as access token");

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
    bool rejectedMissingSid = false;
    try {
        (void)service::auth::AuthTokenService::verifyAccessToken(ctx, withoutSid);
    } catch (const service::auth::JwtInvalidError&) {
        rejectedMissingSid = true;
    }
    require(rejectedMissingSid, "access token without sid must fail verification");
}

void requireAuthSessionCacheAndLiveHub() {
    service::auth::AuthSessionCache cache;
    const std::string userA = "01950000-0000-7000-8000-000000000011";
    const std::string userB = "01950000-0000-7000-8000-000000000012";
    const std::string sessionA1 = "01950000-0000-7000-8000-000000000101";
    const std::string sessionA2 = "01950000-0000-7000-8000-000000000102";
    const std::string sessionB1 = "01950000-0000-7000-8000-000000000201";

    constexpr auto lifetime = std::chrono::minutes(1);
    const auto verificationA = cache.beginVerification(userA);
    const auto verificationB = cache.beginVerification(userB);
    require(cache.storeVerified(verificationA, sessionA1, userA, 1, lifetime), "session A1 not verified");
    require(cache.storeVerified(verificationA, sessionA2, userA, 1, lifetime), "session A2 not verified");
    require(cache.storeVerified(verificationB, sessionB1, userB, 1, lifetime), "session B1 not verified");
    const auto epochA1 = cache.lookupVerified(sessionA1, userA, 1);
    const auto epochB1 = cache.lookupVerified(sessionB1, userB, 1);
    require(epochA1.has_value() && epochB1.has_value(), "stored sessions should hit session cache");
    require(!cache.lookupVerified(sessionA1, userA, 2).has_value(), "mismatched tokenVersion must miss cache");

    cache.applyRevocation("session", sessionA1);
    require(!cache.storeVerified(verificationA, sessionA1, userA, 1, lifetime), "a late database result resurrected a logged-out session");
    require(!cache.lookupVerified(sessionA1, userA, 1).has_value(), "revoked session must be evicted");
    require(cache.isKnownRevoked(userA, sessionA1, *epochA1), "revoked session must remain in tombstone");
    require(cache.lookupVerified(sessionA2, userA, 1).has_value(), "sibling session should survive single-session revocation");

    const auto epochA2 = cache.lookupVerified(sessionA2, userA, 1);
    require(epochA2.has_value(), "sessionA2 must exist before user revocation");
    cache.applyRevocation("user", userA);
    require(!cache.storeVerified(verificationA, sessionA2, userA, 1, lifetime), "a late database result bypassed user revocation");
    require(cache.lookupVerified(sessionB1, userB, 1) == epochB1 && !cache.isKnownRevoked(userB, sessionB1, *epochB1), "another user's revocation invalidated a live principal");
    require(cache.storeVerified(verificationB, sessionB1, userB, 1, lifetime), "another user's revocation rejected a pending verification");
    require(!cache.lookupVerified(sessionA2, userA, 1).has_value(), "user revocation must evict user sessions");
    require(cache.isKnownRevoked(userA, sessionA2, *epochA2), "user revocation must bump user epoch");
    const auto epochBeforeInvalidate = cache.lookupVerified(sessionB1, userB, 1);
    require(epochBeforeInvalidate.has_value(), "unrelated user session must remain cached");

    cache.applyRevocation("invalidate", {});
    require(!cache.storeVerified(verificationB, sessionB1, userB, 1, lifetime), "reconnect admitted a pre-disconnect verification");
    const auto recovered = cache.beginVerification(userB);
    require(!cache.storeVerified(recovered, sessionB1, userB, 1, std::chrono::seconds::zero()), "expired database session entered the cache");
    require(!cache.lookupVerified(sessionB1, userB, 1).has_value(), "cache invalidation must clear verified session cache");
    require(!cache.isKnownRevoked(userB, sessionB1, *epochBeforeInvalidate), "cache invalidation must not bump global revocation epoch");
    const auto nextA = cache.beginVerification(userA);
    require(cache.storeVerified(nextA, sessionA2, userA, 2, lifetime), "fresh verification must be accepted after a user version change");
    cache.applyRevocation("all", {});
    require(cache.isKnownRevoked(userA, sessionA2, nextA.userEpoch) && cache.isKnownRevoked(userB, sessionB1, recovered.userEpoch), "global revocation did not reach all users");
    require(!cache.storeVerified(recovered, sessionB1, userB, 1, lifetime), "global revocation admitted a stale result");

    auto hub = std::make_shared<service::live::LiveHub>();
    service::common::LivePort& port = *hub;
    hub->configureChannels("auth:revoke", { "outbox:notify" });
    int outboxNotifications = 0;
    std::string lastRevokeKind;
    std::string lastRevokeTarget;
    const auto outbox = port.watch({ "outbox:notify" }, {}, [&outboxNotifications](bool ready) {
        if (ready) {
            ++outboxNotifications;
        }
    });
    hub->onChannelConfirmed("outbox:notify");
    hub->setAuthRevoke([&](std::string_view kind, std::string_view targetId) {
        lastRevokeKind = kind;
        lastRevokeTarget = targetId;
    });

    int wakes = 0;
    const auto subA = port.subscribe(
        { "topic:device" },
        std::optional<std::string>{ "live:session:" + sessionA1 },
        userA,
        sessionA1,
        [&] {
            ++wakes;
        }
    );
    const auto subB = port.subscribe(
        { "topic:device" },
        std::nullopt,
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

    hub->dispatch("live:session:" + sessionA1, "scope");
    require(subA->consumeScopeChanged() && !subB->consumeScopeChanged(), "session channel must toggle scopeChanged only for matching subscriber");

    hub->onSubscriptionReady(true);
    require(outbox->confirmed() && outboxNotifications == 1 && lastRevokeKind == "invalidate" && subA->consumeOverflow(), "recovered Pub/Sub subscription must trigger outbox/auth/overflow recovery");

    hub->dispatch("auth:revoke", service::message::live::encodeAuthRevoke("session", sessionA1));
    require(subA->revoked() && !subB->revoked(), "session revocation must revoke only matching subscriber");
    hub->dispatch("auth:revoke", service::message::live::encodeAuthRevoke("user", userB));
    require(subB->revoked() && lastRevokeKind == "user" && lastRevokeTarget == userB, "user revocation must revoke user subscriber and invoke callback");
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

    bool rejectedEmpty = false;
    try {
        ruvia::model_array<ruvia::model_string> emptyActions;
        (void)service::auth::ResourceAcl::normalizeActionsJson(emptyActions);
    } catch (const service::common::HttpError&) {
        rejectedEmpty = true;
    }
    require(rejectedEmpty, "empty actions must be rejected");

    bool rejectedInvalidAction = false;
    try {
        ruvia::model_array<ruvia::model_string> badActions;
        badActions.emplace_back("delete");
        (void)service::auth::ResourceAcl::normalizeActionsJson(badActions);
    } catch (const service::common::HttpError&) {
        rejectedInvalidAction = true;
    }
    require(rejectedInvalidAction, "unsupported action must be rejected");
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
        requireJwtSessionRoundtrip();
        requireAuthSessionCacheAndLiveHub();
        requireResourceAclContracts();
        std::cout << "system service tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "system service test failed: " << error.what() << '\n';
        return 1;
    }
}
