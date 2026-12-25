#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_set>
#include <utility>
#include <vector>

#include <ruvia/binary_text_encoding.h>
#include <ruvia/crypto.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_query.h>
#include <ruvia/decimal_text.h>
#include <ruvia/jwt_model.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/security/secret_key.h"
#include "service/common/types/uuid.h"
#include "service/middleware/auth.h"
#include "service/middleware/request_context.h"
#include "service/modules/system/auth/auth.error.h"
#include "service/modules/system/auth/auth.types.h"
#include "service/utils/text.h"

namespace service::auth {

// Worker-local negative information only. A missing tombstone never grants
// access: every admission checks the committed session and owner in PostgreSQL.
class AuthSessionCache final {
  public:
    static constexpr std::size_t kMaxEntries = 8192;

    struct Verification final {
        std::uint64_t authEpoch;
        std::uint64_t invalidation;
    };

    [[nodiscard]] Verification beginVerification() const {
        return { globalEpoch_, invalidation_ };
    }

    void applyRevocation(std::string_view kind, std::string_view targetId) {
        if (kind == "invalidate" || (kind == "user" && !targetId.empty())) {
            // A legacy user event has no version. Request a fresh DB snapshot
            // for in-flight reads, never reject a newer login by delivery time.
            ++invalidation_;
        } else if (kind == "all") {
            ++globalEpoch_;
        } else if (kind == "session" && !targetId.empty()) {
            // Session ids are never reused. Bound storage and fence any DB
            // result that could have missed a tombstone during reclamation.
            if (revokedSessions_.size() >= kMaxEntries) {
                ++invalidation_;
                revokedSessions_.clear();
            }
            revokedSessions_.emplace(targetId);
        }
    }

    [[nodiscard]] bool isKnownRevoked(std::string_view sessionId, std::uint64_t authEpoch) const {
        return (authEpoch != 0 && authEpoch != globalEpoch_) || revokedSessions_.contains(sessionId);
    }

    [[nodiscard]] bool needsRecheck(Verification check) const {
        return check.invalidation != invalidation_;
    }

  private:
    std::uint64_t globalEpoch_{ 1 };
    std::uint64_t invalidation_{};
    std::set<std::string, std::less<>> revokedSessions_;
};

class AuthTokenService final {
  public:
    static std::chrono::seconds duration(std::string_view value, std::chrono::seconds fallback, std::string_view name = "JWT_EXPIRES_IN") {
        if (value.empty()) {
            return fallback;
        }
        return service::utils::parsePositiveDuration(value, name);
    }

    static void validateConfig(const service::common::AuthTokenConfig& config) {
        if (config.accessSecret.size() < 32) {
            throw std::runtime_error("JWT_SECRET must contain at least 32 characters");
        }
        if (config.refreshSecret.size() < 32) {
            throw std::runtime_error("JWT_REFRESH_SECRET must contain at least 32 characters");
        }
        if (config.accessSecret == config.refreshSecret) {
            throw std::runtime_error("JWT_REFRESH_SECRET must differ from JWT_SECRET");
        }
    }

    static std::string sign(const service::common::AuthTokenConfig& config, const JwtPayload& payload, std::string_view secret, std::string_view type, std::chrono::seconds expiresIn) {
        validateConfig(config);
        ruvia::jwt_sign_options options;
        options.key_ = ruvia::jwt_signing_key::hs256(secret);
        options.issuer_ = "iot-engine";
        options.audience_ = "iot-engine-web";
        options.subject_ = payload.userId;
        std::string rotationId;
        if (type == "refresh") {
            // 同一秒内轮换也必须产生不同的刷新令牌。
            std::array<std::byte, 16> bytes{};
            if (!ruvia::fill_random_bytes(bytes)) {
                throw std::runtime_error("failed to generate refresh token identity");
            }
            rotationId = ruvia::encode_lower_hex(bytes);
            options.id_ = rotationId;
        }
        options.expires_in_ = expiresIn;
        JwtClaims claims;
        claims.set<"user_id">(payload.userId)
            .set<"username">(payload.username)
            .set<"token_type">(type)
            .set<"sid">(payload.sessionId)
            .set<"ver">(std::to_string(payload.tokenVersion));
        return ruvia::sign_jwt_claims(claims, options).value();
    }

    static JwtPayload verify(const service::common::AuthTokenConfig& config, std::string_view token, std::string_view secret, std::string_view expectedType) {
        try {
            validateConfig(config);
            ruvia::jwt_verify_options options;
            options.token_ = token;
            options.key_ = ruvia::jwt_verifier::hs256(secret);
            options.issuer_ = "iot-engine";
            options.audience_ = "iot-engine-web";
            options.leeway_ = std::chrono::seconds(15);

            auto verified = ruvia::verify_jwt_claims<JwtClaims>(options);
            if (!verified.has_value()) {
                if (verified.error() == ruvia::jwt_error_code::expired) {
                    throw JwtExpiredError("token expired");
                }
                throw JwtInvalidError("invalid token");
            }
            const auto expiresAt = verified->payload().expires_at()->to_time_point();
            if (!expiresAt) {
                throw JwtInvalidError("invalid token expiration");
            }
            auto claims = std::move(*verified).take_claims();
            if (claims.get<"token_type">().view() != expectedType) {
                throw JwtInvalidError("invalid token payload");
            }
            const auto tokenVersion = ruvia::parse_integer<std::int64_t>(claims.get<"ver">().view());
            if (!tokenVersion || *tokenVersion < 0) {
                throw JwtInvalidError("invalid token version");
            }
            return JwtPayload{
                .userId = std::move(claims).take<"user_id">().take_string(),
                .username = std::move(claims).take<"username">().take_string(),
                .expiresAt = expiresAt,
                .sessionId = std::move(claims).take<"sid">().take_string(),
                .tokenVersion = *tokenVersion,
            };
        } catch (const JwtExpiredError&) {
            throw;
        } catch (const JwtInvalidError&) {
            throw;
        } catch (const std::exception& error) {
            throw JwtInvalidError(error.what());
        }
    }

    static std::string signAccessToken(const service::common::AuthTokenConfig& config, const JwtPayload& payload) {
        return sign(config, payload, config.accessSecret, "access", config.accessExpiresIn);
    }

    static std::string signRefreshToken(const service::common::AuthTokenConfig& config, const JwtPayload& payload) {
        return sign(config, payload, config.refreshSecret, "refresh", config.refreshExpiresIn);
    }

    static JwtPayload verifyAccessToken(const service::common::AuthTokenConfig& config, std::string_view token) {
        return verify(config, token, config.accessSecret, "access");
    }

    static JwtPayload verifyRefreshToken(const service::common::AuthTokenConfig& config, std::string_view token) {
        return verify(config, token, config.refreshSecret, "refresh");
    }

    template <typename Context>
        requires(!std::same_as<std::remove_cvref_t<Context>, service::common::AuthTokenConfig>)
    static std::string signAccessToken(Context& c, const JwtPayload& payload) {
        return signAccessToken(c.template worker_state<service::common::AuthTokenConfig>(), payload);
    }

    template <typename Context>
        requires(!std::same_as<std::remove_cvref_t<Context>, service::common::AuthTokenConfig>)
    static std::string signRefreshToken(Context& c, const JwtPayload& payload) {
        return signRefreshToken(c.template worker_state<service::common::AuthTokenConfig>(), payload);
    }

    template <typename Context>
        requires(!std::same_as<std::remove_cvref_t<Context>, service::common::AuthTokenConfig>)
    static JwtPayload verifyAccessToken(Context& c, std::string_view token) {
        return verifyAccessToken(c.template worker_state<service::common::AuthTokenConfig>(), token);
    }

    template <typename Context>
        requires(!std::same_as<std::remove_cvref_t<Context>, service::common::AuthTokenConfig>)
    static JwtPayload verifyRefreshToken(Context& c, std::string_view token) {
        return verifyRefreshToken(c.template worker_state<service::common::AuthTokenConfig>(), token);
    }
};

struct AclActor final {
    std::string userId;
    std::string departmentId;
    std::string departmentPath;
    bool superadmin{};
};

class ResourceAcl final {
  public:
    static constexpr std::array<std::string_view, 10> kSupportedResourceTypes{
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

    static constexpr std::array<std::string_view, 5> kSupportedActions{
        "read",
        "write",
        "control",
        "share",
        "manage",
    };

    [[nodiscard]] static bool isSupportedResourceType(std::string_view value) noexcept {
        return std::find(kSupportedResourceTypes.begin(), kSupportedResourceTypes.end(), value) != kSupportedResourceTypes.end();
    }

    [[nodiscard]] static bool isSupportedAction(std::string_view value) noexcept {
        return std::find(kSupportedActions.begin(), kSupportedActions.end(), value) != kSupportedActions.end();
    }

    static service::common::Result<std::string> normalizeActionsJson(const ruvia::model_array<ruvia::model_string>& actions) {
        if (actions.empty()) {
            return service::common::err(service::common::kValidationErrorCode, "授权动作不能为空", 400);
        }
        ruvia::model_array<ruvia::model_string> unique;
        unique.reserve(std::min(actions.size(), kSupportedActions.size()));
        for (const auto& entry : actions) {
            const auto view = entry.view();
            if (!isSupportedAction(view)) {
                return service::common::err(service::common::kValidationErrorCode, "不支持的授权动作: " + std::string(view), 400);
            }
            if (std::find(unique.begin(), unique.end(), view) == unique.end()) {
                unique.emplace_back(view);
            }
        }
        return ruvia::to_json(unique);
    }

    [[nodiscard]] static ruvia::db_predicate actionsMatchExpr(const ruvia::db_expr& actionsCol, std::string_view requiredAction);

    static ruvia::task<service::common::Result<AclActor>> loadActor(ruvia::db_executor database, std::string_view userId);
    static ruvia::task<service::common::Result<AclActor>> loadActor(ruvia::db_transaction& transaction, std::string_view userId);
    static ruvia::task<service::common::Result<AclActor>> loadActor(service::middleware::RequestContext& c, std::string_view userId);

    template <typename Source>
        requires(!std::is_same_v<std::remove_cvref_t<Source>, ruvia::db_executor> && !std::is_same_v<std::remove_cvref_t<Source>, ruvia::db_transaction> && !std::is_same_v<std::remove_cvref_t<Source>, service::middleware::RequestContext>)
    static ruvia::task<service::common::Result<AclActor>> loadActor(Source& source, std::string_view userId) {
        return loadActor(db(source), userId);
    }

    // 返回按用户/部门继承的 resource_id、actions，供设备或分组继续组合查询。
    static ruvia::db_query matchingGrants(std::string_view userId, std::string_view departmentPath, std::string_view resourceType);
    static ruvia::task<std::unordered_set<std::string>> accessibleIds(
        ruvia::db_executor database,
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view requiredAction
    );

    struct Share final {
        std::string subjectType;
        std::string subjectId;
        std::string accessLevel;
    };

    static ruvia::db_query shareTargets(const ruvia::db_query& owner);
    static ruvia::db_query shares(std::string_view resourceType);
    static ruvia::task<bool> replaceShares(ruvia::db_transaction& tx, service::common::UuidV7State& uuidState, std::string_view resourceType, std::string_view resourceId, std::string_view actorUserId, const std::vector<Share>& shares);

    [[nodiscard]] static ruvia::db_query accessibleIdsQuery(
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view requiredAction
    );

    static ruvia::task<bool> hasAccess(
        ruvia::db_executor database,
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    );

    static ruvia::task<bool> hasAccess(
        ruvia::db_transaction& transaction,
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    );

    template <typename Source>
        requires(!std::is_same_v<std::remove_cvref_t<Source>, ruvia::db_executor> && !std::is_same_v<std::remove_cvref_t<Source>, ruvia::db_transaction>)
    static ruvia::task<bool> hasAccess(
        Source& source,
        const AclActor& actor,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    ) {
        return hasAccess(db(source), actor, resourceType, resourceId, requiredAction);
    }

    static ruvia::task<service::common::Result<void>> requireAccess(
        ruvia::db_executor database,
        std::string_view userId,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    );

    static ruvia::task<service::common::Result<void>> requireAccess(
        service::middleware::RequestContext& c,
        std::string_view userId,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    );

    template <typename Context>
        requires(!std::is_same_v<std::remove_cvref_t<Context>, ruvia::db_executor> && !std::is_same_v<std::remove_cvref_t<Context>, service::middleware::RequestContext>)
    static ruvia::task<service::common::Result<void>> requireAccess(
        Context& c,
        std::string_view userId,
        std::string_view resourceType,
        std::string_view resourceId,
        std::string_view requiredAction
    ) {
        return requireAccess(db(c), userId, resourceType, resourceId, requiredAction);
    }

    static ruvia::task<void> grantCreatorManage(
        ruvia::db_transaction& tx,
        service::common::UuidV7State& uuidState,
        std::string_view actorUserId,
        std::string_view resourceType,
        std::string_view resourceId
    );

    static ruvia::task<service::common::Result<ruvia::model_array<ResourceGrantItemDto>>> listGrants(
        ruvia::db_executor database,
        std::string_view actorUserId,
        std::string_view resourceType,
        std::string_view resourceId
    );

    static ruvia::task<service::common::Result<void>> upsertGrant(
        service::middleware::RequestContext& c,
        const UpsertResourceGrantBody& body
    );

    static ruvia::task<service::common::Result<void>> revokeGrant(
        service::middleware::RequestContext& c,
        const RevokeResourceGrantBody& body
    );
};

class AuthService final {
  public:
    template <typename Context>
    static std::shared_ptr<AuthSessionCache> sessionCache(Context& c) {
        try {
            return c.template worker_state<std::shared_ptr<AuthSessionCache>>();
        } catch (const std::logic_error&) {
            return nullptr;
        }
    }

    [[nodiscard]] static bool isCachedSessionRevoked(const AuthSessionCache& cache, const service::middleware::AuthenticatedUser& user);

    static ruvia::task<service::common::Result<void>> verifyActiveSession(
        ruvia::db_executor database,
        std::shared_ptr<AuthSessionCache> cache,
        service::middleware::AccessTokenCheck& check
    );

    static ruvia::task<service::common::Result<void>> requirePermission(
        service::middleware::RequestContext& c,
        std::string_view userId,
        std::string_view permission
    );

    static ruvia::task<service::common::Result<LoginResultDto>> login(
        service::middleware::RequestContext& c,
        const LoginBody& body,
        std::string_view clientIp,
        std::string_view userAgent
    );
    static ruvia::task<service::common::Result<LoginResultDto>> refresh(
        service::middleware::RequestContext& c,
        const RefreshBody& body,
        std::string_view clientIp
    );
    static ruvia::task<service::common::Result<void>> logout(
        service::middleware::RequestContext& c,
        std::string_view authorization
    );

    static ruvia::task<service::common::Result<AuthUserInfoDto>> current(ruvia::db_executor database, std::string_view userId);

    static ruvia::task<std::vector<std::string>> revokeUserSessions(ruvia::db_transaction& tx, service::common::UuidV7State& state, std::string_view userId);
    static void invalidateLocal(AuthSessionCache& cache, std::span<const std::string> sessionIds);
    static void invalidateLocal(const service::middleware::RequestContext& c, std::span<const std::string> sessionIds);
};

} // namespace service::auth
