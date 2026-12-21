#pragma once

#include <algorithm>
#include <cstdint>
#include <exception>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <ruvia/connection_info.h>
#include <ruvia/context.h>
#include <ruvia/crypto.h>
#include <ruvia/decimal_text.h>
#include <ruvia/http_client_ip.h>
#include <ruvia/http_error.h>
#include <ruvia/model_schema.h>

#include "service/utils/number.h"
#include "service/utils/text.h"

namespace service::common {

RUVIA_MODEL(OperationResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string));

inline constexpr std::int64_t kValidationErrorCode{ 10001 };
inline constexpr std::int64_t kBadRequestErrorCode{ 10002 };
inline constexpr std::int64_t kNotFoundErrorCode{ 10003 };
inline constexpr std::int64_t kServerErrorCode{ 10004 };
inline constexpr std::int64_t kNotAcceptableErrorCode{ 10005 };
inline constexpr std::int64_t kPayloadTooLargeErrorCode{ 10006 };
inline constexpr std::int64_t kUnsupportedMediaTypeErrorCode{ 10007 };
inline constexpr std::int64_t kBadGatewayErrorCode{ 10008 };
inline constexpr std::int64_t kServiceUnavailableErrorCode{ 10009 };
inline constexpr std::int64_t kGatewayTimeoutErrorCode{ 10010 };
inline constexpr std::int64_t kUnauthorizedErrorCode{ 11004 };
inline constexpr std::int64_t kTokenExpiredErrorCode{ 11005 };
inline constexpr std::int64_t kTokenInvalidErrorCode{ 11006 };
inline constexpr std::int64_t kPermissionDeniedErrorCode{ 11007 };

RUVIA_MODEL(ErrorResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string));

struct Page final {
    std::int64_t page{ 1 };
    std::int64_t pageSize{ 20 };
    std::int64_t offset{ 0 };
};

class HttpError final : public std::exception {
  public:
    HttpError(std::int64_t code, std::string_view message, std::uint16_t status)
        : value_(
              ruvia::http_status_code::try_from_value(status).value_or(ruvia::http_status::internal_server_error),
              std::to_string(code),
              std::string(message)
          ) {}

    [[nodiscard]] ruvia::http_error_view view() const& noexcept {
        return value_.view();
    }

    [[nodiscard]] ruvia::http_status_code status() const noexcept {
        return value_.status();
    }

    [[nodiscard]] std::string_view code() const& noexcept {
        return value_.code();
    }

    [[nodiscard]] std::string_view message() const& noexcept {
        return value_.message();
    }

    [[nodiscard]] const char* what() const noexcept override {
        return value_.message().data();
    }

  private:
    ruvia::http_error_value value_;
};

[[nodiscard]] inline ruvia::http_error_value resolveError(const ruvia::context& context, ruvia::http_error_view fallback) {
    if (const auto exception = context.exception()) {
        try {
            std::rethrow_exception(exception);
        } catch (const HttpError& error) {
            // MSVC may rethrow a copy whose lifetime ends at the catch boundary.
            return error.view().to_owned();
        } catch (...) {
        }
    }
    return fallback.to_owned();
}

[[noreturn]] inline void fail(std::int64_t code, std::string_view message, std::uint16_t status) {
    throw HttpError(code, message, status);
}

inline Page page(const ruvia::context_request& request) {
    const auto integer = [&request](std::string_view name, std::int64_t fallback) {
        return service::utils::parseInt64(request.query(name)).value_or(fallback);
    };
    Page result;
    result.page = (std::max)(std::int64_t{ 1 }, integer("page", 1));
    result.pageSize = std::clamp<std::int64_t>(integer("pageSize", 20), 1, 100);
    if (result.page - 1 > (std::numeric_limits<std::int64_t>::max)() / result.pageSize) {
        fail(kBadRequestErrorCode, "分页超出允许范围", 400);
    }
    result.offset = (result.page - 1) * result.pageSize;
    return result;
}

inline std::int64_t errorCode(std::string_view code, std::uint16_t status) {
    if (const auto value = ruvia::parse_integer<std::int64_t>(code)) {
        return *value;
    }
    if (code == "validation_failed") {
        return kValidationErrorCode;
    }
    if (status == 401) {
        return kUnauthorizedErrorCode;
    }
    if (status == 403) {
        return kPermissionDeniedErrorCode;
    }
    if (status == 404) {
        return kNotFoundErrorCode;
    }
    if (status == 406) {
        return kNotAcceptableErrorCode;
    }
    if (status == 413) {
        return kPayloadTooLargeErrorCode;
    }
    if (status == 415) {
        return kUnsupportedMediaTypeErrorCode;
    }
    if (status == 502) {
        return kBadGatewayErrorCode;
    }
    if (status == 503) {
        return kServiceUnavailableErrorCode;
    }
    if (status == 504) {
        return kGatewayTimeoutErrorCode;
    }
    return status >= 500 ? kServerErrorCode : kBadRequestErrorCode;
}

template <typename Response, typename Data>
Response ok(Data&& data) {
    Response response;
    response.template set<"code">(0)
        .template set<"message">("ok")
        .template set<"data">(std::forward<Data>(data));
    return response;
}

inline OperationResponse operation(std::string_view message) {
    OperationResponse response;
    response.set<"code">(0).set<"message">(message);
    return response;
}

inline ErrorResponse error(std::int64_t code, std::string_view message) {
    ErrorResponse response;
    response.set<"code">(code).set<"message">(message);
    return response;
}

inline void requireUuid(std::int64_t code, std::string_view value, std::string_view message) {
    if (!ruvia::uuid::try_parse(value)) {
        service::common::fail(code, message, 400);
    }
}

struct ClientIpResolver final {
    ruvia::http_client_ip_extractor extractor;
    std::string internalMetricsToken;

    ClientIpResolver() = default;

    explicit ClientIpResolver(ruvia::http_client_ip_options options, std::string token = {})
        : extractor(std::move(options)), internalMetricsToken(std::move(token)) {}
};

[[nodiscard]] inline ruvia::http_client_ip_result resolveClientIp(const ruvia::context& context) {
    const auto& resolver = context.worker_state<ClientIpResolver>();
    const ruvia::http_header_range_view headers(context.request().header_fields().entries());
    return resolver.extractor.resolve(context.connection().client().address(), headers);
}

inline std::string clientIp(const ruvia::context& context) {
    return resolveClientIp(context).address().to_string();
}

} // namespace service::common
