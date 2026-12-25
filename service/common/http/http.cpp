#include "service/common/http/http.h"

#include <algorithm>
#include <limits>

#include <ruvia/connection_info.h>
#include <ruvia/crypto.h>
#include <ruvia/decimal_text.h>

namespace service::common {

DomainError DomainError::of(std::int64_t errorCode, std::string_view text, std::uint16_t httpStatus) {
    return DomainError{ .code = errorCode, .status = httpStatus, .message = std::string(text) };
}

DomainError DomainError::badRequest(std::string_view text, std::int64_t errorCode) {
    return of(errorCode, text, 400);
}

DomainError DomainError::unauthorized(std::string_view text, std::int64_t errorCode) {
    return of(errorCode, text, 401);
}

DomainError DomainError::forbidden(std::string_view text, std::int64_t errorCode) {
    return of(errorCode, text, 403);
}

DomainError DomainError::notFound(std::string_view text, std::int64_t errorCode) {
    return of(errorCode, text, 404);
}

DomainError DomainError::conflict(std::string_view text, std::int64_t errorCode) {
    return of(errorCode, text, 409);
}

DomainError DomainError::internal(std::string_view text, std::int64_t errorCode) {
    return of(errorCode, text, 500);
}

ruvia::http_error_value resolveError(const ruvia::context&, ruvia::http_error_view fallback) {
    return fallback.to_owned();
}

Result<Page> tryNormalizePage(std::int64_t page, std::int64_t pageSize, std::int64_t maxPageSize) {
    Page result;
    result.page = (std::max)(std::int64_t{ 1 }, page);
    result.pageSize = std::clamp<std::int64_t>(pageSize, 1, maxPageSize);
    if (result.page - 1 > (std::numeric_limits<std::int64_t>::max)() / result.pageSize) {
        return err(kBadRequestErrorCode, "分页超出允许范围", 400);
    }
    result.offset = (result.page - 1) * result.pageSize;
    return result;
}

Result<Page> tryPage(const ruvia::context_request& request) {
    const auto integer = [&request](std::string_view name, std::int64_t fallback) -> Result<std::int64_t> {
        const auto field = request.unique_query(name);
        if (field.status_ == ruvia::unique_lookup_status::absent) {
            return fallback;
        }
        if (field.status_ == ruvia::unique_lookup_status::found) {
            if (const auto value = ruvia::parse_integer<std::int64_t>(field.value_)) {
                return *value;
            }
        }
        return err(kBadRequestErrorCode, "分页参数重复或格式无效", 400);
    };
    const auto p = integer("page", 1);
    if (!p) {
        return tl::unexpected(p.error());
    }
    const auto ps = integer("pageSize", 20);
    if (!ps) {
        return tl::unexpected(ps.error());
    }
    return tryNormalizePage(*p, *ps);
}

std::int64_t errorCode(std::string_view code, std::uint16_t status) {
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

DataResponse<ruvia::json_value> jsonResponse(std::string document) {
    return dataResponse(ruvia::json_value::parse(std::move(document)).value());
}

OperationResponse operation(std::string_view message) {
    OperationResponse response;
    response.set<"code">(0).set<"message">(message);
    return response;
}

ErrorResponse error(std::int64_t code, std::string_view message) {
    ErrorResponse response;
    response.set<"code">(code).set<"message">(message);
    return response;
}

ErrorViewResponse errorView(std::int64_t code, std::string_view message) {
    ErrorViewResponse response;
    response.set<"code">(code).set<"message">(message);
    return response;
}

ruvia::http_response errorResponse(const ruvia::context& context, const DomainError& failure) {
    const auto status = ruvia::http_status_code::try_from_value(failure.status).value_or(ruvia::http_status::internal_server_error);
    const std::string_view text = failure.message.empty() ? std::string_view("请求失败") : std::string_view(failure.message);
    return context.json(errorView(failure.code, text), { .status_ = status });
}

ruvia::http_response sharedJsonResponse(
    const ruvia::context& context,
    ruvia::shared_bytes body,
    ruvia::http_status_code status
) {
    return context.json_raw(std::move(body), { .status_ = status });
}

Result<void> checkUuid(std::int64_t code, std::string_view value, std::string_view message) {
    if (!ruvia::uuid::try_parse(value)) {
        return err(code, message, 400);
    }
    return {};
}

std::string clientIp(const ruvia::context& context) {
    return context.connection().client().address().to_string();
}

} // namespace service::common
