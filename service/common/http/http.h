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
#include <ruvia/http_error.h>
#include <ruvia/model_json.h>
#include <ruvia/model_schema.h>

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

RUVIA_MODEL(JsonPage, RUVIA_REQUIRED_FIELD(list, ruvia::model_array<ruvia::json_value>), RUVIA_REQUIRED_FIELD(total, std::int64_t), RUVIA_OPTIONAL_FIELD(page, std::int64_t), RUVIA_OPTIONAL_FIELD(pageSize, std::int64_t), RUVIA_OPTIONAL_FIELD(totalPages, std::int64_t));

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

inline Page normalizePage(std::int64_t page, std::int64_t pageSize, std::int64_t maxPageSize = 100) {
    Page result;
    result.page = (std::max)(std::int64_t{ 1 }, page);
    result.pageSize = std::clamp<std::int64_t>(pageSize, 1, maxPageSize);
    if (result.page - 1 > (std::numeric_limits<std::int64_t>::max)() / result.pageSize) {
        fail(kBadRequestErrorCode, "分页超出允许范围", 400);
    }
    result.offset = (result.page - 1) * result.pageSize;
    return result;
}

inline Page page(const ruvia::context_request& request) {
    const auto integer = [&request](std::string_view name, std::int64_t fallback) {
        const auto field = request.unique_query(name);
        if (field.status_ == ruvia::unique_lookup_status::absent) {
            return fallback;
        }
        if (field.status_ == ruvia::unique_lookup_status::found) {
            if (const auto value = ruvia::parse_integer<std::int64_t>(field.value_)) {
                return *value;
            }
        }
        fail(kBadRequestErrorCode, "分页参数重复或格式无效", 400);
    };
    return normalizePage(integer("page", 1), integer("pageSize", 20));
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

template <ruvia::model_field_type T>
struct DataResponse final : ruvia::model_base<DataResponse<T>, RUVIA_REQUIRED_FIELD(code, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, T, RUVIA_NULLABLE)> {};

template <ruvia::model_field_type T>
DataResponse<T> dataResponse(T data) {
    return ok<DataResponse<T>>(std::move(data));
}

// PostgreSQL JSON projections are complete documents, never JSON string fields.
inline DataResponse<ruvia::json_value> jsonResponse(std::string document) {
    return dataResponse(ruvia::json_value::parse(std::move(document)).value());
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

struct InternalMetricsConfig final {
    std::string token;
};

inline std::string clientIp(const ruvia::context& context) {
    return context.connection().client().address().to_string();
}

} // namespace service::common
