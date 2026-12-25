#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <tl/expected.hpp>
#include <type_traits>
#include <utility>

#include <ruvia/context.h>
#include <ruvia/http_error.h>
#include <ruvia/http_response.h>
#include <ruvia/http_status.h>
#include <ruvia/model_json.h>
#include <ruvia/model_schema.h>
#include <ruvia/outbound_bytes.h>

namespace service::common {

RUVIA_MODEL(OperationResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string_view));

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
RUVIA_MODEL(ErrorViewResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string_view));

RUVIA_MODEL(JsonPage, RUVIA_REQUIRED_FIELD(list, ruvia::model_array<ruvia::json_value>), RUVIA_REQUIRED_FIELD(total, std::int64_t), RUVIA_OPTIONAL_FIELD(page, std::int64_t), RUVIA_OPTIONAL_FIELD(pageSize, std::int64_t), RUVIA_OPTIONAL_FIELD(totalPages, std::int64_t));

struct Page final {
    std::int64_t page{ 1 };
    std::int64_t pageSize{ 20 };
    std::int64_t offset{ 0 };
};

// 领域业务错误值：用于 Result<T> 显式返回，避免常规业务错误触发异常栈展开。
struct DomainError final {
    std::int64_t code{ kServerErrorCode };
    std::uint16_t status{ 500 };
    std::string message;

    [[nodiscard]] static DomainError of(std::int64_t errorCode, std::string_view text, std::uint16_t httpStatus = 400);
    [[nodiscard]] static DomainError badRequest(std::string_view text, std::int64_t errorCode = kBadRequestErrorCode);
    [[nodiscard]] static DomainError unauthorized(std::string_view text, std::int64_t errorCode = kUnauthorizedErrorCode);
    [[nodiscard]] static DomainError forbidden(std::string_view text, std::int64_t errorCode = kPermissionDeniedErrorCode);
    [[nodiscard]] static DomainError notFound(std::string_view text, std::int64_t errorCode = kNotFoundErrorCode);
    [[nodiscard]] static DomainError conflict(std::string_view text, std::int64_t errorCode = kBadRequestErrorCode);
    [[nodiscard]] static DomainError internal(std::string_view text, std::int64_t errorCode = kServerErrorCode);
};

template <typename T>
using Result = tl::expected<T, DomainError>;

template <typename T>
struct IsResult : std::false_type {};

template <typename T>
struct IsResult<tl::expected<T, DomainError>> : std::true_type {};

template <typename T>
inline constexpr bool kIsResult = IsResult<std::remove_cvref_t<T>>::value;

[[nodiscard]] inline tl::unexpected<DomainError> err(DomainError error) {
    return tl::unexpected<DomainError>(std::move(error));
}

[[nodiscard]] inline tl::unexpected<DomainError> err(std::int64_t code, std::string_view message, std::uint16_t status = 400) {
    return tl::unexpected<DomainError>(DomainError::of(code, message, status));
}

[[nodiscard]] ruvia::http_error_value resolveError(const ruvia::context& context, ruvia::http_error_view fallback);

[[nodiscard]] Result<Page> tryNormalizePage(std::int64_t page, std::int64_t pageSize, std::int64_t maxPageSize = 100);
[[nodiscard]] Result<Page> tryPage(const ruvia::context_request& request);

[[nodiscard]] std::int64_t errorCode(std::string_view code, std::uint16_t status);

template <typename Response, typename Data>
Response ok(Data&& data) {
    Response response;
    response.template set<"code">(0)
        .template set<"message">("ok")
        .template set<"data">(std::forward<Data>(data));
    return response;
}

template <ruvia::model_field_type T>
struct DataResponse final : ruvia::model_base<DataResponse<T>, RUVIA_REQUIRED_FIELD(code, std::int64_t), RUVIA_REQUIRED_FIELD(message, ruvia::model_string_view), RUVIA_OPTIONAL_FIELD(data, T, RUVIA_NULLABLE)> {};

template <ruvia::model_field_type T>
DataResponse<T> dataResponse(T data) {
    return ok<DataResponse<T>>(std::move(data));
}

// PostgreSQL JSON projections are complete documents, never JSON string fields.
[[nodiscard]] DataResponse<ruvia::json_value> jsonResponse(std::string document);

[[nodiscard]] OperationResponse operation(std::string_view message);

[[nodiscard]] ErrorResponse error(std::int64_t code, std::string_view message);

[[nodiscard]] ErrorViewResponse errorView(std::int64_t code, std::string_view message);

[[nodiscard]] ruvia::http_response errorResponse(const ruvia::context& context, const DomainError& failure);

[[nodiscard]] ruvia::http_response sharedJsonResponse(
    const ruvia::context& context,
    ruvia::shared_bytes body,
    ruvia::http_status_code status = ruvia::http_status::ok
);

template <typename Response, typename Data>
[[nodiscard]] inline ruvia::http_response respondOk(const ruvia::context& context, Result<Data>&& result) {
    if (!result) {
        return errorResponse(context, result.error());
    }
    return context.json(ok<Response>(std::move(*result)));
}

template <ruvia::model_field_type T>
[[nodiscard]] inline ruvia::http_response respondData(const ruvia::context& context, Result<T>&& result) {
    if (!result) {
        return errorResponse(context, result.error());
    }
    return context.json(dataResponse(std::move(*result)));
}

[[nodiscard]] inline ruvia::http_response respondOperation(const ruvia::context& context, Result<void>&& result, std::string_view message) {
    if (!result) {
        return errorResponse(context, result.error());
    }
    return context.json(operation(message));
}

[[nodiscard]] inline ruvia::http_response respondJsonDocument(const ruvia::context& context, Result<std::string>&& result) {
    if (!result) {
        return errorResponse(context, result.error());
    }
    return context.json(jsonResponse(std::move(*result)));
}

[[nodiscard]] inline ruvia::http_response respondHttpResult(const ruvia::context& context, Result<ruvia::http_response>&& result) {
    if (!result) {
        return errorResponse(context, result.error());
    }
    return std::move(*result);
}

[[nodiscard]] Result<void> checkUuid(std::int64_t code, std::string_view value, std::string_view message);

struct InternalMetricsConfig final {
    std::string token;
};

[[nodiscard]] std::string clientIp(const ruvia::context& context);

} // namespace service::common
