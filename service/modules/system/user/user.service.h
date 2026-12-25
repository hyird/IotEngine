#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/modules/system/user/user.types.h"

namespace service::user {

class UserService final {
  public:
    static ruvia::task<service::common::Result<UserPageDataDto>> list(
        ruvia::db_executor database,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string_view> keyword,
        std::optional<std::string_view> status
    );

    static ruvia::task<ruvia::model_boxed_array<identity::UserOptionDto>> options(
        ruvia::db_executor database,
        std::optional<std::string_view> keyword
    );

    static ruvia::task<service::common::Result<void>> create(service::middleware::RequestContext& c, const CreateUserBody& body);

    static ruvia::task<service::common::Result<void>> update(service::middleware::RequestContext& c, std::string_view id, const UpdateUserBody& body);

    static ruvia::task<service::common::Result<void>> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::user
