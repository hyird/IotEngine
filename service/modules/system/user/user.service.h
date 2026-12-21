#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/modules/system/user/user.types.h"

namespace service::user {

class UserService final {
  public:
    static ruvia::task<UserPageDataDto> list(
        ruvia::context& c,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string_view> keyword,
        std::optional<std::string_view> status
    );

    static ruvia::task<ruvia::model_boxed_array<identity::UserOptionDto>> options(
        ruvia::context& c,
        std::optional<std::string_view> keyword
    );

    static ruvia::task<void> create(ruvia::context& c, const CreateUserBody& body, std::string_view operatorId);

    static ruvia::task<void> update(ruvia::context& c, std::string_view id, const UpdateUserBody& body, std::string_view operatorId);

    static ruvia::task<void> remove(ruvia::context& c, std::string_view id, std::string_view operatorId);
};

} // namespace service::user
