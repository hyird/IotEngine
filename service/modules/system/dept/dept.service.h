#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/context.h>
#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/task.h>

#include "service/modules/system/dept/dept.types.h"

namespace service::dept {

class DeptService final {
  public:
    enum class Directory { All,
                           Existing,
                           Enabled };
    static ruvia::db_query directoryQuery(Directory scope);
    static ruvia::db_query shareDepartmentsQuery();
    static ruvia::task<bool> exists(ruvia::db_executor database, std::string_view id);
    static ruvia::task<bool> enabled(ruvia::db_transaction& tx, std::string_view id);

    static ruvia::task<DeptPageDataDto> list(
        ruvia::context& c,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string_view> keyword,
        std::optional<std::string_view> status,
        std::optional<std::string_view> parentId
    );

    static ruvia::task<ruvia::model_boxed_array<DeptOptionDto>> options(ruvia::context& c);

    static ruvia::task<void> create(ruvia::context& c, const CreateDeptBody& body);

    static ruvia::task<void> update(ruvia::context& c, std::string_view id, const UpdateDeptBody& body);

    static ruvia::task<void> remove(ruvia::context& c, std::string_view id);
};

} // namespace service::dept
