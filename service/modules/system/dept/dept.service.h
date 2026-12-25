#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/db_query.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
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

    static ruvia::task<service::common::Result<DeptPageDataDto>> list(
        ruvia::db_executor database,
        std::int64_t page,
        std::int64_t pageSize,
        std::optional<std::string_view> keyword,
        std::optional<std::string_view> status,
        std::optional<std::string_view> parentId
    );

    static ruvia::task<ruvia::model_boxed_array<DeptOptionDto>> options(ruvia::db_executor database);

    static ruvia::task<service::common::Result<void>> create(service::middleware::RequestContext& c, const CreateDeptBody& body);

    static ruvia::task<service::common::Result<void>> update(service::middleware::RequestContext& c, std::string_view id, const UpdateDeptBody& body);

    static ruvia::task<service::common::Result<void>> remove(service::middleware::RequestContext& c, std::string_view id);
};

} // namespace service::dept
