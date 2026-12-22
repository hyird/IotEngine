#pragma once
#include <cstdint>

#include <ruvia/model_schema.h>

#include "service/common/types/uuid.h"

namespace service::dept {

inline constexpr auto kDefaultPage = RUVIA_DEFAULT(1){};
inline constexpr auto kDefaultPageSize = RUVIA_DEFAULT(10){};

RUVIA_MODEL(CreateDeptBody, RUVIA_REQUIRED_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(2, "部门名称长度需在 2 - 128 之间"), RUVIA_MAX_BYTES(128, "部门名称长度需在 2 - 128 之间")), RUVIA_OPTIONAL_FIELD(code, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(64, "部门编码不能超过 64 个字符")), RUVIA_OPTIONAL_FIELD_NAME("parent_id", parentId, ruvia::model_string, RUVIA_NULLABLE, RUVIA_CUSTOM(service::common::isOptionalUuidField, "上级部门必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("leader_id", leaderId, ruvia::model_string, RUVIA_NULLABLE, RUVIA_CUSTOM(service::common::isOptionalUuidField, "负责人必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("sort_order", sortOrder, std::int64_t, RUVIA_MIN(0, "排序不能小于 0"), RUVIA_MAX(2147483647, "排序超出范围")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("状态无效", "enabled", "disabled")));

RUVIA_MODEL(UpdateDeptBody, RUVIA_OPTIONAL_FIELD(name, ruvia::model_string, RUVIA_MIN_BYTES(2, "部门名称长度需在 2 - 128 之间"), RUVIA_MAX_BYTES(128, "部门名称长度需在 2 - 128 之间")), RUVIA_OPTIONAL_FIELD(code, ruvia::model_string, RUVIA_NULLABLE, RUVIA_MAX_BYTES(64, "部门编码不能超过 64 个字符")), RUVIA_OPTIONAL_FIELD_NAME("parent_id", parentId, ruvia::model_string, RUVIA_NULLABLE, RUVIA_CUSTOM(service::common::isOptionalUuidField, "上级部门必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("leader_id", leaderId, ruvia::model_string, RUVIA_NULLABLE, RUVIA_CUSTOM(service::common::isOptionalUuidField, "负责人必须是 UUID")), RUVIA_OPTIONAL_FIELD_NAME("sort_order", sortOrder, std::int64_t, RUVIA_MIN(0, "排序不能小于 0"), RUVIA_MAX(2147483647, "排序超出范围")), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("状态无效", "enabled", "disabled")));

RUVIA_MODEL(DeptListQuery, RUVIA_OPTIONAL_FIELD(page, std::int64_t, decltype(kDefaultPage), RUVIA_MIN(1, "page 必须大于 0")), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t, decltype(kDefaultPageSize), RUVIA_MIN(1, "pageSize 必须在 1 - 100 之间"), RUVIA_MAX(100, "pageSize 必须在 1 - 100 之间")), RUVIA_OPTIONAL_FIELD(keyword, ruvia::model_string), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string, RUVIA_ONE_OF("状态无效", "enabled", "disabled")), RUVIA_OPTIONAL_FIELD_NAME("parent_id", parentId, ruvia::model_string, RUVIA_CUSTOM(service::common::isOptionalUuidField, "上级部门必须是 UUID")));

RUVIA_MODEL(DeptIdParams, RUVIA_REQUIRED_FIELD(id, ruvia::model_string, RUVIA_UUID("id 必须是 UUID")));

RUVIA_MODEL(DeptOptionDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("parent_id", parentId, ruvia::model_string));

RUVIA_MODEL(DeptItemDto, RUVIA_OPTIONAL_FIELD(id, ruvia::model_string), RUVIA_OPTIONAL_FIELD(name, ruvia::model_string), RUVIA_OPTIONAL_FIELD(code, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD_NAME("parent_id", parentId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("parent_name", parentName, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD_NAME("leader_id", leaderId, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("leader_name", leaderName, ruvia::model_string, RUVIA_OMIT_EMPTY), RUVIA_OPTIONAL_FIELD_NAME("sort_order", sortOrder, std::int64_t), RUVIA_OPTIONAL_FIELD(status, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("created_at", createdAt, ruvia::model_string), RUVIA_OPTIONAL_FIELD_NAME("updated_at", updatedAt, ruvia::model_string));

RUVIA_MODEL(DeptPageDataDto, RUVIA_OPTIONAL_FIELD(list, ruvia::model_boxed_array<DeptItemDto>), RUVIA_OPTIONAL_FIELD(total, std::int64_t), RUVIA_OPTIONAL_FIELD(page, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("pageSize", pageSize, std::int64_t), RUVIA_OPTIONAL_FIELD_NAME("totalPages", totalPages, std::int64_t));

RUVIA_MODEL(DeptPageResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, DeptPageDataDto));

RUVIA_MODEL(DeptOptionsResponse, RUVIA_OPTIONAL_FIELD(code, std::int64_t), RUVIA_OPTIONAL_FIELD(message, ruvia::model_string), RUVIA_OPTIONAL_FIELD(data, ruvia::model_boxed_array<DeptOptionDto>));

} // namespace service::dept
