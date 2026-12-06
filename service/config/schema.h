#pragma once

#include <string_view>
#include <vector>

#include <ruvia/db_migration.h>

namespace service::config {

// Holds schema migrations only; runtime settings never record history here.
inline constexpr std::string_view kSchemaMigrationTable = "sys_schema_migrations";

// 0001_initial 是全新安装基线，包含当前完整数据库结构与初始种子；后续结构变更按序追加。
extern const std::vector<ruvia::db_migration> kSchemaMigrations;

} // namespace service::config
