#pragma once

#include <vector>

#include <ruvia/db_migration.h>

namespace service::config {

// 0001_initial 是全新安装基线，包含当前完整数据库结构与初始种子。
extern const std::vector<ruvia::db_migration> kSchemaMigrations;

} // namespace service::config
