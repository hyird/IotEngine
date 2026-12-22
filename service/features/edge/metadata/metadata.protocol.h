#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/json_value.h>

#include "service/features/edge/metadata/metadata.types.h"

namespace service::edge::metadata {

// Redis Hash 以设备 ID 为动态字段，值为长度前缀字段的记录；storageIntervalSeconds 为末尾追加字段，
// 升级前写入的五字段记录按 0（不限）解码。
// Ruvia Redis ORM 的固定字段与键前缀不能表达此现有映射；整节点替换
// 仍由 DEL/HSET 原子 Lua 执行，避免部分目录可见。

std::string encode(const Device& device);

std::optional<Device> decode(std::string_view value);

std::int64_t onlineWindowMilliseconds(std::int64_t seconds) noexcept;

// 运行投影的存储间隔：缺省或无效为 0（不限），协议校验与数据库约束保证合法值。
std::int64_t storageIntervalSeconds(std::string_view field);

std::int64_t storageIntervalSeconds(const ruvia::json_value& config);

} // namespace service::edge::metadata
