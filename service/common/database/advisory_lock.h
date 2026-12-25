#pragma once

#include <cstdint>

namespace service::message::lock {

// PostgreSQL advisory lock identities shared by all Workers.
// Values are runtime contracts: changing one breaks mutual exclusion during upgrades.
// Default VPN network row: Hub key initialization and default network provisioning.
inline constexpr std::int64_t kVpnDefaultNetwork{ 5282804697543808073 };
inline constexpr std::int64_t kVpnAddressAllocation{ 5282804697543808068 };
inline constexpr std::int64_t kVpnReconciliation{ 5282804697543808071 };
// History chunk interval and compression policy reconciliation at startup.
inline constexpr std::int64_t kDeviceDataStoragePolicy{ 5282804697543808078 };
// Two-key form pg_advisory_xact_lock(int4, int4) guarding firmware storage.
inline constexpr std::int32_t kFirmwareStorageClass{ 17011 };
inline constexpr std::int32_t kFirmwareStorageObject{ 1 };
// 仅供 0001_initial 复现原 SQL；运行时按行、候选唯一键和 IO 通道互斥。
inline constexpr std::int64_t kAcquisitionConfiguration{ 5282804697543808077 };
inline constexpr std::int64_t kDeviceNameSeed{ 17021 };
inline constexpr std::int64_t kLinkNameSeed{ 17022 };
inline constexpr std::int64_t kLinkListenerSeed{ 17023 };
inline constexpr std::int64_t kMqttClientSeed{ 17024 };
inline constexpr std::int64_t kProtocolNameSeed{ 17025 };
inline constexpr std::int64_t kIoRequestSeed{ 17026 };
inline constexpr std::int64_t kDepartmentCodeSeed{ 17027 };
inline constexpr std::int64_t kDeviceGroupNameSeed{ 17028 };
// Seed for hashtextextended(<resource>, seed), which derives per-resource lock keys.
inline constexpr std::int64_t kCommandIdempotencySeed{ 0 };
// 数据同步规则写入（名称唯一与成环校验串行化）。
inline constexpr std::int64_t kDataSyncRuleWrite{ 734625 };
// 节点卡片部分排序的槽位置换，在所有 Worker 间串行化。
inline constexpr std::int64_t kEdgeNodeOrder{ 734627 };
// 首次启动时串联初始化内置超级管理员账号与默认网络归属。
inline constexpr std::int64_t kAdminBootstrap{ 5282804697543808079 };
// 部门树路径更新串行化。
inline constexpr std::int64_t kDepartmentHierarchy{ 5282804697543808082 };

} // namespace service::message::lock
