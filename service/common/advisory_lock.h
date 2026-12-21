#pragma once

#include <cstdint>

namespace service::message::lock {

// PostgreSQL advisory lock identities shared by every Service Worker and process.
// Values are runtime contracts: changing one breaks mutual exclusion during upgrades.
inline constexpr std::int64_t kConfigurationProjection{ 5282804697543808067 };
inline constexpr std::int64_t kLatestHydration{ 5282804697543808074 };
inline constexpr std::int64_t kEdgeProjectorStartup{ 5282804697543808075 };
inline constexpr std::int64_t kConfigurationStartup{ 5282804697543808076 };
// Default VPN network row: Hub key initialization and default network provisioning.
inline constexpr std::int64_t kVpnDefaultNetwork{ 5282804697543808073 };
inline constexpr std::int64_t kVpnAddressAllocation{ 5282804697543808068 };
inline constexpr std::int64_t kVpnReconciliation{ 5282804697543808071 };
inline constexpr std::int64_t kAccessSessionProjection{ 734622 };
inline constexpr std::int64_t kAlertMetadataProjection{ 734623 };
// device_data chunk interval and compression policy reconciliation at startup.
inline constexpr std::int64_t kDeviceDataStoragePolicy{ 5282804697543808078 };
inline constexpr std::int64_t kOutboxReceiptCleanup{ 734624 };
// Two-key form pg_advisory_xact_lock(int4, int4) guarding firmware storage.
inline constexpr std::int32_t kFirmwareStorageClass{ 17011 };
inline constexpr std::int32_t kFirmwareStorageObject{ 1 };
// Seeds for hashtextextended(<resource>, seed), which derives per-resource lock keys.
inline constexpr std::int64_t kVpnEdgeConfigSeed{ 5282804697543808072 };
inline constexpr std::int64_t kTelemetryDeviceSeed{ 734621 };
inline constexpr std::int64_t kAcquisitionConfiguration{ 5282804697543808077 };
inline constexpr std::int64_t kGb28181OwnerSeed{ 28181 };
inline constexpr std::int64_t kCommandIdempotencySeed{ 0 };
// 数据同步规则写入（名称唯一与成环校验串行化）与规则设备投影刷新。
inline constexpr std::int64_t kDataSyncRuleWrite{ 734625 };
inline constexpr std::int64_t kDataSyncProjection{ 734626 };
// 节点卡片部分排序的槽位置换，在所有 Service Worker / 实例间串行化。
inline constexpr std::int64_t kEdgeNodeOrder{ 734627 };
// 首次启动时串联初始化内置超级管理员账号与默认网络归属。
inline constexpr std::int64_t kAdminBootstrap{ 5282804697543808079 };
// 数据同步、告警规则启动投影单次认领与部门树路径更新串行化。
inline constexpr std::int64_t kSyncStartup{ 5282804697543808080 };
inline constexpr std::int64_t kAlertStartup{ 5282804697543808081 };
inline constexpr std::int64_t kDepartmentHierarchy{ 5282804697543808082 };

} // namespace service::message::lock
