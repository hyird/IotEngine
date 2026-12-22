#pragma once

#include <chrono>
#include <cstddef>
#include <exception>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/blocking_pool.h>
#include <ruvia/redis_executor.h>
#include <ruvia/task.h>
#include <ruvia/worker_timer.h>

#include "service/common/worker/identity.h"
#include "service/infra/logging/log.h"
#include "service/modules/edge_node/firmware/firmware.upload.h"

namespace service::edge_node {

class FirmwareRecovery final {
  public:
    static std::string claimKey(std::string_view instanceId) {
        return "iot:edge:firmware:upload-recovery:" + std::string(instanceId);
    }

    // 中断上传恢复：进程启动后由认领本进程实例恢复键（Redis SET NX）的 Service Worker 执行一次，
    // 其他 Worker 跳过。目录被并发上传或其他进程的恢复占用时本轮未执行：释放认领并稍后重新认领，
    // 保证恢复确实完成；恢复幂等，失败时释放认领并上报异常。
    template <typename Context>
    static ruvia::task<std::size_t> recover(Context& context, const std::filesystem::path& directory) {
        const auto key = claimKey(context.template worker_state<std::optional<service::common::WorkerIdentity>>().value().instanceId);
        ruvia::redis_set_options claim;
        claim.condition_ = ruvia::redis_set_condition::if_absent;
        claim.expiration_ = ruvia::redis_set_expiration::expires_after(kUploadRecoveryClaimTtl);
        while (true) {
            const auto claimed = co_await redis(context).set(key, "1", claim);
            if (!claimed.applied()) {
                co_return 0;
            }
            std::optional<std::size_t> removed;
            std::exception_ptr failure;
            try {
                removed = (co_await ruvia::run_blocking_joined(
                               context.worker(),
                               [directory]() {
                                   return FirmwareUpload::recoverAbandoned(directory);
                               },
                               { .stop_token_ = context.stop_token() }
                           ))
                              .take_value();
            } catch (...) {
                failure = std::current_exception();
            }
            if (removed) {
                co_return *removed;
            }
            (void)co_await redis(context).del(key);
            if (failure) {
                std::rethrow_exception(failure);
            }
            LOG_INFO << "edge firmware upload directory busy, recovery retry scheduled: directory=" << directory.string();
            if (co_await ruvia::sleep_for(context.worker(), kUploadRecoveryRetry, context.stop_token()) != ruvia::sleep_status::elapsed) {
                co_return 0;
            }
        }
    }

  private:
    // 恢复认领只需覆盖同一进程实例内各 Worker 的启动窗口；过期仅用于清理键。
    static constexpr std::chrono::milliseconds kUploadRecoveryClaimTtl = std::chrono::hours(24);
    // 上传目录锁被占用时重新认领恢复的间隔；共享锁只覆盖创建暂存文件的瞬间。
    static constexpr std::chrono::milliseconds kUploadRecoveryRetry{ 200 };
};

} // namespace service::edge_node
