#pragma once

#include <functional>
#include <libpq-fe.h>
#include <memory>
#include <string_view>

#include <ruvia/db_config.h>
#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/worker_ref.h>

namespace service::messaging::outbox {

// 一个专用会话同时持有进程互斥锁和 LISTEN 订阅；停机排空调度任务后才释放。
class ChangeListener final {
  public:
    explicit ChangeListener(const ruvia::worker_ref& worker) : worker_(worker) {}

    // 只有取消或 Worker 停止时返回 false。锁冲突始终抛出，不参与重连退避。
    ruvia::task<bool> connect(const ruvia::db_config& database, ruvia::stop_token stop, bool reconnect);

    ruvia::task<void> listenForChanges(ruvia::stop_token stop, std::function<void(std::string_view)> wake);

  private:
    const ruvia::worker_ref& worker_;
    std::unique_ptr<PGconn, decltype(&PQfinish)> connection_{ nullptr, &PQfinish };
};

} // namespace service::messaging::outbox
