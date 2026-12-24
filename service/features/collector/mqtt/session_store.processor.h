#pragma once

#include <cstddef>
#include <vector>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/features/collector/mqtt/mqtt.types.h"

namespace service::collector::mqtt {

// 建连时读取日志并记录本次连接，之后的写入只接受这条连接。
ruvia::task<SessionFields> loadSession(const ruvia::redis_executor& redis, SessionIdentity identity);

// 同一 Worker 上的连接共用一个写入器，各自在 ingress 内按序等待。
class SessionWriter final {
  public:
    explicit SessionWriter(const ruvia::redis_executor& redis) : redis_(redis) {}

    SessionWriter(const SessionWriter&) = delete;
    SessionWriter& operator=(const SessionWriter&) = delete;

    ruvia::task<void> commit(SessionIdentity identity, SessionChanges changes);

  private:
    struct Request;
    ruvia::task<void> flush();

    const ruvia::redis_executor& redis_;
    std::vector<Request*> writing_, pending_;
    std::size_t pendingBytes_ = 0;
};

} // namespace service::collector::mqtt
