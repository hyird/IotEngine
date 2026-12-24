#pragma once

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/features/collector/mqtt/mqtt.protocol.h"

namespace service::collector::mqtt {

// 建连时读取日志并记录本次连接，之后的写入只接受这条连接。
ruvia::task<SessionFields> loadSession(const ruvia::redis_executor& redis, SessionIdentity identity);
ruvia::task<void> commitSession(const ruvia::redis_executor& redis, SessionIdentity identity, SessionChanges changes);

} // namespace service::collector::mqtt
