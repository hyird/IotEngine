#pragma once

#include <string>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/features/collector/mqtt/mqtt.protocol.h"

namespace service::collector::mqtt {

struct SessionOwner {
    std::string linkId, targetId, token, brokerIdentity;
};

ruvia::task<SessionFields> loadSession(const ruvia::redis_executor& redis, SessionOwner owner);
ruvia::task<void> commitSession(const ruvia::redis_executor& redis, SessionOwner owner, SessionChanges changes);

} // namespace service::collector::mqtt
