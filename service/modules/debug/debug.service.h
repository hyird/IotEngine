#pragma once

#include <string>

#include <ruvia/redis_executor.h>
#include <ruvia/task.h>

#include "service/modules/debug/debug.types.h"

namespace service::debug {

ruvia::task<ruvia::model_boxed_array<DebugAcquisitionDto>> packets(ruvia::redis_executor redis, std::string indexKey);
ruvia::task<void> setLease(ruvia::redis_executor redis, std::string key, bool enabled);
ruvia::task<void> extendLease(ruvia::redis_executor redis, std::string key);

} // namespace service::debug
