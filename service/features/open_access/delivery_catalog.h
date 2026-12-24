#pragma once

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/features/open_access/access.types.h"

namespace service::access::delivery {

ruvia::task<BoundDevices> loadBoundDevices(ruvia::db_executor database);

} // namespace service::access::delivery
