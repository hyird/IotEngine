#pragma once

#include <ruvia/db_transaction.h>
#include <ruvia/task.h>

#include "service/features/open_access/access.types.h"

namespace service::access::delivery {

ruvia::task<BoundDevices> loadBoundDevices(ruvia::db_transaction& database);

} // namespace service::access::delivery
