#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/middleware/request_context.h"
#include "service/utils/network.h"

namespace service::vpn {

ruvia::task<service::common::Result<std::string>> ensureDefaultNetwork(service::middleware::RequestContext& c);
ruvia::task<service::common::Result<void>> reclaimBeforeAllocation(service::middleware::RequestContext& c, std::string_view networkId);
ruvia::task<service::common::Result<std::uint32_t>> allocateAddressFromDb(ruvia::db_transaction& db, std::string_view networkId, const service::utils::network::Ipv4Cidr& overlay);

} // namespace service::vpn
