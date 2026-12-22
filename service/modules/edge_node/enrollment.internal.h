#pragma once

#include <string_view>

#include <ruvia/db_repository.h>

#include "service/modules/edge_node/edge_node.tables.entity.h"

namespace service::edge_node {

ruvia::db_write_query_builder<entities::EdgeNodeEntity> pendingEnrollmentRemoval(
    ruvia::db_repository<entities::EdgeNodeEntity> nodes,
    std::string_view id
);

} // namespace service::edge_node
