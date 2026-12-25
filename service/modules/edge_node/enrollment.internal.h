#pragma once

#include <string_view>

#include <ruvia/db_repository.h>

#include "service/entities/edge_node.entity.h"

namespace service::edge_node {

ruvia::db_write_query_builder<service::entities::EdgeNodeEntity> pendingEnrollmentRemoval(
    ruvia::db_repository<service::entities::EdgeNodeEntity> nodes,
    std::string_view id
);

} // namespace service::edge_node
