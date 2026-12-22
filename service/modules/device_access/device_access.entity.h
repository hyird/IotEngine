#pragma once

#include <cstdint>

#include <ruvia/db_entity.h>

namespace service::device::entities {

RUVIA_DB_PROJECTION(CommandAccess, RUVIA_DB_COLUMN(access_rank, std::int64_t), RUVIA_DB_COLUMN(remote_control, bool));

} // namespace service::device::entities
