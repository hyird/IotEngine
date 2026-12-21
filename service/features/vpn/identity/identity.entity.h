#pragma once

#include <cstdint>
#include <string>

#include <ruvia/db_entity.h>

namespace service::vpn::persistence {

RUVIA_DB_PROJECTION(HubIdentity, RUVIA_DB_COLUMN(hub_private_key, std::string), RUVIA_DB_COLUMN(hub_public_key, std::string), RUVIA_DB_COLUMN(hub_endpoint, std::string), RUVIA_DB_COLUMN(hub_listen_port, std::int32_t));

} // namespace service::vpn::persistence
