#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/telemetry/derived_point.h"
#include "service/middleware/request_context.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.types.h"

namespace service::device::detail {

inline constexpr std::string_view kNilUuid = "00000000-0000-0000-0000-000000000000";

[[nodiscard]] std::string protocolParametersJson(const CreateDeviceBody& body, bool edge);
[[nodiscard]] std::string protocolParametersJson(const UpdateDeviceBody& body, bool edge);

[[nodiscard]] ruvia::task<std::vector<std::string>> lockModels(
    ruvia::db_transaction& transaction,
    std::string_view id,
    std::string_view next,
    std::string_view nextIo
);

[[nodiscard]] ruvia::task<service::common::Result<entities::DeviceConnection>> currentConnection(
    ruvia::db_transaction& transaction,
    std::string_view id,
    bool configuration,
    std::string_view next = {},
    std::string_view nextIo = {}
);

[[nodiscard]] ruvia::task<service::common::Result<void>> lockConnectionNodes(
    ruvia::db_transaction& transaction,
    std::string_view prior,
    std::string_view next,
    std::string_view linkId,
    bool changingLink
);

[[nodiscard]] ruvia::task<void> lockLinks(
    ruvia::db_transaction& transaction,
    std::string_view prior,
    std::string_view next,
    bool changingIdentity
);

[[nodiscard]] ruvia::task<service::common::Result<void>> validateGroup(
    ruvia::db_transaction& transaction,
    const std::optional<ruvia::model_string>& group
);

[[nodiscard]] ruvia::task<service::common::Result<void>> validateDevice(
    service::middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view resolvedLinkId,
    const CreateDeviceBody& body
);

[[nodiscard]] ruvia::task<service::common::Result<void>> validateDevice(
    service::middleware::RequestContext& c,
    ruvia::db_transaction& transaction,
    std::string_view resolvedLinkId,
    const UpdateDeviceBody& body,
    std::string_view currentConfigId
);

[[nodiscard]] ruvia::task<service::common::Result<void>> validateRuntimeIdentity(
    ruvia::db_transaction& transaction,
    std::string_view resolvedLinkId,
    const CreateDeviceBody& body
);

[[nodiscard]] ruvia::task<service::common::Result<void>> validateRuntimeIdentity(
    ruvia::db_transaction& transaction,
    std::string_view resolvedLinkId,
    const UpdateDeviceBody& body,
    std::string_view excludedId,
    bool clearTarget
);

[[nodiscard]] ruvia::task<service::common::Result<void>> ensureUnique(
    ruvia::db_transaction& transaction,
    std::string_view linkId,
    std::string_view name,
    std::string_view code,
    std::string_view excluded = kNilUuid
);

[[nodiscard]] ruvia::task<service::common::Result<void>> requireEdgeDerivedFunctions(
    const common::DerivedPointPort& rules,
    ruvia::db_transaction& transaction,
    std::string_view id
);

} // namespace service::device::detail
