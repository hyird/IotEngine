#pragma once

#include <optional>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/db_repository.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/telemetry/derived_point.h"
#include "service/entities/device.entity.h"
#include "service/modules/device/device.entity.h"
#include "service/modules/device/device.types.h"

namespace service::device {

class DeviceExternalIoService final {
  public:
    template <typename Body>
    [[nodiscard]] static service::common::Result<void> validateStandalone(const Body& body, std::string_view modelId) {
        if (body.template is_present<"externalIo">() &&
            (!body.template get<"externalIo">() || body.template get<"externalIo">()->template get<"protocolConfigId">().view() != modelId ||
             (body.template get<"externalIo">()->template get<"derivedPoints">() && !body.template get<"externalIo">()->template get<"derivedPoints">()->empty()))) {
            return service::common::err(18002, "独立外部 IO 只使用所选 IO 方案", 400);
        }
        return {};
    }

    template <typename Executor>
    static ruvia::task<std::optional<DeviceExternalIoBody>> load(ruvia::db_repository<service::entities::ExternalIoSourceEntity, Executor> sources, std::string_view id);

    static ruvia::task<void> clear(ruvia::db_transaction& transaction, std::string_view id);

    static ruvia::task<service::common::Result<void>> save(const common::DerivedPointPort& rules, ruvia::db_transaction& transaction, std::string_view id, std::string_view linkId, std::string_view primaryModelId, const DeviceExternalIoBody& input);
};

} // namespace service::device
