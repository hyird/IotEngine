#pragma once

#include <cstdint>
#include <optional>
#include <string_view>

#include <ruvia/db_executor.h>
#include <ruvia/db_pipeline.h>
#include <ruvia/model_json.h>
#include <ruvia/model_scalars.h>

#include "service/common/telemetry/frame.message.h"
#include "service/features/open_access/access.types.h"

namespace service::access::event {

// 只为订阅设备随采集事务写入 Outbox。普通上报在投递时读取最新快照。
class ReportBatch final {
  public:
    [[nodiscard]] std::optional<ruvia::uuid> add(const message::telemetry::Frame& frame, std::string_view deviceCode, const delivery::BoundDevices& devices, std::int64_t now);

    [[nodiscard]] bool empty() const noexcept { return rows_.empty(); }

    void append(ruvia::db_executor database, ruvia::db_pipeline& pipeline) const;

  private:
    RUVIA_MODEL(Report, RUVIA_REQUIRED_FIELD(id, ruvia::uuid), RUVIA_REQUIRED_FIELD(device, ruvia::model_string), RUVIA_REQUIRED_FIELD(event, ruvia::model_string), RUVIA_REQUIRED_FIELD(at, std::int64_t), RUVIA_REQUIRED_FIELD(payload, ruvia::json_value));
    ruvia::model_array<Report> rows_;
};

} // namespace service::access::event
