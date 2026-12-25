#pragma once

#include <string>
#include <string_view>
#include <vector>

#include <ruvia/db_executor.h>
#include <ruvia/model_json.h>
#include <ruvia/task.h>

#include "service/common/edge/edge.message.h"
#include "service/common/http/http.h"
#include "service/modules/protocol/protocol.types.h"

namespace service::protocol {

class ProtocolExternalIoService final {
  public:
    // Historical IO schemes were authored for the sole supported ECM30 layout.
    // Expose that model explicitly while retaining unknown JSON fields and point IDs.
    static ruvia::json_value externalIoConfigJson(ruvia::json_value config);

    static ruvia::model_array<ExternalIoHardwareModel> externalIoModels();

    static service::common::Result<void> validateConfig(const ruvia::json_value& config, bool complete);

    static service::common::Result<void> validateExternalIoCapability(const ExternalIoConfig& model, std::string_view nodeModel, const message::edge::ExternalIoCapability& io);

    static ruvia::task<service::common::Result<void>> validateNodes(ruvia::db_transaction& transaction, const std::vector<std::string>& nodeIds, const ruvia::json_value& config);

    static ruvia::task<service::common::Result<void>> requireExternalIoOutputs(
        ruvia::db_transaction& transaction,
        std::string_view nodeId,
        std::string_view deviceId,
        std::string_view schemeId,
        const ExternalIoConfig& model
    );
};

} // namespace service::protocol
