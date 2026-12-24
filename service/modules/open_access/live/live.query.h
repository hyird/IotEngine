#pragma once

#include <memory>
#include <string>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/http/http.h"
#include "service/common/live/live.message.h"
#include "service/common/telemetry/telemetry.port.h"
#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class AccessLiveQuery final {
  public:
    enum class View { Devices,
                      Realtime,
                      History,
                      Alerts };

    static ruvia::task<void> serve(ruvia::stream_context& context, View view);

  private:
    explicit AccessLiveQuery(View view) : view_(view) {}

    [[nodiscard]] bool relevant(const service::message::live::ChangeSet& changes) const;
    ruvia::task<ruvia::json_value> read(ruvia::context& context) const;
    ruvia::task<service::common::DataResponse<ruvia::json_value>> snapshot(ruvia::context& context, bool reauthorize);

    View view_;
    std::string deviceId_;
    AccessSession session_;
    std::unique_ptr<common::LiveSubscription> subscription_;
    bool audited_{};
};

} // namespace service::open_access
