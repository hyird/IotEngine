#pragma once

#include <string>

#include <ruvia/context.h>
#include <ruvia/task.h>

#include "service/common/live/live.message.h"
#include "service/modules/open_access/authorization/session.types.h"

namespace service::open_access {

class AccessLiveQuery final {
  public:
    enum class View { Devices,
                      Realtime,
                      History,
                      Alerts };

    static ruvia::task<void> serve(ruvia::context& context, View view);

  private:
    explicit AccessLiveQuery(ruvia::context& context, View view);
    [[nodiscard]] bool relevant(const service::message::live::ChangeSet& changes) const;
    ruvia::task<std::string> read(ruvia::context& context) const;
    ruvia::task<std::string> snapshot(ruvia::context& context, bool reauthorize);

    View view_;
    std::string deviceId_;
    AccessSession session_;
    bool audited_{};
};

} // namespace service::open_access
