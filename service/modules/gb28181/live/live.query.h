#pragma once

#include <vector>

#include "service/middleware/live/live.channel.h"

namespace service::gb28181 {

class GbDeviceLiveQuery final {
  public:
    [[nodiscard]] static std::vector<middleware::LiveChannel> channels();
};

} // namespace service::gb28181
