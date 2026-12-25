#pragma once

#include <ruvia/stop_token.h>
#include <ruvia/task.h>
#include <ruvia/web_worker.h>

#include "service/common/live/change.port.h"
#include "service/features/gb28181/gb28181.types.h"

namespace service::gb28181 {

class Directory;

class DeviceProjector final {
  public:
    [[nodiscard]] static ruvia::task<void> resetOnline(ruvia::web_worker_context& context);
    [[nodiscard]] static ruvia::task<bool> apply(ruvia::web_worker_context& context, Directory& directory, const ProjectionEvent& event, ruvia::stop_token stop);

    // The committed database effect and permission to confirm the original
    // request are independent when ownership changes during COMMIT.
    [[nodiscard]] static bool committed(Directory& directory, const ProjectionEvent& event, bool modified, const common::ChangePort& changes);
};

} // namespace service::gb28181
