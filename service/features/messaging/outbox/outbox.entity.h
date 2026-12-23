#pragma once

namespace service::messaging::outbox {

// Ruvia 2.0.0 has no LISTEN primitive or notification stream. This fixed
// session command must run on a dedicated connection, never a pooled query.
inline constexpr char kListenChanges[] = "LISTEN iot_changed";

} // namespace service::messaging::outbox
