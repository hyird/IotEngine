#pragma once

#include <functional>
#include <string_view>

#include "service/common/live/live.message.h"

namespace service::common {

// 在写入成功、事务已提交后调用。ids 用逗号分隔，空串表示整个主题。
struct ChangePort final {
    std::function<void(std::string_view, std::string_view)> publish;
    std::function<void()> outbox;
    std::function<void()> reports;
    std::function<void()> sessionOpened;
};

template <typename Context>
void changed(Context& context, std::string_view topic, std::string_view ids = {}) {
    context.template worker_state<ChangePort>().publish(topic, ids);
}

template <typename Context>
void outboxReady(Context& context) {
    context.template worker_state<ChangePort>().outbox();
}

} // namespace service::common
