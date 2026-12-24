#pragma once

#include <functional>
#include <string_view>

#include "service/common/live/live.message.h"

namespace service::common {

// 在写入成功、事务已提交后调用。ids 用逗号分隔，空串表示整个主题。
struct ChangePort final {
    std::function<void(std::string_view, std::string_view)> publish;
    std::function<void(std::string_view)> configuration;
    std::function<void(std::string_view, std::string_view)> policies;
    std::function<void()> outbox;
    std::function<void()> vpnOutbox;
    std::function<void()> published;
    std::function<void()> io;
    std::function<void()> reports;
    std::function<void()> sessionOpened;
    std::function<void(std::string_view)> enrollment;
};

template <typename Context>
void changed(Context& context, std::string_view topic, std::string_view ids = {}) {
    context.template worker_state<ChangePort>().publish(topic, ids);
}

template <typename Context>
void outboxReady(Context& context) {
    context.template worker_state<ChangePort>().outbox();
}

template <typename Context>
void reportsReady(Context& context) {
    context.template worker_state<ChangePort>().reports();
}

template <typename Context>
void vpnOutboxReady(Context& context) {
    context.template worker_state<ChangePort>().vpnOutbox();
}

template <typename Context>
void outboxPublished(Context& context) {
    context.template worker_state<ChangePort>().published();
}

template <typename Context>
void ioQueued(Context& context) {
    context.template worker_state<ChangePort>().io();
}

// 采集配置与策略有独立的依赖关系。传设备 ID 而非页面的规则/方案 ID。
template <typename Context>
void configurationChanged(Context& context, std::string_view devices = {}) {
    context.template worker_state<ChangePort>().configuration(devices);
}

template <typename Context>
void policiesChanged(Context& context, std::string_view topic, std::string_view devices) {
    context.template worker_state<ChangePort>().policies(topic, devices);
}

} // namespace service::common
