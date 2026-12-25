#pragma once

#include <cstdint>
#include <span>
#include <string>
#include <string_view>

namespace service::utils::mqtt {

struct BrokerAddress final {
    bool tls{ false };
    std::string host;
    std::string port;
};

// 仅用于比较 Broker 身份；连接仍使用原始主机名，不解析 DNS。
[[nodiscard]] std::string brokerHostKey(std::string_view host);

[[nodiscard]] bool validText(std::string_view text);

// MQTT 3.1.1：按层匹配，保留空层；末尾的 /# 也能匹配父 Topic。
[[nodiscard]] bool topicMatches(std::string_view filter, std::string_view topic);

// 保守判断两个已按 / 分层的订阅过滤器是否重叠，不依赖具体设备或属性值。
[[nodiscard]] bool filtersOverlap(std::span<const std::string_view> left, std::span<const std::string_view> right);

[[nodiscard]] BrokerAddress parseBroker(std::string_view url);

void word(std::string& bytes, std::uint16_t value);

void text(std::string& bytes, std::string_view value);

[[nodiscard]] std::string packet(unsigned char header, std::string_view body);

[[nodiscard]] std::string connect(std::string_view clientId, std::string_view username, std::string_view password);

[[nodiscard]] std::string publish(std::string_view topicName, std::string_view payload);

void checkConnack(std::string_view bytes);

void checkPuback(std::string_view bytes);

} // namespace service::utils::mqtt
