#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include <ruvia/http_authority.h>
#include <ruvia/ip_address.h>

namespace service::utils::network {

[[nodiscard]] std::string formatIpv4(std::uint32_t address);

struct Ipv4Cidr final {
    std::uint32_t network{};
    std::uint8_t prefix{};

    bool operator==(const Ipv4Cidr&) const = default;

    [[nodiscard]] std::uint32_t size() const noexcept {
        return (prefix == 0 || prefix > 32) ? 0U : (1U << (32U - prefix));
    }

    [[nodiscard]] bool contains(std::uint32_t address) const noexcept {
        if (prefix == 0) {
            return true;
        }
        if (prefix > 32) {
            return false;
        }
        const auto mask = 0xffffffffU << (32U - prefix);
        return (address & mask) == network;
    }

    [[nodiscard]] bool overlaps(const Ipv4Cidr& other) const noexcept {
        return contains(other.network) || other.contains(network);
    }

    [[nodiscard]] std::string text() const;
};

[[nodiscard]] std::optional<std::uint32_t> parseIpv4(std::string_view input) noexcept;

[[nodiscard]] std::optional<Ipv4Cidr> parseCidr(std::string_view input, std::uint8_t minPrefix = 1, std::uint8_t maxPrefix = 32) noexcept;

// A LAN interface must identify a host, not the subnet or broadcast address.
[[nodiscard]] std::optional<Ipv4Cidr> networkCidr(std::string_view address, std::int64_t prefix) noexcept;

[[nodiscard]] std::optional<std::uint32_t> hostAddress(const Ipv4Cidr& network, std::uint32_t offset) noexcept;

[[nodiscard]] bool isPrivateIpv4(const Ipv4Cidr& cidr) noexcept;

// URI 中的 IPv6 保留方括号；传给地址策略和解析器的主机名不带方括号。
[[nodiscard]] std::optional<std::string_view> endpointHost(const ruvia::http_authority_view& authority) noexcept;

// Rejects SSRF-risk targets (unspecified/0.0.0.0/8, link-local metadata 169.254/16 & fe80::/10,
// multicast, scoped IPv6) and restricts private/loopback/CGNAT/ULA unless `allowPrivate` is true.
[[nodiscard]] bool isAllowedOutboundAddress(const ruvia::ip_address& address, bool allowPrivate) noexcept;

[[nodiscard]] bool isAllowedOutboundAddress(std::string_view ipLiteral, bool allowPrivate) noexcept;

} // namespace service::utils::network
