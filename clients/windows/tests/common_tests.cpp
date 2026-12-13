#include <Windows.h>
#include <array>
#include <iostream>
#include <set>
#include <wincrypt.h>

#include "../common/data_protection.h"
#include "../common/json.h"
#include "../common/platform_http.h"
#include "../service/wireguard_tunnel.h"
using namespace iotvpn;

static void ok(bool x, const char* m) {
    if (!x) {
        throw std::runtime_error(m);
    }
}

int main() {
    int bad = 0;
    try {
        std::vector<unsigned char> p = { 's', 'e', 'c', 'r', 'e', 't' };
        auto c = protectData(p);
        ok(c != p, "DPAPI no-op");
        ok(unprotectData(c) == p, "DPAPI roundtrip");
        std::cout << "PASS DPAPI\n";
    } catch (const std::exception& e) {
        ++bad;
        std::cout << "FAIL DPAPI: " << e.what() << "\n";
    }
    try {
        auto t = createWindowsWireGuardTunnel();
        std::set<std::string> keys;
        for (int i = 0; i < 16; ++i) {
            auto k = t->generateKeys();
            ok(k.first.size() == 44 && k.second.size() == 44, "key size");
            std::array<BYTE, 32> privateKey{};
            DWORD size = static_cast<DWORD>(privateKey.size());
            ok(CryptStringToBinaryA(k.second.data(), static_cast<DWORD>(k.second.size()), CRYPT_STRING_BASE64 | CRYPT_STRING_STRICT, privateKey.data(), &size, nullptr, nullptr) && size == 32, "private key decoding");
            const bool clamped = (privateKey[0] & 7) == 0 && (privateKey[31] & 192) == 64;
            SecureZeroMemory(privateKey.data(), privateKey.size());
            ok(clamped, "WireGuard private key clamping");
            keys.insert(k.first);
            keys.insert(k.second);
        }
        ok(keys.size() == 32, "key uniqueness");
        std::cout << "PASS native keys\n";
    } catch (const std::exception& e) {
        ++bad;
        std::cout << "FAIL native keys: " << e.what() << "\n";
    }
    try {
        Json c = { { "peerId", "11111111-1111-4111-8111-111111111111" }, { "publicKey", "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=" }, { "hubPublicKey", "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=" }, { "assignedIpv4", "100.96.0.2" }, { "hubEndpoint", "vpn.example" }, { "hubListenPort", 51820 }, { "mtu", 1420 }, { "persistentKeepalive", 25 }, { "edgeNodeIds", { "11111111-1111-4111-8111-111111111111" } }, { "edgeAddresses", { "100.96.0.3" } }, { "allowedRoutes", { "100.96.0.3/32" } } };
        validateTunnelConfig(c, "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=");
        const auto rendered = renderTunnelConfig(c, c["publicKey"].get<std::string>());
        ok(rendered.find("Endpoint") != std::string::npos && rendered.find("100.96.0.1/32") != std::string::npos, "render");
        c["allowedRoutes"] = { "100.96.0.1/32", "100.96.0.3/32" };
        validateTunnelConfig(c, "AQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQEBAQE=");
        c["edgeAddresses"] = { "100.96.0.2" };
        c["allowedRoutes"] = { "100.96.0.2/32" };
        bool rejectedSelf = false;
        try {
            validateTunnelConfig(c, c.at("publicKey").get<std::string>());
        } catch (const std::runtime_error&) {
            rejectedSelf = true;
        }
        ok(rejectedSelf, "client address cannot confirm its own tunnel");
        std::cout << "PASS route validation\n";
    } catch (const std::exception& e) {
        ++bad;
        std::cout << "FAIL route validation: " << e.what() << "\n";
    }
    try {
        auto tunnel = createWindowsWireGuardTunnel();
        std::stop_source cancelled;
        cancelled.request_stop();
        ok(!tunnel->waitForEdges("127.0.0.1", { "127.0.0.1" }, cancelled.get_token()), "cancelled check confirmed a node");
        ok(tunnel->waitForEdges("127.0.0.1", { "127.0.0.1" }, {}), "native echo did not recognize a local reply");
        std::cout << "PASS native echo completion and cancellation\n";
    } catch (const std::exception& e) {
        ++bad;
        std::cout << "FAIL native echo: " << e.what() << "\n";
    }
    try {
        SseParser parser;
        std::vector<std::pair<std::string, std::string>> events;
        ok(parser.feed("id: evt-1\r\nretry: 1500\r\nevent: snapshot\r\ndata: line1\r\ndata: line2\r\n\r\n", [&](std::string_view event, std::string_view data) {
            events.emplace_back(std::string(event), std::string(data));
            return true;
        }), "sse feed");
        ok(events.size() == 1 && events[0].first == "snapshot" && events[0].second == "line1\nline2", "sse multiline event");
        ok(parser.lastEventId() == "evt-1" && parser.retryMs() == 1500U, "sse id and retry");
        ok(parser.feed(std::string_view("retry: invalid\nid: has\0null\n", 28), [](std::string_view, std::string_view) { return true; }), "sse invalid metadata ignored");
        ok(parser.lastEventId() == "evt-1" && parser.retryMs() == 1500U, "sse metadata preserved on invalid input");
        std::cout << "PASS sse parser\n";
    } catch (const std::exception& e) {
        ++bad;
        std::cout << "FAIL sse parser: " << e.what() << "\n";
    }
    return bad ? 1 : 0;
}
