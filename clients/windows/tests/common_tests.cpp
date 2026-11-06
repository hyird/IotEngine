#include <Windows.h>
#include <array>
#include <iostream>
#include <set>
#include <wincrypt.h>

#include "../common/data_protection.h"
#include "../common/json.h"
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
        std::cout << "PASS route validation\n";
    } catch (const std::exception& e) {
        ++bad;
        std::cout << "FAIL route validation: " << e.what() << "\n";
    }
    return bad ? 1 : 0;
}
