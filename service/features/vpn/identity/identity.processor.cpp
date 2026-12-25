#include "service/features/vpn/identity/identity.processor.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <openssl/evp.h>
#include <span>

#include <ruvia/context.h>
#include <ruvia/crypto.h>
#include <ruvia/db_installer.h>
#include <ruvia/db_pg_query.h>
#include <ruvia/db_repository.h>
#include <ruvia/redis_executor.h>
#include <ruvia/web_worker.h>

#include "service/common/database/advisory_lock.h"
#include "service/common/live/change.port.h"
#include "service/common/security/secret_key.h"
#include "service/common/vpn/vpn.message.h"
#include "service/common/vpn/wireguard.h"
#include "service/features/vpn/identity/identity.entity.h"
#include "service/infra/database/commit.h"
#include "service/modules/vpn/vpn.tables.entity.h"
#include "service/utils/crypto.h"

namespace service::vpn {

bool VpnHubKeyStore::derivePublicKey(std::string_view privateKey, std::string& publicKey) {
    const auto privateBytes = service::common::wireguard::decodeKey(privateKey);
    if (!privateBytes) {
        return false;
    }
    using KeyPtr = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;
    KeyPtr key(EVP_PKEY_new_raw_private_key(EVP_PKEY_X25519, nullptr, privateBytes->data(), privateBytes->size()), &EVP_PKEY_free);
    if (!key) {
        return false;
    }
    service::common::wireguard::Key publicBytes{};
    std::size_t publicSize = publicBytes.size();
    if (EVP_PKEY_get_raw_public_key(key.get(), publicBytes.data(), &publicSize) != 1 || publicSize != publicBytes.size()) {
        return false;
    }
    publicKey = ruvia::base64_encode(std::as_bytes(std::span(publicBytes)));
    return true;
}

bool VpnHubKeyStore::generateKeyPair(std::string& privateKey, std::string& publicKey) {
    service::common::wireguard::Key privateBytes{};
    if (!ruvia::fill_random_bytes(std::as_writable_bytes(std::span(privateBytes)))) {
        return false;
    }
    privateKey = ruvia::base64_encode(std::as_bytes(std::span(privateBytes)));
    return service::common::wireguard::validManagedKey(privateKey) && derivePublicKey(privateKey, publicKey);
}

template <typename Context>
ruvia::task<std::optional<wireguard::HubConfig>> VpnHubKeyStore::loadOrInitialize(Context& context, const wireguard::HubConfig& fallback) {
    using Network = service::vpn::entities::VpnNetworkEntity;
    bool persist = false;
    const auto load = [&context, &fallback, &persist](ruvia::db_transaction& transaction) -> ruvia::task<std::optional<wireguard::HubConfig>> {
        co_await ruvia::pg_transaction(transaction).advisory_lock(service::message::lock::kVpnDefaultNetwork);
        auto networkBuilder = transaction.template repository<service::vpn::entities::VpnNetworkEntity>().query_builder();
        networkBuilder.select({ Network::column<"hub_private_key">().select(), Network::column<"hub_public_key">().select(), Network::column<"hub_endpoint">().select(), Network::column<"hub_listen_port">().select() }).and_where(ruvia::db_expr::column(Network::column<"id">().name()) == (ruvia::db_expr::value(service::message::vpn::kDefaultNetworkId)).cast(ruvia::db_data_type::uuid)).and_where(ruvia::db_expr::column(Network::column<"name">().name()) == ruvia::db_expr::value(service::message::vpn::kDefaultNetworkName)).and_where(ruvia::db_expr::column(Network::column<"status">().name()) == ruvia::db_expr::value("enabled")).and_where(ruvia::db_expr::column(Network::column<"deleted_at">().name()).is_null()).limit(1).lock({ .mode_ = ruvia::db_row_lock::update });
        const auto network = co_await networkBuilder.get_first<persistence::HubIdentity>();
        if (!network) {
            if (!service::common::wireguard::validManagedKey(fallback.privateKey)) {
                co_return std::nullopt;
            }
            co_return fallback;
        }

        auto config = fallback;
        const auto& storedPrivateKey = network->template get<"hub_private_key">();
        const auto& storedPublicKey = network->template get<"hub_public_key">();
        const auto& storedEndpoint = network->template get<"hub_endpoint">();
        const auto storedPort = network->template get<"hub_listen_port">();
        if (!storedEndpoint.empty()) {
            config.endpoint = storedEndpoint;
        }
        if (storedPort > 0 && storedPort <= 65535) {
            config.listenPort = static_cast<std::uint16_t>(storedPort);
        }

        const auto masterKey = service::common::masterSecretKey(context);
        const std::string keyAad = "vpn_network:hub_private_key:" + std::string(service::message::vpn::kDefaultNetworkId);

        if (storedPrivateKey.empty()) {
            if (service::common::wireguard::validManagedKey(fallback.privateKey) &&
                derivePublicKey(fallback.privateKey, config.publicKey)) {
                config.privateKey = fallback.privateKey;
            } else if (!generateKeyPair(config.privateKey, config.publicKey)) {
                co_return std::nullopt;
            }
            persist = true;
        } else {
            const auto decrypted = service::utils::decryptSecret(masterKey, keyAad, storedPrivateKey);
            if (!decrypted || !service::common::wireguard::validManagedKey(*decrypted) ||
                !derivePublicKey(*decrypted, config.publicKey)) {
                co_return std::nullopt;
            }
            config.privateKey = *decrypted;
            persist = storedPublicKey != config.publicKey;
        }
        if (storedEndpoint.empty() && !fallback.endpoint.empty()) {
            persist = true;
        }
        if (storedPort != config.listenPort) {
            persist = true;
        }

        if (persist) {
            const auto encryptedPrivateKey = service::common::encryptPersistedSecret(masterKey, keyAad, config.privateKey);
            auto updateBuilder = transaction.template repository<service::vpn::entities::VpnNetworkEntity>().update_builder();
            updateBuilder.set(Network::column<"hub_private_key">().set(encryptedPrivateKey)).set(Network::column<"hub_public_key">().set(config.publicKey)).set(Network::column<"hub_endpoint">().set(config.endpoint)).set(Network::column<"hub_listen_port">().set(static_cast<int>(config.listenPort))).set(Network::column<"updated_at">().set_now()).and_where(ruvia::db_expr::column(Network::column<"id">().name()) == (ruvia::db_expr::value(service::message::vpn::kDefaultNetworkId)).cast(ruvia::db_data_type::uuid));
            (void)co_await updateBuilder.execute();
        }
        co_return config;
    };
    co_return co_await infra::database::commitAndNotify(infra::database::onLock(context, message::lock::kVpnDefaultNetwork), load, [&](const auto&) {
        if (persist) {
            common::changed(context, message::live::topic::kVpn, message::vpn::kDefaultNetworkId);
        }
    });
}

template ruvia::task<std::optional<wireguard::HubConfig>> VpnHubKeyStore::loadOrInitialize(ruvia::context&, const wireguard::HubConfig&);
template ruvia::task<std::optional<wireguard::HubConfig>> VpnHubKeyStore::loadOrInitialize(ruvia::web_worker_context&, const wireguard::HubConfig&);

} // namespace service::vpn
