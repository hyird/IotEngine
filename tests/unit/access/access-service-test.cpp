#include <iostream>
#include <stdexcept>
#include <string>

#include "service/common/security/secret_key.h"
#include "service/modules/open_access/open_access.service.h"

#include "tests/fixtures/database/database.fixture.h"

namespace {

void require(bool condition, const char* message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void requirePublicHistoryQueryShape() {
    const auto statement = test::compileDatabaseStatement([](auto& database) {
        return service::open_access::AccessService::publicHistoryQuery(
            database,
            "00000000-0000-0000-0000-000000000001",
            "2026-01-01T00:00:00Z",
            "2026-01-02T00:00:00Z",
            20,
            40,
            3
        );
    });
    const auto& sql = statement.sql;
    for (const auto* fragment : { "device_data_acquisition", "device_data", "value_type", "value_bool", "to_jsonb", "jsonb_build_object", "iot_utc_timestamp", "deleted_at" }) {
        require(sql.find(fragment) != std::string::npos, "public device history SQL lost columnar schema or /api output shape");
    }
    require(sql.find("LIMIT ") != std::string::npos && sql.find("OFFSET ") != std::string::npos, "public device history SQL lost pagination");
}

void requirePersistedSecretAeadContracts() {
    constexpr std::string_view masterKey = "0123456789abcdef0123456789abcdef";
    constexpr std::string_view aad = "open_webhook:secret:00000000-0000-7000-8000-000000000010";
    require(service::common::encryptPersistedSecret(masterKey, aad, "").empty(), "empty plaintext must remain empty");
    require(service::common::decryptPersistedSecret(masterKey, aad, "").empty(), "empty stored value must decrypt to empty");

    const auto encrypted = service::common::encryptPersistedSecret(masterKey, aad, "webhook-hmac-secret-value");
    require(encrypted.starts_with("v1:") && encrypted.find("webhook-hmac-secret-value") == std::string::npos, "persisted secret must use AEAD ciphertext");
    require(service::common::decryptPersistedSecret(masterKey, aad, encrypted) == "webhook-hmac-secret-value", "AEAD secret round-trip failed");

    bool wrongAadRejected = false;
    try {
        (void)service::common::decryptPersistedSecret(masterKey, "open_webhook:secret:00000000-0000-7000-8000-000000000099", encrypted);
    } catch (const std::runtime_error&) {
        wrongAadRejected = true;
    }
    require(wrongAadRejected, "AEAD decryption must reject swapped record AAD");

    auto tampered = encrypted;
    tampered.back() = tampered.back() == 'A' ? 'B' : 'A';
    bool tamperedRejected = false;
    try {
        (void)service::common::decryptPersistedSecret(masterKey, aad, tampered);
    } catch (const std::runtime_error&) {
        tamperedRejected = true;
    }
    require(tamperedRejected, "AEAD decryption must fail closed on tampered ciphertext");
}

} // namespace

int main() {
    try {
        requirePublicHistoryQueryShape();
        requirePersistedSecretAeadContracts();
        std::cout << "access service tests passed\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "access service test failed: " << error.what() << '\n';
        return 1;
    }
}
