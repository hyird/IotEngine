// Endpoints of the disposable fixture started by ports/cmake/integration-fixture.cmake
// (`ctest -L integration`). Refuse anything but a local fixture database.
function localUrl(name: string, protocol: string, database?: RegExp) {
    const value = Bun.env[name];
    if (!value) throw new Error(`${name} is not set; run integration tests through CTest`);
    const url = new URL(value);
    if (
        url.protocol !== protocol ||
        !['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname) ||
        (database && !database.test(url.pathname))
    ) {
        throw new Error('Architecture integration tests require a local disposable fixture');
    }
    return value;
}

export const databaseUrl = localUrl(
    'ARCHITECTURE_DATABASE_URL',
    'postgres:',
    /^\/iot_architecture_[a-z0-9_]+$/
);
export const redisUrl = localUrl('ARCHITECTURE_REDIS_URL', 'redis:');
export const apiBase = localUrl('TEST_BASE_URL', 'http:');

// Working directory of the fixture process; paths such as firmware/ resolve here.
export const fixtureDirectory = Bun.env.IOT_TEST_FIXTURE_DIRECTORY ?? '';
if (!fixtureDirectory)
    throw new Error('IOT_TEST_FIXTURE_DIRECTORY is not set; run integration tests through CTest');
