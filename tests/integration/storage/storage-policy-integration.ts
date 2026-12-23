// Device data storage policy against a fresh TimescaleDB baseline: schema,
// repeat, checksum drift rejection, on/off/on and rollback of a failed policy
// change. Runs `iot-engine --migrate-only` from the managed storage-policy
// fixture (IOT_TEST_ENGINE, IOT_TEST_FIXTURE_DIRECTORY).
import assert from 'node:assert/strict';
import { copyFile, link } from 'node:fs/promises';
import { basename, join } from 'node:path';
import { databaseUrl, fixtureDirectory } from '../../fixtures/integration/architecture-fixture';

const engine = Bun.env.IOT_TEST_ENGINE;
assert(engine, 'IOT_TEST_ENGINE is required; run through CTest');
// iot-engine reads its configuration only from .env beside the executable.
const executable = join(fixtureDirectory, basename(engine));
await link(engine, executable).catch(() => copyFile(engine, executable));
const url = new URL(databaseUrl);
const db = new Bun.SQL(databaseUrl);
// Rows of one text column `value`, joined for whole-state comparison.
const scalar = async (query: Promise<Array<{ value: unknown }>>) =>
    (await query).map((row) => String(row.value)).join(',');
// The installed compression job and chunk interval; a skipped policy keeps both.
const policyState = () =>
    scalar(db`SELECT concat_ws(':',
    (SELECT string_agg(hypertable_name || ':' || job_id::text, ',' ORDER BY hypertable_name) FROM timescaledb_information.jobs
        WHERE hypertable_name IN ('device_data', 'device_data_acquisition') AND proc_name='policy_compression'),
    (SELECT string_agg(hypertable_name || ':' || time_interval::text, ',' ORDER BY hypertable_name) FROM timescaledb_information.dimensions
        WHERE hypertable_name IN ('device_data', 'device_data_acquisition') AND column_name='report_time')) AS value`);
const schemaChecksumQuery = `SELECT string_agg(migration_id || ':' || checksum, ',' ORDER BY migration_id) AS value
    FROM sys_schema_migrations WHERE migration_id ~ '^[0-9]{4}_'`;

async function migrate(enabled: boolean, chunkHours: number, expectSuccess = true) {
    const settings = {
        JWT_SECRET: 'architecture-test-only-access-secret-000000000',
        JWT_REFRESH_SECRET: 'architecture-test-only-refresh-secret-00000000',
        IOT_SECRET_KEY: 'architecture-test-only-aead-secret-000000000000',
        DB_HOST: url.hostname,
        DB_PORT: url.port || '5432',
        DB_USERNAME: decodeURIComponent(url.username),
        DB_PASSWORD: decodeURIComponent(url.password),
        DB_DATABASE: url.pathname.slice(1),
        GB28181_ENABLED: 'false',
        VPN_HUB_ENABLED: 'false',
        EDGE_PLATFORM_ID: '00000000-0000-7000-8000-000000000001',
        PACKET_LOG_DIRECTORY: join(fixtureDirectory, 'logs'),
        DEVICE_DATA_COMPRESSION_POLICY_ENABLED: String(enabled),
        DEVICE_DATA_CHUNK_INTERVAL_HOURS: String(chunkHours),
        DEVICE_DATA_COMPRESSION_AFTER_HOURS: '168',
        DEVICE_DATA_MUTABLE_WINDOW_HOURS: '48',
    };
    await Bun.write(
        join(fixtureDirectory, '.env'),
        Object.entries(settings)
            .map(([name, value]) => `${name}=${value}\n`)
            .join('')
    );
    const child = Bun.spawn([executable, '--migrate-only'], {
        cwd: fixtureDirectory,
        stdout: 'pipe',
        stderr: 'pipe',
    });
    const timer = setTimeout(() => child.kill(), 60000);
    const [status, stdout, stderr] = await Promise.all([
        child.exited,
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
    ]);
    clearTimeout(timer);
    assert.equal(
        status === 0,
        expectSuccess,
        `unexpected migration exit ${status}\n${stdout}${stderr}`
    );
    return stdout + stderr;
}

async function assertPolicy(enabled: boolean, chunkHours: number) {
    const history = await db`SELECT migration_id FROM sys_schema_migrations ORDER BY migration_id`;
    assert.deepEqual(
        history.map((row) => row.migration_id),
        ['0001_initial', '0002_database_paths'],
        'migration history must hold only schema migrations'
    );
    for (const table of ['device_data', 'device_data_acquisition']) {
        const jobs =
            await db`SELECT (config->>'compress_after')::interval = interval '168 hours' AS age
            FROM timescaledb_information.jobs WHERE hypertable_name=${table} AND proc_name='policy_compression'`;
        assert.equal(
            jobs.length,
            enabled ? 1 : 0,
            `unexpected compression policy jobs for ${table}`
        );
        if (enabled) assert.equal(jobs[0].age, true, `unexpected compression age for ${table}`);
        const [dimension] =
            await db`SELECT time_interval = make_interval(hours => ${chunkHours}) AS matches
            FROM timescaledb_information.dimensions WHERE hypertable_name=${table} AND column_name='report_time'`;
        assert.equal(dimension?.matches, true, `unexpected chunk interval for ${table}`);
    }
}

try {
    // Fail late, after hypertable creation. Installation must roll back its own
    // DDL without replacing a pre-existing table or recording the migration.
    await db`CREATE TABLE public.vpn_network (sentinel integer PRIMARY KEY)`;
    await db`INSERT INTO public.vpn_network VALUES (17)`;
    await migrate(true, 168, false);
    assert.equal((await db`SELECT sentinel FROM public.vpn_network`)[0].sentinel, 17);
    assert.equal(
        (await db`SELECT to_regclass('public.device_data') AS table_name`)[0].table_name,
        null
    );
    assert.equal((await db`SELECT migration_id FROM sys_schema_migrations`).length, 0);
    await db`DROP TABLE public.vpn_network`;

    // A failure in the next version must leave the baseline usable. Resume
    // from that exact schema with an existing row, not another empty install.
    await db`CREATE TABLE public.edge_acquisition_segment (sentinel integer)`;
    await migrate(true, 168, false);
    const baseline = await db`SELECT migration_id,checksum FROM sys_schema_migrations`;
    assert.equal(baseline.length, 1);
    assert.equal(baseline[0].migration_id, '0001_initial');
    const receipt = crypto.randomUUID();
    await db`INSERT INTO alert_evaluation_receipt(message_id,device_id) VALUES (${receipt},gen_random_uuid())`;
    await db`DROP TABLE public.edge_acquisition_segment`;
    await migrate(true, 168);
    assert.equal(
        (await db`SELECT checksum FROM sys_schema_migrations WHERE migration_id='0001_initial'`)[0]
            .checksum,
        baseline[0].checksum
    );
    assert.equal(
        (await db`SELECT 1 FROM alert_evaluation_receipt WHERE message_id=${receipt}`).length,
        1,
        'upgrade lost the existing deduplication receipt'
    );
    await assertPolicy(true, 168);
    let before = await policyState();
    await migrate(true, 168);
    assert.equal(await policyState(), before, 'repeated migration was not skipped');
    console.log('PASS fresh schema and repeated migration');

    // The baseline includes edge_node.sort_order and edge_node_network.dhcp_server
    // and omits the retired tables.
    const [sortOrderColumn] = await db`SELECT data_type, is_nullable FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'edge_node' AND column_name = 'sort_order'`;
    assert.deepEqual(sortOrderColumn && [sortOrderColumn.data_type, sortOrderColumn.is_nullable], [
        'integer',
        'NO',
    ]);
    const [dhcpColumn] = await db`SELECT data_type, is_nullable FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'edge_node_network' AND column_name = 'dhcp_server'`;
    assert.deepEqual(dhcpColumn && [dhcpColumn.data_type, dhcpColumn.is_nullable], [
        'boolean',
        'YES',
    ]);
    const removedTables = await db`SELECT table_name FROM information_schema.tables
        WHERE table_schema = 'public' AND table_name IN ('gb28181_record', 'outbox_replay_counter', 'vpn_access_rule', 'vpn_enrollment')`;
    assert.equal(removedTables.length, 0, 'retired tables must not exist in the baseline');
    assert.equal(
        await policyState(),
        before,
        'schema verification altered the installed storage policy'
    );
    console.log('PASS baseline schema columns and table hygiene');

    const checksums = await scalar(db.unsafe(schemaChecksumQuery));
    const [initial] =
        await db`SELECT checksum FROM sys_schema_migrations WHERE migration_id='0001_initial'`;
    assert(initial, 'migration 0001_initial is missing');
    await db`INSERT INTO sys_schema_migrations (migration_id,checksum) VALUES ('0002_unregistered',repeat('0',64))`;
    const previousHistory = await scalar(db.unsafe(schemaChecksumQuery));
    assert.match(await migrate(false, 24, false), /omits already-applied migrations/);
    assert.equal(await scalar(db.unsafe(schemaChecksumQuery)), previousHistory);
    assert.equal(await policyState(), before, 'unsupported history changed storage policy');
    await db`DELETE FROM sys_schema_migrations WHERE migration_id='0002_unregistered'`;
    await db`UPDATE sys_schema_migrations SET checksum=repeat('f',64) WHERE migration_id='0001_initial'`;
    assert.match(await migrate(false, 24, false), /checksum/);
    assert.equal(await policyState(), before, 'checksum mismatch changed storage policy');
    await db`UPDATE sys_schema_migrations SET checksum=${initial.checksum} WHERE migration_id='0001_initial'`;
    assert.equal(
        await scalar(db.unsafe(schemaChecksumQuery)),
        checksums,
        'failed migration check altered baseline checksums'
    );
    await migrate(true, 168);
    console.log('PASS checksum drift is rejected and retry succeeds');

    await migrate(false, 24);
    await assertPolicy(false, 24);
    await migrate(true, 168);
    await assertPolicy(true, 168);
    console.log('PASS on/off/on restores compression and chunk settings');

    before = await policyState();
    // Let the policy change remove the compression job, block its chunk interval
    // catalog update, then kill its connection mid-transaction.
    const blocker = await db.reserve();
    try {
        await blocker`BEGIN`;
        await blocker`LOCK TABLE _timescaledb_catalog.dimension IN EXCLUSIVE MODE`;
        const failed = migrate(false, 24, false);
        for (let attempt = 0; ; ++attempt) {
            const [waiting] =
                await db`SELECT pid FROM pg_stat_activity WHERE datname = current_database()
                AND wait_event_type = 'Lock' AND pid <> pg_backend_pid()`;
            if (waiting) {
                await db`SELECT pg_terminate_backend(${waiting.pid})`;
                break;
            }
            assert(attempt < 600, 'storage policy change did not wait for the chunk catalog');
            await Bun.sleep(50);
        }
        await failed;
    } finally {
        await blocker`ROLLBACK`;
        blocker.release();
    }
    await assertPolicy(true, 168);
    assert.equal(await policyState(), before, 'failure changed the installed storage policy');
    await migrate(false, 24);
    await assertPolicy(false, 24);
    console.log('PASS failure rolls back policy and chunk settings; retry succeeds');
} finally {
    await db.close();
}
