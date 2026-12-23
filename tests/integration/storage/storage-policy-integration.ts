// Telemetry storage policy against a fresh TimescaleDB baseline: isolation,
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
        WHERE hypertable_schema='public' AND hypertable_name='telemetry_frame' AND proc_name='policy_compression'),
    (SELECT string_agg(hypertable_name || ':' || time_interval::text, ',' ORDER BY hypertable_name) FROM timescaledb_information.dimensions
        WHERE hypertable_schema='public' AND hypertable_name='telemetry_frame' AND column_name='report_time')) AS value`);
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
        ['0001_initial'],
        'migration history must hold only schema migrations'
    );
    const table = 'telemetry_frame';
    const tables = await db`SELECT hypertable_name, compression_enabled
        FROM timescaledb_information.hypertables
        WHERE hypertable_schema='public' AND hypertable_name='telemetry_frame'`;
    assert.deepEqual(
        tables.map((row) => [row.hypertable_name, row.compression_enabled]),
        [[table, true]],
        'only the acquisition hypertable should remain compressible'
    );
    const jobs = await db`SELECT hypertable_name,
        (config->>'compress_after')::interval = interval '168 hours' AS age
        FROM timescaledb_information.jobs WHERE hypertable_schema='public'
        AND hypertable_name='telemetry_frame' AND proc_name='policy_compression'`;
    assert.deepEqual(
        jobs.map((row) => [row.hypertable_name, row.age]),
        enabled ? [[table, true]] : [],
        'unexpected compression job or age'
    );
    const dimensions = await db`SELECT hypertable_name, column_name,
        time_interval = make_interval(hours => ${chunkHours}) AS matches
        FROM timescaledb_information.dimensions
        WHERE hypertable_schema='public' AND hypertable_name='telemetry_frame'`;
    assert.deepEqual(
        dimensions.map((row) => [row.hypertable_name, row.column_name, row.matches]),
        [[table, 'report_time', true]],
        'unexpected history time dimension or chunk interval'
    );
}

try {
    await db`CREATE TABLE public.previous_installation (sentinel integer PRIMARY KEY)`;
    await db`INSERT INTO public.previous_installation VALUES (17)`;
    assert.match(await migrate(true, 168, false), /empty database/);
    assert.equal((await db`SELECT sentinel FROM public.previous_installation`)[0].sentinel, 17);
    assert.equal((await db`SELECT to_regclass('public.telemetry_frame') AS name`)[0].name, null);
    assert.equal((await db`SELECT migration_id FROM sys_schema_migrations`).length, 0);
    await db`DROP TABLE public.previous_installation`;
    await migrate(true, 168);
    await assertPolicy(true, 168);
    let before = await policyState();
    await migrate(true, 168);
    assert.equal(await policyState(), before, 'repeated migration was not skipped');
    console.log('PASS fresh schema and repeated migration');

    const tables = await db`SELECT c.relname FROM pg_class c
        WHERE c.relnamespace='public'::regnamespace AND c.relkind IN ('r','p')
          AND c.relname <> 'sys_schema_migrations'
          AND NOT EXISTS (SELECT FROM pg_depend d WHERE d.classid='pg_class'::regclass
                          AND d.objid=c.oid AND d.deptype='e')`;
    assert.equal(tables.length, 48, JSON.stringify(tables));
    const [sortOrderColumn] = await db`SELECT data_type, is_nullable FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'edge_node' AND column_name = 'sort_order'`;
    assert.deepEqual(sortOrderColumn && [sortOrderColumn.data_type, sortOrderColumn.is_nullable], [
        'integer',
        'NO',
    ]);
    const [dhcpColumn] = await db`SELECT data_type, is_nullable FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'edge_node_resource' AND column_name = 'dhcp_server'`;
    assert.deepEqual(dhcpColumn && [dhcpColumn.data_type, dhcpColumn.is_nullable], [
        'boolean',
        'YES',
    ]);
    const removedTables = await db`SELECT table_name FROM information_schema.tables
        WHERE table_schema = 'public' AND table_name IN ('device_data', 'device_latest_value', 'device_data_storage_state',
            'device_data_ingest_state', 'command_attempt', 'alert_input_state', 'alert_event_outbox', 'alert_evaluation_receipt',
            'edge_acquisition_snapshot', 'edge_acquisition_calculation', 'edge_acquisition_segment', 'edge_node_network',
            'edge_node_interface', 'edge_node_serial', 'open_mqtt', 'open_webhook')`;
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
