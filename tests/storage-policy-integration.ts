// Device data storage policy migration against a real TimescaleDB database:
// fresh schema, repeat, checksum drift rejection, v1 upgrade, on/off/on and
// rollback of a failed policy change. Runs `iot-engine --migrate-only` from the
// managed storage-policy fixture (IOT_TEST_ENGINE, IOT_TEST_FIXTURE_DIRECTORY).
import assert from 'node:assert/strict';
import { copyFile, link } from 'node:fs/promises';
import { basename, join } from 'node:path';
import { databaseUrl, fixtureDirectory } from './architecture-fixture';

const engine = Bun.env.IOT_TEST_ENGINE;
assert(engine, 'IOT_TEST_ENGINE is required; run through CTest');
// iot-engine reads its configuration only from .env beside the executable.
const executable = join(fixtureDirectory, basename(engine));
await link(engine, executable).catch(() => copyFile(engine, executable));
const url = new URL(databaseUrl);
const db = new Bun.SQL(databaseUrl);
// Rows of one text column `value`, joined for whole-state comparison.
const scalar = async (query: Promise<Array<{ value: unknown }>>) => (await query).map(row => String(row.value)).join(',');
const policyState = () => scalar(db`SELECT checksum || ':' || applied_at::text AS value FROM sys_schema_migrations
    WHERE starts_with(migration_id,'runtime_device_data_storage_policy_')`);
const compressionJobQuery = `SELECT job_id AS value FROM timescaledb_information.jobs
    WHERE hypertable_name='device_data' AND proc_name='policy_compression'`;
const schemaChecksumQuery = `SELECT string_agg(migration_id || ':' || checksum, ',' ORDER BY migration_id) AS value
    FROM sys_schema_migrations WHERE migration_id ~ '^[0-9]{4}_'`;

async function migrate(enabled: boolean, chunkHours: number, expectSuccess = true) {
    const settings = {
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
    await Bun.write(join(fixtureDirectory, '.env'),
        Object.entries(settings).map(([name, value]) => `${name}=${value}\n`).join(''));
    const child = Bun.spawn([executable, '--migrate-only'], { cwd: fixtureDirectory, stdout: 'pipe', stderr: 'pipe' });
    const timer = setTimeout(() => child.kill(), 60000);
    const [status, stdout, stderr] = await Promise.all([
        child.exited, new Response(child.stdout).text(), new Response(child.stderr).text()]);
    clearTimeout(timer);
    assert.equal(status === 0, expectSuccess, `unexpected migration exit ${status}\n${stdout}${stderr}`);
    return stdout + stderr;
}

async function assertPolicy(enabled: boolean, chunkHours: number) {
    const id = `runtime_device_data_storage_policy_v2_${enabled ? 'on' : 'off'}_chunk_${chunkHours}_after_168_mutable_48`;
    const records = await db`SELECT migration_id FROM sys_schema_migrations
        WHERE starts_with(migration_id,'runtime_device_data_storage_policy_')`;
    assert.deepEqual(records.map(row => row.migration_id), [id], 'unexpected policy migration records');
    const jobs = await db`SELECT (config->>'compress_after')::interval = interval '168 hours' AS age
        FROM timescaledb_information.jobs WHERE hypertable_name='device_data' AND proc_name='policy_compression'`;
    assert.equal(jobs.length, enabled ? 1 : 0, 'unexpected compression policy jobs');
    if (enabled) assert.equal(jobs[0].age, true, 'unexpected compression age');
    const [dimension] = await db`SELECT time_interval = make_interval(hours => ${chunkHours}) AS matches
        FROM timescaledb_information.dimensions WHERE hypertable_name='device_data' AND column_name='report_time'`;
    assert.equal(dimension?.matches, true, 'unexpected chunk interval');
}

try {
    await migrate(true, 168);
    await assertPolicy(true, 168);
    let before = await policyState();
    await migrate(true, 168);
    assert.equal(await policyState(), before, 'repeated migration was not skipped');
    console.log('PASS fresh schema and repeated migration');

    // Match an installed database with 0003 and an existing runtime policy.
    await db.begin(async tx => {
        await tx`ALTER TABLE edge_node_network DROP COLUMN dhcp_server`;
        await tx`DELETE FROM sys_schema_migrations WHERE migration_id = '0004_edge_node_network_dhcp_server'`;
    });
    await migrate(true, 168);
    const [dhcpColumn] = await db`SELECT data_type, is_nullable FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'edge_node_network' AND column_name = 'dhcp_server'`;
    assert.deepEqual(dhcpColumn && [dhcpColumn.data_type, dhcpColumn.is_nullable], ['boolean', 'YES']);
    assert.equal(await policyState(), before, 'schema upgrade reapplied the installed storage policy');
    console.log('PASS schema upgrade with installed storage policy');

    // Exercise the actual upgrade, including rollback and retry, in this isolated database.
    const positionId = crypto.randomUUID();
    const oldPositionConfig = {
        storagePolicy: 'report', responseMode: 'M3', marker: 'keep', funcs: [{
            funcCode: '32', dir: 'DOWN', elements: [
                { id: 'guide', positionMode: null, guideHex: '39 12', byteOffset: 7, extra: 'keep' },
                { id: 'offset', positionMode: 'OFFSET', guideHex: '3912', byteOffset: ' 00000008 ' },
                { id: 'default', positionMode: 'OFFSET' },
                { id: 'invalid', positionMode: 'OFFSET', byteOffset: -1 },
            ], responseElements: [{ id: 'response', guideHex: 'F3F3' },
                { id: 'unreadable', positionMode: 'OFFSET', byteOffset: { invalid: true } }],
        }, { funcCode: '31', elements: null, responseElements: null }],
    };
    await db`INSERT INTO protocol_config (id, protocol, name, config, created_by)
        VALUES (${positionId}, 'SL651', 'position migration test', ${oldPositionConfig}::jsonb,
            '00000000-0000-7000-8000-000000000002')`;
    await db.begin(async tx => {
        await tx`ALTER TABLE edge_node_network DROP COLUMN dhcp_server`;
        await tx`DELETE FROM sys_schema_migrations
            WHERE migration_id IN ('0003_sl651_position', '0004_edge_node_network_dhcp_server')`;
    });
    await db.unsafe(`CREATE FUNCTION reject_sl651_position() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.name = 'position migration test' THEN
    RAISE EXCEPTION 'position migration injected failure' USING ERRCODE = 'ZX003';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER reject_sl651_position BEFORE UPDATE ON protocol_config
FOR EACH ROW EXECUTE FUNCTION reject_sl651_position();`);
    assert.match(await migrate(true, 168, false), /sqlstate=ZX003/);
    let [positionRow] = await db`SELECT config FROM protocol_config WHERE id=${positionId}`;
    assert.deepEqual(positionRow.config, oldPositionConfig, 'failed migration modified the legacy configuration');
    assert.equal((await db`SELECT migration_id FROM sys_schema_migrations WHERE migration_id='0003_sl651_position'`).length, 0);
    await db.unsafe('DROP TRIGGER reject_sl651_position ON protocol_config; DROP FUNCTION reject_sl651_position();');
    await migrate(true, 168);
    [positionRow] = await db`SELECT config FROM protocol_config WHERE id=${positionId}`;
    assert.deepEqual(positionRow.config, {
        storagePolicy: 'report', responseMode: 'M3', marker: 'keep', funcs: [{
            funcCode: '32', dir: 'DOWN', elements: [
                { id: 'guide', position: '3912', extra: 'keep' },
                { id: 'offset', positionMode: 'OFFSET', position: 8 },
                { id: 'default', positionMode: 'OFFSET', position: 0 },
                { id: 'invalid', positionMode: 'OFFSET', position: -1 },
            ], responseElements: [{ id: 'response', position: 'F3F3' },
                { id: 'unreadable', positionMode: 'OFFSET', position: { invalid: true } }],
        }, { funcCode: '31', elements: [] }],
    });
    await migrate(true, 168);
    assert.deepEqual((await db`SELECT config FROM protocol_config WHERE id=${positionId}`)[0].config, positionRow.config);
    await db`DELETE FROM protocol_config WHERE id=${positionId}`;
    console.log('PASS SL651 position migration, rollback and repeat');

    const checksums = await scalar(db.unsafe(schemaChecksumQuery));
    const [initial] = await db`SELECT checksum FROM sys_schema_migrations WHERE migration_id='0001_initial'`;
    assert(initial, 'migration 0001_initial is missing');
    await db`UPDATE sys_schema_migrations SET checksum=repeat('f',64) WHERE migration_id='0001_initial'`;
    assert.match(await migrate(true, 168, false), /checksum/);
    await db`UPDATE sys_schema_migrations SET checksum=${initial.checksum} WHERE migration_id='0001_initial'`;
    assert.equal(await scalar(db.unsafe(schemaChecksumQuery)), checksums, 'failed migration check altered baseline checksums');
    await migrate(true, 168);
    console.log('PASS checksum drift is rejected and retry succeeds');

    await db`UPDATE sys_schema_migrations SET migration_id=replace(migration_id,'_v2_','_v1_'), checksum=repeat('0',64)
        WHERE starts_with(migration_id,'runtime_device_data_storage_policy_')`;
    await migrate(true, 168);
    await assertPolicy(true, 168);
    console.log('PASS existing v1 record upgrades without checksum collision');

    await migrate(false, 24);
    await assertPolicy(false, 24);
    await migrate(true, 168);
    await assertPolicy(true, 168);
    console.log('PASS on/off/on restores compression and chunk settings');

    before = await policyState();
    const jobBefore = await scalar(db.unsafe(compressionJobQuery));
    await db.unsafe(`CREATE FUNCTION reject_storage_policy() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF starts_with(NEW.migration_id,'runtime_device_data_storage_policy_v2_off_') THEN
    RAISE EXCEPTION 'storage policy test injected failure';
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER reject_storage_policy BEFORE INSERT ON sys_schema_migrations
FOR EACH ROW EXECUTE FUNCTION reject_storage_policy();`);
    await migrate(false, 24, false);
    await assertPolicy(true, 168);
    assert.equal(await policyState(), before, 'failure changed migration bookkeeping');
    assert.equal(await scalar(db.unsafe(compressionJobQuery)), jobBefore, 'failure replaced compression job');
    await db.unsafe('DROP TRIGGER reject_storage_policy ON sys_schema_migrations; DROP FUNCTION reject_storage_policy();');
    await migrate(false, 24);
    await assertPolicy(false, 24);
    console.log('PASS failure rolls back policy, chunk settings and bookkeeping; retry succeeds');
} finally {
    await db.close();
}
