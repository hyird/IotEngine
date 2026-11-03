// 0069_protocol_storage_interval against a real database: fresh schema, restart, upgrade from
// 0068 with existing configurations, checksum drift, failed upgrade rollback and repeated startup.
import assert from 'node:assert/strict';
import { resolve, sep } from 'node:path';
import { databaseUrl } from './architecture-fixture';
const db = new Bun.SQL(databaseUrl);
const phase = Bun.argv[2], migrationId = '0069_protocol_storage_interval';
const path = resolve(Bun.env.ARCHITECTURE_MIGRATION_STATE ?? '');
assert(path.startsWith(resolve('build') + sep));
const admin = '00000000-0000-7000-8000-000000000002';
type State = { legacy: string; history: string[]; checksum: string; entry: string };
const history = async () => (await db`SELECT row_to_json(m)::text AS entry FROM sys_schema_migrations m WHERE migration_id<>${migrationId} ORDER BY migration_id`).map(row => row.entry as string);
async function entry() {
    const rows = await db`SELECT checksum,row_to_json(m)::text AS entry FROM sys_schema_migrations m WHERE migration_id=${migrationId}`;
    assert.equal(rows.length, 1);
    return rows[0]!;
}
async function verify(present: boolean) {
    const [constraint] = await db`SELECT pg_get_constraintdef(oid) AS definition FROM pg_constraint WHERE conrelid='protocol_config'::regclass AND conname='ck_protocol_config_storage_policy'`;
    assert.equal(constraint.definition.includes('storageIntervalSeconds'), present, 'storage interval constraint state');
    const columns = await db`SELECT column_name FROM information_schema.columns WHERE table_name='device_data_storage_state' ORDER BY column_name`;
    if (present) assert.deepEqual(columns.map(row => row.column_name), ['device_id', 'last_stored_at', 'stream']);
    const legacyColumn = await db`SELECT 1 FROM information_schema.columns WHERE table_name='device_data_ingest_state' AND column_name='last_stored_at'`;
    assert.equal(legacyColumn.length, present ? 0 : 1, 'ingest state anchor column state');
}
const insertModel = (config: unknown) => db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${crypto.randomUUID()},${crypto.randomUUID()},'SL651',${config}::jsonb,${admin})`;
async function constraintRejects() {
    for (const value of [86401, -1, 1.5, '30', null, true]) {
        await assert.rejects(insertModel({ storagePolicy: 'report', storageIntervalSeconds: value }), /ck_protocol_config_storage_policy/, `accepted ${JSON.stringify(value)}`);
    }
    await assert.rejects(insertModel({ storagePolicy: 'report', storageInterval: 30 }), /ck_protocol_config_storage_policy/);
    for (const value of [0, 30, 86400]) await insertModel({ storagePolicy: 'change', storageIntervalSeconds: value });
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${crypto.randomUUID()},${crypto.randomUUID()},'SL651','{"storagePolicy":"report","storageIntervalSeconds":1e3}'::jsonb,${admin})`;
}
async function predecessor(failure: boolean) {
    await db.begin(async tx => {
        await tx.unsafe(`DROP TABLE device_data_storage_state;
ALTER TABLE device_data_ingest_state ADD COLUMN last_stored_at TIMESTAMPTZ;
UPDATE protocol_config SET config = config - 'storageIntervalSeconds' WHERE config ? 'storageIntervalSeconds';
ALTER TABLE protocol_config DROP CONSTRAINT ck_protocol_config_storage_policy;
ALTER TABLE protocol_config ADD CONSTRAINT ck_protocol_config_storage_policy
    CHECK (NOT (config ? 'storageInterval') AND COALESCE(config->>'storagePolicy' IN ('report', 'change'), FALSE));`);
        await tx`DELETE FROM sys_schema_migrations WHERE migration_id=${migrationId}`;
        if (failure) await tx.unsafe('CREATE TABLE device_data_storage_state (blocked INTEGER)');
    });
    await verify(false);
}
try {
    if (phase === 'initial') {
        await verify(true);
        await constraintRejects();
        const legacy = crypto.randomUUID();
        await db`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${legacy},${legacy},'Modbus','{"storagePolicy":"report","registers":[]}'::jsonb,${admin})`;
        const current = await entry();
        await Bun.write(path, JSON.stringify({ legacy, history: await history(), checksum: current.checksum, entry: current.entry } satisfies State));
        console.log('PASS new schema validates storageIntervalSeconds and keeps per-stream anchors');
    } else {
        const state: State = await Bun.file(path).json();
        assert.deepEqual(await history(), state.history, 'historical migration journal changed');
        if (phase === 'restart' || phase === 'repeated') {
            await verify(true);
            assert.equal((await entry()).entry, state.entry);
        } else if (phase === 'prepare-upgrade' || phase === 'prepare-failure') {
            await predecessor(phase === 'prepare-failure');
        } else if (phase === 'upgraded') {
            await verify(true);
            const [legacy] = await db`SELECT config FROM protocol_config WHERE id=${state.legacy}`;
            assert.deepEqual(legacy.config, { storagePolicy: 'report', registers: [] }, 'upgrade must not write storageIntervalSeconds into existing configurations');
            await constraintRejects();
            const current = await entry();
            assert.equal(current.checksum, state.checksum);
            state.entry = current.entry;
            await Bun.write(path, JSON.stringify(state));
            console.log('PASS upgrade keeps existing configurations and enforces the new field');
        } else if (phase === 'prepare-drift') {
            await db`UPDATE sys_schema_migrations SET checksum='fixture-drift' WHERE migration_id=${migrationId}`;
        } else if (phase === 'check-drift') {
            assert.equal((await entry()).checksum.trim(), 'fixture-drift');
            await db`UPDATE sys_schema_migrations SET checksum=${state.checksum} WHERE migration_id=${migrationId}`;
        } else if (phase === 'check-failure') {
            assert.equal((await db`SELECT 1 FROM sys_schema_migrations WHERE migration_id=${migrationId}`).length, 0);
            const [constraint] = await db`SELECT pg_get_constraintdef(oid) AS definition FROM pg_constraint WHERE conrelid='protocol_config'::regclass AND conname='ck_protocol_config_storage_policy'`;
            assert(!constraint.definition.includes('storageIntervalSeconds'), 'failed upgrade kept the new constraint');
            assert.equal((await db`SELECT 1 FROM information_schema.columns WHERE table_name='device_data_ingest_state' AND column_name='last_stored_at'`).length, 1, 'failed upgrade dropped the old column');
            await db.unsafe('DROP TABLE device_data_storage_state');
            console.log('PASS failed upgrade rolls back the constraint, anchors table and journal');
        } else throw Error(`unknown phase ${phase}`);
    }
} finally {
    await db.close();
}
