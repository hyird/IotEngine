// Transactional checks in the disposable architecture fixture only.
import assert from 'node:assert/strict';
import { databaseUrl } from '../../fixtures/integration/architecture-fixture';
import { ADMIN_USER_ID } from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const admin = ADMIN_USER_ID,
    platform = '00000000-0000-7000-8000-000000000001';
const id = () => crypto.randomUUID();
const rollback = new Error('fixture rollback');
try {
    await db.begin(async (tx) => {
        const node = id(),
            channel = id(),
            model = id(),
            first = id(),
            second = id();
        await tx`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},'999999999999999','approved')`;
        await tx`INSERT INTO protocol_config(id,name,protocol,config,created_by) VALUES(${model},${model},'Modbus','{"registers":[],"storagePolicy":"report"}'::jsonb,${admin})`;
        await tx`INSERT INTO link(id,name,protocol,execution,edge_node_id,endpoint,created_by)
        VALUES(${channel},${channel},'Modbus','edge',${node},'{"transport":"serial","interface":"/dev/ttyS1","baud_rate":9600,"data_bits":8,"stop_bits":1,"parity":"none","rs485":true}'::jsonb,${admin})`;
        for (const [device, slave] of [
            [first, 1],
            [second, 2],
        ] as const) {
            const params = { device_code: String(slave), slave_id: slave, modbus_mode: 'TCP' };
            await tx`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
            VALUES(${device},${device},${channel},${model},${params}::jsonb,${admin})`;
        }
        const devices = await tx`SELECT protocol_params FROM device WHERE link_id=${channel}`;
        assert.equal(devices.length, 2);
        assert(devices.every((row) => row.protocol_params.modbus_mode === 'RTU'));
        async function rejects(query: () => Promise<unknown>, pattern: RegExp) {
            await tx.unsafe('SAVEPOINT rejected');
            await assert.rejects(query(), pattern);
            await tx.unsafe('ROLLBACK TO SAVEPOINT rejected');
        }
        await rejects(
            () =>
                tx`UPDATE device SET protocol_params=jsonb_set(protocol_params,'{slave_id}','1') WHERE id=${second}`,
            /unique|duplicate/i
        );
        await rejects(
            () =>
                tx`UPDATE link SET endpoint='{"transport":"tcp","interface":"eth0","mode":"TCP Client","ip":"127.0.0.1","port":502}'::jsonb WHERE id=${channel}`,
            /changing channel identity/
        );
        await tx`UPDATE link SET endpoint=jsonb_set(endpoint,'{baud_rate}','19200') WHERE id=${channel}`;
        await rejects(
            () => tx`UPDATE protocol_config SET protocol='S7' WHERE id=${model}`,
            /changing model identity/
        );
        await rejects(
            () => tx`UPDATE protocol_config SET deleted_at=NOW() WHERE id=${model}`,
            /changing model identity/
        );
        await tx`UPDATE device SET deleted_at=NOW() WHERE id=${first}`;
        assert.equal(
            (await tx`SELECT 1 FROM link WHERE id=${channel} AND deleted_at IS NULL`).length,
            1
        );
        await rejects(
            () => tx`UPDATE link SET deleted_at=NOW() WHERE id=${channel}`,
            /changing channel identity/
        );
        await tx`UPDATE protocol_config SET config='{"registers":[],"storagePolicy":"change"}'::jsonb WHERE id=${model}`;
        assert.equal(
            (await tx`SELECT config FROM device_model WHERE device_id=${second}`)[0].config
                .storagePolicy,
            'change'
        );
        await tx`UPDATE device SET deleted_at=NOW() WHERE id=${second}`;
        await tx`UPDATE protocol_config SET deleted_at=NOW() WHERE id=${model}`;
        await rejects(
            () => tx`UPDATE device SET deleted_at=NULL WHERE id=${first}`,
            /deleted model/
        );
        await tx`UPDATE link SET deleted_at=NOW() WHERE id=${channel}`;
        await rejects(
            () => tx`UPDATE device SET deleted_at=NULL WHERE id=${first}`,
            /deleted channel/
        );

        const mqtt = id(),
            broker = id(),
            target = id(),
            active = id(),
            retired = id();
        const endpoint = {
            transport: 'tcp',
            mode: 'TCP Client',
            ip: '',
            port: 0,
            targets: [{ id: target, ip: 'localhost', port: 1883, status: 'enabled' }],
        };
        await tx`INSERT INTO protocol_config(id,name,protocol,config,created_by)
            VALUES(${mqtt},${mqtt},'MQTT','{"identityProperty":"serial","storagePolicy":"report"}',${admin})`;
        await tx`INSERT INTO link(id,name,protocol,execution,endpoint,created_by)
            VALUES(${broker},${broker},'MQTT','collector',${endpoint}::jsonb,${admin})`;
        for (const [device, serial] of [
            [active, '001'],
            [retired, '002'],
        ] as const) {
            const params = {
                target_id: target,
                parameters: { serial, code: 'shared', numeric: 1 },
            };
            await tx`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
                VALUES(${device},${device},${broker},${mqtt},${params}::jsonb,${admin})`;
        }
        const changeIdentity = (property: string) =>
            tx`UPDATE protocol_config SET config=jsonb_set(config,'{identityProperty}',to_jsonb(${property}::text)) WHERE id=${mqtt}`;
        for (const invalid of ['missing', 'numeric']) {
            await rejects(() => changeIdentity(invalid), /identifier property is required/);
        }
        await rejects(() => changeIdentity('code'), /unique|duplicate/i);
        const mqttAddress = async (device: string) =>
            (await tx`SELECT protocol_address::jsonb AS address FROM device WHERE id=${device}`)[0]
                .address;
        assert.deepEqual(await mqttAddress(active), [target, '001']);
        assert.deepEqual(await mqttAddress(retired), [target, '002']);
        await tx`UPDATE device SET deleted_at=NOW() WHERE id=${retired}`;
        await changeIdentity('code');
        assert.deepEqual(await mqttAddress(active), [target, 'shared']);
        assert.deepEqual(await mqttAddress(retired), [target, '002']);
        await rejects(
            () => tx`UPDATE device SET deleted_at=NULL WHERE id=${retired}`,
            /unique|duplicate/i
        );
        throw rollback;
    });
} catch (error) {
    if (error !== rollback) throw error;
    console.log(
        'PASS shared serial channels, slave uniqueness, channel/model guards and MQTT identity rollback'
    );
} finally {
    await db.close();
}
