import assert from 'node:assert/strict';
import { historyFrames } from '../../fixtures/database/telemetry_frame.fixture';
import { openTelemetrySource } from '../../fixtures/edge/telemetry.fixture';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    ensureAuthSession,
    signAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import { openSnapshotSubscription } from '../../fixtures/live/sse-fixture';
import { watchTopic } from '../../fixtures/live/topic.fixture';

const db = new Bun.SQL(databaseUrl);
const streams: Awaited<ReturnType<typeof openSnapshotSubscription>>[] = [];
const admin = ADMIN_USER_ID;
const deniedUser = crypto.randomUUID();
const [peerDevice, device] = [crypto.randomUUID(), crypto.randomUUID()].sort();
const link = crypto.randomUUID();
const model = crypto.randomUUID();
const point = crypto.randomUUID();
const prefix = `orm-alert-${crypto.randomUUID()}`;
const token = signAccessToken(admin, { username: 'admin' });

async function request(method: string, path: string, data?: unknown, code = 0) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: data === undefined ? undefined : JSON.stringify(data),
        signal: AbortSignal.timeout(15000),
    });
    const reply = await response.json();
    assert.equal(reply.code, code, `${method} ${path}: ${JSON.stringify(reply)}`);
    assert.equal(response.ok, code === 0);
    return reply.data;
}
async function subscribe(path: string) {
    const stream = await openSnapshotSubscription(path, token);
    streams.push(stream);
    return stream;
}
async function snapshot(stream: Awaited<ReturnType<typeof subscribe>>, eventName = 'records') {
    let event = await stream.next();
    while (event.event !== eventName && event.event !== 'error') event = await stream.next();
    assert.equal(event.event, eventName);
    assert.equal(JSON.parse(event.data).code, 0);
    return JSON.parse(event.data).data;
}

async function checkRecordWindow(bearer: string) {
    const roleId = crypto.randomUUID();
    const groupId = crypto.randomUUID();
    const target = crypto.randomUUID();
    const [newest, middle, oldest] = [
        crypto.randomUUID(),
        crypto.randomUUID(),
        crypto.randomUUID(),
    ];
    try {
        await db`INSERT INTO sys_role(id,name,code,permissions) VALUES(${roleId},${roleId},${roleId},'["iot:alert:query"]'::jsonb)`;
        await db`INSERT INTO sys_user_role(id,user_id,role_id) VALUES(gen_random_uuid(),${deniedUser},${roleId})`;
        await db`INSERT INTO device_group(id,name,created_by) VALUES(${groupId},${groupId},${admin})`;
        await db`INSERT INTO sys_resource_grant(id,subject_type,subject_id,resource_type,resource_id,actions,created_by)
            VALUES(gen_random_uuid(),'user',${deniedUser},'device_group',${groupId},'["read"]'::jsonb,${admin})`;
        await db`INSERT INTO device(id,name,link_id,group_id,protocol_config_id,protocol_params,created_by)
            VALUES(${target},${target},${link},${groupId},${model},'{"device_code":"3","slave_id":3,"modbus_mode":"TCP"}'::jsonb,${admin})`;
        await db`INSERT INTO alert_record(id,device_id,severity,status,message,triggered_at) VALUES
            (${newest},${target},'warning','active','first',now()),
            (${middle},${target},'warning','active','second',now()-interval '1 day'),
            (${oldest},${target},'warning','active','third',now()-interval '2 days')`;
        const stream = await openSnapshotSubscription(
            `/v1/alerts/events?deviceId=${target}&status=active&page=2&pageSize=1`,
            bearer
        );
        streams.push(stream);
        const expectWindow = async (total: number, expected: string[]) => {
            const page = await snapshot(stream);
            assert.equal(page.total, total);
            assert.equal(page.totalPages, total);
            assert.deepEqual(
                page.list.map((row: { id: string }) => row.id),
                expected
            );
        };
        await expectWindow(3, [middle]);
        const initial = await snapshot(stream, 'stats');
        assert.equal(initial.total, 3);
        assert.equal(initial.today_new, 1);
        await request('POST', `/v1/alerts/records/${newest}/ack`);
        await expectWindow(2, [oldest]);
        assert.equal((await snapshot(stream, 'stats')).acknowledged, 1);
        await request('PUT', '/v1/devices/order', { device_ids: [target], group_id: null });
        await expectWindow(0, []);
        assert.equal((await snapshot(stream, 'stats')).total, 0);
        await request('PUT', '/v1/devices/order', { device_ids: [target], group_id: groupId });
        await expectWindow(2, [oldest]);
        assert.equal((await snapshot(stream, 'stats')).total, 3);
        await stream.close();
    } finally {
        await db`DELETE FROM alert_record WHERE device_id=${target}`;
        await db`DELETE FROM device WHERE id=${target}`;
        await db`DELETE FROM sys_resource_grant WHERE resource_type='device_group' AND resource_id=${groupId}`;
        await db`DELETE FROM device_group WHERE id=${groupId}`;
        await db`DELETE FROM sys_user_role WHERE role_id=${roleId}`;
        await db`DELETE FROM sys_role WHERE id=${roleId}`;
    }
}

async function rule(suffix: string, condition: object, deviceId = device) {
    const name = `${prefix}-${suffix}`;
    await request('POST', '/v1/alerts/rules', {
        name,
        device_id: deviceId,
        severity: 'warning',
        conditions: [condition],
        silence_duration: 0,
        recovery_condition: 'reverse',
        recovery_wait_seconds: 0,
    });
    const rows = await db`SELECT id FROM alert_rule WHERE name=${name} AND device_id=${deviceId}`;
    assert.equal(rows.length, 1);
    return rows[0].id as string;
}

const telemetry = await openTelemetrySource(db);

// 返回时样本及其告警已在同一事务提交。
async function publish(value: number | null, target = device, id = crypto.randomUUID()) {
    await telemetry.report([
        {
            device: target,
            id,
            values: value === null ? {} : { [point]: { name: 'temperature', value } },
        },
    ]);
    return id;
}

// 规则变更经通知异步生效。
const ruleChanges = await watchTopic(redisUrl, 'alert-rule');
const rulesApplied = () => ruleChanges.changed();

const statuses = async (id: string) =>
    (await db`SELECT status FROM alert_record WHERE rule_id=${id}`)
        .map((row) => row.status as string)
        .sort();

async function checkRateOfChange() {
    const condition = {
        type: 'rate_of_change',
        elementKey: point,
        changeRate: 50,
        changeDirection: 'rise',
    };
    const rate = await rule('batch-rate', condition, peerDevice);
    await rulesApplied();
    const base = Date.now() - 1000;
    // Trigger at 80, recover at 85, trigger again at 140. A report observed
    // before the newest one is history and cannot trigger anything.
    const burst = [40, 80, 85, 140].map((value, index) => ({
        device: peerDevice,
        id: crypto.randomUUID(),
        at: base + index * 10,
        values: { [point]: value },
    }));
    await telemetry.report([
        ...burst,
        { device, at: base, values: { [point]: 60 } },
        { device: peerDevice, at: base + 5, values: { [point]: 1000 } },
        { device: peerDevice, values: { [point]: 2000 }, historyOnly: true },
    ]);
    assert.deepEqual(await statuses(rate), ['active', 'resolved']);
    await telemetry.report(burst);
    assert.deepEqual(
        await statuses(rate),
        ['active', 'resolved'],
        'redelivered samples were evaluated again'
    );
    await publish(145, peerDevice);
    assert.deepEqual(await statuses(rate), ['resolved', 'resolved']);

    const settings = {
        name: `${prefix}-batch-rate`,
        device_id: peerDevice,
        severity: 'warning',
        conditions: [condition],
        silence_duration: 0,
        recovery_condition: 'reverse',
        recovery_wait_seconds: 0,
    };
    await request('PUT', `/v1/alerts/rules/${rate}`, { ...settings, status: 'disabled' });
    await rulesApplied();
    await publish(500, peerDevice);
    assert.deepEqual(await statuses(rate), ['resolved', 'resolved'], 'a disabled rule triggered');
    await request('PUT', `/v1/alerts/rules/${rate}`, { ...settings, status: 'enabled' });
    await rulesApplied();
    await publish(900, peerDevice);
    assert.deepEqual(await statuses(rate), ['active', 'resolved', 'resolved']);
    await request('DELETE', `/v1/alerts/rules/${rate}`);
}

async function checkRecoveryWait() {
    const condition = { type: 'threshold', elementKey: point, operator: '>', value: 50 };
    const id = await rule('wait', condition);
    await request('PUT', `/v1/alerts/rules/${id}`, {
        name: `${prefix}-wait`,
        device_id: device,
        severity: 'warning',
        conditions: [condition],
        silence_duration: 0,
        recovery_condition: 'reverse',
        recovery_wait_seconds: 1,
    });
    await rulesApplied();
    await publish(99);
    const [record] = await db`SELECT detail FROM alert_record WHERE rule_id=${id}`;
    assert.equal(record.detail.values[point].value, 99);
    await publish(20);
    await Bun.sleep(700);
    await publish(70);
    await publish(20);
    await Bun.sleep(700);
    await publish(21);
    assert.deepEqual(
        await statuses(id),
        ['active'],
        'rematching must cancel the earlier recovery window'
    );
    await Bun.sleep(400);
    await publish(15);
    assert.deepEqual(await statuses(id), ['resolved']);
    await request('DELETE', `/v1/alerts/rules/${id}`);
}

// 没有点位的上报只刷新活动时间。
async function checkActivity(offline: string) {
    await publish(null);
    await Bun.sleep(500);
    const at = Date.now();
    await publish(null);
    // 不做告警求值的迟到帧不能撤销上次活动留下的离线截止。
    await telemetry.report([{ device, at: at - 60000, values: { [point]: 80 } }]);
    assert.deepEqual(await statuses(offline), ['resolved']);
    await until(async () => {
        const [event] = await db`SELECT extract(epoch FROM triggered_at)*1000 AS at
            FROM alert_record WHERE rule_id=${offline} AND status='active'`;
        if (!event) return false;
        assert(Number(event.at) >= at + 1000, 'an old deadline fired after new activity');
        return true;
    }, 'activity did not arm a new offline deadline');
    const { elements } = await request('GET', `/v1/devices/${device}`);
    assert.equal(elements[0].value, '20', 'an empty report erased the current value');
}

async function raceTransition(
    id: string,
    value: number,
    target: string,
    change: (tx: Bun.TransactionSQL) => Promise<void>
) {
    let pending: Promise<unknown> | undefined;
    try {
        await db.begin(async (tx) => {
            await tx`SELECT id FROM alert_rule WHERE id=${id} FOR UPDATE`;
            pending = publish(value, target);
            await until(
                async () =>
                    (
                        await tx`SELECT EXISTS (
                            SELECT FROM pg_locks WHERE relation='alert_rule'::regclass
                            AND mode='RowShareLock' AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
                        ) AS waiting`
                    )[0].waiting,
                'alert transition did not recheck the locked rule',
                5000
            );
            await change(tx);
        });
    } finally {
        await pending;
    }
}

async function checkRebind() {
    const condition = { type: 'threshold', elementKey: point, operator: '>', value: 50 };
    const id = await rule('rebind', condition);
    await rulesApplied();
    await publish(99);
    const [old] =
        await db`SELECT id,detail FROM alert_record WHERE rule_id=${id} AND status='active'`;
    assert(old);
    await request('POST', `/v1/alerts/records/${old.id}/ack`);
    const settings = {
        name: `${prefix}-moved`,
        device_id: peerDevice,
        severity: 'info',
        conditions: [condition],
        silence_duration: 3600,
        recovery_condition: 'reverse',
        recovery_wait_seconds: 0,
    };
    const resolved = async () =>
        db`SELECT aggregate_id, payload FROM outbox_event WHERE event_type='device.alert.resolved'
            AND payload #>> '{data,alert,ruleId}' = ${id} ORDER BY occurred_at,id`;
    await request('PUT', `/v1/alerts/rules/${id}`, settings);
    // 不等新设备首报：原设备的确认信息、旧规则内容和恢复事件必须已经一起提交。
    const [closed] =
        await db`SELECT device_id,status,resolved_at,acknowledged_by FROM alert_record WHERE id=${old.id}`;
    assert.equal(closed.device_id, device);
    assert.equal(closed.status, 'resolved');
    assert.equal(closed.acknowledged_by, admin);
    assert(closed.resolved_at);
    const events = await resolved();
    assert.equal(events.length, 1);
    assert.equal(events[0].aggregate_id, device);
    assert.equal(events[0].payload.device_code, '1');
    assert.deepEqual(events[0].payload.data.alert, {
        id: old.id,
        ruleId: id,
        ruleName: `${prefix}-rebind`,
        severity: 'warning',
        status: 'resolved',
    });
    assert.deepEqual(events[0].payload.data.values, old.detail);
    await rulesApplied();
    await publish(81, peerDevice);
    const [active] =
        await db`SELECT id FROM alert_record WHERE rule_id=${id} AND device_id=${peerDevice} AND status='active'`;
    assert(active, 'the previous device silenced the first trigger on the new device');
    await publish(12, device);
    assert.deepEqual(await statuses(id), ['active', 'resolved']);

    const [before] = await db`SELECT updated_at::text AS version FROM alert_rule WHERE id=${id}`;
    await request('PUT', `/v1/alerts/rules/${id}`, { ...settings, remark: 'display only' });
    const [after] = await db`SELECT updated_at::text AS version FROM alert_rule WHERE id=${id}`;
    assert.equal(after.version, before.version, 'editing a remark revoked the active policy');

    // 让旧版恢复已在途，再使这个样本按新条件仍应告警。旧事务不能解除新版本的活动记录。
    await raceTransition(id, 20, peerDevice, async (tx) => {
        await tx`UPDATE alert_rule SET conditions=jsonb_set(conditions,'{0,value}','10'::jsonb),
            updated_at=clock_timestamp() WHERE id=${id}`;
    });
    assert.deepEqual(await statuses(id), ['active', 'resolved']);
    assert.equal((await resolved()).length, 1, 'a stale recovery leaked an external event');
    await request('DELETE', `/v1/alerts/rules/${id}`);
    assert.deepEqual(await statuses(id), ['resolved', 'resolved']);
    const final = await resolved();
    assert.equal(final.length, 2);
    assert.equal(final[1].aggregate_id, peerDevice);
    assert.equal(final[1].payload.device_code, '2');
    assert.equal(final[1].payload.data.alert.id, active.id);

    // 同一时间戳也不能把旧设备的值当作新设备告警。只改变绑定以隔离身份检查。
    const moved = await rule('trigger-race', condition);
    await rulesApplied();
    await raceTransition(moved, 99, device, async (tx) => {
        await tx`UPDATE alert_rule SET device_id=${peerDevice} WHERE id=${moved}`;
    });
    assert.deepEqual(await statuses(moved), [], 'a stale trigger crossed the device binding');
    await request('DELETE', `/v1/alerts/rules/${moved}`);

    // 设备均不再上报，新增和迁移离线规则都必须主动重算本地截止。
    const offline = { type: 'offline', duration: 1 };
    const timer = await rule('offline-rebind', offline);
    await until(async () => (await statuses(timer)).includes('active'), 'missing offline deadline');
    await request('PUT', `/v1/alerts/rules/${timer}`, {
        ...settings,
        name: `${prefix}-offline-moved`,
        conditions: [offline],
    });
    await until(async () => {
        const [triggered] =
            await db`SELECT device_id FROM alert_record WHERE rule_id=${timer} AND status='active'`;
        return triggered?.device_id === peerDevice;
    }, 'offline deadline did not move without a new report');
    assert.deepEqual(await statuses(timer), ['active', 'resolved']);
    await request('DELETE', '/v1/alerts/rules', { ids: [timer] });
    assert.deepEqual(await statuses(timer), ['resolved', 'resolved']);
}

async function checkIndependentDeadlines() {
    const fault = `offline_${crypto.randomUUID().replaceAll('-', '')}`;
    const attempts = `${fault}_attempts`;
    await db.unsafe(`CREATE SEQUENCE ${attempts}`);
    try {
        await db.unsafe(`CREATE FUNCTION ${fault}() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF EXISTS(SELECT FROM alert_rule WHERE id=NEW.rule_id AND name='${prefix}-blocked') THEN
                    PERFORM nextval('${attempts}');
                    RAISE EXCEPTION 'invalid offline record' USING ERRCODE = '23514';
                END IF;
                RETURN NEW;
            END $$`);
        await db.unsafe(`CREATE TRIGGER ${fault} BEFORE INSERT ON alert_record
            FOR EACH ROW WHEN (NEW.device_id = '${peerDevice}'::uuid) EXECUTE FUNCTION ${fault}()`);
        await publish(null, peerDevice);
        const first = await rule('blocked', { type: 'offline', duration: 1 }, peerDevice);
        const later = await rule('independent', { type: 'offline', duration: 2 }, peerDevice);
        await until(
            async () => (await statuses(later)).includes('active'),
            'one failed offline rule swallowed the next deadline on the same device',
            5000
        );
        assert.deepEqual(await statuses(first), []);
        // nextval 不随失败事务回滚；两个独立截止之间不能忙重试。
        const [counter] = await db.unsafe(`SELECT last_value, is_called FROM ${attempts}`);
        assert(counter.is_called && Number(counter.last_value) === 1);
        await db.unsafe(`DROP TRIGGER ${fault} ON alert_record`);
        await until(
            async () => (await statuses(first)).includes('active'),
            'the failed deadline did not retry after repair',
            8000
        );
        assert.deepEqual(await statuses(first), ['active']);
        assert.deepEqual(await statuses(later), ['active']);
        await request('DELETE', '/v1/alerts/rules', { ids: [first, later] });
    } finally {
        await db.unsafe(`DROP TRIGGER IF EXISTS ${fault} ON alert_record`);
        await db.unsafe(`DROP FUNCTION IF EXISTS ${fault}()`);
        await db.unsafe(`DROP SEQUENCE IF EXISTS ${attempts}`);
    }
}

async function checkDeviceCodeReview() {
    await publish(null, peerDevice);
    const timer = await rule('code', { type: 'offline', duration: 1 }, peerDevice);
    // 旧编码的离线触发先在设备行上等待，再由写入语句复核并跳过。
    await db.begin(async (tx) => {
        await tx`SELECT id FROM device WHERE id=${peerDevice} FOR UPDATE`;
        await until(
            async () =>
                (
                    await tx`SELECT 1 FROM pg_locks WHERE relation='device'::regclass
                    AND mode='RowShareLock' AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`
                ).length > 0,
            'offline transition never rechecked the device identity',
            5000
        );
        await tx`UPDATE device SET protocol_params=protocol_params || '{"device_code":"3","slave_id":3}'::jsonb
            WHERE id=${peerDevice}`;
    });
    await request('PUT', `/v1/devices/${peerDevice}`, { device_code: '4', slave_id: 4 });
    await until(
        async () => (await statuses(timer)).includes('active'),
        'a device code change did not recheck the silent device'
    );
    const events = await db`SELECT payload->>'device_code' AS code FROM outbox_event
        WHERE event_type='device.alert.triggered' AND payload #>> '{data,alert,ruleId}'=${timer}`;
    assert.deepEqual(
        events.map((row) => row.code),
        ['4']
    );
    await request('DELETE', `/v1/alerts/rules/${timer}`);
}

async function checkAtomicCommit() {
    const condition = { type: 'threshold', elementKey: point, operator: '>', value: 50 };
    const rules = [await rule('wave-first', condition), await rule('wave-last', condition)];
    await rulesApplied();
    const triggered = () =>
        db`SELECT rule_id,status FROM alert_record WHERE rule_id IN ${db(rules)}`;
    const events = () => db`SELECT payload #>> '{data,alert,ruleId}' AS rule_id FROM outbox_event
        WHERE event_type='device.alert.triggered' AND payload #>> '{data,alert,ruleId}' IN ${db(rules)}`;
    const message = crypto.randomUUID();
    const fault = `reject_alert_${message.replaceAll('-', '')}`;
    await db.unsafe(`CREATE FUNCTION ${fault}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN RAISE EXCEPTION 'injected final alert rule failure' USING ERRCODE = '57014'; END $$`);
    let acknowledged = false;
    let pending: Promise<unknown> | undefined;
    try {
        await db.unsafe(`CREATE TRIGGER ${fault} BEFORE INSERT ON alert_record
            FOR EACH ROW WHEN (NEW.rule_id = '${rules[1]}'::uuid) EXECUTE FUNCTION ${fault}()`);
        pending = publish(61, device, message).then(() => {
            acknowledged = true;
        });
        await Bun.sleep(500);
        assert.equal(acknowledged, false, 'a sample was acknowledged without its alerts');
        assert.equal((await triggered()).length, 0);
        assert.equal((await events()).length, 0);
        assert(
            !(await historyFrames(db, device)).some((frame) => frame.id === message),
            'history committed without its alerts'
        );
    } finally {
        await db.unsafe(`DROP TRIGGER IF EXISTS ${fault} ON alert_record`);
        await db.unsafe(`DROP FUNCTION ${fault}()`);
        await pending;
    }
    const records = await triggered();
    assert.deepEqual(records.map((row) => row.rule_id).sort(), [...rules].sort());
    assert.deepEqual((await events()).map((row) => row.rule_id).sort(), [...rules].sort());

    // Redelivery after resolution must not reopen an alert.
    await publish(10);
    await publish(61, device, message);
    assert((await triggered()).every((row) => row.status === 'resolved'));
    assert.equal((await triggered()).length, rules.length);
    await request('DELETE', '/v1/alerts/rules', { ids: rules });
}

try {
    await ensureAuthSession(db, admin);
    assert.equal((await fetch(`${apiBase}/v1/alerts/rules`)).status, 401);
    await db`INSERT INTO sys_user(id,username,password_hash) VALUES(${deniedUser},${deniedUser},'unused-test-password')`;
    await ensureAuthSession(db, deniedUser);
    const deniedToken = signAccessToken(deniedUser, { username: deniedUser });
    for (const [method, path] of [
        ['GET', '/v1/alerts/rules'],
        ['GET', '/v1/alerts/events'],
        ['POST', '/v1/alerts/rules'],
        ['PUT', `/v1/alerts/rules/${device}`],
        ['DELETE', `/v1/alerts/rules/${device}`],
        ['POST', `/v1/alerts/records/${device}/ack`],
        ['POST', '/v1/alerts/records/batch-ack'],
        ['POST', '/v1/alerts/rules/apply-template'],
        ['POST', '/v1/alerts/templates'],
        ['PUT', `/v1/alerts/templates/${device}`],
    ]) {
        const denied = await fetch(apiBase + path, {
            method,
            headers: {
                Authorization: `Bearer ${deniedToken}`,
                Accept: path.endsWith('/events') ? 'text/event-stream' : 'application/json',
            },
            signal: AbortSignal.timeout(15000),
        });
        assert.equal(denied.status, 403, `${method} ${path}`);
        assert.equal((await denied.json()).code, 11007);
    }

    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
        VALUES(${model},${prefix},'Modbus',${{ registers: [{ id: point, name: 'temperature', registerType: 'HOLDING_REGISTER', dataType: 'UINT16', address: 0, quantity: 1 }], storagePolicy: 'change' }}::jsonb,${admin})`;
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status)
        VALUES(${link},${prefix},'Modbus','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55209,"targets":[]}'::jsonb,${admin},'collector','disabled')`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${device},${prefix},${link},${model},'{"device_code":"1","slave_id":1,"modbus_mode":"TCP"}'::jsonb,${admin})`;
    await checkRecordWindow(deniedToken);
    await telemetry.attach(device);
    for (const conditions of [
        [],
        [{ type: 'unknown' }],
        [{ type: 'offline', duration: ' 1' }],
        [{ type: 'threshold', elementKey: point, operator: '>', value: '50 ' }],
        [{ type: 'rate_of_change', elementKey: point, changeRate: -1 }],
    ]) {
        await request(
            'POST',
            '/v1/alerts/rules',
            {
                name: `${prefix}-invalid`,
                device_id: device,
                conditions,
            },
            20001
        );
        await request(
            'POST',
            '/v1/alerts/templates',
            {
                name: `${prefix}-invalid`,
                protocol_config_id: model,
                conditions,
            },
            20001
        );
    }
    const threshold = await rule('threshold', {
        type: 'threshold',
        elementKey: point,
        operator: '>',
        value: 50,
        extra: { nested: [true] },
    });
    const rate = await rule('rate', {
        type: 'rate_of_change',
        elementKey: point,
        changeRate: '50',
        changeDirection: 'rise',
    });
    const bit = await rule('bit', {
        type: 'threshold',
        elementKey: point,
        operator: '==',
        value: '1',
        bitIndex: '0',
    });
    await rulesApplied();
    await publish(10);
    assert.equal((await db`SELECT id FROM alert_record WHERE device_id=${device}`).length, 0);
    const recordStream = await subscribe(`/v1/alerts/events?deviceId=${device}&status=active`);
    assert.equal((await snapshot(recordStream)).total, 0);
    const statsStream = recordStream;
    assert.equal((await snapshot(statsStream, 'stats')).total, 0);
    const triggered = await publish(61);
    let pushed = await snapshot(recordStream);
    while (pushed.total < 3) pushed = await snapshot(recordStream);
    assert.equal(pushed.total, 3);
    let pushedStats = await snapshot(statsStream, 'stats');
    while (pushedStats.total < 3) pushedStats = await snapshot(statsStream, 'stats');
    assert.equal(pushedStats.total, 3);
    await statsStream.close();
    const pageQuery = `deviceId=${device}&status=active&page=2&pageSize=1`;
    const pageStream = await subscribe(`/v1/alerts/events?${pageQuery}`);
    const secondPage = await snapshot(pageStream);
    const activeIds = new Set(
        (await db`SELECT id FROM alert_record WHERE device_id=${device} AND status='active'`).map(
            (row) => row.id as string
        )
    );
    assert.equal(secondPage.total, 3);
    assert.equal(secondPage.list.length, 1);
    assert(activeIds.has(secondPage.list[0].id));
    assert.equal(
        (await snapshot(pageStream, 'stats')).total,
        3,
        'global statistics must not inherit record pagination'
    );
    await pageStream.close();
    const records = await db`SELECT rule_id,status FROM alert_record WHERE device_id=${device}`;
    assert.deepEqual(new Set(records.map((row) => row.rule_id)), new Set([threshold, rate, bit]));
    assert(records.every((row) => row.status === 'active'));
    await publish(61, device, triggered);
    assert.equal((await db`SELECT id FROM alert_record WHERE device_id=${device}`).length, 3);
    await publish(20);
    assert(
        (await db`SELECT status FROM alert_record WHERE device_id=${device}`).every(
            (row) => row.status === 'resolved'
        )
    );
    await until(async () => {
        const events = await db`SELECT id, event_type, payload #>> '{data,alert,id}' AS record_id,
                   payload #>> '{data,alert,status}' AS status, published_at
            FROM outbox_event WHERE aggregate_type='alert' AND aggregate_id=${device}
              AND event_type IN ('device.alert.triggered','device.alert.resolved')`;
        if (events.length !== 6 || events.some((event) => !event.published_at)) return false;
        assert.equal(new Set(events.map((event) => event.id)).size, 6);
        for (const id of activeIds) {
            const pair = events.filter((event) => event.record_id === id);
            assert(pair.every((event) => event.id !== id));
            assert.deepEqual(pair.map((event) => `${event.event_type}:${event.status}`).sort(), [
                'device.alert.resolved:resolved',
                'device.alert.triggered:active',
            ]);
        }
        return true;
    }, 'trigger and recovery did not publish distinct events linked to each alert');
    await publish(20);
    assert.deepEqual(
        (await historyFrames(db, device)).map((frame) => frame.values[point]),
        [10, 61, 20],
        'change storage must persist changed samples once and skip unchanged samples'
    );
    assert.equal((await request('GET', `/v1/devices/${device}`)).elements[0].value, '20');
    const listing = await request('GET', `/v1/alerts/rules?keyword=${prefix}`);
    assert.equal(listing.total, 3);
    assert.equal(listing.list.length, 3);
    assert.deepEqual(listing.list.find((row: { id: string }) => row.id === threshold).conditions, [
        { type: 'threshold', elementKey: point, operator: '>', value: 50 },
    ]);
    const recoveredStatsStream = await subscribe(`/v1/alerts/events?deviceId=${device}`);
    assert.equal(typeof (await snapshot(recoveredStatsStream, 'stats')).total, 'number');
    await recoveredStatsStream.close();
    const offline = await rule('offline', { type: 'offline', duration: '1' });
    await until(
        async () =>
            (await db`SELECT id FROM alert_record WHERE rule_id=${offline} AND status='active'`)
                .length === 1,
        'offline rule did not fire after its deadline'
    );
    const templateName = `${prefix}-template`;
    const templateConditions = [
        { type: 'threshold', elementKey: point, operator: '>', value: '100' },
        { type: 'rate_of_change', elementKey: point, changeRate: 5.5 },
        { type: 'offline', duration: 300 },
    ];
    await request('POST', '/v1/alerts/templates', {
        name: templateName,
        protocol_config_id: model,
        applicable_protocols: ['Modbus'],
        conditions: templateConditions.map((condition) => ({ ...condition, extra: 'ignored' })),
    });
    const template = (await db`SELECT id FROM alert_template WHERE name=${templateName}`)[0].id;
    const applied = await request('POST', '/v1/alerts/rules/apply-template', {
        template_id: template,
        device_ids: [device],
    });
    assert.equal(applied.success, 1);
    assert.equal(applied.total, 1);
    assert.equal(applied.createdIds.length, 1);
    assert.equal(
        (
            await request('POST', '/v1/alerts/rules/apply-template', {
                template_id: template,
                device_ids: [device],
            })
        ).success,
        0
    );
    const detail = await request('GET', `/v1/alerts/templates/${template}`);
    assert.equal(detail.name, templateName);
    assert.deepEqual(detail.conditions, templateConditions);
    assert.deepEqual(detail.applicable_protocols, ['Modbus']);
    assert.deepEqual(
        (await db`SELECT conditions FROM alert_rule WHERE id=${applied.createdIds[0]}`)[0]
            .conditions,
        templateConditions
    );
    const offlineRecord = (
        await db`SELECT id FROM alert_record WHERE rule_id=${offline} AND status='active'`
    )[0] as { id: string } | undefined;
    assert(offlineRecord);
    const ackStream = await subscribe(`/v1/alerts/events?deviceId=${device}&status=active`);
    assert(
        (await snapshot(ackStream)).list.some(
            (item: { id: string }) => item.id === offlineRecord.id
        )
    );
    await request('POST', `/v1/alerts/records/${offlineRecord.id}/ack`);
    assert(
        !(await snapshot(ackStream)).list.some(
            (item: { id: string }) => item.id === offlineRecord.id
        )
    );
    await ackStream.close();
    assert.equal(
        (await db`SELECT acknowledged_by FROM alert_record WHERE id=${offlineRecord.id}`)[0]
            .acknowledged_by,
        admin
    );
    await request('POST', `/v1/alerts/records/${offlineRecord.id}/ack`, undefined, 20002);
    await request('POST', '/v1/alerts/records/batch-ack', { ids: [offlineRecord.id] });
    const batchOffline = await rule('batch-offline', { type: 'offline', duration: 1 });
    await until(
        async () =>
            (
                await db`SELECT id FROM alert_record WHERE rule_id=${batchOffline} AND status='active'`
            ).length === 1,
        'batch acknowledgement fixture did not trigger'
    );
    const batchRecord = (
        await db`SELECT id FROM alert_record WHERE rule_id=${batchOffline} AND status='active'`
    )[0];
    const batchStream = await subscribe(`/v1/alerts/events?deviceId=${device}&status=active`);
    assert(
        (await snapshot(batchStream)).list.some(
            (item: { id: string }) => item.id === batchRecord.id
        )
    );
    const batchStatsStream = batchStream;
    const beforeBatch = await snapshot(batchStatsStream, 'stats');
    await request('POST', '/v1/alerts/records/batch-ack', { ids: [batchRecord.id] });
    assert(
        !(await snapshot(batchStream)).list.some(
            (item: { id: string }) => item.id === batchRecord.id
        )
    );
    const afterBatch = await snapshot(batchStatsStream, 'stats');
    assert.equal(afterBatch.acknowledged, beforeBatch.acknowledged + 1);
    await batchStream.close();
    await checkActivity(offline);
    await request('POST', '/v1/alerts/records/batch-ack', { ids: [] }, 20001);
    for (const query of ['page=0', 'pageSize=101'])
        await request('GET', `/v1/alerts/rules?${query}`, undefined, 10001);
    await request('GET', '/v1/alerts/rules?deviceId=invalid', undefined, 20001);
    const ruleName = `${prefix}-threshold-updated`;
    await request('PUT', `/v1/alerts/rules/${threshold}`, {
        name: ruleName,
        device_id: device,
        severity: 'info',
        conditions: [{ type: 'threshold', elementKey: point, operator: '>', value: '999' }],
        status: 'disabled',
    });
    assert(
        (await request('GET', `/v1/alerts/rules?keyword=${prefix}`)).list.some(
            (item: { id: string; name: string; status: string }) =>
                item.id === threshold && item.name === ruleName && item.status === 'disabled'
        )
    );
    await request('PUT', `/v1/alerts/templates/${template}`, {
        name: templateName,
        category: prefix,
        protocol_config_id: model,
        conditions: [{ type: 'offline', duration: 60 }],
    });
    assert.equal((await request('GET', `/v1/alerts/templates?category=${prefix}`)).total, 1);
    const updated = await request('GET', `/v1/alerts/templates/${template}`);
    assert.deepEqual(updated.conditions, [{ type: 'offline', duration: 60 }]);
    assert.deepEqual(updated.applicable_protocols, []);
    await request('DELETE', `/v1/alerts/templates/${template}`);
    await request('GET', `/v1/alerts/templates/${template}`, undefined, 20002);
    await request('DELETE', `/v1/alerts/rules/${threshold}`);
    await request('DELETE', '/v1/alerts/rules', {
        ids: [rate, bit, offline, batchOffline, ...applied.createdIds],
    });
    assert.equal((await request('GET', `/v1/alerts/rules?keyword=${prefix}`)).total, 0);
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
        VALUES(${peerDevice},${`${prefix}-peer`},${link},${model},'{"device_code":"2","slave_id":2,"modbus_mode":"TCP"}'::jsonb,${admin})`;
    await telemetry.attach(peerDevice);
    await checkRateOfChange();
    await checkRecoveryWait();
    await checkAtomicCommit();
    await checkRebind();
    await checkIndependentDeadlines();
    await checkDeviceCodeReview();
    console.log(
        'PASS alert HTTP/SSE: rules/templates CRUD, trigger and acknowledgement pushes, shared records/stats SSE, pagination, thresholds, recovery, rate of change, offline activity, atomic commit and change storage'
    );
} finally {
    for (const stream of streams) await stream.close();
    await telemetry.close();
    await ruleChanges.close();
    await db`UPDATE alert_rule SET deleted_at=NOW() WHERE device_id IN (${device},${peerDevice}) AND deleted_at IS NULL`;
    await db`UPDATE alert_template SET deleted_at=NOW() WHERE protocol_config_id=${model}`;
    await db`UPDATE device SET deleted_at=NOW() WHERE id IN (${device},${peerDevice})`;
    await db`UPDATE link SET deleted_at=NOW() WHERE id=${link}`;
    await db`UPDATE protocol_config SET deleted_at=NOW() WHERE id=${model}`;
    await db`DELETE FROM sys_user WHERE id=${deniedUser}`;
    await db.close();
}
