// Run against the disposable architecture fixture, never a deployed database.
import assert from 'node:assert/strict';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const base = apiBase;
const admin = ADMIN_USER_ID;
const id = () => crypto.randomUUID();
const link = id(),
    secondLink = id(),
    device = id(),
    secondDevice = id(),
    protocol = id(),
    point = id();
const target = id();
const token = await issueAccessToken(db, admin, { username: 'admin' });
async function api(path: string, body?: unknown, method = body ? 'POST' : 'GET') {
    const response = await fetch(base + path, {
        method,
        headers: {
            Authorization: `Bearer ${token}`,
            'Content-Type': 'application/json',
            Accept: 'text/event-stream',
        },
        body: body ? JSON.stringify(body) : undefined,
        signal: AbortSignal.timeout(10000),
    });
    if (response.headers.get('content-type')?.includes('text/event-stream')) {
        assert(response.body, 'SSE response missing body');
        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let pending = '';
        try {
            for (;;) {
                const chunk = await reader.read();
                if (chunk.done) throw new Error('SSE ended before first snapshot');
                pending += decoder.decode(chunk.value, { stream: true });
                if (!pending.includes('\n\n') && !pending.includes('\r\n\r\n')) continue;
                const data = pending.match(/^data: ?(.+)$/m);
                if (data) return { status: response.status, body: JSON.parse(data[1]) };
            }
        } finally {
            await reader.cancel();
        }
    }
    return { status: response.status, body: await response.json() };
}

// A real Modbus/TCP coil. Hold write acknowledgements until the test releases
// them; ordinary reads and readback see the last acknowledged device value.
type Client = Bun.Socket<{ buffer: Buffer }>;
const writes: { socket: Client; request: Buffer }[] = [];
let coil = 1;
let current: Client | undefined;
let holdReadback = false;
let pendingReadback: Buffer | undefined;
const server = Bun.listen<{ buffer: Buffer }>({
    hostname: '127.0.0.1',
    port: 0,
    socket: {
        open(socket) {
            current = socket;
            socket.data = { buffer: Buffer.alloc(0) };
        },
        data(socket, data) {
            let buffer = Buffer.concat([socket.data.buffer, data]);
            while (buffer.length >= 12) {
                const frame = buffer.subarray(0, 12);
                buffer = buffer.subarray(12);
                assert.equal(frame.readUInt16BE(4), 6);
                assert.equal(frame[6], 1);
                assert.equal(frame.readUInt16BE(8), 0);
                if (frame[7] === 5) {
                    writes.push({ socket, request: frame });
                } else {
                    assert.equal(frame[7], 1);
                    const reply = Buffer.from([...frame.subarray(0, 4), 0, 4, 1, 1, 1, coil]);
                    if (holdReadback) pendingReadback = reply;
                    else socket.write(reply);
                }
            }
            socket.data.buffer = buffer;
        },
        close(socket) {
            if (current === socket) current = undefined;
        },
    },
});
const expectWrite = async (index: number, value: number) => {
    await until(() => writes.length > index, `missing physical write ${index}`);
    assert.equal(writes.length, index + 1, 'extra or concurrent physical write');
    assert.equal(writes[index].request.readUInt16BE(10), value ? 0xff00 : 0);
};
const acknowledge = (index: number, value: number) => {
    coil = value;
    const { socket, request } = writes[index];
    socket.write(request);
};
const commandStatus = async (command: string) =>
    (await db`SELECT status FROM command_operation WHERE id=${command}`)[0]?.status;
const waitForStatus = (command: string, status: string) =>
    until(
        async () => (await commandStatus(command)) === status,
        `${command} did not reach ${status}`
    );
const submit = async (value: string) => {
    const response = await api(`/v1/devices/${device}/commands`, {
        idempotency_key: id(),
        elements: [{ elementId: point, value }],
    });
    assert.equal(response.status, 200, JSON.stringify(response));
    return String(response.body.data.command_ids[0]);
};
const gatewayRow = async () => {
    const snapshot = await api(`/v1/modbus-server/events?deviceIds=${device}`);
    assert.equal(snapshot.status, 200, JSON.stringify(snapshot));
    const row = snapshot.body.data.list[0];
    assert.equal(row.id, device);
    return row;
};
function endpoint(enabled: boolean) {
    return {
        transport: 'tcp',
        mode: 'TCP Client',
        ip: '',
        port: 0,
        targets: [
            {
                id: target,
                name: 'coil',
                ip: '127.0.0.1',
                port: server.port,
                status: enabled ? 'enabled' : 'disabled',
            },
        ],
    };
}
async function setConnected(enabled: boolean) {
    const response = await api(
        `/v1/links/${link}`,
        {
            execution: 'collector',
            name: link,
            protocol: 'Modbus',
            endpoint: endpoint(enabled),
            status: 'enabled',
        },
        'PUT'
    );
    assert.equal(response.status, 200, JSON.stringify(response));
    await until(
        async () => Boolean(current) === enabled && (await gatewayRow()).connected === enabled,
        `Collector route did not become ${enabled ? 'connected' : 'disconnected'}`
    );
}

try {
    const config = {
        registers: [
            {
                id: point,
                name: 'switch',
                registerType: 'COIL',
                dataType: 'BOOL',
                address: 0,
                quantity: 1,
                writable: true,
            },
        ],
        readInterval: 1,
        byteOrder: 'BIG_ENDIAN',
        storagePolicy: 'report',
    };
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
        VALUES(${protocol},${protocol},'Modbus',${config}::jsonb,${admin})`;
    for (const item of [link, secondLink])
        await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution)
            VALUES(${item},${item},'Modbus',${endpoint(false)}::jsonb,${admin},'collector')`;
    const params = {
        device_code: '0000000001',
        target_id: target,
        slave_id: 1,
        modbus_mode: 'TCP',
        remote_control: true,
        online_timeout: 120,
    };
    for (const [item, owner] of [
        [device, link],
        [secondDevice, secondLink],
    ])
        await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
            VALUES(${item},${item},${owner},${protocol},${params}::jsonb,${admin})`;
    let duplicateBlocked = false;
    try {
        const duplicate = id();
        await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by)
            VALUES(${duplicate},${duplicate},${link},${protocol},${params}::jsonb,${admin})`;
    } catch (error) {
        duplicateBlocked = (error as { errno: string }).errno === '23505';
    }
    assert(duplicateBlocked, 'same-link station/address duplicate must be rejected');
    console.log('PASS same address across links; duplicate on same link rejected');

    await setConnected(true);
    await until(
        async () =>
            (await gatewayRow()).elements.some(
                (item: { id: string; value: string }) => item.id === point && item.value === '1'
            ),
        'the initial Modbus poll did not commit'
    );
    await setConnected(false);
    const request = { idempotency_key: id(), elements: [{ elementId: point, value: '1' }] };
    const detail = await api(`/v1/devices/${device}`);
    assert.equal(detail.status, 200, JSON.stringify(detail));
    assert.equal(detail.body.data.connected, false);
    assert.equal(detail.body.data.connectionState, 'disconnected');
    assert.equal(
        detail.body.data.runtimeState,
        'online',
        'fresh telemetry is independent of routing'
    );
    const stale = await gatewayRow();
    assert.equal(stale.connected, false);
    assert.equal(stale.runtimeState, 'offline');
    assert.equal(stale.runtimeReason, 'no_connection');
    assert.deepEqual(stale.elements, detail.body.data.elements);
    assert.equal(stale.elements[0].id, point);
    assert.equal(stale.elements[0].value, '1');
    const rejected = await api(`/v1/devices/${device}/commands`, request);
    assert.equal(rejected.status, 409, JSON.stringify(rejected));
    assert.equal(rejected.body.code, 24003);
    assert.equal((await db`SELECT id FROM command_request WHERE device_id=${device}`).length, 0);
    await setConnected(true);
    const recovered = await gatewayRow();
    assert.equal(recovered.connected, true);
    assert.equal(recovered.runtimeState, 'online');
    assert.equal(recovered.connectionState, 'connected');
    assert.deepEqual(recovered.elements, stale.elements);
    console.log('PASS actual disconnect removes the route independently of the latest sample');
    const responses = await Promise.all(
        Array.from({ length: 8 }, (_, index) =>
            api(`/v1/devices/${index % 3 ? device : device.toUpperCase()}/commands`, {
                ...request,
                idempotency_key:
                    index % 2 ? request.idempotency_key : request.idempotency_key.toUpperCase(),
            })
        )
    );
    assert(
        responses.every((response) => response.status === 200),
        JSON.stringify(responses)
    );
    const routedId = responses[0].body.data.command_ids[0];
    assert(responses.every((response) => response.body.data.command_ids[0] === routedId));
    const count =
        await db`SELECT count(*)::int AS count FROM command_operation WHERE device_id=${device}`;
    assert.equal(count[0].count, 1);
    const conflict = await api(`/v1/devices/${device}/commands`, {
        ...request,
        idempotency_key: request.idempotency_key.toUpperCase(),
        elements: [{ elementId: point, value: '0' }],
    });
    assert.equal(conflict.status, 409, JSON.stringify(conflict));
    const missing = await api(`/v1/devices/${device}/commands`, { elements: request.elements });
    assert.equal(missing.status, 400);
    await expectWrite(0, 1);
    holdReadback = true;
    acknowledge(0, 1);
    await until(() => pendingReadback !== undefined, 'write ACK did not start readback');
    await waitForStatus(routedId, 'AWAITING_RESULT');
    const [delivery] = await db`SELECT payload, elements, queue_kind,
        extract(epoch FROM deadline) * 1000 = (payload->>'createdAtMs')::bigint + 60000 AS aligned,
        claimed_at IS NOT NULL AND dispatched_at IS NOT NULL AND sent_at IS NULL AS dispatched
        FROM command_operation WHERE id=${routedId}`;
    assert.equal(delivery.queue_kind, 'local');
    assert.equal(delivery.dispatched, true);
    assert.equal(delivery.aligned, true, 'PG and Collector deadlines differ');
    assert.deepEqual(delivery.elements, request.elements);
    assert(delivery.payload.connectionId && Number(delivery.payload.sessionEpoch) > 0);
    assert.equal(delivery.payload.linkId, link);
    const snapshot = await api(`/v1/modbus-server/commands/events?commandIds=${routedId}`);
    const [visible] = snapshot.body.data.statuses;
    assert.equal(visible.command_id, routedId);
    assert.equal(visible.status, 'AWAITING_RESULT');
    for (const field of [
        'payload',
        'queue_key',
        'queue_kind',
        'node_id',
        'max_length',
        'deadline',
        'claimed_at',
        'dispatched_at',
        'sent_at',
    ])
        assert(!Object.hasOwn(visible, field), `command status leaked ${field}`);

    await assert.rejects(
        async () => {
            await db`UPDATE command_operation SET device_id=${secondDevice} WHERE id=${routedId}`;
        },
        { errno: '23503' },
        'an operation must belong to the device of its request'
    );
    await assert.rejects(
        async () => {
            await db`UPDATE command_request SET device_id=${secondDevice}
                WHERE id=(SELECT request_id FROM command_operation WHERE id=${routedId})`;
        },
        { errno: '23503' },
        'a request cannot move its operations to another device'
    );
    await assert.rejects(
        async () => {
            await db`UPDATE command_operation SET completed_at=now() WHERE id=${routedId}`;
        },
        { errno: '23514' },
        'an in-flight command cannot disappear from expiry processing'
    );

    // The next submission makes dispatch discover the shortened deadline.
    // Keep both commands waiting on the first readback: no further submission
    // or receipt can drive expiry before the protocol timeout.
    await db`UPDATE command_operation SET deadline=clock_timestamp()+interval '800 milliseconds'
        WHERE id=${routedId}`;
    const retry = await submit('0');
    await waitForStatus(retry, 'AWAITING_RESULT');
    await waitForStatus(routedId, 'UNKNOWN');
    assert.equal(writes.length, 1, 'HTTP replay or expiry repeated the write');
    holdReadback = false;
    assert(pendingReadback);
    writes[0].socket.write(pendingReadback);
    writes[0].socket.write(pendingReadback);
    await waitForStatus(routedId, 'SUCCEEDED');
    const events = await db`SELECT payload->'data'->>'status' AS status FROM outbox_event
        WHERE event_type='device.command.updated' AND payload->'data'->>'commandId'=${routedId}
        ORDER BY id`;
    assert.deepEqual(
        events.map((row: { status: string }) => row.status),
        ['UNKNOWN', 'SUCCEEDED']
    );
    console.log('PASS concurrent idempotency, durable claim, expiry and one late verified result');

    // Hold the PG result write and kill its connection, not the device socket.
    // The command must be settled again without another physical write.
    await expectWrite(1, 0);
    await db.begin(async (tx) => {
        const [holder] = await tx`SELECT pg_backend_pid() AS pid FROM command_operation
            WHERE id=${retry} FOR NO KEY UPDATE`;
        acknowledge(1, 0);
        await until(async () => {
            const blocked =
                await db`SELECT pg_terminate_backend(pid) AS terminated FROM pg_stat_activity
                WHERE datname=current_database() AND ${holder.pid}::int=ANY(pg_blocking_pids(pid))`;
            return blocked.some((row: { terminated: boolean }) => row.terminated);
        }, 'result projection did not reach the held operation');
        assert.equal(await commandStatus(retry), 'AWAITING_RESULT');
    });
    await waitForStatus(retry, 'SUCCEEDED');
    assert.equal(writes.length, 2, 'database reconnect redelivered a command');
    const [updates] = await db`SELECT count(*)::int AS count FROM outbox_event
        WHERE event_type='device.command.updated' AND payload->'data'->>'commandId'=${retry}`;
    assert.equal(updates.count, 1, 'settlement retry repeated the terminal event');
    console.log('PASS PostgreSQL failure retries only settlement');

    // Two writes on one connection: the second must wait for readback, not just
    // for successful dispatch. A mismatch cannot be repaired by a duplicate ACK.
    const first = await submit('1');
    await expectWrite(2, 1);
    const second = await submit('0');
    await waitForStatus(second, 'AWAITING_RESULT');
    assert.equal(writes.length, 3);
    acknowledge(2, 0);
    await expectWrite(3, 0);
    await waitForStatus(first, 'READBACK_MISMATCH');
    acknowledge(2, 1);
    acknowledge(3, 0);
    await waitForStatus(second, 'SUCCEEDED');
    assert.equal(await commandStatus(first), 'READBACK_MISMATCH');

    const disconnected = await submit('1');
    await expectWrite(4, 1);
    await waitForStatus(disconnected, 'AWAITING_RESULT');
    const old = writes[4].socket;
    old.end();
    await waitForStatus(disconnected, 'UNKNOWN');
    await until(
        async () => current !== undefined && current !== old && (await gatewayRow()).connected,
        'Collector did not replace the disconnected socket'
    );
    const replay = await api(`/v1/devices/${device}/commands`, request);
    assert.equal(replay.body.data.command_ids[0], routedId);
    assert.equal(writes.length, 5, 'reconnecting repeated an ambiguous command');

    // A submission committed just before its old route disappeared must not
    // follow a replacement socket, another worker or a new process incarnation.
    const group = id();
    await db`INSERT INTO command_request(id,actor,idempotency_key,device_id,payload)
        VALUES(${group},${admin},${id()},${device},'[]'::jsonb)`;
    const expiredAs = async (operation: string, status: string, reason: string) =>
        (
            await db`SELECT 1 FROM command_operation WHERE id=${operation} AND status=${status}
            AND reason=${reason} AND completed_at IS NOT NULL`
        ).length === 1;
    const staleIds = [id(), id(), id()];
    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
            elements,queue_key,queue_kind,payload,max_length,deadline)
        SELECT attempt.id,${group},attempt.ordinal,o.device_id,o.device_code,o.protocol,'ACCEPTED',
            o.elements,CASE attempt.ordinal WHEN 1 THEN '999999' ELSE o.queue_key END,o.queue_kind,
            CASE attempt.ordinal WHEN 2 THEN jsonb_set(o.payload,'{instanceId}',to_jsonb(${id()}::text))
                 ELSE o.payload END,o.max_length,o.deadline
        FROM command_operation o CROSS JOIN (VALUES
            (${staleIds[0]}::uuid,0),(${staleIds[1]}::uuid,1),(${staleIds[2]}::uuid,2)
        ) AS attempt(id,ordinal) WHERE o.id=${disconnected}`;

    // A locked overdue claim cannot block the rejection of other expired rows.
    const locked = id(),
        unsent = id(),
        accepted = id();
    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
            queue_key,queue_kind,payload,max_length,claimed_at,deadline)
        VALUES(${locked},${group},3,${device},'0000000001','Modbus','DISPATCHING',
            '0','local','{}'::jsonb,100,now(),clock_timestamp()+interval '1 second')`;
    const gate = await db.begin(async (tx) => {
        const [held] =
            await tx`SELECT status FROM command_operation WHERE id=${locked} FOR NO KEY UPDATE`;
        assert.equal(held.status, 'DISPATCHING');
        await until(
            async () =>
                (
                    await tx`SELECT deadline<=clock_timestamp() AS due FROM command_operation WHERE id=${locked}`
                )[0].due,
            'fixture deadline was not reached'
        );
        await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
                queue_key,queue_kind,payload,max_length,deadline)
            VALUES(${unsent},${group},4,${device},'0000000001','Modbus','ACCEPTED',
                '0','local','{}'::jsonb,100,now())`;
        // Only this live command (opposite value to the stale writes) may reach the socket.
        const command = await submit('0');
        await until(
            () => expiredAs(unsent, 'REJECTED', 'dispatch_deadline_expired'),
            'a locked claim blocked expiry of another command'
        );
        return command;
    });
    await until(
        () => expiredAs(locked, 'UNKNOWN', 'result_not_confirmed'),
        'a skipped claim was not reconsidered when its lock was released'
    );
    for (const staleId of staleIds)
        await until(
            () => expiredAs(staleId, 'REJECTED', 'stale_session_epoch'),
            'a retired route was not rejected'
        );
    await expectWrite(5, 0);
    await waitForStatus(gate, 'AWAITING_RESULT');
    assert.equal(writes.length, 6, 'expired or stale commands reached the socket');
    console.log('PASS serialized write/readback, disconnect ambiguity and stale route fencing');
    assert.equal(await commandStatus(routedId), 'SUCCEEDED');
    await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status)
        VALUES(${accepted},${group},5,${device},'0000000001','Modbus','ACCEPTED')`;
    await assert.rejects(
        async () => {
            await db`UPDATE command_operation SET deadline=now() WHERE id=${accepted}`;
        },
        { errno: '23514' },
        'incomplete delivery data must not make an operation dispatchable'
    );

    // A locked queue head must not block expiry or be overtaken by a later
    // operation on the same device. Unlocking it needs no new submission.
    const holder = await db.reserve();
    let holding = false;
    try {
        await holder`BEGIN`;
        holding = true;
        const [blocker] = await holder`SELECT pg_backend_pid() AS pid FROM command_operation
            WHERE id=${gate} FOR NO KEY UPDATE`;
        acknowledge(5, 0);
        await until(
            async () =>
                (
                    await db`SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
                AND ${blocker.pid}::int=ANY(pg_blocking_pids(pid))`
                ).length > 0,
            'gate did not block result projection'
        );
        const [pending] = await db`UPDATE command_operation AS dest SET
            elements=src.elements, queue_key=src.queue_key, queue_kind=src.queue_kind,
            payload=src.payload, max_length=src.max_length, deadline=src.deadline
            FROM command_operation AS src WHERE src.id=${gate} AND dest.id=${accepted}
            RETURNING dest.status`;
        assert.equal(pending.status, 'ACCEPTED');
        const next = await db.begin(async (tx) => {
            const [held] =
                await tx`SELECT status FROM command_operation WHERE id=${accepted} FOR NO KEY UPDATE`;
            assert.equal(held.status, 'ACCEPTED');
            const marker = id();
            await db`INSERT INTO command_operation(id,request_id,ordinal,device_id,device_code,protocol,status,
                    queue_key,queue_kind,payload,max_length,deadline)
                VALUES(${marker},${group},6,${device},'0000000001','Modbus','ACCEPTED',
                    '0','local','{}'::jsonb,100,now())`;
            const command = await submit('1');
            await holder`ROLLBACK`;
            holding = false;
            await until(
                () => expiredAs(marker, 'REJECTED', 'dispatch_deadline_expired'),
                'locked pending row blocked dispatch of other commands'
            );
            await waitForStatus(gate, 'SUCCEEDED');
            assert.equal(await commandStatus(accepted), 'ACCEPTED');
            assert.equal(await commandStatus(command), 'ACCEPTED');
            assert.equal(writes.length, 6, 'a later operation overtook the locked head');
            return command;
        });
        await expectWrite(6, 0);
        await waitForStatus(accepted, 'AWAITING_RESULT');
        await waitForStatus(next, 'AWAITING_RESULT');
        assert.equal(writes.length, 7);
        acknowledge(6, 0);
        await waitForStatus(accepted, 'SUCCEEDED');
        await expectWrite(7, 1);
        acknowledge(7, 1);
        await waitForStatus(next, 'SUCCEEDED');
    } finally {
        if (holding) await holder`ROLLBACK`;
        holder.release();
    }
    assert.equal(writes.length, 8);
    await setConnected(false);
    console.log(
        'PASS claimed and unclaimed expiry, skip locked recovery, one dispatch per operation'
    );
} finally {
    server.stop(true);
    await db`DELETE FROM outbox_event
        WHERE payload->'data'->>'deviceId' IN (${device}, ${secondDevice})
           OR (aggregate_type='command' AND aggregate_id IN (${device}, ${secondDevice}))`.catch(
        () => {}
    );
    await db`DELETE FROM command_operation WHERE device_id IN (${device}, ${secondDevice})`.catch(
        () => {}
    );
    await db`DELETE FROM command_request WHERE device_id IN (${device}, ${secondDevice})`.catch(
        () => {}
    );
    await db`DELETE FROM telemetry_frame WHERE device_id=${device}`.catch(() => {});
    await db`DELETE FROM device WHERE id IN (${device}, ${secondDevice})`.catch(() => {});
    await db`DELETE FROM link WHERE id IN (${link}, ${secondLink})`.catch(() => {});
    await db`DELETE FROM protocol_config WHERE id=${protocol}`.catch(() => {});
    await db.close();
}
