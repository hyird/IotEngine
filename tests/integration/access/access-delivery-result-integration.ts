import assert from 'node:assert/strict';
import { createHmac } from 'node:crypto';
import { apiBase, databaseUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';

const db = new Bun.SQL(databaseUrl);
const tag = `dispatch_${crypto.randomUUID()}`;
const protocol = crypto.randomUUID(),
    link = crypto.randomUUID(),
    device = crypto.randomUUID(),
    peer = crypto.randomUUID();
const first = crypto.randomUUID(),
    next = crypto.randomUUID(),
    other = crypto.randomUUID();
const expired = crypto.randomUUID();
const blocked = crypto.randomUUID(),
    staggered = crypto.randomUUID();
const secret = crypto.randomUUID();
const slow = Promise.withResolvers<void>();
const arrivals: { id: string; path: string; body: string; signature: string | null }[] = [];
let failing = true;
const receiver = Bun.serve({
    hostname: '127.0.0.1',
    port: 0,
    async fetch(request) {
        const path = new URL(request.url).pathname;
        const body = await request.text();
        const id = request.headers.get('X-IOT-Delivery') ?? '';
        arrivals.push({ id, path, body, signature: request.headers.get('X-IOT-Signature') });
        if (id === first && path === '/slow') await slow.promise;
        if (id === first && path === '/retry' && failing)
            return new Response('failure\0preview', { status: 503 });
        return new Response('accepted');
    },
});
let key = '';
async function request(method: string, path: string, fields?: object) {
    const response = await fetch(`${apiBase}/v1/open-access/${path}`, {
        method,
        headers: {
            Authorization: `Bearer ${await issueAccessToken(db)}`,
            'Content-Type': 'application/json',
        },
        body: JSON.stringify(fields),
        signal: AbortSignal.timeout(10000),
    });
    const result = await response.json();
    assert.equal(result.code, 0, `${method} ${path}: ${result.message}`);
    return result.data;
}
async function published(id: string) {
    const [event] = await db`SELECT published_at FROM outbox_event WHERE id=${id}`;
    return !!event?.published_at;
}
try {
    await db`INSERT INTO protocol_config(id,name,protocol,config,created_by)
        VALUES(${protocol},${tag},'Modbus','{"registers":[],"storagePolicy":"report"}'::jsonb,${ADMIN_USER_ID})`;
    await db`INSERT INTO link(id,name,protocol,endpoint,created_by,execution,status)
        VALUES(${link},${tag},'Modbus','{"transport":"tcp","mode":"TCP Server","ip":"0.0.0.0","port":55291}'::jsonb,${ADMIN_USER_ID},'collector','disabled')`;
    await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,created_by) VALUES
        (${device},${tag},${link},${protocol},'{"device_code":"D001","slave_id":1,"modbus_mode":"TCP"}'::jsonb,${ADMIN_USER_ID}),
        (${peer},${`${tag}_peer`},${link},${protocol},'{"device_code":"D002","slave_id":2,"modbus_mode":"TCP"}'::jsonb,${ADMIN_USER_ID})`;
    key = (
        await request('POST', 'keys', {
            name: tag,
            scopes: ['device:command'],
            deviceIds: [device, peer],
        })
    ).id;
    async function hook(name: string) {
        const target = await request('POST', 'webhooks', {
            accessKeyId: key,
            name,
            url: `http://127.0.0.1:${receiver.port}/${name}`,
            secret,
            eventTypes: ['device.command.updated'],
            timeoutSeconds: 20,
        });
        return target.id as string;
    }
    const slowTarget = await hook('slow');
    const retry = await hook('retry');
    const command = JSON.stringify({
        device_code: 'D001',
        data: { commandId: 'C1', status: 'SUCCEEDED' },
    });
    await db`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload,occurred_at)
        VALUES(${first},'device.command.updated','command',${device},'updated',2,${command}::text::jsonb,now()),
              (${next},'device.command.updated','command',${device},'updated',2,${command}::text::jsonb,now()+interval '1 millisecond'),
              (${other},'device.command.updated','command',${peer},'updated',2,${command}::text::jsonb,now())`;
    await request('PUT', `webhooks/${retry}`, { timeoutSeconds: 5 });
    await until(
        () => arrivals.some((a) => a.id === first && a.path === '/slow'),
        'slow request never started'
    );
    const deadline = Date.now() + 5000;
    await request('PUT', `keys/${key}`, { remark: 'dispatch in progress' });
    const [independent] = await db`SELECT id FROM outbox_event WHERE aggregate_type='access_key'
        AND aggregate_id=${key} AND event_type='config.changed' AND action='updated'`;
    assert(independent, 'key update did not enqueue a business event');
    await until(
        () => published(independent.id),
        'a webhook blocked the business Outbox',
        deadline - Date.now()
    );
    await until(() => published(other), 'one slow device blocked another device', 5000);
    assert.equal(
        await published(first),
        false,
        'the parent was acknowledged with a target still in flight'
    );
    assert(!arrivals.some((a) => a.id === next), 'a later event overtook an unsettled head');
    await until(
        async () => {
            const [row] =
                await db`SELECT p.attempts, p.body, p.expires_at = min(l.created_at) + interval '168 hours' AS fixed,
              p.retry_at = max(l.created_at) + interval '2 seconds' AS doubled, count(*)::int AS logs
            FROM open_delivery_progress p JOIN open_access_log l ON l.target_id=p.target_id
                AND l.request_payload->>'deliveryId'=p.event_id::text
            WHERE p.event_id=${first} AND p.target_id=${retry} AND l.status='failed' AND l.http_status=503
            GROUP BY p.event_id, p.target_id`;
            if (!row || row.attempts < 2) return false;
            assert.equal(
                row.logs,
                row.attempts,
                'failed attempt and retry state did not commit together'
            );
            assert.equal(row.fixed, true, 'a later retry extended the original deadline');
            if (row.attempts === 2) assert.equal(row.doubled, true);
            assert.equal(
                row.body,
                arrivals.find((a) => a.id === first && a.path === '/retry')?.body
            );
            return true;
        },
        'fast failure was not committed or retried while its sibling was blocked',
        8000
    );
    failing = false;
    slow.resolve();
    await until(() => published(next), 'durable retry did not release the device');
    assert(await published(first));
    await until(
        async () =>
            (
                await db`SELECT 1 FROM open_delivery_progress p JOIN open_access_log l ON l.target_id=p.target_id
        WHERE p.event_id=${first} AND p.target_id=${retry} AND p.retry_at IS NULL AND p.body IS NULL
        AND l.request_payload->>'deliveryId'=${first} AND l.status='success'`
            ).length === 1,
        'successful retry did not finish and discard the saved body'
    );
    const copies = arrivals.filter((a) => a.id === first);
    assert.equal(copies.filter((a) => a.path === '/slow').length, 1);
    assert(copies.length >= 4);
    for (const copy of copies) {
        assert.equal(copy.body, copies[0].body, 'retry changed the exact signed bytes');
        assert.equal(
            copy.signature,
            `sha256=${createHmac('sha256', secret).update(copy.body).digest('hex')}`
        );
        const payload = JSON.parse(copy.body);
        assert.equal(payload.deliveryId, first);
        assert.equal(payload.data.command.id, 'C1');
        assert.equal(payload.data.command.status, 'SUCCEEDED');
    }
    // Freeze the first network writeback, not queue selection. Both future retries
    // must start on their own deadlines even while a sibling's result is in flight.
    const saved = JSON.stringify({ ...JSON.parse(copies[0].body), deliveryId: staggered });
    await db.begin(async (tx) => {
        await tx`LOCK TABLE open_access_log IN SHARE MODE`;
        await db.begin(async (seed) => {
            await seed`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload,published_at)
                VALUES(${blocked},'device.command.updated','command',${device},'updated',2,${command}::text::jsonb,NULL),
                      (${staggered},'device.command.updated','command',${device},'updated',2,${command}::text::jsonb,now())`;
            await seed`INSERT INTO open_delivery_progress(event_id,target_id,access_key_id,kind,attempts,retry_at,expires_at,body)
                VALUES(${staggered},${slowTarget},${key},'webhook',1,now()+interval '400 milliseconds',now()+interval '1 minute',${saved}),
                      (${staggered},${retry},${key},'webhook',1,now()+interval '1300 milliseconds',now()+interval '1 minute',${saved})`;
        });
        await request('PUT', `webhooks/${retry}`, { timeoutSeconds: 6 });
        await until(async () => {
            const rows = await tx`SELECT 1 FROM pg_locks WHERE relation='open_access_log'::regclass
                AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`;
            return rows.length > 0 && arrivals.some((a) => a.id === blocked);
        }, 'first delivery did not reach the writeback barrier');
        await until(
            () => arrivals.filter((a) => a.id === staggered).length >= 2,
            'another target or a blocked writeback swallowed the next retry deadline',
            5000
        );
        assert.equal(await published(blocked), false);
        assert.deepEqual(
            arrivals.filter((a) => a.id === staggered).map((a) => [a.path, a.body]),
            [
                ['/slow', saved],
                ['/retry', saved],
            ]
        );
    });
    await until(
        async () =>
            (await published(blocked)) &&
            (
                await db`SELECT 1 FROM open_delivery_progress WHERE event_id=${staggered}
                AND attempts=2 AND retry_at IS NULL AND body IS NULL`
            ).length === 2,
        'unblocked settlements did not release each target exactly once'
    );
    assert.equal(arrivals.filter((a) => a.id === staggered).length, 2);

    // Expiry and retention use distinct clocks: pruning the parent must not silently discard a pending retry.
    await db.begin(async (tx) => {
        await tx`INSERT INTO outbox_event(id,event_type,aggregate_type,aggregate_id,action,schema_version,payload,published_at)
            VALUES(${expired},'device.command.updated','command',${device},'updated',2,${command}::text::jsonb,now()-interval '2 days')`;
        await tx`INSERT INTO open_delivery_progress(event_id,target_id,access_key_id,kind,attempts,retry_at,expires_at,body)
            VALUES(${expired},${slowTarget},${key},'webhook',2,now()-interval '1 second',now()-interval '1 second',${copies[0].body})`;
        await tx`SELECT prune_outbox(1)`;
        assert.equal((await tx`SELECT 1 FROM outbox_event WHERE id=${expired}`).length, 1);
    });
    await request('DELETE', `webhooks/${retry}`);
    await until(
        async () =>
            (
                await db`SELECT 1 FROM open_delivery_progress WHERE event_id=${expired}
        AND retry_at IS NULL AND expires_at IS NULL AND body IS NULL`
            ).length === 1,
        'expired retry not retired'
    );
    assert(!arrivals.some((a) => a.id === expired), 'an expired retry was sent');
    await request('DELETE', `keys/${key}`);
    console.log(
        'PASS ordered device heads, independent network progress, exact signed retries, retention and expiry'
    );
} finally {
    slow.resolve();
    receiver.stop(true);
    await db`DELETE FROM outbox_event WHERE id IN (${first},${next},${other},${expired},${blocked},${staggered})`;
    if (key) {
        await db`DELETE FROM open_access_log WHERE access_key_id=${key}`;
        await db`UPDATE open_delivery_target SET deleted_at=now() WHERE access_key_id=${key}`;
        await db`DELETE FROM open_access_key_device WHERE access_key_id=${key}`;
        await db`UPDATE open_access_key SET deleted_at=now() WHERE id=${key}`;
    }
    await db`UPDATE device SET deleted_at=now() WHERE id IN (${device},${peer})`;
    await db`UPDATE link SET deleted_at=now() WHERE id=${link}`;
    await db`UPDATE protocol_config SET deleted_at=now() WHERE id=${protocol}`;
    await db.close();
}
