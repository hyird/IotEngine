import WebSocket from 'ws';
import { apiBase } from '../integration/architecture-fixture';
import { ADMIN_USER_ID, issueAccessToken, until } from '../integration/integration-helpers-fixture';
import { bytes, decode, field, imei, platform } from './session-probe.fixture';

const protocols: Record<string, number> = {
    SL651: 1,
    Modbus: 2,
    S7: 3,
    MC: 4,
    FINS: 5,
    DLT645: 6,
};

export type Reading = number | bigint | string | boolean | null;

export interface TelemetrySample {
    device: string;
    /** 采集标识；相同标识再次上报即重投。 */
    id?: string;
    /** 观测时间，毫秒。 */
    at?: number;
    values: Record<string, Reading | { value: Reading; name?: string; unit?: string }>;
    functionCode?: string;
    raw?: Buffer[];
    /** 按已被替换的配置上报，平台只补历史。 */
    historyOnly?: boolean;
}

export interface TelemetrySource {
    readonly node: string;
    /** 把已有设备改挂到本节点，配置生效后返回。 */
    attach(...devices: string[]): Promise<void>;
    /** 按顺序上报，全部确认（即已提交）后返回各采集标识。 */
    report(samples: TelemetrySample[]): Promise<string[]>;
    /** 断开当前会话；下次上报时重连。 */
    disconnect(): Promise<void>;
    /** 断开节点，设备恢复原链路。 */
    close(): Promise<void>;
}

const zigzag = (value: bigint) => (value << 1n) ^ (value >> 63n);
const float = (tag: number, value: number) => {
    const data = Buffer.alloc(9);
    data[0] = tag * 8 + 1;
    data.writeDoubleLE(value, 1);
    return data;
};

function scalar(value: Exclude<Reading, null>) {
    if (typeof value === 'boolean') return [field(1, 1), field(2, Number(value))];
    if (typeof value === 'string') return [field(1, 5), field(6, value)];
    if (typeof value === 'number' && !Number.isSafeInteger(value))
        return [field(1, 4), float(5, value)];
    const integer = BigInt(value);
    return integer < 0n
        ? [field(1, 2), field(3, zigzag(integer))]
        : [field(1, 3), field(4, integer)];
}

function reading(id: string, input: TelemetrySample['values'][string]) {
    const { value, name, unit } =
        input !== null && typeof input === 'object'
            ? input
            : { value: input, name: undefined, unit: undefined };
    return field(
        9,
        Buffer.concat([
            field(1, id),
            ...(name ? [field(2, name)] : []),
            ...(unit ? [field(3, unit)] : []),
            ...(value === null ? [] : [field(4, Buffer.concat(scalar(value)))]),
        ])
    );
}

/** 建立一个已审批节点并保持会话，经真实 WebSocket 上报。节点自动应用每次下发的配置。 */
export async function openTelemetrySource(
    db: Bun.SQL,
    options: { baseUrl?: string; adminId?: string } = {}
): Promise<TelemetrySource> {
    const base = options.baseUrl ?? apiBase;
    const node = crypto.randomUUID();
    const identity = imei();
    const admin = options.adminId ?? ADMIN_USER_ID;
    const token = await issueAccessToken(db, admin, { username: 'admin' });
    const devices = new Map<string, { protocol: number; link: string; original: string }>();
    const acknowledged = new Set<string>();
    const channel = crypto.randomUUID();
    let current = Buffer.alloc(0);
    let superseded: { digest: Buffer; devices: Set<string> } | undefined;
    let revision = 0;
    let closed = false;
    let connection: { socket: WebSocket; send(tag: number, payload: Buffer): void } | undefined;

    async function connect() {
        const socket = new WebSocket(`${base.replace('http:', 'ws:')}/edge/v1/connect`);
        let epoch = 0n;
        let sequence = 0n;
        const send = (tag: number, payload: Buffer) =>
            socket.send(
                Buffer.concat([
                    field(1, 6),
                    field(2, bytes(crypto.randomUUID())),
                    field(3, bytes(node)),
                    field(4, bytes(platform)),
                    field(5, epoch),
                    field(6, Date.now()),
                    field(8, ++sequence),
                    field(tag, payload),
                ])
            );
        const opened = Promise.withResolvers<void>();
        socket.on('open', () =>
            send(
                20,
                Buffer.concat([
                    field(1, identity),
                    field(2, 'telemetry fixture'),
                    field(3, '0.3.70'),
                    field(23, 1),
                    field(37, 1),
                ])
            )
        );
        socket.on('error', opened.reject);
        socket.on('close', () => {
            opened.reject(new Error('edge telemetry session was refused'));
            if (connection?.socket === socket) connection = undefined;
        });
        socket.on('message', (data: Buffer) => {
            const message = decode(data);
            if (message.has(21)) {
                epoch = message.get(5) as bigint;
                send(
                    26,
                    Buffer.concat([
                        field(7, Buffer.from(Object.values(protocols))),
                        field(9, 1),
                        field(10, 1),
                        field(13, 2),
                    ])
                );
                opened.resolve();
            }
            if (message.has(80)) send(81, message.get(80) as Buffer);
            if (message.has(32)) {
                const commit = decode(message.get(32) as Buffer);
                current = Buffer.from(commit.get(2) as Buffer);
                send(33, Buffer.concat([field(1, commit.get(1) as bigint), field(2, current)]));
            }
            if (message.has(41)) {
                const id = decode(message.get(41) as Buffer).get(1) as Buffer;
                acknowledged.add(id.toString('hex'));
            }
        });
        await opened.promise;
        connection = { socket, send };
        return connection;
    }

    // 下发节点当前配置并等待生效。
    async function synchronize() {
        const response = await fetch(`${base}/v1/edge-nodes/${node}/sync`, {
            method: 'POST',
            headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
            body: '{}',
        });
        if (!response.ok) throw new Error(`edge sync failed: ${await response.text()}`);
        await until(async () => {
            const [row] =
                await db`SELECT status->'config' AS config FROM edge_node WHERE id=${node}`;
            return (
                row.config.state === 'applied' &&
                String(row.config.activeVersion) === String(row.config.desiredVersion)
            );
        }, 'edge configuration was not applied');
    }

    // 用一条透传通道改变节点配置内容，此前的版本即成为旧配置，不触碰被测设备。
    async function supersede() {
        superseded = { digest: current, devices: new Set(devices.keys()) };
        const wire = Buffer.concat([
            field(1, bytes(channel)),
            field(2, `fixture ${++revision}`),
        ]).toString('hex');
        await db`INSERT INTO edge_dtu(node_id,channel_id,config,wire_hex)
            VALUES(${node},${channel},'{}'::jsonb,${wire})
            ON CONFLICT (node_id,channel_id) DO UPDATE SET wire_hex=EXCLUDED.wire_hex`;
        await synchronize();
        return superseded;
    }

    function encode(sample: TelemetrySample, id: string, digest?: Buffer) {
        const target = devices.get(sample.device);
        if (!target) throw new Error(`device ${sample.device} is not attached`);
        return field(
            1,
            Buffer.concat([
                field(1, bytes(id)),
                field(2, bytes(sample.device)),
                field(3, bytes(target.link)),
                field(4, target.protocol),
                ...(sample.functionCode ? [field(5, sample.functionCode)] : []),
                field(8, sample.at ?? Date.now()),
                ...Object.entries(sample.values).map(([point, value]) => reading(point, value)),
                ...(sample.raw ?? []).map((frame) => field(14, frame)),
                ...(digest ? [field(21, digest)] : []),
            ])
        );
    }

    await db`INSERT INTO edge_node(id,platform_id,imei,name,enrollment_status)
        VALUES(${node},${platform},${identity},${`fixture-${node}`},'approved')`;
    await connect();
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_node WHERE id=${node}
                    AND capability->>'dtu'='true' AND capability->>'derivedPoints'='true'`
            ).length === 1,
        'edge capability was not projected'
    );

    return {
        node,
        async attach(...ids) {
            for (const device of ids) {
                const [row] = await db`SELECT d.link_id,l.protocol FROM device d
                    JOIN link l ON l.id=d.link_id WHERE d.id=${device}`;
                const protocol = protocols[row.protocol];
                if (!protocol) throw new Error(`edge nodes cannot report ${row.protocol}`);
                const link = crypto.randomUUID();
                const endpoint = {
                    transport: 'tcp',
                    interface: 'lo',
                    mode: 'TCP Client',
                    ip: '127.0.0.1',
                    port: 40000 + devices.size,
                };
                await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,edge_node_id,created_by)
                    VALUES(${link},${link},${row.protocol},${endpoint}::jsonb,'enabled','edge',${node},${admin})`;
                await db`UPDATE device SET link_id=${link},updated_at=now() WHERE id=${device}`;
                devices.set(device, { protocol, link, original: row.link_id });
            }
            await synchronize();
        },
        async report(samples) {
            const records: { key: string; wire: Buffer }[] = [];
            const ids: string[] = [];
            for (const sample of samples) {
                let digest: Buffer | undefined;
                if (sample.historyOnly) {
                    if (!superseded?.devices.has(sample.device)) superseded = await supersede();
                    digest = superseded.digest;
                }
                const id = sample.id ?? crypto.randomUUID();
                ids.push(id);
                records.push({
                    key: bytes(id).toString('hex'),
                    wire: encode(sample, id, digest),
                });
            }
            for (const { key } of records) acknowledged.delete(key);
            const deadline = Date.now() + 30000;
            // 与真实节点一致：未确认的记录按原标识重传，断线后重连再传。
            for (;;) {
                const pending = records.filter(({ key }) => !acknowledged.has(key));
                if (!pending.length) return ids;
                if (Date.now() > deadline)
                    throw new Error(`${pending.length} telemetry records were not acknowledged`);
                const { send } = connection ?? (await connect());
                for (const { wire } of pending) send(40, wire);
                const retryAt = Date.now() + 1200;
                while (
                    connection &&
                    Date.now() < retryAt &&
                    pending.some(({ key }) => !acknowledged.has(key))
                )
                    await Bun.sleep(2);
                if (!connection) await Bun.sleep(100);
            }
        },
        async disconnect() {
            const socket = connection?.socket;
            if (!socket) return;
            const done = new Promise((resolve) => socket.once('close', resolve));
            socket.close();
            await done;
        },
        async close() {
            if (closed) return;
            closed = true;
            connection?.socket.close();
            for (const [device, { link, original }] of devices)
                await db`UPDATE device SET link_id=${original} WHERE id=${device} AND link_id=${link}`.catch(
                    () => undefined
                );
            await db`DELETE FROM link WHERE edge_node_id=${node}`.catch(() => undefined);
            await db`DELETE FROM edge_node WHERE id=${node}`.catch(() => undefined);
        },
    };
}
