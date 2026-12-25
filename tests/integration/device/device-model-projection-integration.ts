import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import net from 'node:net';
import { historyFrames } from '../../fixtures/database/telemetry_frame.fixture';
import { apiBase, databaseUrl, redisUrl } from '../../fixtures/integration/architecture-fixture';
import {
    ADMIN_USER_ID,
    issueAccessToken,
    until,
} from '../../fixtures/integration/integration-helpers-fixture';
import {
    openSnapshotSubscription,
    type SnapshotSubscription,
} from '../../fixtures/live/sse-fixture';

// Run through the disposable CTest fixture, just like industrial-edge-integration.
// Local TCP peers and a captured edge WebSocket exercise the real HTTP model
// service, SQL loader, public point catalog and Collector without physical firmware.
const db = new Bun.SQL(databaseUrl);
const redis = new Bun.RedisClient(redisUrl);
const admin = ADMIN_USER_ID;
const platform = '00000000-0000-7000-8000-000000000001';
const tag = `dm-${crypto.randomUUID()}`;
const node = crypto.randomUUID();
const protocols = ['SL651', 'Modbus', 'S7', 'MC', 'FINS', 'DLT645', 'MQTT'] as const;
type Protocol = (typeof protocols)[number];
type Json = Record<string, any>;
type Wire = Map<number, bigint | Buffer>;
const protocolNumber: Partial<Record<Protocol, number>> = {
    SL651: 1,
    Modbus: 2,
    S7: 3,
    MC: 4,
    FINS: 5,
    DLT645: 6,
};
const token = await issueAccessToken(db, admin, { username: 'admin' });
const bytes = (id: string) => Buffer.from(id.replaceAll('-', ''), 'hex');
const sha = (value: Buffer) => createHash('sha256').update(value).digest();
const text = (value: Wire, key: number) => (value.get(key) as Buffer | undefined)?.toString() ?? '';
const number = (value: Wire, key: number) => Number(value.get(key) ?? 0n);
const signed = (value: Wire, key: number) =>
    Number(BigInt.asIntN(32, (value.get(key) as bigint | undefined) ?? 0n));

async function http(method: string, path: string, body?: unknown) {
    const response = await fetch(apiBase + path, {
        method,
        headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(15000),
    });
    const reply = await response.text();
    assert.equal(response.status, 200, `${method} ${path}: ${reply}`);
    const result = JSON.parse(reply);
    assert.equal(result.code, 0, reply);
    return result.data;
}
function integer(input: number | bigint) {
    let value = BigInt(input);
    const result: number[] = [];
    do {
        let byte = Number(value & 127n);
        value >>= 7n;
        if (value) byte |= 128;
        result.push(byte);
    } while (value);
    return Buffer.from(result);
}
function field(tag: number, value: number | bigint | string | Buffer): Buffer {
    if (typeof value === 'number' || typeof value === 'bigint')
        return Buffer.concat([integer(tag * 8), integer(value)]);
    const buffer = typeof value === 'string' ? Buffer.from(value) : value;
    return Buffer.concat([integer(tag * 8 + 2), integer(buffer.length), buffer]);
}
// Keep exact encoded field spans as well as decoded values, so hash verification
// does not rely on a second protobuf implementation or JSON reserialization.
function fields(buffer: Buffer) {
    let offset = 0;
    const result: { tag: number; value: bigint | Buffer; raw: Buffer }[] = [];
    const read = () => {
        let value = 0n;
        for (let shift = 0n; shift < 70n; shift += 7n) {
            const byte = buffer[offset++];
            assert(byte !== undefined, 'truncated protobuf varint');
            value |= BigInt(byte & 127) << shift;
            if (!(byte & 128)) return value;
        }
        throw Error('oversized protobuf varint');
    };
    while (offset < buffer.length) {
        const start = offset,
            key = Number(read()),
            tag = key >> 3,
            wire = key & 7;
        let value: bigint | Buffer;
        if (wire === 0) value = read();
        else {
            assert([1, 2, 5].includes(wire), `unsupported protobuf wire ${wire}`);
            const length = wire === 2 ? Number(read()) : wire === 1 ? 8 : 4;
            assert(offset + length <= buffer.length, 'truncated protobuf field');
            value = buffer.subarray(offset, offset + length);
            offset += length;
        }
        result.push({ tag, value, raw: buffer.subarray(start, offset) });
    }
    return result;
}
const decode = (buffer: Buffer): Wire =>
    new Map(fields(buffer).map(({ tag, value }) => [tag, value]));
const without = (buffer: Buffer, tags: number[]) =>
    Buffer.concat(
        fields(buffer)
            .filter((value) => !tags.includes(value.tag))
            .map((value) => value.raw)
    );
function imei() {
    const prefix = `99${String(Math.floor(Math.random() * 1e12)).padStart(12, '0')}`;
    let sum = 0;
    for (let i = 0; i < 14; ++i) {
        let digit = Number(prefix[i]) * (i % 2 ? 2 : 1);
        if (digit > 9) digit -= 9;
        sum += digit;
    }
    return prefix + String((10 - (sum % 10)) % 10);
}
const identity = imei();
interface Fixture {
    protocol: Protocol;
    explicit: boolean;
    model: string;
    config: Json;
    validConfig: Json;
    collector: string;
    collectorLink: string;
    edge?: string;
    edgeLink?: string;
    target: string;
}
const fixtures: Fixture[] = [];
const modelIds: string[] = [];
const links: { id: string; execution: 'collector' | 'edge' }[] = [];
const deviceIds: string[] = [];
interface CollectorPeer {
    port: number;
    readonly disconnected: boolean;
    stop(): void;
    verify(): Promise<void>;
}
const peers = new Map<Fixture, CollectorPeer>();
let socket: WebSocket | undefined;
let stream: SnapshotSubscription | undefined;
let publicKey: { id: string; accessKey: string } | undefined;
let socketFailure: Error | undefined;
let epoch = 0n,
    sequence = 1n;
const envelope = (tag: number, payload: Buffer) =>
    Buffer.concat([
        field(1, 6),
        field(2, bytes(crypto.randomUUID())),
        field(3, bytes(node)),
        field(4, bytes(platform)),
        field(5, epoch),
        field(6, Date.now()),
        field(8, sequence++),
        field(tag, payload),
    ]);
interface Snapshot {
    revision: bigint;
    begin?: Buffer;
    items: Buffer[];
    commit?: Buffer;
}
let snapshots = new Map<string, Snapshot>();
const edgeCommands = new Map<string, Buffer>();

function configuration(protocol: Protocol, explicit: boolean) {
    // IDs and addresses both descend while source array order remains intact.
    const ids = Array.from({ length: 3 }, () => crypto.randomUUID())
        .sort()
        .reverse();
    const points = ids.slice(0, 2).map((id, index) => ({
        id,
        name: `${protocol} ${index} "quote", ] \\ slash`,
        unit: 'V',
    }));
    const common = explicit
        ? {
              readInterval: 17,
              commandFastReadDuration: 23,
              commandFastReadInterval: 2,
              storagePolicy: 'report',
              storageIntervalSeconds: 45,
          }
        : { storagePolicy: 'report' };
    let config: Json;
    switch (protocol) {
        case 'Modbus':
            config = {
                ...common,
                ...(explicit
                    ? { byteOrder: 'LITTLE_ENDIAN', packet: { mergeGap: '7', maxQuantity: '99' } }
                    : {}),
                registers: points.map((point, index) => ({
                    ...point,
                    registerType: 'HOLDING_REGISTER',
                    dataType: 'UINT16',
                    address: index ? '3' : '100',
                    ...(explicit
                        ? {
                              dataType: 'UINT32',
                              quantity: '2',
                              decimals: 3,
                              writable: true,
                              ...(index ? {} : { byteOrder: 'BIG_ENDIAN' }),
                          }
                        : {}),
                })),
            };
            break;
        case 'S7':
            config = {
                ...common,
                plcModel: 'S7-1200',
                connection: explicit
                    ? {
                          mode: 'TSAP',
                          connectionType: 'OP',
                          rack: '2',
                          slot: '3',
                          localTSAP: '0200',
                          remoteTSAP: '0203',
                      }
                    : {},
                areas: points.map((point, index) => ({
                    ...point,
                    area: 'DB',
                    dbNumber: '1',
                    start: index ? '2' : '100',
                    ...(explicit
                        ? { size: '2', dataType: 'UINT16', decimals: 3, writable: true }
                        : {}),
                })),
            };
            break;
        case 'MC':
        case 'FINS':
            config = {
                ...common,
                connection: explicit
                    ? protocol === 'MC'
                        ? {
                              frame: '4E',
                              network: '2',
                              station: '3',
                              moduleIo: '1000',
                              multidrop: '4',
                              monitoringTimer: '32',
                          }
                        : {
                              sourceNetwork: '1',
                              sourceNode: '10',
                              sourceUnit: '2',
                              destinationNetwork: '3',
                              destinationNode: '20',
                              destinationUnit: '4',
                          }
                    : {},
                points: points.map((point, index) => ({
                    ...point,
                    area: 'D',
                    address: index ? '3' : '100',
                    ...(explicit
                        ? {
                              dataType: 'UINT32',
                              bit: 0,
                              byteOrder: protocol === 'MC' ? 'BIG_ENDIAN' : 'LITTLE_ENDIAN',
                              decimals: 3,
                              writable: true,
                          }
                        : {}),
                })),
            };
            break;
        case 'DLT645':
            config = {
                ...common,
                connection: explicit
                    ? {
                          version: '1997',
                          wakeupBytes: '2',
                          writePassword: '00123456',
                          operatorCode: '00000001',
                      }
                    : {},
                points: points.map((point, index) => ({
                    ...point,
                    identifier: explicit
                        ? index
                            ? '9011'
                            : '9010'
                        : index
                          ? '00010000'
                          : '00020000',
                    ...(explicit
                        ? {
                              dataType: 'BCD',
                              length: index ? '6' : '1',
                              digits: index ? '3' : '0',
                              decimals: 3,
                              writable: true,
                          }
                        : {}),
                })),
            };
            break;
        case 'SL651': {
            const elements = points.map((point, index) => ({
                ...point,
                ...(index ? { id: ids[2] } : {}),
                position: explicit ? (index ? 8 : 12) : index ? '3912' : '3812',
                encode: 'BCD',
                length: 2,
                digits: 2,
                ...(explicit ? { positionMode: 'OFFSET' } : {}),
            }));
            config = {
                ...common,
                ...(explicit ? { responseMode: 'M3' } : {}),
                funcs: [
                    {
                        funcCode: '38',
                        name: 'control',
                        dir: 'DOWN',
                        elements,
                        responseElements: [{ ...elements[0], name: 'response to control' }],
                    },
                    {
                        funcCode: '32',
                        name: 'report',
                        dir: 'UP',
                        elements: [{ ...elements[1], id: ids[2], name: 'report only' }],
                    },
                    {
                        funcCode: '35',
                        name: 'additional report',
                        dir: 'UP',
                        elements: [{ ...elements[1], name: 'report only' }],
                    },
                    {
                        funcCode: '39',
                        name: 'later control with identical IDs',
                        dir: 'DOWN',
                        elements: structuredClone(elements),
                    },
                ],
            };
            break;
        }
        case 'MQTT':
            config = {
                ...common,
                topic: `${tag}/telemetry`,
                payloadFormat: 'json',
                identitySource: 'payload',
                deviceCodeField: '/code',
                identityProperty: 'serial',
                parameters: [{ name: 'serial', dataType: 'STRING' }],
                ...(explicit
                    ? { qos: 1, recordsPath: '/records', timeField: '/time', timeFormat: 'unix_ms' }
                    : {}),
                points: points.map((point, index) => ({
                    ...point,
                    field: `/values/${index ? 'first' : 'last'}`,
                    dataType: 'DOUBLE',
                    ...(explicit ? { writable: false } : {}),
                })),
            };
            break;
    }
    // HTTP deliberately requires some fields which historical SQL configurations
    // may omit. Create through HTTP with valid input, then seed that legacy shape
    // through SQL. GET must retain it, rather than silently materialize defaults.
    const valid = structuredClone(config);
    // The HTTP contract accepts numeric strings only for its documented subset;
    // legacy SQL shapes below deliberately retain strings for loader regression.
    const numericKeys: Record<string, true> = {
        address: true,
        quantity: true,
        dbNumber: true,
        start: true,
        startBit: true,
        size: true,
        rack: true,
        slot: true,
        network: true,
        station: true,
        moduleIo: true,
        multidrop: true,
        monitoringTimer: true,
        sourceNetwork: true,
        sourceNode: true,
        sourceUnit: true,
        destinationNetwork: true,
        destinationNode: true,
        destinationUnit: true,
        wakeupBytes: true,
        length: true,
        digits: true,
    };
    const numericInput = (value: Json) => {
        for (const [key, item] of Object.entries(value)) {
            if (numericKeys[key] && typeof item === 'string') value[key] = Number(item);
            else if (Array.isArray(item)) for (const child of item) numericInput(child);
            else if (item && typeof item === 'object') numericInput(item);
        }
    };
    numericInput(valid);
    if (protocol === 'Modbus') {
        valid.byteOrder ??= 'BIG_ENDIAN';
        for (const point of valid.registers) {
            point.dataType ??= 'UINT16';
            point.quantity ??= 1;
        }
    } else if (protocol === 'S7') {
        for (const point of valid.areas) point.size ??= 1;
    } else if (['MC', 'FINS', 'DLT645'].includes(protocol)) {
        for (const point of valid.points) {
            point.dataType ??= protocol === 'DLT645' ? 'BCD' : 'UINT16';
            if (protocol === 'DLT645') point.length ??= 4;
        }
    } else if (protocol === 'SL651') valid.responseMode ??= 'M1';
    return { config, valid };
}
function elements(
    fixture: Fixture
): { point: Json; functionCode?: string; direction?: string; response: boolean }[] {
    const { protocol, config } = fixture;
    if (protocol === 'SL651')
        return config.funcs.flatMap((fn: Json) => [
            ...fn.elements.map((point: Json) => ({
                point,
                functionCode: fn.funcCode,
                direction: fn.dir,
                response: false,
            })),
            ...(fn.responseElements ?? []).map((point: Json) => ({
                point,
                functionCode: fn.funcCode,
                direction: fn.dir,
                response: true,
            })),
        ]);
    return config[protocol === 'Modbus' ? 'registers' : protocol === 'S7' ? 'areas' : 'points'].map(
        (point: Json) => ({ point, response: false })
    );
}

// Give each target its own port. Capture the actual handshake or read instead of
// assuming that an entry in a configuration directory reached the right session.
function collectorPeer(
    protocol: Exclude<Protocol, 'SL651'>,
    explicit: boolean,
    config: Json
): CollectorPeer {
    const size = {
        Modbus: explicit ? 8 : 12,
        S7: 22,
        MC: explicit ? 25 : 21,
        FINS: 20,
        DLT645: explicit ? 16 : 20,
        MQTT: 7,
    }[protocol];
    let first: Buffer | undefined;
    let connections = 0;
    const server = Bun.listen<{ buffer: Buffer }>({
        hostname: '127.0.0.1',
        port: 0,
        socket: {
            open(socket) {
                ++connections;
                socket.data = { buffer: Buffer.alloc(0) };
            },
            close() {
                --connections;
            },
            data(socket, data) {
                const frame = Buffer.concat([socket.data.buffer, data]);
                socket.data.buffer = frame;
                // These fixture MQTT packets have a one-byte Remaining Length.
                if (protocol === 'MQTT') {
                    if (frame.length < 2 || frame.length < frame[1] + 2) return;
                    if (frame[0] === 0x10) {
                        socket.data.buffer = Buffer.alloc(0);
                        socket.write(Buffer.from([0x20, 2, 0, 0]));
                        return;
                    }
                }
                if (frame.length < size) return;
                first ??= frame;
                if (protocol !== 'Modbus') {
                    socket.end();
                    return;
                }
                // Keep both TCP and RTU routes live. Register N returns N, so a
                // new read range can be distinguished from a cached observation.
                const offset = explicit ? 0 : 6;
                const start = frame.readUInt16BE(offset + 2);
                const count = frame.readUInt16BE(offset + 4);
                assert(count > 0 && count <= 125);
                const reply = Buffer.alloc(offset + 3 + count * 2 + (explicit ? 2 : 0));
                frame.copy(reply, 0, 0, offset + 2);
                reply[offset + 2] = count * 2;
                for (let i = 0; i < count; ++i) reply.writeUInt16BE(start + i, offset + 3 + i * 2);
                if (explicit) reply.writeUInt16LE(crc16(reply.subarray(0, -2)), reply.length - 2);
                else reply.writeUInt16BE(3 + count * 2, 4);
                socket.data.buffer = Buffer.alloc(0);
                socket.write(reply);
            },
        },
    });
    return {
        port: server.port,
        get disconnected() {
            return connections === 0;
        },
        stop: () => server.stop(true),
        async verify() {
            await until(() => !!first, `${protocol} (${explicit}): no Collector request`);
            const frame = first;
            assert(frame);
            switch (protocol) {
                case 'Modbus':
                    // The default gap merges registers 3..100; gap 7 must split them.
                    assert.deepEqual(
                        frame.subarray(explicit ? 0 : 6, explicit ? 6 : 12),
                        Buffer.from(explicit ? [7, 3, 0, 3, 0, 2] : [1, 3, 0, 3, 0, 98])
                    );
                    break;
                case 'S7':
                    assert.equal(frame.readUInt16BE(16), explicit ? 0x0200 : 0x0100);
                    assert.equal(frame.readUInt16BE(20), explicit ? 0x0203 : 0x0101);
                    break;
                case 'MC': {
                    assert.equal(frame[0], explicit ? 0x54 : 0x50);
                    const offset = explicit ? 6 : 2;
                    assert.equal(frame[offset + 1], explicit ? 3 : 255);
                    assert.equal(frame.readUInt16LE(offset + 2), explicit ? 1000 : 1023);
                    assert.equal(frame.readUInt16LE(offset + 7), explicit ? 32 : 16);
                    break;
                }
                case 'FINS':
                    assert.equal(frame.toString('ascii', 0, 4), 'FINS');
                    assert.equal(frame.readUInt32BE(16), explicit ? 10 : 0);
                    break;
                case 'DLT645': {
                    const wakeup = explicit ? 2 : 4;
                    assert.deepEqual(frame.subarray(0, wakeup), Buffer.alloc(wakeup, 0xfe));
                    assert.equal(frame[wakeup], 0x68);
                    assert.equal(frame[wakeup + 1], explicit ? 2 : 1);
                    assert.equal(frame[wakeup + 8], explicit ? 0x01 : 0x11);
                    assert.equal(frame[wakeup + 9], explicit ? 2 : 4);
                    break;
                }
                case 'MQTT':
                    assert.equal(frame[0], 0x82);
                    assert.equal(
                        frame.toString('utf8', 6, 6 + frame.readUInt16BE(4)),
                        config.topic
                    );
                    assert.equal(frame.at(-1), config.qos ?? 1);
                    break;
            }
        },
    };
}

async function assertCollector(defaultsEnabled: boolean, quarantined?: Fixture) {
    for (const fixture of fixtures) {
        if (fixture.protocol === 'Modbus') {
            const enabled = fixture.explicit || defaultsEnabled;
            await until(
                async () => {
                    const device = await http('GET', `/v1/devices/${fixture.collector}`);
                    return device.connected === enabled;
                },
                `Modbus ${fixture.collector} route did not become ${enabled ? 'connected' : 'disconnected'}`
            );
        }
        const expectedPoints = new Map<string, Json>();
        for (const element of elements(fixture)) {
            if (
                (fixture.protocol === 'SL651' &&
                    (element.direction !== 'UP' || element.response)) ||
                element.point.encode === 'JPEG'
            )
                continue;
            expectedPoints.set(element.point.id, element.point);
        }
        // A disabled device keeps its public catalog, but an invalid SL651
        // function must not expose a partial set of points.
        if (fixture === quarantined) expectedPoints.clear();
        const expected = [...expectedPoints.values()].map((point) => [
            point.id,
            point.name,
            point.unit,
        ]);
        const key = publicKey;
        assert(key);
        await until(async () => {
            const response = await fetch(
                `${apiBase}/open-api/device/realtime?deviceId=${fixture.collector}`,
                {
                    headers: { 'X-Access-Key': key.accessKey, Accept: 'application/json' },
                    signal: AbortSignal.timeout(15000),
                }
            );
            const body = await response.json();
            if (response.status === 404) return false;
            assert.equal(response.status, 200, JSON.stringify(body));
            assert.equal(body.code, 0, JSON.stringify(body));
            assert.equal(body.data.device.id, fixture.collector);
            const points = body.data.points;
            if (
                points.length !== expected.length ||
                !points.every(
                    (point: Json, index: number) =>
                        point.id === expected[index][0] &&
                        point.name === expected[index][1] &&
                        point.unit === expected[index][2]
                )
            )
                return false;
            return (
                fixture.protocol !== 'Modbus' ||
                fixture.explicit ||
                !defaultsEnabled ||
                fixture.config.registers.every(
                    (register: Json) =>
                        Number(points.find((point: Json) => point.id === register.id)?.value) ===
                        Number(register.address)
                )
            );
        }, `${fixture.protocol}: uplink catalog, original ID order, metadata or register readings did not match`);
    }
}

async function connect() {
    epoch = 0n;
    sequence = 1n;
    socketFailure = undefined;
    socket = new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');
    socket.binaryType = 'arraybuffer';
    await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(Error('edge Hello timeout')), 10000);
        socket!.onopen = () =>
            socket!.send(
                envelope(
                    20,
                    Buffer.concat([
                        field(1, identity),
                        field(2, 'projection-fixture'),
                        field(3, '0.3.70'),
                        field(23, 1),
                        field(37, 1),
                    ])
                )
            );
        socket!.onerror = () => {
            socketFailure = Error('edge WebSocket error');
            clearTimeout(timer);
            reject(socketFailure);
        };
        socket!.onclose = () => {
            socketFailure = Error('edge WebSocket closed unexpectedly');
            clearTimeout(timer);
            reject(socketFailure);
        };
        socket!.onmessage = (event) => {
            try {
                const message = decode(Buffer.from(event.data as ArrayBuffer));
                if (message.has(21)) {
                    epoch = message.get(5) as bigint;
                    clearTimeout(timer);
                    socket!.send(envelope(26, field(7, Buffer.from([1, 2, 3, 4, 5, 6]))));
                    resolve();
                }
                if (message.has(80)) socket!.send(envelope(81, message.get(80) as Buffer));
                if (message.has(50)) {
                    const command = message.get(50) as Buffer;
                    edgeCommands.set((decode(command).get(1) as Buffer).toString('hex'), command);
                }
                for (const tag of [30, 31, 32]) {
                    if (!message.has(tag)) continue;
                    const payload = message.get(tag) as Buffer,
                        revision = decode(payload).get(1) as bigint;
                    const snapshot = snapshots.get(String(revision)) ?? { revision, items: [] };
                    if (tag === 30) {
                        snapshot.begin = payload;
                        snapshot.items = [];
                        snapshot.commit = undefined;
                    }
                    if (tag === 31) snapshot.items.push(payload);
                    if (tag === 32) snapshot.commit = payload;
                    snapshots.set(String(revision), snapshot);
                }
            } catch (error) {
                socketFailure = error as Error;
                clearTimeout(timer);
                reject(error);
            }
        };
    });
    await until(
        async () =>
            (
                await db`SELECT 1 FROM edge_node WHERE id=${node} AND capability->'protocols' ? 'DLT645'`
            ).length > 0,
        'edge capabilities were not persisted'
    );
}
async function disconnect() {
    const current = socket;
    socket = undefined;
    if (!current || current.readyState === WebSocket.CLOSED) return;
    current.onclose = null;
    await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(() => reject(Error('edge close timeout')), 5000);
        current.addEventListener(
            'close',
            () => {
                clearTimeout(timer);
                resolve();
            },
            { once: true }
        );
        current.close();
    });
    await until(
        async () => Number(await redis.send('EXISTS', [`iot:edge:session:${node}`])) === 0,
        'edge session lease survived disconnect'
    );
}
async function captured(revision: bigint) {
    await until(async () => {
        if (socketFailure) throw socketFailure;
        const snapshot = snapshots.get(String(revision));
        return (
            !!snapshot?.begin &&
            !!snapshot.commit &&
            snapshot.items.length === number(decode(snapshot.begin), 2)
        );
    }, `edge snapshot ${revision} was not delivered in full`);
    const snapshot = snapshots.get(String(revision))!;
    const begin = decode(snapshot.begin!),
        commit = decode(snapshot.commit!);
    const digests = snapshot.items.map((wire, index) => {
        const item = decode(wire);
        assert.equal(item.get(1), revision);
        assert.equal(number(item, 2), index);
        assert.deepEqual(
            item.get(4),
            sha(without(wire, [4])),
            `item ${index} SHA must cover exact protobuf bytes including revision`
        );
        assert(
            fields(wire).every((value) =>
                [1, 2, 3, 4, 10, 11, 12, 13, 14, 15, 16, 17].includes(value.tag)
            ),
            'new ConfigItem wire tag appeared'
        );
        return item.get(4) as Buffer;
    });
    assert.deepEqual(begin.get(3), sha(Buffer.concat(digests)));
    assert.deepEqual(commit.get(2), begin.get(3));
    assert.equal(commit.get(1), revision);
    const [saved] =
        await db`SELECT sha256,item_count FROM edge_config_revision WHERE node_id=${node} AND revision=${String(revision)}::bigint`;
    assert(saved);
    assert.equal(saved.sha256, (begin.get(3) as Buffer).toString('hex'));
    assert.equal(Number(saved.item_count), snapshot.items.length);
    return snapshot;
}
async function sync() {
    await http('POST', `/v1/edge-nodes/${node}/sync`);
    const [row] =
        await db`SELECT status->'config'->>'desiredVersion' AS revision FROM edge_node WHERE id=${node}`;
    return captured(BigInt(row.revision));
}
function payloads(snapshot: Snapshot, tag: number, device?: string) {
    return snapshot.items.flatMap((wire) => {
        const item = decode(wire);
        if (!item.has(tag)) return [];
        const value = decode(item.get(tag) as Buffer);
        return !device || (value.get(1) as Buffer)?.equals(bytes(device)) ? [value] : [];
    });
}
function assertEdge(
    snapshot: Snapshot,
    enabled: (fixture: Fixture) => boolean,
    linkEnabled = true
) {
    const edgeFixtures = fixtures
        .filter((fixture) => fixture.edge)
        .sort((a, b) => a.edgeLink!.localeCompare(b.edgeLink!) || a.edge!.localeCompare(b.edge!));
    assert.deepEqual(
        payloads(snapshot, 11).map((value) => (value.get(1) as Buffer).toString('hex')),
        edgeFixtures.map((fixture) => bytes(fixture.edge!).toString('hex')),
        'edge device order must follow shared SQL ordering'
    );
    assert.equal(payloads(snapshot, 11).length, 12, 'MQTT must remain Collector-only');
    for (const fixture of edgeFixtures) {
        const [device] = payloads(snapshot, 11, fixture.edge),
            [link] = payloads(snapshot, 10, fixture.edgeLink);
        assert(device);
        assert(link);
        assert.equal(number(device, 5), protocolNumber[fixture.protocol]);
        assert.deepEqual(device.get(2), bytes(fixture.edgeLink!));
        assert.equal(
            number(device, 24),
            Number(enabled(fixture)),
            `${fixture.protocol}: disabled device was omitted or left enabled`
        );
        assert.equal(number(link, 9), Number(linkEnabled || fixture.explicit));
        assert.equal(text(link, 10), 'lo');
        assert.equal(number(link, 5), protocolNumber[fixture.protocol]);
        assert.equal(number(device, 7), 0, 'legacy io_interval_ms must stay zero');
        assert.equal(text(device, 6), fixture.explicit ? '+00:00' : '+08:00');
        assert.equal(number(device, 9), fixture.explicit ? 123 : 300);
        assert.equal(
            (device.get(22) as Buffer | undefined)?.length ?? 0,
            0,
            'ineligible TCP Client/SL651 links must not export server-only heartbeat packets'
        );
        assert.equal(number(device, 8), fixture.config.readInterval ?? 300);
        assert.equal(number(device, 20), fixture.config.commandFastReadDuration ?? 60);
        assert.equal(number(device, 21), fixture.config.commandFastReadInterval ?? 1);
        assert.equal(device.has(23), false, 'reserved registration_payload field was resurrected');
        const elementTag =
            fixture.protocol === 'SL651'
                ? 15
                : fixture.protocol === 'Modbus'
                  ? 12
                  : fixture.protocol === 'S7'
                    ? 13
                    : 17;
        const values = payloads(snapshot, elementTag, fixture.edge),
            expected = elements(fixture);
        assert.deepEqual(
            values.map((value) => text(value, fixture.protocol === 'SL651' ? 3 : 2)),
            expected.map((value) => value.point.id),
            `${fixture.protocol}: wire reordered elements`
        );
        values.forEach((value, index) => {
            const element = expected[index],
                point = element.point;
            assert.equal(text(value, fixture.protocol === 'SL651' ? 4 : 3), point.name);
            if (fixture.protocol === 'SL651') {
                assert.equal(text(value, 2), element.functionCode);
                assert.equal(number(value, 10), Number(element.response));
                assert.equal(
                    number(value, 11),
                    Number(element.direction === 'DOWN' && !element.response)
                );
                assert.equal(text(value, 6), point.encode);
                assert.equal(number(value, 7), point.length);
                assert.equal(number(value, 8), point.digits);
                assert.deepEqual(
                    value.get(9) ?? Buffer.alloc(0),
                    Buffer.from(point.positionMode === 'OFFSET' ? '' : point.position, 'hex')
                );
                assert.equal(number(value, 12), Number(point.positionMode === 'OFFSET'));
                assert.equal(
                    number(value, 13),
                    point.positionMode === 'OFFSET' ? point.position : 0
                );
            } else {
                const modbus = fixture.protocol === 'Modbus',
                    s7 = fixture.protocol === 'S7';
                assert.equal(
                    text(value, s7 ? 10 : modbus ? 6 : 5),
                    point.dataType ??
                        (s7 ? 'UINT8' : fixture.protocol === 'DLT645' ? 'BCD' : 'UINT16')
                );
                assert.equal(signed(value, s7 ? 12 : 11), point.decimals ?? -1);
                assert.equal(number(value, s7 ? 13 : modbus ? 12 : 15), Number(!!point.writable));
                assert.equal(
                    (value.get(s7 ? 11 : 10) as Buffer).readDoubleLE(),
                    1,
                    'wire scale compatibility must remain 1'
                );
                if (!s7)
                    assert.equal(
                        text(value, modbus ? 7 : 9),
                        point.byteOrder ??
                            (fixture.protocol === 'MC'
                                ? 'LITTLE_ENDIAN'
                                : (fixture.config.byteOrder ?? 'BIG_ENDIAN'))
                    );
                if (modbus) {
                    assert.equal(number(value, 8), Number(point.address));
                    assert.equal(number(value, 9), Number(point.quantity ?? 1));
                } else if (s7) {
                    assert.equal(number(value, 7), Number(point.start));
                    assert.equal(number(value, 9), Number(point.size ?? 1));
                } else if (fixture.protocol === 'DLT645') {
                    assert.equal(text(value, 12), point.identifier);
                    assert.equal(number(value, 13), Number(point.length ?? 4));
                    assert.equal(number(value, 14), Number(point.digits ?? 2));
                } else assert.equal(number(value, 7), Number(point.address));
            }
        });
        if (fixture.protocol === 'Modbus') {
            assert.equal(number(device, 12), Number(fixture.config.packet?.mergeGap ?? 100));
            assert.equal(number(device, 13), Number(fixture.config.packet?.maxQuantity ?? 125));
        }
        if (fixture.protocol === 'S7') {
            assert.equal(text(device, 18), fixture.config.connection.localTSAP ?? '0100');
            assert.equal(text(device, 19), fixture.config.connection.remoteTSAP ?? '0101');
        }
        if (fixture.protocol === 'SL651') {
            assert.equal(
                number(device, 25),
                Number((fixture.config.responseMode ?? 'M1').slice(1))
            );
            assert.deepEqual(
                payloads(snapshot, 14, fixture.edge).map((value) => [
                    text(value, 2),
                    text(value, 4),
                ]),
                fixture.config.funcs.map((fn: Json) => [fn.funcCode, fn.dir])
            );
        }
        if (['MC', 'FINS', 'DLT645'].includes(fixture.protocol)) {
            const connection = decode(device.get(27) as Buffer),
                source = fixture.config.connection;
            if (fixture.protocol === 'MC') {
                assert.equal(number(connection, 1), Number(source.frame === '4E'));
                assert.equal(number(connection, 2), Number(source.network ?? 0));
                assert.equal(number(connection, 3), Number(source.station ?? 255));
                assert.equal(number(connection, 4), Number(source.moduleIo ?? 1023));
            }
            if (fixture.protocol === 'FINS') {
                assert.equal(number(connection, 8), Number(source.sourceNode ?? 0));
                assert.equal(number(connection, 11), Number(source.destinationNode ?? 0));
            }
            if (fixture.protocol === 'DLT645') {
                assert.equal(number(connection, 13), Number(source.version ?? 2007));
                assert.equal(number(connection, 14), Number(source.wakeupBytes ?? 4));
                if (source.writePassword)
                    assert.deepEqual(connection.get(15), Buffer.from(source.writePassword, 'hex'));
            }
        }
    }
}
async function assertHttp() {
    for (const fixture of fixtures) {
        const device = await http('GET', `/v1/devices/${fixture.collector}`);
        assert.equal(device.link_id, fixture.collectorLink);
        assert.equal(device.protocol_config_id, fixture.model);
        assert.equal(device.link_protocol, fixture.protocol);
        if (fixture.protocol !== 'SL651') assert.equal(device.target_id, fixture.target);
        assert.equal(device.online_timeout, fixture.explicit ? 123 : 300);
        assert.equal(device.timezone, fixture.explicit ? '+00:00' : '+08:00');
        assert.equal(device.read_interval, fixture.config.readInterval);
        assert.equal(device.storage_policy, fixture.config.storagePolicy);
        const dto = await http('GET', `/v1/protocols/${fixture.model}`);
        assert.equal(dto.protocol, fixture.protocol);
        assert.deepEqual(
            dto.config,
            fixture.config,
            'HTTP injected runtime defaults into the saved DTO'
        );
        assert.deepEqual(
            (await db`SELECT config FROM protocol_config WHERE id=${fixture.model}`)[0].config,
            fixture.config
        );
    }
}
// Apply only actual SSE payloads, never fetch business state periodically.
const realtime = new Map<string, Json>();
async function receiveRealtime(reached: () => boolean) {
    const deadline = Date.now() + 25000;
    while (!reached()) {
        assert(Date.now() < deadline, 'SSE did not expose affected model configuration');
        const event = await stream!.next(Math.max(1, deadline - Date.now()));
        assert.notEqual(event.event, 'error', event.data);
        if (event.event !== 'realtime') continue;
        const payload = JSON.parse(event.data);
        assert.equal(payload.code, 0, event.data);
        if (payload.delta) {
            for (const id of payload.delta.remove) realtime.delete(id);
            for (const row of payload.delta.upsert) realtime.set(row.id, row);
        } else {
            realtime.clear();
            for (const row of payload.data.list) realtime.set(row.id, row);
        }
    }
}
function crc16(frame: Buffer) {
    let crc = 0xffff;
    for (const byte of frame) {
        crc ^= byte;
        for (let bit = 0; bit < 8; ++bit) crc = crc & 1 ? (crc >> 1) ^ 0xa001 : crc >> 1;
    }
    return crc;
}
function slReport(functionCode: number, serial: number, timestamp: number, value: string) {
    const local = new Date(timestamp + 8 * 3600000);
    const bcd = (value: number) => Number.parseInt(String(value).padStart(2, '0'), 16);
    const body = Buffer.from([
        serial >> 8,
        serial & 255,
        bcd(local.getUTCFullYear() % 100),
        bcd(local.getUTCMonth() + 1),
        bcd(local.getUTCDate()),
        bcd(local.getUTCHours()),
        bcd(local.getUTCMinutes()),
        bcd(local.getUTCSeconds()),
        0x39,
        0x12,
        ...Buffer.from(value.replace('.', ''), 'hex'),
    ]);
    const frame = Buffer.from([
        0x7e,
        0x7e,
        1,
        0,
        0,
        0,
        0,
        1,
        0,
        0,
        functionCode,
        body.length >> 8,
        body.length & 255,
        2,
        ...body,
        3,
    ]);
    const crc = crc16(frame);
    return Buffer.concat([frame, Buffer.from([crc >> 8, crc & 255])]);
}
async function assertRepeatedSl651(fixture: Fixture, snapshot: Snapshot) {
    const [link] = await db`SELECT endpoint FROM link WHERE id=${fixture.collectorLink}`;
    const shared = fixture.config.funcs.find((fn: Json) => fn.funcCode === '32').elements[0];
    assert.equal(
        fixture.config.funcs.find((fn: Json) => fn.funcCode === '35').elements[0].id,
        shared.id
    );
    const devicePath = `/v1/devices/${fixture.collector}`;
    const configured = (await http('GET', devicePath)).elements;
    assert.equal(configured.filter((point: Json) => point.id === shared.id).length, 1);
    assert.deepEqual(
        new Set(configured.map((point: Json) => point.id)),
        new Set(elements(fixture).map((element) => element.point.id)),
        'device view introduced synthetic function-qualified external IDs'
    );
    let peer: net.Socket | undefined;
    let received = Buffer.alloc(0);
    let failure: Error | undefined;
    try {
        await until(async () => {
            const candidate = net.createConnection({
                host: '127.0.0.1',
                port: Number(link.endpoint.port),
            });
            const connected = await new Promise<boolean>((resolve) => {
                candidate.once('connect', () => resolve(true));
                candidate.once('error', () => resolve(false));
            });
            if (!connected) {
                candidate.destroy();
                return false;
            }
            peer = candidate;
            peer.on('data', (data: Buffer) => {
                received = Buffer.concat([received, data]);
            });
            peer.on('error', (error) => {
                failure = error;
            });
            return true;
        }, 'default SL651 Collector TCP listener did not start');
        const baseTime = Math.floor((Date.now() - 60000) / 1000) * 1000;
        const samples = [
            { code: 0x32, time: baseTime, value: '12.34', latest: '12.34', latestTime: baseTime },
            { code: 0x35, time: baseTime, value: '56.78', latest: '56.78', latestTime: baseTime },
            {
                code: 0x32,
                time: baseTime + 1000,
                value: '12.34',
                latest: '12.34',
                latestTime: baseTime + 1000,
            },
            {
                code: 0x35,
                time: baseTime,
                value: '99.99',
                latest: '12.34',
                latestTime: baseTime + 1000,
            },
        ];
        for (const [index, sample] of samples.entries()) {
            if (failure) throw failure;
            peer!.write(slReport(sample.code, index + 1, sample.time, sample.value));
            await until(
                async () =>
                    (await historyFrames(db, fixture.collector)).some(
                        (frame) =>
                            frame.at === sample.time &&
                            frame.functionCode === sample.code.toString(16).toUpperCase() &&
                            Number(frame.values[shared.id]) === Number(sample.value)
                    ),
                `SL651 ${sample.code.toString(16)} ${sample.value} was not ingested under the shared external point ID`
            );
            const row = await http('GET', devicePath);
            const live = row.elements.filter((point: Json) => point.id === shared.id);
            assert.equal(live.length, 1);
            assert.equal(live[0].name, shared.name);
            assert.equal(Number(live[0].value), Number(sample.latest));
            assert.equal(Date.parse(row.reportTime), sample.latestTime);
        }
        const down = fixture.config.funcs.find((fn: Json) => fn.dir === 'DOWN');
        const requested = [...down.elements].reverse().map((point: Json, index: number) => ({
            elementId: point.id,
            value: index ? '56.78' : '12.34',
        }));
        const rejected = await fetch(`${apiBase}/v1/devices/${fixture.collector}/commands`, {
            method: 'POST',
            headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
            body: JSON.stringify({
                idempotency_key: crypto.randomUUID(),
                elements: requested.slice(0, 1),
            }),
            signal: AbortSignal.timeout(15000),
        });
        assert.equal(rejected.status, 400, await rejected.text());
        received = Buffer.alloc(0);
        const prepared = await http('POST', `/v1/devices/${fixture.collector}/commands`, {
            idempotency_key: crypto.randomUUID(),
            elements: requested,
        });
        assert.equal(
            prepared.command_ids.length,
            1,
            'a complete DOWN function must prepare one command'
        );
        let egress: Buffer | undefined;
        await until(async () => {
            if (failure) throw failure;
            let offset = 0;
            while (offset + 17 <= received.length) {
                assert.equal(
                    received.readUInt16BE(offset),
                    0x7e7e,
                    'invalid Collector SL651 egress header'
                );
                const length = (received.readUInt16BE(offset + 11) & 0x7fff) + 17;
                if (offset + length > received.length) return false;
                const frame = received.subarray(offset, offset + length);
                if (frame[frame.length - 3] === 0x05) {
                    egress = frame;
                    return true;
                }
                offset += length; // M2 report confirmations can precede the command.
            }
            return false;
        }, 'prepared Collector command did not reach the live TCP peer');
        assert.equal(
            egress![10],
            Number.parseInt(down.funcCode, 16),
            'first configured complete DOWN function must win over the later identical ID set'
        );
        assert.equal(egress!.readUInt16BE(11) & 0x8000, 0x8000, 'command must be downstream');
        assert.equal(egress!.readUInt16BE(egress!.length - 2), crc16(egress!.subarray(0, -2)));
        const expectedBody = Buffer.concat(
            requested.map((input: Json) => {
                const point = down.elements.find((point: Json) => point.id === input.elementId);
                return Buffer.from(point.position + input.value.replace('.', ''), 'hex');
            })
        );
        assert.deepEqual(
            egress!.subarray(22, -3),
            expectedBody,
            'Collector encoded values from another UP/DOWN/response occurrence or reordered request values'
        );

        // Only acknowledge configuration application on our captured software
        // peer. Edge CommandRequest has IDs+values, not a function selector:
        // observing this wire does not prove physical firmware disambiguation.
        socket!.send(envelope(33, snapshot.commit!));
        await until(async () => {
            const [row] =
                await db`SELECT status->'config' AS config FROM edge_node WHERE id=${node}`;
            return (
                row.config?.state === 'applied' &&
                String(row.config.activeVersion) === String(snapshot.revision)
            );
        }, 'captured edge peer configuration was not marked applied');
        const meter = fixtures.find((value) => value.protocol === 'DLT645' && value.explicit)!;
        const meterPoint = meter.config.points[0];
        for (const device of [meter.collector, meter.edge!]) {
            const overflow = await fetch(`${apiBase}/v1/devices/${device}/commands`, {
                method: 'POST',
                headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' },
                body: JSON.stringify({
                    idempotency_key: crypto.randomUUID(),
                    elements: [{ elementId: meterPoint.id, value: '100' }],
                }),
                signal: AbortSignal.timeout(15000),
            });
            assert.equal(
                overflow.status,
                400,
                `one-byte BCD overflow must be rejected before Collector/Edge queueing: ${await overflow.text()}`
            );
            if (device === meter.collector) {
                // The meter was disconnected after observing its first poll.
                // Representable values must pass preparation and reach routing.
                await until(
                    async () => !(await http('GET', `/v1/devices/${device}`)).connected,
                    'offline DLT645 meter still has a command route'
                );
                const offline = await fetch(`${apiBase}/v1/devices/${device}/commands`, {
                    method: 'POST',
                    headers: {
                        Authorization: `Bearer ${token}`,
                        'Content-Type': 'application/json',
                    },
                    body: JSON.stringify({
                        idempotency_key: crypto.randomUUID(),
                        elements: [{ elementId: meterPoint.id, value: '99' }],
                    }),
                    signal: AbortSignal.timeout(15000),
                });
                assert.equal(offline.status, 409);
                assert.equal(
                    (await offline.json()).code,
                    24003,
                    'valid BCD must reach the offline-route check after codec validation'
                );
            } else {
                const accepted = await http('POST', `/v1/devices/${device}/commands`, {
                    idempotency_key: crypto.randomUUID(),
                    elements: [{ elementId: meterPoint.id, value: '99' }],
                });
                assert.equal(
                    accepted.command_ids.length,
                    1,
                    'one-byte BCD boundary must remain accepted by Edge preparation'
                );
            }
        }
        const edgePrepared = await http('POST', `/v1/devices/${fixture.edge}/commands`, {
            idempotency_key: crypto.randomUUID(),
            elements: requested,
        });
        assert.equal(edgePrepared.command_ids.length, 1);
        const [edgeOperation] =
            await db`SELECT queue_kind,payload,floor(extract(epoch FROM deadline)*1000)::bigint::text AS deadline_ms FROM command_operation WHERE id=${edgePrepared.command_ids[0]}`;
        assert.equal(edgeOperation.queue_kind, 'list');
        const queuedEnvelope = decode(Buffer.from(edgeOperation.payload[0], 'hex'));
        const queuedCommand = queuedEnvelope.get(50) as Buffer;
        assert(queuedCommand, 'edge queue did not contain CommandRequest');
        const command = decode(queuedCommand);
        assert.deepEqual(command.get(2), bytes(fixture.edge!));
        assert.equal(number(command, 6), fixture.config.commandFastReadDuration ?? 60);
        assert.equal(number(command, 7), fixture.config.commandFastReadInterval ?? 1);
        assert(
            fields(queuedCommand).every((value) => value.tag >= 1 && value.tag <= 7),
            'edge command introduced an unapproved function selector'
        );
        assert.deepEqual(
            fields(queuedCommand)
                .filter((value) => value.tag === 3)
                .map((value) => {
                    const input = decode(value.value as Buffer),
                        expected = decode(input.get(2) as Buffer);
                    return { elementId: text(input, 1), value: text(expected, 6) };
                }),
            requested,
            'edge command must preserve original IDs and request order'
        );
        await until(
            async () => edgeCommands.has(bytes(edgePrepared.command_ids[0]).toString('hex')),
            'edge command was not delivered to captured WebSocket'
        );
        assert.deepEqual(
            edgeCommands.get(bytes(edgePrepared.command_ids[0]).toString('hex')),
            Buffer.concat([queuedCommand, field(8, BigInt(edgeOperation.deadline_ms))])
        );
    } finally {
        peer?.destroy();
    }
}

try {
    await until(
        async () =>
            (await fetch(apiBase + '/internal/health/ready', { signal: AbortSignal.timeout(5000) }))
                .status === 200,
        'fixture workers are not ready'
    );
    await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${identity},'approved')`;
    for (const protocol of protocols)
        for (const explicit of [false, true]) {
            const { config, valid } = configuration(protocol, explicit),
                name = `${tag}-${protocol}-${explicit ? 'explicit' : 'default'}`;
            await http('POST', '/v1/protocols', {
                protocol,
                name,
                enabled: false,
                config: valid,
            });
            const [model] = await db`SELECT id FROM protocol_config WHERE name=${name}`;
            modelIds.push(model.id);
            const fixture: Fixture = {
                protocol,
                explicit,
                model: model.id,
                config,
                validConfig: valid,
                collector: crypto.randomUUID(),
                collectorLink: crypto.randomUUID(),
                target: crypto.randomUUID(),
                ...(protocol === 'MQTT'
                    ? {}
                    : { edge: crypto.randomUUID(), edgeLink: crypto.randomUUID() }),
            };
            fixtures.push(fixture);
            await db`UPDATE protocol_config SET config=${config}::jsonb WHERE id=${fixture.model}`;
            for (const execution of ['collector', 'edge'] as const) {
                const link = execution === 'collector' ? fixture.collectorLink : fixture.edgeLink;
                const device = execution === 'collector' ? fixture.collector : fixture.edge;
                if (!link || !device) continue;
                const connection: Json = {
                    transport: 'tcp',
                    interface: 'lo',
                    mode: protocol === 'SL651' ? 'TCP Server' : 'TCP Client',
                    ip: '127.0.0.1',
                    port: 40000 + fixtures.length,
                    targets: [],
                };
                if (execution === 'collector') {
                    if (protocol === 'SL651') {
                        const reservation = net.createServer();
                        await new Promise<void>((resolve, reject) => {
                            reservation.once('error', reject);
                            reservation.listen(0, '127.0.0.1', resolve);
                        });
                        connection.port = (reservation.address() as net.AddressInfo).port;
                        await new Promise<void>((resolve, reject) =>
                            reservation.close((error) => (error ? reject(error) : resolve()))
                        );
                        connection.ip = '0.0.0.0';
                    } else {
                        const peer = collectorPeer(protocol, explicit, config);
                        peers.set(fixture, peer);
                        connection.ip = '';
                        connection.port = 0;
                        connection.targets = [
                            {
                                id: fixture.target,
                                name: 'local protocol peer',
                                ip: '127.0.0.1',
                                port: peer.port,
                                status: 'enabled',
                                ...(protocol === 'MQTT'
                                    ? {
                                          mqtt: {
                                              clientId: `${tag}-${Number(explicit)}`,
                                              keepAliveSeconds: 30,
                                          },
                                      }
                                    : {}),
                            },
                        ];
                    }
                }
                await db`INSERT INTO link(id,name,protocol,endpoint,status,execution,edge_node_id,created_by)
                VALUES(${link},${`${name}-${execution}`},${protocol},${connection}::jsonb,'enabled',${execution},${execution === 'edge' ? node : null}::uuid,${admin})`;
                links.push({ id: link, execution });
                const parameters = {
                    device_code:
                        protocol === 'DLT645'
                            ? explicit
                                ? '000000000002'
                                : '000000000001'
                            : protocol === 'SL651'
                              ? explicit
                                  ? '0000000002'
                                  : '0000000001'
                              : `${execution}-${protocol}-${Number(explicit)}`,
                    ...(protocol === 'MQTT'
                        ? { parameters: { serial: `${execution}-${protocol}-${Number(explicit)}` } }
                        : {}),
                    ...(execution === 'collector' && protocol !== 'SL651'
                        ? { target_id: fixture.target }
                        : {}),
                    ...(explicit
                        ? {
                              online_timeout: '123',
                              timezone: '+00:00',
                              slave_id: '7',
                              modbus_mode: 'RTU',
                              remote_control: true,
                              heartbeat: { mode: 'ASCII', content: 'PING\\r\\n' },
                              registration: { mode: 'ASCII', content: 'REGISTER' },
                          }
                        : {}),
                };
                deviceIds.push(device);
                await db`INSERT INTO device(id,name,link_id,protocol_config_id,protocol_params,status,created_by)
                VALUES(${device},${`${name}-${execution}`},${link},${fixture.model},${parameters}::jsonb,'enabled',${admin})`;
            }
        }
    await connect();
    // Activate the seeded legacy definitions through the same edit that stages Edge sync.
    for (const fixture of fixtures)
        await http('PUT', `/v1/protocols/${fixture.model}`, { enabled: true });
    publicKey = await http('POST', '/v1/open-access/keys', {
        name: tag,
        scopes: ['device:realtime'],
        deviceIds: fixtures.map((fixture) => fixture.collector),
    });
    await Promise.all([...peers.values()].map((peer) => peer.verify()));
    for (const [fixture, peer] of peers) {
        if (fixture.protocol === 'Modbus') continue;
        peer.stop();
        peers.delete(fixture);
    }
    await assertCollector(true);
    await assertHttp();
    const initial = await sync();
    assertEdge(initial, () => true);
    // Reconnect with applied_version=0: replay/rebuild this SAME desired revision.
    // Revision participates in SHA; comparing different revisions would be wrong.
    await disconnect();
    snapshots = new Map();
    await connect();
    const repeated = await captured(initial.revision);
    assert.deepEqual(repeated.items, initial.items, 'same-revision rebuild was nondeterministic');
    assert.deepEqual(repeated.commit, initial.commit);

    const preservedFixture = fixtures.find(
        (fixture) => fixture.protocol === 'Modbus' && !fixture.explicit
    )!;
    // The Collector actively polls the changed model. Use its idle Edge twin
    // to isolate metadata preservation from new observations.
    assert(preservedFixture.edge && preservedFixture.edgeLink);
    const preservedDevice = preservedFixture.edge;
    const preservedLink = preservedFixture.edgeLink;
    const preservedPoint = preservedFixture.validConfig.registers.at(-1)!;
    const report = (value: number) => {
        const at = Date.now();
        const encoded = Buffer.alloc(9);
        encoded[0] = 5 * 8 + 1;
        encoded.writeDoubleLE(value, 1);
        const record = Buffer.concat([
            field(1, bytes(crypto.randomUUID())),
            field(2, bytes(preservedDevice)),
            field(3, bytes(preservedLink)),
            field(4, 2),
            field(8, at),
            field(
                9,
                Buffer.concat([
                    field(1, preservedPoint.id),
                    field(2, preservedPoint.name),
                    field(4, Buffer.concat([field(1, 4), encoded])),
                ])
            ),
        ]);
        socket!.send(envelope(40, field(1, record)));
        return at;
    };
    stream = await openSnapshotSubscription('/v1/devices/events', token);
    await receiveRealtime(() => fixtures.every((fixture) => realtime.has(fixture.collector)));
    const livePoint = () =>
        realtime
            .get(preservedDevice)
            ?.elements.find((point: Json) => point.id === preservedPoint.id);
    const observation = report(27.5);
    await receiveRealtime(() => livePoint()?.value === '27.5');
    assert.equal(livePoint().name, preservedPoint.name);
    assert.equal(realtime.get(preservedDevice)?.runtimeState, 'online');
    for (const fixture of fixtures.filter((fixture) => !fixture.explicit)) {
        const changed = structuredClone(fixture.validConfig);
        changed.readInterval = 19;
        if (fixture.protocol === 'SL651') {
            changed.funcs[0].elements.reverse();
            changed.responseMode = 'M2';
            // Latest's control metadata also includes DOWN occurrences, so edit
            // every normal definition of the shared ID rather than only UP.
            for (const fn of changed.funcs)
                for (const point of fn.elements) point.name = `${fixture.protocol} changed first`;
        } else {
            const key =
                fixture.protocol === 'Modbus'
                    ? 'registers'
                    : fixture.protocol === 'S7'
                      ? 'areas'
                      : 'points';
            changed[key].reverse();
            changed[key][0].name = `${fixture.protocol} changed first`;
            if (fixture.protocol === 'Modbus') changed.registers[0].address = 5;
        }
        await http('PUT', `/v1/protocols/${fixture.model}`, { config: changed });
        fixture.config = changed;
    }
    await receiveRealtime(() =>
        fixtures
            .filter((fixture) => !fixture.explicit)
            .every((fixture) =>
                realtime
                    .get(fixture.collector)
                    ?.elements?.some(
                        (point: Json) => point.name === `${fixture.protocol} changed first`
                    )
            )
    );
    await receiveRealtime(() => livePoint()?.name === 'Modbus changed first');
    assert.equal(livePoint().value, '27.5');
    assert.equal(realtime.get(preservedDevice)?.runtimeState, 'online');
    assert.equal(
        Date.parse((await http('GET', `/v1/devices/${preservedDevice}`)).reportTime),
        Math.floor(observation / 1000) * 1000
    );
    // A shorter window must replace the old deadline and expire the open
    // stream without a poll.
    const before = snapshots.size;
    await http('PUT', `/v1/devices/${preservedDevice}`, { online_timeout: 3 });
    await until(
        async () => snapshots.size > before && [...snapshots.values()].at(-1)?.commit !== undefined,
        'online timeout change was not delivered'
    );
    const next = report(28);
    await receiveRealtime(() => livePoint()?.value === '28');
    assert.equal(realtime.get(preservedDevice)?.runtimeState, 'online');
    // 创建无引用方案不会产生该设备的重读，不能取消已有订阅的在线截止。
    const unused = `${tag}-unused`;
    await http('POST', '/v1/protocols', {
        protocol: 'Modbus',
        name: unused,
        config: configuration('Modbus', false).valid,
    });
    modelIds.push((await db`SELECT id FROM protocol_config WHERE name=${unused}`)[0].id);
    await receiveRealtime(() => realtime.get(preservedDevice)?.runtimeState === 'offline');
    assert.equal(livePoint().value, '28');
    await stream.close();
    stream = undefined;
    const expired = await http('GET', `/v1/devices/${preservedDevice}`);
    assert.equal(expired.runtimeState, 'offline');
    assert.equal(Date.parse(expired.reportTime), Math.floor(next / 1000) * 1000);
    assert.deepEqual(expired.elements, realtime.get(preservedDevice)?.elements);
    await http('PUT', `/v1/devices/${preservedDevice}`, { online_timeout: 300 });
    await assertCollector(true);
    await assertHttp();
    const changed = await sync();
    assertEdge(changed, () => true);
    await assertRepeatedSl651(
        fixtures.find((fixture) => fixture.protocol === 'SL651' && !fixture.explicit)!,
        changed
    );
    assert.notEqual(changed.revision, initial.revision);
    assert.notDeepEqual(
        decode(changed.commit!).get(2),
        decode(initial.commit!).get(2),
        'model edit did not change snapshot SHA'
    );
    assert.notDeepEqual(
        changed.items.map((wire) => without(wire, [1, 4])),
        initial.items.map((wire) => without(wire, [1, 4])),
        'hash changed only because revision changed, not because projection changed'
    );
    await disconnect();
    snapshots = new Map();
    await connect();
    const changedRepeat = await captured(changed.revision);
    assert.deepEqual(
        changedRepeat.items,
        changed.items,
        'updated same-revision rebuild was nondeterministic'
    );
    assert.deepEqual(changedRepeat.commit, changed.commit);

    const invalidSl651 = fixtures.find(
        (fixture) => fixture.protocol === 'SL651' && fixture.explicit
    )!;
    const corrupted = structuredClone(invalidSl651.config);
    corrupted.funcs[0].responseElements[0].position = 'not-an-offset';
    // Re-enable a historical invalid model. A remark edit is not a model change.
    await http('PUT', `/v1/protocols/${invalidSl651.model}`, { enabled: false });
    await db`UPDATE protocol_config SET config=${corrupted}::jsonb WHERE id=${invalidSl651.model}`;
    await http('PUT', `/v1/protocols/${invalidSl651.model}`, { enabled: true });
    const quarantined = await sync();
    const healthySl651 = fixtures.find(
        (fixture) => fixture.protocol === 'SL651' && !fixture.explicit
    )!;
    assert.equal(number(payloads(quarantined, 11, invalidSl651.edge)[0], 24), 0);
    assert.equal(
        payloads(quarantined, 15, invalidSl651.edge).length,
        0,
        'invalid response position leaked a partial SL651 function'
    );
    assert.equal(
        payloads(quarantined, 15, healthySl651.edge).length,
        elements(healthySl651).length
    );
    await assertCollector(true, invalidSl651);
    await http('PUT', `/v1/protocols/${invalidSl651.model}`, {
        config: invalidSl651.config,
    });
    await assertCollector(true);
    assertEdge(await sync(), () => true);

    const defaults = fixtures.filter((fixture) => !fixture.explicit);
    for (const scope of ['device', 'model', 'link'] as const) {
        for (const enabled of [false, true]) {
            const status = enabled ? 'enabled' : 'disabled';
            for (const fixture of defaults) {
                if (scope === 'device') {
                    await http('PUT', `/v1/devices/${fixture.collector}`, { status });
                    if (fixture.edge) await http('PUT', `/v1/devices/${fixture.edge}`, { status });
                } else if (scope === 'model') {
                    await http('PUT', `/v1/protocols/${fixture.model}`, { enabled });
                } else {
                    // Edge links cannot be edited independently. Seed that historical
                    // state for the explicit node sync, then edit the Collector link.
                    if (fixture.edgeLink)
                        await db`UPDATE link SET status=${status},updated_at=NOW() WHERE id=${fixture.edgeLink}`;
                    const [link] = await db`SELECT name,protocol,endpoint FROM link
                        WHERE id=${fixture.collectorLink}`;
                    await http('PUT', `/v1/links/${fixture.collectorLink}`, { ...link, status });
                }
            }
            await assertCollector(enabled);
            assertEdge(
                await sync(),
                (fixture) => enabled || fixture.explicit,
                enabled || scope !== 'link'
            );
        }
    }
    console.log(
        'PASS seven-protocol HTTP/SQL/TCP projections; repeated SL651 IDs across functions, live TCP latest ordering and command egress; six-protocol edge protobuf defaults/overrides, source order, disabled device/model/link, SSE model edits and revision-correct deterministic SHA'
    );
} finally {
    try {
        await stream?.close();
        if (publicKey) await http('DELETE', `/v1/open-access/keys/${publicKey.id}`);
    } finally {
        try {
            await disconnect();
        } finally {
            try {
                // Keep asynchronous audit/outbox references valid, then publish
                // removal so no Collector listener/session leaks into sibling tests.
                for (const id of deviceIds)
                    await db`UPDATE device SET deleted_at=NOW(),updated_at=NOW() WHERE id=${id}`;
                for (const { id, execution } of links) {
                    if (execution === 'collector') {
                        await http('DELETE', `/v1/links/${id}`);
                    } else {
                        await db`UPDATE link SET deleted_at=NOW(),status='disabled',updated_at=NOW() WHERE id=${id}`;
                    }
                }
                if (modelIds.length) {
                    await http('DELETE', `/v1/protocols/${modelIds[0]}`);
                    const remaining = [...peers.values()];
                    await until(
                        () => remaining.every((peer) => peer.disconnected),
                        'deleted links retained live Collector connections'
                    );
                }
                for (let i = 1; i < modelIds.length; i++)
                    await db`UPDATE protocol_config SET deleted_at=NOW(),updated_at=NOW() WHERE id=${modelIds[i]}`;
                await db`UPDATE edge_node SET enrollment_status='pending',updated_at=NOW() WHERE id=${node}`;
                await redis.send('DEL', [
                    `iot:edge:config:${node}`,
                    `iot:edge:config-revision:${node}`,
                ]);
            } finally {
                socket?.close();
                redis.close();
                await db.close();
                for (const peer of peers.values()) peer.stop();
            }
        }
    }
}
