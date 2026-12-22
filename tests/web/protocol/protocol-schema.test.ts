import { expect, test } from 'bun:test';
import { saveDeviceSchema } from '../../../web/pages/device/device.schema';

import {
    dlt645PointCreateSchema,
    industrialConfigSchema,
} from '../../../web/pages/protocol/industrial/industrial.schema';
import { getModbusDeviceTypeFormValues } from '../../../web/pages/protocol/modbus/device_type';
import { compileMqttTemplate } from '../../../web/pages/protocol/mqtt/compile.schema';
import { mqttTemplateDraft } from '../../../web/pages/protocol/mqtt/migrate.schema';
import { mqttConfigSchema } from '../../../web/pages/protocol/mqtt/mqtt.schema';
import {
    parseProtocolImport,
    protocolCreateSchema,
    protocolUpdateSchema,
} from '../../../web/pages/protocol/protocol.schema';
import {
    CONFIG_PROTOCOL_TYPES,
    DEVICE_TYPE_BASIC_CAPABILITIES,
    DEVICE_TYPE_BASIC_DEFAULTS,
    type Protocol,
    type ProtocolType,
} from '../../../web/pages/protocol/protocol.types';
import {
    defaultConfig,
    getS7DeviceTypeFormValues,
} from '../../../web/pages/protocol/s7/connection';
import { deviceTypeBasicSchema } from '../../../web/pages/protocol/shared/common.schema';
import {
    buildDeviceTypeBasicConfig,
    getDeviceTypeBasicFormValues,
    numberOrDefault,
} from '../../../web/pages/protocol/shared/device_type';
import { protocolDerivedPoints } from '../../../web/pages/protocol/shared/points';
import { getSl651DeviceTypeFormValues } from '../../../web/pages/protocol/sl651/device_type';
import {
    convertDerivedOutput,
    DERIVED_DATA_TYPES,
    derivedDataType,
    derivedPointSchema,
    isDerivedInteger,
} from '../../../web/utils/derived_point';
import { orderPoints } from '../../../web/utils/point_order';

const mqttPointId = '00000000-0000-7000-8000-000000000001';
const protocolConfigs: Record<ProtocolType, Record<string, unknown>> = {
    Modbus: { byteOrder: 'BIG_ENDIAN', registers: [] },
    S7: { plcModel: 'S7-1200', connection: {}, areas: [] },
    MC: { connection: {}, points: [] },
    FINS: { connection: {}, points: [] },
    DLT645: { connection: {}, points: [] },
    SL651: { responseMode: 'M1', funcs: [] },
    ExternalIO: { points: [] },
    MQTT: {
        identityProperty: 'serial',
        parameters: [{ name: 'serial', dataType: 'STRING' }],
        topic: 'devices/+/telemetry',
        identitySource: 'topic',
        topicDeviceSegment: 1,
        qos: 1,
        points: [{ id: mqttPointId, name: '温度', field: '/t', dataType: 'DOUBLE' }],
    },
};
const createWith = (protocol: ProtocolType, basics: Record<string, unknown>, remark?: string) =>
    protocolCreateSchema.safeParse({
        name: `${protocol} 类型`,
        protocol,
        ...(remark === undefined ? {} : { remark }),
        config: { ...protocolConfigs[protocol], storagePolicy: 'report', ...basics },
    });

test('基础设置默认值单一来源，新增取默认、编辑缺省回填默认、显式值保留', () => {
    expect(DEVICE_TYPE_BASIC_DEFAULTS).toEqual({
        readInterval: 300,
        commandFastReadDuration: 60,
        commandFastReadInterval: 1,
        storagePolicy: 'report',
        storageIntervalSeconds: 0,
    });
    for (const protocol of CONFIG_PROTOCOL_TYPES) {
        const { readInterval, commandFastRead } = DEVICE_TYPE_BASIC_CAPABILITIES[protocol];
        const created = getDeviceTypeBasicFormValues(protocol);
        expect(created).toEqual({
            name: '',
            enabled: true,
            remark: '',
            ...(readInterval ? { readInterval: 300 } : {}),
            ...(commandFastRead ? { commandFastReadDuration: 60, commandFastReadInterval: 1 } : {}),
            storagePolicy: 'report',
            storageIntervalSeconds: 0,
        });
        const item = { id: 'id', name: 'n', protocol, enabled: false, remark: 'r' };
        expect(getDeviceTypeBasicFormValues(protocol, { ...item, config: {} })).toEqual({
            ...created,
            name: 'n',
            enabled: false,
            remark: 'r',
        });
        const edited = getDeviceTypeBasicFormValues(protocol, {
            ...item,
            config: {
                readInterval: 10,
                commandFastReadDuration: 0,
                commandFastReadInterval: 5,
                storagePolicy: 'change',
                storageIntervalSeconds: 600,
            },
        });
        expect(edited.storagePolicy).toBe('change');
        expect(edited.storageIntervalSeconds).toBe(600);
        expect(edited.readInterval).toBe(readInterval ? 10 : undefined);
        expect(edited.commandFastReadDuration).toBe(commandFastRead ? 0 : undefined);
        // 保存只写入协议支持的字段，不写顶层字段与已退役的 storageInterval。
        expect(Object.keys(buildDeviceTypeBasicConfig(protocol, edited)).sort()).toEqual(
            [
                ...(readInterval ? ['readInterval'] : []),
                ...(commandFastRead ? ['commandFastReadDuration', 'commandFastReadInterval'] : []),
                'storagePolicy',
                'storageIntervalSeconds',
            ].sort()
        );
    }
    expect(getSl651DeviceTypeFormValues().storageIntervalSeconds).toBe(0);
    expect(getModbusDeviceTypeFormValues().storageIntervalSeconds).toBe(0);
    expect(getS7DeviceTypeFormValues().name).toBe('');
    expect(defaultConfig().storageIntervalSeconds).toBe(0);
});

test('每种协议的基础设置校验一致：整数范围、存储策略枚举、存储间隔与退役字段', () => {
    for (const protocol of CONFIG_PROTOCOL_TYPES) {
        const { readInterval, commandFastRead } = DEVICE_TYPE_BASIC_CAPABILITIES[protocol];
        const accepts = (basics: Record<string, unknown>) =>
            expect(createWith(protocol, basics).success).toBe(true);
        const rejects = (basics: Record<string, unknown>) =>
            expect(createWith(protocol, basics).success).toBe(false);
        accepts({});
        accepts({ storagePolicy: 'change' });
        for (const storageIntervalSeconds of [0, 1, 300, 86400])
            accepts({ storageIntervalSeconds });
        for (const storageIntervalSeconds of [-1, 86401, 1.5, '60', null])
            rejects({ storageIntervalSeconds });
        for (const storagePolicy of ['interval', '', undefined]) rejects({ storagePolicy });
        rejects({ storageInterval: 60 });
        expect(
            deviceTypeBasicSchema(protocol).safeParse({ storageIntervalSeconds: 0 }).success
        ).toBe(false);
        if (readInterval) {
            for (const value of [1, 300, 3600]) accepts({ readInterval: value });
            for (const value of [0, 3601, 2.5, '300']) rejects({ readInterval: value });
        }
        if (commandFastRead) {
            for (const value of [0, 60, 3600]) accepts({ commandFastReadDuration: value });
            for (const value of [-1, 3601, 0.5]) rejects({ commandFastReadDuration: value });
            for (const value of [1, 61, 3600]) accepts({ commandFastReadInterval: value });
            for (const value of [0, 3601, 1.5]) rejects({ commandFastReadInterval: value });
        }
        expect(createWith(protocol, {}, 'x'.repeat(500)).success).toBe(true);
        expect(createWith(protocol, {}, 'x'.repeat(501)).success).toBe(false);
    }
});

test('局部更新只校验出现的基础设置字段', () => {
    expect(protocolUpdateSchema.safeParse({ config: { registers: [] } }).success).toBe(true);
    expect(
        protocolUpdateSchema.safeParse({ config: { storageIntervalSeconds: 86400 } }).success
    ).toBe(true);
    for (const config of [
        { storageIntervalSeconds: 86401 },
        { storagePolicy: 'always' },
        { readInterval: 0 },
        { commandFastReadInterval: 1.5 },
        { storageInterval: 1 },
    ])
        expect(protocolUpdateSchema.safeParse({ config }).success).toBe(false);
    expect(protocolUpdateSchema.safeParse({ remark: 'x'.repeat(501) }).success).toBe(false);
});

test('MQTT 模板编辑保留存储间隔', () => {
    expect(
        mqttConfigSchema.parse({
            ...protocolConfigs.MQTT,
            storagePolicy: 'change',
            storageIntervalSeconds: 120,
        }).storageIntervalSeconds
    ).toBe(120);
    const compiled = compileMqttTemplate({
        identityProperty: 'serial',
        parameters: [{ name: 'serial', dataType: 'STRING' }],
        topic: 'devices/{param:serial}/telemetry',
        reportTemplate: '{"device":"$param:serial","time":"$time","t":"$point:温度"}',
        qos: 1,
        storagePolicy: 'change',
        storageIntervalSeconds: 120,
        timeFormat: 'unix_ms',
        points: [{ id: mqttPointId, name: '温度', field: '', dataType: 'DOUBLE' }],
    });
    expect(compiled.storagePolicy).toBe('change');
    expect(compiled.storageIntervalSeconds).toBe(120);
    const draft = mqttTemplateDraft(compiled);
    expect(draft.storageIntervalSeconds).toBe(120);
    expect(compileMqttTemplate(draft).storageIntervalSeconds).toBe(120);
});

test('MQTT 属性表格编辑不改变主页面顺序，新增属性追加到末尾且保留分组', () => {
    const ids = ['00000000-0000-7000-8000-00000000000a', '00000000-0000-7000-8000-00000000000b'];
    const added = '00000000-0000-7000-8000-00000000000c';
    const compiled = compileMqttTemplate({
        identityProperty: 'serial',
        parameters: [{ name: 'serial', dataType: 'STRING' }],
        topic: 'devices/{param:serial}/telemetry',
        reportTemplate: '{"device":"$param:serial","a":"$point:a","b":"$point:b"}',
        qos: 1,
        storagePolicy: 'report',
        pointOrder: [ids[1], ids[0]],
        points: [
            { id: ids[0], name: 'a', group: '车间', field: '', dataType: 'DOUBLE' },
            { id: ids[1], name: 'b', group: '车间', field: '', dataType: 'DOUBLE' },
            { id: added, name: 'c', field: '', dataType: 'DOUBLE' },
        ],
    });
    expect(compiled.pointOrder).toEqual([ids[1], ids[0]]);
    expect(compiled.points.map((point) => point.group)).toEqual(['车间', '车间', undefined]);
    expect(orderPoints(compiled.points, compiled.pointOrder).map((point) => point.id)).toEqual([
        ids[1],
        ids[0],
        added,
    ]);
});

test('外部 IO 与采集协议平级，校验点位类型、单位和唯一标识', () => {
    const point = {
        id: '00000000-0000-4000-8000-000000000001',
        name: '电流',
        kind: 'AI',
        channel: 'AI0',
        unit: 'uA',
    };
    const input = {
        name: '外部 IO',
        protocol: 'ExternalIO',
        config: { storagePolicy: 'report', points: [point] },
    };
    const withPoints = (points: unknown[]) => ({ ...input, config: { ...input.config, points } });
    expect(protocolCreateSchema.safeParse(input).success).toBe(true);
    expect(protocolCreateSchema.safeParse(withPoints([point, point])).success).toBe(false);
    expect(protocolCreateSchema.safeParse(withPoints([{ ...point, channel: 'di0' }])).success).toBe(
        false
    );
    expect(
        protocolCreateSchema.safeParse(
            withPoints([point, { ...point, id: '00000000-0000-4000-8000-000000000002' }])
        ).success
    ).toBe(false);
    expect(protocolCreateSchema.safeParse(withPoints([{ ...point, unit: 'mA' }])).success).toBe(
        true
    );
    expect(protocolCreateSchema.safeParse(withPoints([{ ...point, unit: 'A' }])).success).toBe(
        false
    );
    expect(protocolCreateSchema.safeParse(withPoints([{ ...point, kind: 'DO' }])).success).toBe(
        false
    );
});

test('工业协议解析、导入和电表新增点位保留可选分组', () => {
    for (const protocol of ['MC', 'FINS', 'DLT645'] as const) {
        for (const group of [undefined, '', '车间一']) {
            const point = {
                id: '00000000-0000-4000-8000-000000000001',
                name: '读数',
                ...(group === undefined ? {} : { group }),
                ...(protocol === 'DLT645'
                    ? { dataType: 'BCD', identifier: '00010000', length: 4 }
                    : { dataType: 'UINT16', area: 'D', address: 0 }),
            };
            const config = { storagePolicy: 'report', connection: {}, points: [point] };
            const parsed = industrialConfigSchema(protocol).parse(config);
            expect(parsed.points).toEqual([point]);
            const [imported] = parseProtocolImport(
                JSON.stringify([{ name: '测试配置', protocol, config: parsed }]),
                protocol
            );
            expect(imported.config.points).toEqual([point]);
            if (protocol === 'DLT645') {
                const { id, ...input } = point;
                expect(dlt645PointCreateSchema.parse(input)).toEqual(input);
            }
        }
    }
});

test('外部 IO 导入保留分组，缺省和空字符串兼容且拒绝非字符串', () => {
    for (const group of [undefined, '', '车间一']) {
        const point = {
            id: '00000000-0000-4000-8000-000000000001',
            name: '开关',
            kind: 'DI',
            channel: 'di0',
            ...(group === undefined ? {} : { group }),
        };
        const input = {
            name: '外部 IO',
            protocol: 'ExternalIO',
            config: { storagePolicy: 'report', points: [point] },
        };
        expect(parseProtocolImport(JSON.stringify([input]), 'ExternalIO')[0].config.points).toEqual(
            [point]
        );
        expect(
            protocolCreateSchema.safeParse({
                ...input,
                config: { ...input.config, points: [{ ...point, group: 42 }] },
            }).success
        ).toBe(false);
    }
});

test('读取上报缺省为五分钟，显式间隔与命令快速读取保持不变', () => {
    expect(defaultConfig().readInterval).toBe(300);
    for (const form of [getModbusDeviceTypeFormValues, getS7DeviceTypeFormValues]) {
        expect(form().readInterval).toBe(300);
        expect(form().commandFastReadInterval).toBe(1);
        for (const interval of [1, 5, 60, 300, 3600]) {
            const value = form({
                id: 'test',
                name: 'test',
                protocol: 'Modbus',
                enabled: true,
                config: { readInterval: interval, commandFastReadInterval: 2 },
            });
            expect(value.readInterval).toBe(interval);
            expect(value.commandFastReadInterval).toBe(2);
        }
    }
});

test('派生值结构校验把缺失公式、重复变量、窗口输入和单位条件定位到字段', () => {
    const point = {
        id: '00000000-0000-4000-8000-000000000001',
        name: '压力',
        kind: 'expression',
        valueType: 'number',
        unitMode: 'conditional',
        expression: 'x / 1000',
        unitRules: [{ condition: 'x > 1000', unit: 'MPa' }],
        inputs: [{ alias: 'x', pointId: '00000000-0000-4000-8000-000000000002' }],
        maxAgeSeconds: 300,
        visible: false,
    };
    expect(derivedPointSchema.safeParse(point).success).toBe(true);
    const issuePaths = (value: unknown) => {
        const result = derivedPointSchema.safeParse(value);
        return result.success ? [] : result.error.issues.map((issue) => issue.path);
    };
    expect(issuePaths({ ...point, expression: ' ' })).toEqual([['expression']]);
    expect(issuePaths({ ...point, inputs: [point.inputs[0], { ...point.inputs[0] }] })).toEqual([
        ['inputs'],
    ]);
    // 公式常量名（true/false/pi）是保留名，不能作为输入变量名；函数名不跟括号时仍可作为变量。
    for (const alias of ['true', 'false', 'pi'])
        expect(issuePaths({ ...point, inputs: [{ ...point.inputs[0], alias }] })).toContainEqual([
            'inputs',
            0,
            'alias',
        ]);
    expect(
        derivedPointSchema.safeParse({
            ...point,
            expression: 'sin * 2',
            unitMode: 'fixed',
            unitRules: [],
            inputs: [{ ...point.inputs[0], alias: 'sin' }],
        }).success
    ).toBe(true);
    expect(issuePaths({ ...point, unitRules: [] })).toEqual([['unitRules']]);
    expect(
        issuePaths({ ...point, kind: 'average', expression: undefined, windowSeconds: 60 })
    ).toEqual([['sourceAlias']]);
    expect(
        issuePaths({
            ...point,
            kind: 'average',
            expression: undefined,
            windowSeconds: 60,
            sourceAlias: 'x',
        })
    ).toEqual([]);
});

test('S7 protocol schema rejects malformed area fields', () => {
    const result = protocolCreateSchema.safeParse({
        name: 's7-test',
        protocol: 'S7',
        config: {
            plcModel: 'S7-1200',
            connection: {},
            areas: [
                {
                    id: 'temperature',
                    name: 'Temperature',
                    area: 'DB',
                    dataType: 'INT16',
                    dbNumber: 1,
                    start: 'bad',
                    size: 2,
                },
            ],
        },
    });

    expect(result.success).toBe(false);
});

test('Modbus protocol schema rejects fractional register addresses', () => {
    const result = protocolCreateSchema.safeParse({
        name: 'modbus-test',
        protocol: 'Modbus',
        config: {
            byteOrder: 'BIG_ENDIAN',
            registers: [
                {
                    id: 'r1',
                    name: 'Register 1',
                    registerType: 'HOLDING_REGISTER',
                    dataType: 'INT16',
                    address: 1.5,
                    quantity: 1,
                },
            ],
        },
    });

    expect(result.success).toBe(false);
});

test('Modbus helpers normalize legacy numeric strings before save', () => {
    expect(numberOrDefault('5', 1)).toBe(5);
    expect(numberOrDefault('bad', 1)).toBe(1);
});

test('派生值分组保存后重开和协议导入保留，清空返回未分组', () => {
    const point = {
        id: '00000000-0000-4000-8000-000000000001',
        name: '压力',
        kind: 'expression',
        valueType: 'number',
        unitMode: 'fixed',
        expression: 'x / 1000',
        inputs: [{ alias: 'x', pointId: '00000000-0000-4000-8000-000000000002' }],
        maxAgeSeconds: 300,
        visible: true,
    };
    for (const group of [undefined, '', ' \t ', '  车间一  ']) {
        const saved = derivedPointSchema.parse({ ...point, group });
        const expectedGroup = group?.trim() || undefined;
        expect(saved.group).toBe(expectedGroup);
        const reopened = derivedPointSchema.parse(JSON.parse(JSON.stringify(saved)));
        expect(reopened.group).toBe(expectedGroup);
        const [imported] = parseProtocolImport(
            JSON.stringify([
                {
                    name: '派生值分组',
                    protocol: 'ExternalIO',
                    config: {
                        storagePolicy: 'report',
                        points: [
                            {
                                id: point.inputs[0].pointId,
                                name: '原始压力',
                                kind: 'AI',
                                channel: 'AI0',
                            },
                        ],
                        derivedPoints: [saved],
                    },
                },
            ]),
            'ExternalIO'
        );
        expect(imported.config.derivedPoints).toEqual([JSON.parse(JSON.stringify(saved))]);
        expect(derivedPointSchema.parse({ ...reopened, group: '' }).group).toBeUndefined();
    }
    const invalid = derivedPointSchema.safeParse({ ...point, group: 42 });
    expect(invalid.success).toBe(false);
    if (!invalid.success) expect(invalid.error.issues[0].path).toEqual(['group']);
});

test('派生输出数据类型经保存、重开、导出导入后仍供真实协议消费者使用', () => {
    const definition = {
        id: '00000000-0000-4000-8000-000000000001',
        name: '类型化压力',
        kind: 'expression' as const,
        valueType: 'number' as const,
        unitMode: 'fixed' as const,
        expression: 'x',
        inputs: [{ alias: 'x', pointId: '00000000-0000-4000-8000-000000000002' }],
        maxAgeSeconds: 300,
        visible: false,
    };
    for (const dataType of DERIVED_DATA_TYPES) {
        for (const rounding of isDerivedInteger(dataType)
            ? (['round', 'truncate'] as const)
            : [undefined]) {
            const saved = derivedPointSchema.parse({
                ...definition,
                dataType,
                rounding,
                valueType: dataType === 'BOOL' ? 'boolean' : 'number',
            });
            const reopened = derivedPointSchema.parse(JSON.parse(JSON.stringify(saved)));
            const [imported] = parseProtocolImport(
                JSON.stringify([
                    {
                        name: '输出类型',
                        protocol: 'ExternalIO',
                        config: {
                            storagePolicy: 'report',
                            points: [
                                {
                                    id: definition.inputs[0].pointId,
                                    name: '压力',
                                    kind: 'AI',
                                    channel: 'AI0',
                                },
                            ],
                            derivedPoints: [reopened],
                        },
                    },
                ]),
                'ExternalIO'
            );
            const [consumed] = protocolDerivedPoints({
                ...imported,
                id: 'model',
                enabled: true,
            } as Protocol.Item);
            expect(consumed.dataType).toBe(dataType);
            expect(consumed.rounding).toBe(rounding);
            expect(consumed.visible).toBe(false);
            expect(convertDerivedOutput(1.75, consumed)).toBe(
                dataType === 'BOOL'
                    ? 'true'
                    : isDerivedInteger(dataType)
                      ? rounding === 'truncate'
                          ? '1'
                          : '2'
                      : '1.75'
            );
        }
    }
    for (const valueType of ['number', 'boolean'] as const) {
        const legacy = derivedPointSchema.parse({ ...definition, valueType });
        expect(legacy.dataType).toBeUndefined();
        expect(legacy.rounding).toBeUndefined();
        expect(derivedDataType(legacy)).toBe(valueType === 'boolean' ? 'BOOL' : 'FLOAT64');
        expect(convertDerivedOutput(-1.5, legacy)).toBe(valueType === 'boolean' ? 'true' : '-1.5');
    }
    expect(derivedPointSchema.safeParse({ ...definition, dataType: 'BOOL' }).success).toBe(false);
    for (const dataType of ['FLOAT64', 'FLOAT32', 'BOOL'] as const) {
        expect(
            derivedPointSchema.safeParse({
                ...definition,
                dataType,
                rounding: 'round',
                valueType: dataType === 'BOOL' ? 'boolean' : 'number',
            }).success
        ).toBe(false);
    }
});

test('派生输出真实转换覆盖负半值、转换后越界和 64 位排他上限', () => {
    const convert = (
        value: number,
        dataType: (typeof DERIVED_DATA_TYPES)[number],
        rounding?: 'round' | 'truncate'
    ) =>
        convertDerivedOutput(value, {
            valueType: dataType === 'BOOL' ? 'boolean' : 'number',
            dataType,
            rounding,
        });
    expect(convert(-1.5, 'INT16')).toBe('-2');
    expect(convert(1.5, 'INT16')).toBe('2');
    expect(convert(-1.9, 'INT16', 'truncate')).toBe('-1');
    expect(convert(-1.4999999999999998, 'INT16')).toBe('-1');
    expect(convert(0.49999999999999994, 'INT16')).toBe('0');
    expect(convert(-0.49, 'UINT16')).toBe('0');
    expect(convert(-0.9, 'UINT16', 'truncate')).toBe('0');
    expect(() => convert(-0.5, 'UINT16')).toThrow('overflow');
    for (const [dataType, minimum, upper] of [
        ['INT8', -128, 128],
        ['UINT8', 0, 256],
        ['INT16', -32768, 32768],
        ['UINT16', 0, 65536],
        ['INT32', -(2 ** 31), 2 ** 31],
        ['UINT32', 0, 2 ** 32],
    ] as const) {
        expect(convert(minimum, dataType)).toBe(String(minimum));
        expect(convert(upper - 1, dataType)).toBe(String(upper - 1));
        expect(convert(upper - 0.1, dataType, 'truncate')).toBe(String(upper - 1));
        expect(() => convert(upper - 0.1, dataType)).toThrow('overflow');
        expect(() => convert(minimum - 1, dataType)).toThrow('overflow');
    }
    expect(convert(-(2 ** 63), 'INT64')).toBe('-9223372036854775808');
    expect(convert(2 ** 63 - 1024, 'INT64')).toBe('9223372036854774784');
    expect(() => convert(2 ** 63, 'INT64')).toThrow('overflow');
    expect(convert(2 ** 64 - 2048, 'UINT64')).toBe('18446744073709549568');
    expect(() => convert(2 ** 64, 'UINT64')).toThrow('overflow');
    expect(convert(0.1, 'FLOAT32')).toBe(String(Math.fround(0.1)));
    expect(convert(0.1, 'FLOAT64')).toBe('0.1');
    expect(() => convert(3.5e38, 'FLOAT32')).toThrow('overflow');
    for (const value of [NaN, Infinity, -Infinity])
        for (const dataType of DERIVED_DATA_TYPES)
            expect(() => convert(value, dataType)).toThrow('overflow');
});

test('设备级派生值保存 DTO 保留标准类型与整数处理并拒绝冲突', () => {
    const id = '00000000-0000-4000-8000-000000000001';
    const point = {
        id,
        name: '计数',
        kind: 'expression',
        valueType: 'number',
        dataType: 'INT8',
        rounding: 'truncate',
        expression: 'x',
        unitMode: 'fixed',
        inputs: [{ alias: 'x', pointId: id }],
        maxAgeSeconds: 300,
        visible: true,
    };
    const request = {
        name: '设备',
        device_code: 'typed_output',
        link_id: id,
        protocol_config_id: id,
        externalIo: { protocolConfigId: id, derivedPoints: [point] },
    };
    const saved = saveDeviceSchema.parse(request);
    const reopened = saveDeviceSchema.parse(JSON.parse(JSON.stringify(saved)));
    expect(reopened.externalIo?.derivedPoints?.[0]).toMatchObject({
        dataType: 'INT8',
        rounding: 'truncate',
        valueType: 'number',
    });
    expect(
        saveDeviceSchema.safeParse({
            ...request,
            externalIo: { protocolConfigId: id, derivedPoints: [{ ...point, dataType: 'BOOL' }] },
        }).success
    ).toBe(false);
});
