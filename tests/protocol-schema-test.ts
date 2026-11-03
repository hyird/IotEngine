import { expect, test } from 'bun:test';

import {
    defaultConfig,
    getModbusDeviceTypeFormValues,
    getS7DeviceTypeFormValues,
    numberOrDefault,
} from '../web/pages/protocol/protocol.service';
import {
    dlt645PointCreateSchema,
    industrialConfigSchema,
    parseProtocolImport,
    protocolCreateSchema,
} from '../web/pages/protocol/protocol.schema';
import { derivedPointSchema } from '../web/utils/derived_point';

test('外部 IO 与采集协议平级，校验点位类型、单位和唯一标识', () => {
    const point = { id: '00000000-0000-4000-8000-000000000001', name: '电流', kind: 'AI', channel: 'AI0', unit: 'uA' };
    const input = { name: '外部 IO', protocol: 'ExternalIO', config: { points: [point] } };
    expect(protocolCreateSchema.safeParse(input).success).toBe(true);
    expect(protocolCreateSchema.safeParse({ ...input, config: { points: [point, point] } }).success).toBe(false);
    expect(protocolCreateSchema.safeParse({ ...input, config: { points: [{ ...point, channel: 'di0' }] } }).success).toBe(false);
    expect(protocolCreateSchema.safeParse({ ...input, config: { points: [point, { ...point, id: '00000000-0000-4000-8000-000000000002' }] } }).success).toBe(false);
    expect(protocolCreateSchema.safeParse({ ...input, config: { points: [{ ...point, unit: 'mA' }] } }).success).toBe(true);
    expect(protocolCreateSchema.safeParse({ ...input, config: { points: [{ ...point, unit: 'A' }] } }).success).toBe(false);
    expect(protocolCreateSchema.safeParse({ ...input, config: { points: [{ ...point, kind: 'DO' }] } }).success).toBe(false);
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
        const input = { name: '外部 IO', protocol: 'ExternalIO', config: { points: [point] } };
        expect(parseProtocolImport(JSON.stringify([input]), 'ExternalIO')[0].config.points)
            .toEqual([point]);
        expect(protocolCreateSchema.safeParse({
            ...input, config: { points: [{ ...point, group: 42 }] },
        }).success).toBe(false);
    }
});

test('读取上报缺省为五分钟，显式间隔与命令快速读取保持不变', () => {
    expect(defaultConfig().readInterval).toBe(300);
    for (const form of [getModbusDeviceTypeFormValues, getS7DeviceTypeFormValues]) {
        expect(form().readInterval).toBe(300);
        expect(form().commandFastReadInterval).toBe(1);
        for (const interval of [1, 5, 60, 300, 3600]) {
            const value = form({
                id: 'test', name: 'test', protocol: 'Modbus', enabled: true,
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
    expect(
        issuePaths({ ...point, inputs: [point.inputs[0], { ...point.inputs[0] }] })
    ).toEqual([['inputs']]);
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
            JSON.stringify([{
                name: '派生值分组',
                protocol: 'ExternalIO',
                config: {
                    points: [{
                        id: point.inputs[0].pointId,
                        name: '原始压力',
                        kind: 'AI',
                        channel: 'AI0',
                    }],
                    derivedPoints: [saved],
                },
            }]),
            'ExternalIO'
        );
        expect(imported.config.derivedPoints).toEqual([JSON.parse(JSON.stringify(saved))]);
        expect(derivedPointSchema.parse({ ...reopened, group: '' }).group).toBeUndefined();
    }
    const invalid = derivedPointSchema.safeParse({ ...point, group: 42 });
    expect(invalid.success).toBe(false);
    if (!invalid.success) expect(invalid.error.issues[0].path).toEqual(['group']);
});
