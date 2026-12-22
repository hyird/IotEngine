import { expect, test } from 'bun:test';
import {
    parseProtocolImport,
    protocolCreateSchema,
    protocolUpdateSchema,
} from '../../../web/pages/protocol/protocol.schema';

const config = (position: string | number, length: number, digits: number) => ({
    responseMode: 'M3',
    storagePolicy: 'report',
    funcs: [
        {
            id: 'custom-function',
            funcCode: 'E1',
            dir: 'UP',
            name: '扩展数据',
            elements: [
                { id: 'custom-element', name: '自定义量', position, encode: 'BCD', length, digits },
            ],
        },
    ],
});

test('SL651 custom and extended identifiers follow the wire data definition', () => {
    for (const value of [config('AB12', 2, 2), config('FFB028', 5, 0)]) {
        expect(
            protocolCreateSchema.safeParse({ name: '自定义协议', protocol: 'SL651', config: value })
                .success
        ).toBe(true);
        expect(protocolUpdateSchema.safeParse({ config: value }).success).toBe(true);
    }
});

test('SL651 create and update reject mismatched guides, lengths and precision', () => {
    for (const value of [
        config('3912', 3, 2),
        config('3912', 2, 3),
        config('01', 1, 0),
        config('FF12', 2, 2),
        config('AB18', 3, 8),
    ]) {
        expect(
            protocolCreateSchema.safeParse({ name: '错误协议', protocol: 'SL651', config: value })
                .success
        ).toBe(false);
        expect(protocolUpdateSchema.safeParse({ config: value }).success).toBe(false);
    }
});

test('SL651 fixed positions do not require a guide and validate byte bounds', () => {
    const fixed = config(8, 2, 2);
    Object.assign(fixed.funcs[0].elements[0], { positionMode: 'OFFSET' });
    expect(protocolUpdateSchema.safeParse({ config: fixed }).success).toBe(true);
    for (const position of [-1, 0.5, 8388607, '8']) {
        Object.assign(fixed.funcs[0].elements[0], { position });
        expect(protocolUpdateSchema.safeParse({ config: fixed }).success).toBe(false);
    }
    const wrongGuideType = config(3912, 2, 2);
    expect(protocolUpdateSchema.safeParse({ config: wrongGuideType }).success).toBe(false);
});

test('SL651 import migrates both element arrays without losing unrelated fields or order', () => {
    const legacy = {
        name: '旧配置',
        protocol: 'SL651',
        config: {
            responseMode: 'M3',
            storagePolicy: 'report',
            funcs: [
                {
                    funcCode: 'E1',
                    dir: 'DOWN',
                    elements: [
                        {
                            name: '引导',
                            positionMode: null,
                            guideHex: '39 12',
                            byteOffset: 17,
                            encode: 'BCD',
                            length: 2,
                            digits: 2,
                            custom: 'keep',
                        },
                        {
                            name: '偏移',
                            guideHex: '3912',
                            positionMode: 'OFFSET',
                            byteOffset: ' 00000008 ',
                            encode: 'BCD',
                            length: 2,
                            digits: 2,
                        },
                    ],
                    responseElements: [
                        { name: '应答', guideHex: '3912', encode: 'BCD', length: 2, digits: 2 },
                    ],
                },
            ],
        },
    };
    const [imported] = parseProtocolImport(JSON.stringify([legacy]), 'SL651');
    const funcs = imported.config.funcs as typeof legacy.config.funcs;
    expect(funcs[0].elements).toEqual([
        { name: '引导', position: '3912', encode: 'BCD', length: 2, digits: 2, custom: 'keep' },
        { name: '偏移', position: 8, positionMode: 'OFFSET', encode: 'BCD', length: 2, digits: 2 },
    ]);
    expect(funcs[0].responseElements).toEqual([
        { name: '应答', position: '3912', encode: 'BCD', length: 2, digits: 2 },
    ]);
    expect(protocolUpdateSchema.safeParse({ config: legacy.config }).success).toBe(false);
    const alreadyMigrated = structuredClone(legacy);
    Object.assign(alreadyMigrated.config.funcs[0].elements[0], { position: '3810' });
    alreadyMigrated.config.funcs[0].elements[0].length = 2;
    alreadyMigrated.config.funcs[0].elements[0].digits = 0;
    const [reimported] = parseProtocolImport(JSON.stringify([alreadyMigrated]), 'SL651');
    const reimportedFuncs = reimported.config.funcs as typeof legacy.config.funcs;
    expect((reimportedFuncs[0].elements[0] as Record<string, unknown>).position).toBe('3810');
});

test('SL651 import reports the invalid response position before saving', () => {
    const value = config('3912', 2, 2);
    Object.assign(value.funcs[0], {
        responseElements: [
            {
                positionMode: 'OFFSET',
                byteOffset: 'bad-offset',
                encode: 'BCD',
                length: 2,
                digits: 2,
            },
        ],
    });
    expect(() =>
        parseProtocolImport(
            JSON.stringify([{ name: '异常配置', protocol: 'SL651', config: value }]),
            'SL651'
        )
    ).toThrow('funcs.0.responseElements.0');
});
