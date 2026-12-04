import { z } from 'zod';

const sl651ElementSchema = z
    .object({
        position: z.union([z.string(), z.number()]),
        positionMode: z.enum(['GUIDE', 'OFFSET']).optional().default('GUIDE'),
        encode: z.enum(['BCD', 'HEX', 'DICT', 'JPEG', 'TIME_YYMMDDHHMMSS']),
        length: z.number().int().min(0).max(8388608),
        digits: z.number().int().min(0).max(7),
    })
    .passthrough()
    .superRefine((element, context) => {
        if (Object.hasOwn(element, 'guideHex') || Object.hasOwn(element, 'byteOffset')) {
            context.addIssue({ code: 'custom', message: '旧定位字段必须先迁移' });
        }
        if (element.positionMode === 'OFFSET') {
            if (
                typeof element.position !== 'number' ||
                !Number.isInteger(element.position) ||
                element.position < 0 ||
                element.position > 8388607 ||
                element.length < 1 ||
                element.position + element.length > 8388608
            )
                context.addIssue({
                    code: 'custom',
                    message: '固定位置的长度须大于零，偏移加长度不能超出正文上限',
                });
            return;
        }
        const guide = typeof element.position === 'string' ? element.position : '';
        if (!/^(?:[0-9a-fA-F]{4}|[fF]{2}[0-9a-fA-F]{4})$/.test(guide)) {
            context.addIssue({ code: 'custom', message: '引导符须为两字节，FF 扩展须为三字节' });
            return;
        }
        const lead = Number.parseInt(guide.slice(0, 2), 16);
        const definition = Number.parseInt(guide.slice(-2), 16);
        let valid = (lead === 255) === (guide.length === 6);
        if (lead < 240 || lead === 255) {
            valid &&=
                element.length > 0 &&
                element.length === definition >> 3 &&
                (element.encode !== 'BCD' || element.digits === (definition & 7));
        } else {
            valid &&= definition === lead;
            if (lead === 240) valid &&= element.length === 5;
            else if (lead === 241) valid &&= element.length === 6;
            else if (lead !== 242 && lead !== 243) valid &&= element.length > 0;
        }
        if (!valid)
            context.addIssue({
                code: 'custom',
                message: '引导符、长度或小数位不符合 SL651 数据定义',
            });
    });

export const sl651FunctionsSchema = z.array(
    z.object({
        funcCode: z.string().regex(/^[0-9a-fA-F]{2}$/, '功能码须为一个 HEX 字节'),
        dir: z.enum(['UP', 'DOWN']),
        elements: z.array(sl651ElementSchema),
        responseElements: z.array(sl651ElementSchema).optional(),
    })
);

export function validateSl651Config(
    config: Record<string, unknown>,
    context: z.RefinementCtx,
    requireAll: boolean
) {
    if (
        (requireAll || config.responseMode !== undefined) &&
        !['M1', 'M2', 'M3', 'M4'].includes(String(config.responseMode ?? ''))
    )
        context.addIssue({
            code: 'custom',
            path: ['config', 'responseMode'],
            message: '应答模式无效',
        });
    if (requireAll && !Array.isArray(config.funcs)) {
        context.addIssue({
            code: 'custom',
            path: ['config', 'funcs'],
            message: '功能码必须是数组',
        });
        return;
    }
    if (config.funcs !== undefined) {
        const result = sl651FunctionsSchema.safeParse(config.funcs);
        if (!result.success)
            for (const issue of result.error.issues)
                context.addIssue({
                    code: 'custom',
                    path: ['config', 'funcs', ...issue.path],
                    message: issue.message,
                });
    }
}

function migrateSl651Offset(value: unknown): unknown {
    if (typeof value !== 'string') return value ?? 0;
    const text = value.trim();
    if (/^0*[0-9]{1,7}$/.test(text)) return Number(text);
    if (text.length > 128) return value;
    // 用原始字符串确认小数部分为零，避免 Number 把历史小数舍入成整数。
    const match = /^(-?)([0-9]*)(?:\.([0-9]*))?(?:[eE]([+-]?[0-9]{1,4}))?$/.exec(text);
    if (!match) return value;
    const [, sign, whole, fraction = '', exponent = '0'] = match;
    const digits = (whole + fraction).replace(/^0+/, '');
    if (!whole && !fraction) return value;
    if (!digits) return 0;
    const integerDigits = digits.length + Number(exponent) - fraction.length;
    if (
        sign ||
        integerDigits < 1 ||
        integerDigits > 7 ||
        /[1-9]/.test(digits.slice(integerDigits))
    ) {
        return value;
    }
    const offset = Number(digits.slice(0, integerDigits).padEnd(integerDigits, '0'));
    return offset <= 8388607 ? offset : value;
}

export function migrateSl651Position(element: Record<string, unknown>) {
    if (element.positionMode === null) delete element.positionMode;
    if (!Object.hasOwn(element, 'position')) {
        if (element.positionMode === 'OFFSET') {
            element.position = migrateSl651Offset(element.byteOffset);
        } else {
            const guide = element.guideHex ?? '';
            element.position = typeof guide === 'string' ? guide.replace(/[ \t\r\n]/g, '') : guide;
        }
    }
    delete element.guideHex;
    delete element.byteOffset;
}
