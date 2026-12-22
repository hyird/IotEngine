import { isObject } from '../shared/common.schema';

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

function migrateSl651Position(element: Record<string, unknown>) {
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

export function migrateSl651Config(config: unknown) {
    if (isObject(config) && Array.isArray(config.funcs)) {
        for (const func of config.funcs) {
            if (!isObject(func)) continue;
            if (func.elements === null) func.elements = [];
            if (func.responseElements === null) delete func.responseElements;
            for (const key of ['elements', 'responseElements']) {
                const elements = func[key];
                if (!Array.isArray(elements)) continue;
                for (const element of elements) {
                    if (isObject(element)) migrateSl651Position(element);
                }
            }
        }
    }
}
