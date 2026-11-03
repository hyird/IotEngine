/**
 * 公式语法：与后端 service/utils/expression.h 的求值器一致（运算符、优先级、函数与参数个数、
 * 512 字符 / 128 节点 / 24 层嵌套上限、公式函数级别）。函数、运算符与常量的说明只在此维护一份，
 * 供编辑器高亮、补全、参数提示、悬停说明与表达式编辑弹窗使用；保存时仍以后端校验为准。
 *
 * 公式函数级别：1 为基础函数（任何支持派生点的边缘固件可计算），2 为扩展函数库。平台计算
 * （Collector 链路派生值、数据同步）可用全部函数；边缘节点计算的派生值需节点固件支持对应级别。
 */

export const FORMULA_MAX_LENGTH = 512;
export const FORMULA_BASIC_LEVEL = 1;
export const FORMULA_EXTENDED_LEVEL = 2;
/** 级别 2 函数在派生值编辑器中的标注。 */
export const FORMULA_EDGE_FIRMWARE_NOTICE = '需新版边缘固件';

export type FormulaFunctionCategory =
    | 'logic'
    | 'compare'
    | 'math'
    | 'trig'
    | 'engineering'
    | 'bit'
    | 'bcd';

export const FORMULA_FUNCTION_CATEGORIES: readonly {
    key: FormulaFunctionCategory;
    label: string;
}[] = [
    { key: 'logic', label: '逻辑' },
    { key: 'compare', label: '比较' },
    { key: 'math', label: '数学' },
    { key: 'trig', label: '三角（弧度）' },
    { key: 'engineering', label: '工程' },
    { key: 'bit', label: '位运算' },
    { key: 'bcd', label: 'BCD' },
];

export interface FormulaFunction {
    name: string;
    category: FormulaFunctionCategory;
    /** optional 参数只能出现在末尾；省略时补全只插入必填参数。 */
    params: readonly { name: string; description: string; optional?: boolean }[];
    description: string;
    example: string;
    /** 只使用必填参数时的公式函数级别。 */
    level: number;
    /** 使用可选参数时的公式函数级别（round(x, n) 为 2）。 */
    optionalLevel?: number;
}

const INTEGER_RANGE = '0 到 2^53−1 的整数';

export const FORMULA_FUNCTIONS: readonly FormulaFunction[] = [
    {
        name: 'if',
        category: 'logic',
        params: [
            { name: '条件', description: '非 0（或 true）视为成立' },
            { name: '真值', description: '条件成立时的结果' },
            { name: '假值', description: '条件不成立时的结果' },
        ],
        description: '条件成立时取真值，否则取假值；只计算被选中的分支。',
        example: 'if(x > 10, x * 2, 0)',
        level: 1,
    },
    {
        name: 'min',
        category: 'compare',
        params: [
            { name: 'a', description: '第一个值' },
            { name: 'b', description: '第二个值' },
        ],
        description: '取两个值中的较小值。',
        example: 'min(x, 100)',
        level: 1,
    },
    {
        name: 'max',
        category: 'compare',
        params: [
            { name: 'a', description: '第一个值' },
            { name: 'b', description: '第二个值' },
        ],
        description: '取两个值中的较大值。',
        example: 'max(x, 0)',
        level: 1,
    },
    {
        name: 'abs',
        category: 'math',
        params: [{ name: 'a', description: '任意数值' }],
        description: '绝对值。',
        example: 'abs(x - 50)',
        level: 1,
    },
    {
        name: 'sqrt',
        category: 'math',
        params: [{ name: 'a', description: '不小于 0 的数值' }],
        description: '平方根；参数为负数时计算报错。',
        example: 'sqrt(x)',
        level: 1,
    },
    {
        name: 'round',
        category: 'math',
        params: [
            { name: 'a', description: '任意数值' },
            {
                name: 'n',
                description: '保留的小数位数，0 到 15 的整数；省略时取整',
                optional: true,
            },
        ],
        description:
            '四舍五入（.5 远离 0）：round(a) 取整；round(a, n) 按 round(a × 10ⁿ) ÷ 10ⁿ 保留 n 位小数，n 不是 0 到 15 的整数时计算报错。两参数形式属于扩展函数。',
        example: 'round(x, 2)',
        level: 1,
        optionalLevel: 2,
    },
    {
        name: 'pow',
        category: 'math',
        params: [
            { name: 'a', description: '底数' },
            { name: 'b', description: '指数' },
        ],
        description:
            'a 的 b 次幂；0 的负数次幂、负数的非整数次幂或结果溢出时计算报错。pow(0, 0) 为 1。',
        example: 'pow(x, 2)',
        level: 2,
    },
    {
        name: 'exp',
        category: 'math',
        params: [{ name: 'a', description: '指数' }],
        description: 'e 的 a 次幂；结果溢出时计算报错。',
        example: 'exp(-x / 10)',
        level: 2,
    },
    {
        name: 'ln',
        category: 'math',
        params: [{ name: 'a', description: '大于 0 的数值' }],
        description: '自然对数（以 e 为底）；参数不大于 0 时计算报错。',
        example: 'ln(x)',
        level: 2,
    },
    {
        name: 'log10',
        category: 'math',
        params: [{ name: 'a', description: '大于 0 的数值' }],
        description: '以 10 为底的对数；参数不大于 0 时计算报错。',
        example: '20 * log10(x)',
        level: 2,
    },
    {
        name: 'floor',
        category: 'math',
        params: [{ name: 'a', description: '任意数值' }],
        description: '向下取整：不大于 a 的最大整数（floor(-2.5) 为 -3）。',
        example: 'floor(x / 60)',
        level: 2,
    },
    {
        name: 'ceil',
        category: 'math',
        params: [{ name: 'a', description: '任意数值' }],
        description: '向上取整：不小于 a 的最小整数（ceil(-2.5) 为 -2）。',
        example: 'ceil(x / 8)',
        level: 2,
    },
    {
        name: 'trunc',
        category: 'math',
        params: [{ name: 'a', description: '任意数值' }],
        description: '截去小数部分，向 0 取整（trunc(-2.7) 为 -2）。',
        example: 'trunc(x)',
        level: 2,
    },
    {
        name: 'sign',
        category: 'math',
        params: [{ name: 'a', description: '任意数值' }],
        description: '符号：正数得 1，负数得 -1，0 得 0。',
        example: 'sign(x) * sqrt(abs(x))',
        level: 2,
    },
    {
        name: 'sin',
        category: 'trig',
        params: [{ name: 'a', description: '角度（弧度）' }],
        description: '正弦；角度单位为弧度，角度值乘 pi / 180 换算为弧度。',
        example: 'sin(x * pi / 180)',
        level: 2,
    },
    {
        name: 'cos',
        category: 'trig',
        params: [{ name: 'a', description: '角度（弧度）' }],
        description: '余弦；角度单位为弧度。',
        example: 'cos(x * pi / 180)',
        level: 2,
    },
    {
        name: 'tan',
        category: 'trig',
        params: [{ name: 'a', description: '角度（弧度）' }],
        description: '正切；角度单位为弧度。',
        example: 'tan(x * pi / 180)',
        level: 2,
    },
    {
        name: 'asin',
        category: 'trig',
        params: [{ name: 'a', description: '-1 到 1 之间的数值' }],
        description: '反正弦，结果为弧度，范围 [-π/2, π/2]；参数超出 [-1, 1] 时计算报错。',
        example: 'asin(x) * 180 / pi',
        level: 2,
    },
    {
        name: 'acos',
        category: 'trig',
        params: [{ name: 'a', description: '-1 到 1 之间的数值' }],
        description: '反余弦，结果为弧度，范围 [0, π]；参数超出 [-1, 1] 时计算报错。',
        example: 'acos(x) * 180 / pi',
        level: 2,
    },
    {
        name: 'atan',
        category: 'trig',
        params: [{ name: 'a', description: '任意数值' }],
        description: '反正切，结果为弧度，范围 (-π/2, π/2)。',
        example: 'atan(x) * 180 / pi',
        level: 2,
    },
    {
        name: 'atan2',
        category: 'trig',
        params: [
            { name: 'y', description: '纵坐标' },
            { name: 'x', description: '横坐标' },
        ],
        description: '点 (x, y) 的方位角，结果为弧度，范围 [-π, π]；atan2(0, 0) 为 0。',
        example: 'atan2(x, 1) * 180 / pi',
        level: 2,
    },
    {
        name: 'clamp',
        category: 'engineering',
        params: [
            { name: 'x', description: '被限制的值' },
            { name: 'lo', description: '下限' },
            { name: 'hi', description: '上限，不小于下限' },
        ],
        description:
            '把 x 限制在 [lo, hi] 内：小于 lo 取 lo，大于 hi 取 hi；lo 大于 hi 时计算报错。',
        example: 'clamp(x, 0, 100)',
        level: 2,
    },
    {
        name: 'scale',
        category: 'engineering',
        params: [
            { name: 'x', description: '输入值' },
            { name: 'inLo', description: '输入下限' },
            { name: 'inHi', description: '输入上限，不等于输入下限' },
            { name: 'outLo', description: '输入下限对应的输出' },
            { name: 'outHi', description: '输入上限对应的输出' },
        ],
        description:
            '线性换算：outLo + (x − inLo) × (outHi − outLo) ÷ (inHi − inLo)。超出输入范围时按比例外推，不截断（需要时配合 clamp）；inLo 等于 inHi 时计算报错。',
        example: 'scale(x, 4, 20, 0, 100)',
        level: 2,
    },
    {
        name: 'between',
        category: 'engineering',
        params: [
            { name: 'x', description: '被判断的值' },
            { name: 'lo', description: '下限（含）' },
            { name: 'hi', description: '上限（含）' },
        ],
        description: 'lo ≤ x ≤ hi 时得 1，否则得 0（lo 大于 hi 时恒为 0）。',
        example: 'between(x, 10, 20)',
        level: 2,
    },
    {
        name: 'bit',
        category: 'bit',
        params: [
            { name: 'x', description: INTEGER_RANGE },
            { name: 'n', description: '位序号，0（最低位）到 52 的整数' },
        ],
        description: `取 x 的第 n 位，得 0 或 1；x 不是${INTEGER_RANGE}或 n 超出 0 到 52 时计算报错。`,
        example: 'bit(x, 3)',
        level: 2,
    },
    {
        name: 'bitand',
        category: 'bit',
        params: [
            { name: 'a', description: INTEGER_RANGE },
            { name: 'b', description: INTEGER_RANGE },
        ],
        description: `按位与；参数不是${INTEGER_RANGE}时计算报错。`,
        example: 'bitand(x, 255)',
        level: 2,
    },
    {
        name: 'bitor',
        category: 'bit',
        params: [
            { name: 'a', description: INTEGER_RANGE },
            { name: 'b', description: INTEGER_RANGE },
        ],
        description: `按位或；参数不是${INTEGER_RANGE}时计算报错。`,
        example: 'bitor(x, 1)',
        level: 2,
    },
    {
        name: 'bitxor',
        category: 'bit',
        params: [
            { name: 'a', description: INTEGER_RANGE },
            { name: 'b', description: INTEGER_RANGE },
        ],
        description: `按位异或；参数不是${INTEGER_RANGE}时计算报错。`,
        example: 'bitxor(x, 65535)',
        level: 2,
    },
    {
        name: 'shl',
        category: 'bit',
        params: [
            { name: 'a', description: INTEGER_RANGE },
            { name: 'n', description: `左移位数，${INTEGER_RANGE}` },
        ],
        description: `左移 n 位（a × 2ⁿ）；参数不是${INTEGER_RANGE}或结果超过 2^53−1 时计算报错。`,
        example: 'shl(x, 8)',
        level: 2,
    },
    {
        name: 'shr',
        category: 'bit',
        params: [
            { name: 'a', description: INTEGER_RANGE },
            { name: 'n', description: `右移位数，${INTEGER_RANGE}` },
        ],
        description: `右移 n 位（a 整除 2ⁿ，n 大于 52 时为 0）；参数不是${INTEGER_RANGE}时计算报错。`,
        example: 'shr(x, 8)',
        level: 2,
    },
    {
        name: 'bcd2dec',
        category: 'bcd',
        params: [{ name: 'x', description: `BCD 码，${INTEGER_RANGE}` }],
        description:
            'BCD 码转十进制：每 4 位表示一位十进制数（4660 即 0x1234 转为 1234）；任一半字节大于 9 或参数不是允许的整数时计算报错。',
        example: 'bcd2dec(x)',
        level: 2,
    },
    {
        name: 'dec2bcd',
        category: 'bcd',
        params: [{ name: 'x', description: `非负整数，${INTEGER_RANGE}` }],
        description:
            '十进制转 BCD 码（1234 转为 4660，即 0x1234）；参数不是非负整数或结果超过 2^53−1 时计算报错。',
        example: 'dec2bcd(x)',
        level: 2,
    },
];

export interface FormulaConstant {
    name: string;
    description: string;
    level: number;
}

export const FORMULA_CONSTANTS: readonly FormulaConstant[] = [
    { name: 'true', description: '布尔真，参与计算时等于 1', level: 1 },
    { name: 'false', description: '布尔假，参与计算时等于 0', level: 1 },
    { name: 'pi', description: '圆周率 π ≈ 3.141592653589793', level: 2 },
];

export interface FormulaOperator {
    symbol: string;
    /** 二元运算符的结合强度（与后端一致，越大越先算）；一元运算符为 null，始终最先计算。 */
    binding: number | null;
    description: string;
    example: string;
}

/** 按优先级从高到低排列。 */
export const FORMULA_OPERATORS: readonly FormulaOperator[] = [
    { symbol: '!', binding: null, description: '逻辑非：0 得 1，非 0 得 0', example: '!(x > 0)' },
    { symbol: '-', binding: null, description: '取负', example: '-x' },
    { symbol: '+', binding: null, description: '取正（原值）', example: '+x' },
    { symbol: '*', binding: 5, description: '乘', example: 'x * 2' },
    { symbol: '/', binding: 5, description: '除；除数为 0 时计算报错', example: 'x / 10' },
    {
        symbol: '%',
        binding: 5,
        description: '取余（浮点余数）；除数为 0 时报错',
        example: 'x % 60',
    },
    { symbol: '+', binding: 4, description: '加', example: 'x + 1' },
    { symbol: '-', binding: 4, description: '减', example: 'x - 1' },
    { symbol: '<', binding: 3, description: '小于，成立得 1，否则 0', example: 'x < 10' },
    { symbol: '>', binding: 3, description: '大于', example: 'x > 10' },
    { symbol: '<=', binding: 3, description: '小于等于', example: 'x <= 10' },
    { symbol: '>=', binding: 3, description: '大于等于', example: 'x >= 10' },
    { symbol: '==', binding: 2, description: '等于', example: 'x == 1' },
    { symbol: '!=', binding: 2, description: '不等于', example: 'x != 0' },
    {
        symbol: '&&',
        binding: 1,
        description: '逻辑与；左侧为 0 时不计算右侧',
        example: 'x > 0 && x < 10',
    },
    {
        symbol: '||',
        binding: 0,
        description: '逻辑或；左侧非 0 时不计算右侧',
        example: 'x < 0 || x > 10',
    },
];

/** 运算符的优先级序号（1 最高），用于展示。 */
export const formulaOperatorRank = (operator: FormulaOperator) =>
    operator.binding === null ? 1 : 7 - operator.binding;

/**
 * 函数补全与插入使用的 snippet 模板：只含必填参数，参数为可 Tab 跳转的占位符，最后一次 Tab
 * 跳到右括号之后。
 */
export const formulaFunctionSnippet = (fn: FormulaFunction) =>
    `${fn.name}(${fn.params
        .filter((param) => !param.optional)
        .map((param) => `\${${param.name}}`)
        .join(', ')})\${}`;

/** 函数签名，可选参数写作 [, n]。 */
export const formulaFunctionSignature = (fn: FormulaFunction) =>
    `${fn.name}(${fn.params
        .map((param, index) =>
            param.optional
                ? `[${index > 0 ? ', ' : ''}${param.name}]`
                : `${index > 0 ? ', ' : ''}${param.name}`
        )
        .join('')})`;

/** 派生值编辑器中函数的边缘固件标注；基础函数为 null。 */
export const formulaFunctionEdgeNotice = (fn: FormulaFunction) =>
    fn.level > FORMULA_BASIC_LEVEL
        ? FORMULA_EDGE_FIRMWARE_NOTICE
        : (fn.optionalLevel ?? fn.level) > FORMULA_BASIC_LEVEL
          ? `${formulaFunctionSignature(fn).replace(/[[\]]/g, '')} ${FORMULA_EDGE_FIRMWARE_NOTICE}`
          : null;

export const findFormulaFunction = (name: string) =>
    FORMULA_FUNCTIONS.find((fn) => fn.name === name);

export interface FormulaCall {
    fn: FormulaFunction;
    /** 光标所在参数序号（从 0 开始）。 */
    argument: number;
    /** 函数名起始位置。 */
    from: number;
}

/** 光标所在的最内层已知函数调用及当前参数序号，供参数提示使用；不在调用内时返回 null。 */
export function formulaCallAt(text: string, position: number): FormulaCall | null {
    let depth = 0;
    let argument = 0;
    for (let index = position - 1; index >= 0; index -= 1) {
        const character = text[index];
        if (character === ')') depth += 1;
        else if (character === ',' && depth === 0) argument += 1;
        else if (character === '(') {
            if (depth > 0) {
                depth -= 1;
                continue;
            }
            let end = index;
            while (end > 0 && ' \t\r\n'.includes(text[end - 1])) end -= 1;
            let start = end;
            while (start > 0 && /[A-Za-z0-9_]/.test(text[start - 1])) start -= 1;
            const fn = findFormulaFunction(text.slice(start, end));
            if (fn) return { fn, argument, from: start };
            // 普通括号内的逗号不属于外层调用，继续向外查找时重新计数。
            argument = 0;
        }
    }
    return null;
}

export interface FormulaIssue {
    from: number;
    to: number;
    message: string;
}

const FUNCTIONS = new Map(FORMULA_FUNCTIONS.map((item) => [item.name, item]));
const CONSTANT_LEVELS = new Map(FORMULA_CONSTANTS.map((item) => [item.name, item.level]));
/** 与后端一致的函数参数个数上限（scale 为 5 个）。 */
const MAX_ARGUMENTS = 5;
const PRECEDENCE: Record<string, number> = Object.fromEntries(
    FORMULA_OPERATORS.flatMap((operator) =>
        operator.binding === null ? [] : [[operator.symbol, operator.binding] as const]
    )
);
/** 双字符运算符在前，与后端按顺序最长匹配一致。 */
const BINARY_OPERATORS = Object.keys(PRECEDENCE).sort((a, b) => b.length - a.length);
const IDENTIFIER = /[A-Za-z_][A-Za-z0-9_]*/y;
/** 与 std::from_chars(double, general) 接受的十进制形式一致。 */
const NUMBER = /(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?/y;

class FormulaSyntaxError extends Error {
    constructor(
        message: string,
        readonly from: number,
        readonly to: number
    ) {
        super(message);
    }
}

class FormulaParser {
    private position = 0;
    private nodes = 0;
    readonly variables: { name: string; from: number; to: number }[] = [];
    /** 使用到的函数与常量及其级别（去重，按首次出现顺序），与后端 functionsAbove 命名一致。 */
    readonly features: { name: string; level: number }[] = [];

    constructor(private readonly text: string) {}

    parseAll() {
        this.parse(0, 0);
        this.space();
        if (this.position !== this.text.length) {
            const rest = this.text.slice(this.position);
            const single = ['&', '|', '=', '!'].includes(rest[0]);
            this.fail(single ? `不支持的运算符 ${rest[0]}` : '此处需要运算符或结束', 1);
        }
    }

    private fail(message: string, length = 1): never {
        const from = Math.min(this.position, this.text.length);
        throw new FormulaSyntaxError(message, from, Math.min(from + length, this.text.length));
    }

    private space() {
        while (this.position < this.text.length && ' \t\r\n'.includes(this.text[this.position]))
            this.position += 1;
    }

    private take(token: string) {
        this.space();
        if (!this.text.startsWith(token, this.position)) return false;
        this.position += token.length;
        return true;
    }

    private add() {
        if (this.nodes >= 128) this.fail('公式过于复杂（最多 128 个节点）');
        this.nodes += 1;
    }

    private use(name: string, level: number) {
        if (!this.features.some((item) => item.name === name && item.level === level))
            this.features.push({ name, level });
    }

    private atom(depth: number): void {
        if (depth > 24) this.fail('公式嵌套过深（最多 24 层）');
        if (this.take('(')) {
            this.parse(0, depth + 1);
            if (!this.take(')')) this.fail('缺少右括号 )');
            return;
        }
        for (const op of ['!', '-', '+']) {
            if (this.take(op)) {
                this.atom(depth + 1);
                this.add();
                return;
            }
        }
        this.space();
        const start = this.position;
        IDENTIFIER.lastIndex = start;
        const identifier = IDENTIFIER.exec(this.text);
        if (identifier) {
            const name = identifier[0];
            this.position = start + name.length;
            const constant = CONSTANT_LEVELS.get(name);
            if (constant !== undefined) {
                this.use(name, constant);
                this.add();
                return;
            }
            if (this.take('(')) {
                let count = 1;
                this.parse(0, depth + 1);
                while (this.take(',')) {
                    if (count === MAX_ARGUMENTS) this.fail('函数参数过多');
                    this.parse(0, depth + 1);
                    count += 1;
                }
                if (!this.take(')')) this.fail('缺少右括号 )');
                const fn = FUNCTIONS.get(name);
                if (fn === undefined)
                    throw new FormulaSyntaxError(`未知函数 ${name}`, start, start + name.length);
                const maximum = fn.params.length;
                const minimum = fn.params.filter((param) => !param.optional).length;
                if (count < minimum || count > maximum)
                    throw new FormulaSyntaxError(
                        minimum === maximum
                            ? `函数 ${name} 需要 ${minimum} 个参数`
                            : `函数 ${name} 需要 ${minimum} 到 ${maximum} 个参数`,
                        start,
                        this.position
                    );
                if (count > minimum && fn.optionalLevel !== undefined)
                    this.use(
                        `${name}(${fn.params.map((param) => param.name).join(', ')})`,
                        fn.optionalLevel
                    );
                else this.use(name, fn.level);
                this.add();
                return;
            }
            this.variables.push({ name, from: start, to: start + name.length });
            this.add();
            return;
        }
        NUMBER.lastIndex = start;
        const number = NUMBER.exec(this.text);
        if (!number || !Number.isFinite(Number(number[0])))
            this.fail(
                this.position >= this.text.length ? '公式不完整' : '此处需要数值、变量、函数或括号'
            );
        this.position = start + number[0].length;
        this.add();
    }

    private parse(minimum: number, depth: number): void {
        this.atom(depth);
        for (;;) {
            this.space();
            const op = BINARY_OPERATORS.find((candidate) =>
                this.text.startsWith(candidate, this.position)
            );
            if (op === undefined || PRECEDENCE[op] < minimum) return;
            this.position += op.length;
            this.parse(PRECEDENCE[op] + 1, depth + 1);
            this.add();
        }
    }
}

/**
 * 定位公式中的第一个错误；variables 为允许引用的变量名。返回 null 表示语法与变量均有效
 * （运行期错误如除零由后端测试接口报告）。
 */
export function findFormulaIssue(text: string, variables: readonly string[]): FormulaIssue | null {
    if (!text.trim()) return { from: 0, to: text.length, message: '请输入公式' };
    if (text.length > FORMULA_MAX_LENGTH)
        return {
            from: FORMULA_MAX_LENGTH,
            to: text.length,
            message: `公式不能超过 ${FORMULA_MAX_LENGTH} 个字符`,
        };
    const parser = new FormulaParser(text);
    try {
        parser.parseAll();
    } catch (error) {
        if (error instanceof FormulaSyntaxError)
            return { from: error.from, to: error.to, message: error.message };
        throw error;
    }
    const unknown = parser.variables.find((variable) => !variables.includes(variable.name));
    if (unknown)
        return {
            from: unknown.from,
            to: unknown.to,
            message: variables.length
                ? `未知变量 ${unknown.name}，可用变量：${variables.join('、')}`
                : `未知变量 ${unknown.name}`,
        };
    return null;
}

/** 公式中引用的变量（去重，按出现顺序）；语法无效时返回 null。 */
export function formulaVariables(text: string): string[] | null {
    const parser = new FormulaParser(text);
    try {
        parser.parseAll();
    } catch (error) {
        if (error instanceof FormulaSyntaxError) return null;
        throw error;
    }
    return [...new Set(parser.variables.map((variable) => variable.name))];
}

export interface FormulaLevel {
    /** 计算公式所需的公式函数级别（至少为 1）。 */
    level: number;
    /** 需要级别 2 及以上的函数与常量，两参数 round 写作 round(a, n)。 */
    extended: string[];
}

/** 公式所需的公式函数级别，与后端 requiredFunctionLevel 一致；语法无效时返回 null。 */
export function formulaLevel(text: string): FormulaLevel | null {
    const parser = new FormulaParser(text);
    try {
        parser.parseAll();
    } catch (error) {
        if (error instanceof FormulaSyntaxError) return null;
        throw error;
    }
    return {
        level: Math.max(FORMULA_BASIC_LEVEL, ...parser.features.map((item) => item.level)),
        extended: parser.features
            .filter((item) => item.level > FORMULA_BASIC_LEVEL)
            .map((item) => item.name),
    };
}
