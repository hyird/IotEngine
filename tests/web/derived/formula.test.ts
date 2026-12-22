import { expect, test } from 'bun:test';

import {
    FORMULA_CONSTANTS,
    FORMULA_FUNCTION_CATEGORIES,
    FORMULA_FUNCTIONS,
    FORMULA_OPERATORS,
    findFormulaIssue,
    formulaCallAt,
    formulaFunctionEdgeNotice,
    formulaFunctionSignature,
    formulaFunctionSnippet,
    formulaLevel,
    formulaOperatorRank,
    formulaVariables,
} from '../../../web/utils/formula';

const issue = (text: string, variables: readonly string[] = ['x']) =>
    findFormulaIssue(text, variables);

test('接受后端求值器支持的全部语法', () => {
    for (const text of [
        'x',
        '-x + +x * !x',
        'x % 3 / 2 - 1',
        'x == 1 || x != 2 && x <= 3',
        'x >= 1 && x < 2 || x > 3',
        'if(x > 1e3, round(max(abs(x), 2.5) / 10), sqrt(min(x, .5e-1)))',
        'true + false * x',
        'round(x, 2) + pow(x, 2) * pi - scale(x, 4, 20, 0, 100) + bcd2dec(dec2bcd(x))',
        '(((x)))',
        ' x\t+\n1 ',
    ])
        expect(issue(text)).toBeNull();
    expect(formulaVariables('if(a > b, a, c) + a')).toEqual(['a', 'b', 'c']);
    expect(formulaVariables('sin + pi * x')).toEqual(['sin', 'x']);
    expect(formulaVariables('x +')).toBeNull();
});

test('在出错位置标注语法错误', () => {
    expect(issue('x +')).toMatchObject({ from: 3, message: '公式不完整' });
    expect(issue('(x + 1')).toMatchObject({ from: 6, message: '缺少右括号 )' });
    expect(issue('x & 1')).toMatchObject({ from: 2, to: 3, message: '不支持的运算符 &' });
    expect(issue('x = 1')).toMatchObject({ from: 2, message: '不支持的运算符 =' });
    expect(issue('x 1')).toMatchObject({ from: 2, message: '此处需要运算符或结束' });
    expect(issue('x * #')).toMatchObject({ from: 4, message: '此处需要数值、变量、函数或括号' });
    expect(issue('foo(x)')).toEqual({ from: 0, to: 3, message: '未知函数 foo' });
    expect(issue('x + min(x)')).toEqual({ from: 4, to: 10, message: '函数 min 需要 2 个参数' });
    expect(issue('round()')).toMatchObject({ message: '此处需要数值、变量、函数或括号' });
    expect(issue('round(x, 1, 2)')).toMatchObject({ message: '函数 round 需要 1 到 2 个参数' });
    expect(issue('if(x, 1, 2, 3)')).toMatchObject({ message: '函数 if 需要 3 个参数' });
    expect(issue('scale(x, 1, 2, 3, 4, 5)')).toMatchObject({ message: '函数参数过多' });
    expect(issue('pi(x)')).not.toBeNull();
    expect(issue('   ')).toMatchObject({ message: '请输入公式' });
});

test('变量只能引用可用变量，未知变量标在其位置', () => {
    expect(issue('x + y')).toEqual({ from: 4, to: 5, message: '未知变量 y，可用变量：x' });
    expect(issue('a + b', ['a', 'b'])).toBeNull();
    expect(issue('a + c', ['a', 'b'])).toEqual({
        from: 4,
        to: 5,
        message: '未知变量 c，可用变量：a、b',
    });
});

test('复杂度上限与后端一致', () => {
    expect(issue(`${'x+'.repeat(63)}x`)).toBeNull();
    expect(issue(`${'x+'.repeat(64)}x`)?.message).toBe('公式过于复杂（最多 128 个节点）');
    expect(issue(`${'('.repeat(24)}x${')'.repeat(24)}`)).toBeNull();
    expect(issue(`${'('.repeat(25)}x${')'.repeat(25)}`)?.message).toBe(
        '公式嵌套过深（最多 24 层）'
    );
    expect(issue('x'.repeat(513))?.message).toBe('公式不能超过 512 个字符');
});

test('函数目录的示例与参数个数与求值器一致', () => {
    for (const fn of FORMULA_FUNCTIONS) {
        expect(issue(fn.example)).toBeNull();
        const all = fn.params.map(() => 'x');
        const required = fn.params.filter((param) => !param.optional).map(() => 'x');
        expect(issue(`${fn.name}(${all.join(', ')})`)).toBeNull();
        expect(issue(`${fn.name}(${required.join(', ')})`)).toBeNull();
        expect(issue(`${fn.name}(${[...all, 'x'].join(', ')})`)).not.toBeNull();
        if (required.length > 1)
            expect(issue(`${fn.name}(${required.slice(1).join(', ')})`)).not.toBeNull();
        // snippet 的占位符替换成变量后即为合法调用。
        const template = formulaFunctionSnippet(fn);
        expect(template.endsWith(')${}')).toBe(true);
        expect(issue(template.replace('${}', '').replace(/\$\{[^}]+\}/g, 'x'))).toBeNull();
        expect(FORMULA_FUNCTION_CATEGORIES.some((category) => category.key === fn.category)).toBe(
            true
        );
        // 必填参数形式的级别即目录级别。
        expect(formulaLevel(`${fn.name}(${required.join(', ')})`)?.level).toBe(fn.level);
    }
    expect(FORMULA_FUNCTIONS.map((fn) => fn.name).sort()).toEqual([
        'abs',
        'acos',
        'asin',
        'atan',
        'atan2',
        'bcd2dec',
        'between',
        'bit',
        'bitand',
        'bitor',
        'bitxor',
        'ceil',
        'clamp',
        'cos',
        'dec2bcd',
        'exp',
        'floor',
        'if',
        'ln',
        'log10',
        'max',
        'min',
        'pow',
        'round',
        'scale',
        'shl',
        'shr',
        'sign',
        'sin',
        'sqrt',
        'tan',
        'trunc',
    ]);
    for (const constant of FORMULA_CONSTANTS) {
        expect(issue(constant.name)).toBeNull();
        expect(formulaLevel(constant.name)?.level).toBe(constant.level);
    }
});

test('公式函数级别：基础函数为 1，扩展函数、pi 与两参数 round 为 2', () => {
    expect(formulaLevel('if(x > 1, min(x, 2), max(abs(x), sqrt(x))) + round(x) + true')).toEqual({
        level: 1,
        extended: [],
    });
    expect(formulaLevel('round(x) + round(x, 1) + pi + pow(x, 2) + pow(x, 3)')).toEqual({
        level: 2,
        extended: ['round(a, n)', 'pi', 'pow'],
    });
    expect(formulaLevel('x +')).toBeNull();
    const round = FORMULA_FUNCTIONS.find((fn) => fn.name === 'round');
    expect(round && formulaFunctionSignature(round)).toBe('round(a[, n])');
    expect(round && formulaFunctionSnippet(round)).toBe('round(${a})${}');
    expect(round && formulaFunctionEdgeNotice(round)).toBe('round(a, n) 需新版边缘固件');
    const pow = FORMULA_FUNCTIONS.find((fn) => fn.name === 'pow');
    expect(pow && formulaFunctionEdgeNotice(pow)).toBe('需新版边缘固件');
    const min = FORMULA_FUNCTIONS.find((fn) => fn.name === 'min');
    expect(min && formulaFunctionEdgeNotice(min)).toBeNull();
});

test('运算符目录的示例均合法且按优先级排列', () => {
    for (const operator of FORMULA_OPERATORS) expect(issue(operator.example)).toBeNull();
    const ranks = FORMULA_OPERATORS.map(formulaOperatorRank);
    expect(ranks).toEqual([...ranks].sort((a, b) => a - b));
    // 目录之外的运算符被拒绝。
    expect(issue('x ** 2')).toMatchObject({ message: '此处需要数值、变量、函数或括号' });
    expect(issue('x === 1')).not.toBeNull();
});

test('参数提示定位最内层函数调用与当前参数', () => {
    const at = (text: string) => {
        const position = text.indexOf('|');
        const call = formulaCallAt(text.replace('|', ''), position);
        return call && { name: call.fn.name, argument: call.argument, from: call.from };
    };
    expect(at('if(|')).toEqual({ name: 'if', argument: 0, from: 0 });
    expect(at('if(x > 1, |')).toEqual({ name: 'if', argument: 1, from: 0 });
    expect(at('1 + if(x, max(x, |), 0)')).toEqual({ name: 'max', argument: 1, from: 10 });
    expect(at('1 + if(x, max(x, 2), |0)')).toEqual({ name: 'if', argument: 2, from: 4 });
    expect(at('if(x, (1 + 2), |')).toEqual({ name: 'if', argument: 2, from: 0 });
    expect(at('round (|x')).toEqual({ name: 'round', argument: 0, from: 0 });
    expect(at('(x, |')).toBeNull();
    expect(at('foo(|')).toBeNull();
    expect(at('max(x, 1)|')).toBeNull();
});
