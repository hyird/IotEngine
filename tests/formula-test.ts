import { expect, test } from 'bun:test';

import { findFormulaIssue, formulaVariables } from '../web/utils/formula';

const issue = (text: string, variables: readonly string[] = ['x']) => findFormulaIssue(text, variables);

test('接受后端求值器支持的全部语法', () => {
    for (const text of [
        'x',
        '-x + +x * !x',
        'x % 3 / 2 - 1',
        'x == 1 || x != 2 && x <= 3',
        'x >= 1 && x < 2 || x > 3',
        'if(x > 1e3, round(max(abs(x), 2.5) / 10), sqrt(min(x, .5e-1)))',
        'true + false * x',
        '(((x)))',
        ' x\t+\n1 ',
    ])
        expect(issue(text)).toBeNull();
    expect(formulaVariables('if(a > b, a, c) + a')).toEqual(['a', 'b', 'c']);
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
    expect(issue('if(x, 1, 2, 3)')).toMatchObject({ message: '函数参数过多' });
    expect(issue('   ')).toMatchObject({ message: '请输入公式' });
});

test('变量只能引用可用变量，未知变量标在其位置', () => {
    expect(issue('x + y')).toEqual({ from: 4, to: 5, message: '未知变量 y，可用变量：x' });
    expect(issue('a + b', ['a', 'b'])).toBeNull();
    expect(issue('a + c', ['a', 'b'])).toEqual({ from: 4, to: 5, message: '未知变量 c，可用变量：a、b' });
});

test('复杂度上限与后端一致', () => {
    expect(issue(`${'x+'.repeat(63)}x`)).toBeNull();
    expect(issue(`${'x+'.repeat(64)}x`)?.message).toBe('公式过于复杂（最多 128 个节点）');
    expect(issue(`${'('.repeat(24)}x${')'.repeat(24)}`)).toBeNull();
    expect(issue(`${'('.repeat(25)}x${')'.repeat(25)}`)?.message).toBe('公式嵌套过深（最多 24 层）');
    expect(issue('x'.repeat(513))?.message).toBe('公式不能超过 512 个字符');
});
