import { ExpandOutlined } from '@ant-design/icons';
import { Button, Form } from 'antd';
import { useState } from 'react';
import {
    FormulaCodeEditor,
    type FormulaValidate,
    type FormulaVariable,
} from '@/components/formula_code_editor';
import { FormulaEditorModal, type FormulaTest } from '@/components/formula_editor_modal';

interface FormulaEditorProps {
    value?: string;
    onChange?: (value: string) => void;
    /** Form.Item 注入；失焦或弹窗写回时触发字段校验。 */
    onBlur?: () => void;
    /** 可引用的变量（同步规则为 x，派生值为输入别名）及其对应点位说明。 */
    variables: readonly FormulaVariable[];
    /** 无障碍名称。 */
    label: string;
    disabled?: boolean;
    placeholder?: string;
    /** 单行输入（条件表达式）。 */
    singleLine?: boolean;
    validate?: FormulaValidate;
    /** 展开编辑器测试区的试算；缺省时不显示测试区。 */
    test?: FormulaTest;
    /** Form.Item 注入的字段 id，供标签关联。 */
    id?: string;
    /** 派生值编辑器：标注需新版边缘固件的扩展函数；数据同步等平台计算不标注。 */
    edgeFirmwareNotice?: boolean;
}

/** 表单内嵌公式编辑器：代码编辑器 + 状态条上的“展开编辑器”弹窗。作为 AntD Form.Item 的受控子组件使用。 */
export function FormulaEditor({
    value = '',
    onChange,
    onBlur,
    variables,
    label,
    disabled = false,
    placeholder,
    singleLine = false,
    validate,
    test,
    id,
    edgeFirmwareNotice = false,
}: FormulaEditorProps) {
    const invalid = Form.Item.useStatus().status === 'error';
    const [session, setSession] = useState(0);
    const [expanded, setExpanded] = useState(false);
    return (
        <>
            <FormulaCodeEditor
                value={value}
                onChange={onChange}
                variables={variables}
                label={label}
                disabled={disabled}
                placeholder={placeholder}
                singleLine={singleLine}
                validate={validate}
                id={id}
                invalid={invalid}
                onBlur={onBlur}
                edgeFirmwareNotice={edgeFirmwareNotice}
                actions={
                    <Button
                        size="small"
                        type="text"
                        icon={<ExpandOutlined />}
                        disabled={disabled}
                        onClick={() => {
                            setSession((current) => current + 1);
                            setExpanded(true);
                        }}
                    >
                        展开编辑器
                    </Button>
                }
            />
            <FormulaEditorModal
                key={session}
                open={expanded}
                value={value}
                variables={variables}
                label={label}
                singleLine={singleLine}
                validate={validate}
                test={test}
                edgeFirmwareNotice={edgeFirmwareNotice}
                onOk={(next) => {
                    setExpanded(false);
                    if (next !== value) onChange?.(next);
                    onBlur?.();
                }}
                onCancel={() => setExpanded(false)}
            />
        </>
    );
}
