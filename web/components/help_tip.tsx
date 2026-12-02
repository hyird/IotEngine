import { QuestionCircleOutlined } from '@ant-design/icons';
import { Tooltip } from 'antd';
import type { ReactNode } from 'react';

export interface HelpTipProps {
    title: ReactNode;
    ariaLabel?: string;
}

/** 紧凑问号圆圈提示，用于替代冗余的页面、分组或表单说明文字。 */
export function HelpTip({ title, ariaLabel }: HelpTipProps) {
    const label = ariaLabel ?? (typeof title === 'string' ? title : '说明');
    return (
        <Tooltip title={title}>
            <button
                type="button"
                aria-label={label}
                className="inline-flex shrink-0 cursor-help items-center justify-center rounded-full border-0 bg-transparent p-0 text-slate-400 transition-colors hover:text-slate-600 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-600"
            >
                <QuestionCircleOutlined className="text-[13px]" />
            </button>
        </Tooltip>
    );
}
