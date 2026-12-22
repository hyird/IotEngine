import { Card, Space } from 'antd';
import type { ReactNode } from 'react';
import { HelpTip } from '@/components/help_tip';
import { SortableGroupList } from '@/components/sortable_group_list';
import { usePermissions } from '@/hooks/use_permission';

export type FormListRow = { id: string; key: number; name: number; fieldKey?: number };

interface CardField<T> {
    /** 为空时作为卡片底部的整行内容。 */
    label: string;
    /** 问号圆圈悬浮提示。 */
    tooltip?: ReactNode;
    render: (item: T, index: number) => ReactNode;
    /** 放在卡片标题区的操作。 */
    action?: boolean;
    /** 必填标记。 */
    required?: boolean;
}

/** 可编辑草稿项的小卡片：标签纵排，操作与拖拽手柄在标题区。 */
function FieldCard<T>({
    item,
    index,
    title,
    fields,
    dragHandle,
}: {
    item: T;
    index: number;
    title: ReactNode;
    fields: CardField<T>[];
    dragHandle: ReactNode;
}) {
    return (
        <Card
            size="small"
            className="h-full border-slate-200 shadow-[0_1px_4px_rgba(15,23,42,0.06)]"
            styles={{ body: { padding: 12 } }}
            title={title}
            extra={
                <Space size={4}>
                    {fields
                        .filter((field) => field.action)
                        .map((field) => (
                            <span key={field.label}>{field.render(item, index)}</span>
                        ))}
                    {dragHandle}
                </Space>
            }
        >
            <div className="flex flex-col gap-2">
                {fields
                    .filter((field) => !field.action)
                    .map((field) => (
                        <div key={field.label} className="min-w-0">
                            {field.label && (
                                <div className="mb-1 flex items-center gap-1 text-xs text-slate-500">
                                    <span>
                                        {field.required && (
                                            <span className="mr-0.5 text-red-500">*</span>
                                        )}
                                        {field.label}
                                    </span>
                                    {field.tooltip && <HelpTip title={field.tooltip} />}
                                </div>
                            )}
                            {field.render(item, index)}
                        </div>
                    ))}
            </div>
        </Card>
    );
}

/** Form.List 草稿的小卡片：拖动只调整草稿顺序，确认保存后才写入配置。 */
export function FormListCards({
    fields,
    move,
    details,
    title = (index) => `第 ${index + 1} 项`,
    disabled,
    minItemWidth = 320,
}: {
    fields: { key: number; name: number; fieldKey?: number }[];
    move: (from: number, to: number) => void;
    details: CardField<FormListRow>[];
    title?: (index: number) => ReactNode;
    disabled?: boolean;
    minItemWidth?: number;
}) {
    const { has } = usePermissions();
    return (
        <SortableGroupList<FormListRow>
            items={fields.map((field) => ({ ...field, id: String(field.key) }))}
            minItemWidth={minItemWidth}
            disabled={disabled || !has('iot:protocol:edit')}
            onReorder={async (next) => {
                const order = fields.map((field) => field.key);
                next.forEach((field, to) => {
                    const from = order.indexOf(field.key);
                    if (from === to) return;
                    move(from, to);
                    order.splice(to, 0, order.splice(from, 1)[0]);
                });
            }}
            renderItem={(row, dragHandle, index) => (
                <FieldCard
                    item={row}
                    index={index}
                    title={title(index)}
                    fields={details}
                    dragHandle={dragHandle}
                />
            )}
        />
    );
}
