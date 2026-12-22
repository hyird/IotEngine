import { memo, type ReactNode, useMemo } from 'react';
import { Tooltip } from '@/components/ui/popover';
import { getGroupKey, normalizeGroupName, UNGROUPED_GROUP_KEY } from '@/utils/group_key';

export interface DeviceCardItem {
    key: string | number;
    label: string;
    children: ReactNode;
    unit?: string;
    span?: number;
    group?: string;
    startNewRow?: boolean;
    tooltipLabel?: string;
}

interface DeviceCardSection {
    key: string;
    label: string;
    items: DeviceCardItem[];
}

interface DeviceCardProps {
    title: ReactNode;
    subtitle?: ReactNode;
    items: DeviceCardItem[];
    column?: number;
    extra?: ReactNode;
    onClick?: () => void;
    ariaLabel?: string;
}

const buildSections = (items: DeviceCardItem[]): DeviceCardSection[] => {
    const sections = new Map<string, DeviceCardSection>();
    for (const item of items) {
        const group = normalizeGroupName(item.group);
        const key = getGroupKey(group);
        const current = sections.get(key);
        if (current) current.items.push(item);
        else sections.set(key, { key, label: group || '未分组', items: [item] });
    }
    return [...sections.values()];
};

const DeviceValues = ({
    items,
    wide = false,
    columns,
}: {
    items: DeviceCardItem[];
    wide?: boolean;
    columns?: number;
}) => (
    <dl
        className="m-0 grid items-start gap-1"
        style={{
            gridTemplateColumns:
                columns === 2 || columns === 3
                    ? `repeat(${columns}, minmax(0, 1fr))`
                    : `repeat(auto-fit, minmax(min(100%, ${wide ? '76px' : '82px'}), 1fr))`,
        }}
    >
        {items.map((item) => (
            <div
                key={item.key}
                className="min-w-0 rounded bg-surface-secondary/80 px-1 py-0.5 text-xs leading-3.5"
                style={
                    item.span && item.span > 1
                        ? {
                              gridColumn:
                                  columns && item.span < columns ? `span ${item.span}` : '1 / -1',
                          }
                        : item.startNewRow
                          ? { gridColumnStart: 1 }
                          : undefined
                }
            >
                <Tooltip title={item.tooltipLabel ?? item.label}>
                    <dt className="min-w-0 truncate whitespace-nowrap text-center text-[11px] leading-3.5 text-muted">
                        {item.label}
                    </dt>
                </Tooltip>
                <dd
                    className={`m-0 min-w-0 text-center text-[12px] font-semibold leading-4 tabular-nums text-foreground ${
                        item.unit && !(item.span && item.span > 1)
                            ? 'flex items-baseline justify-center gap-0.5 whitespace-nowrap'
                            : 'truncate whitespace-nowrap'
                    }`}
                    title={
                        typeof item.children === 'string' || typeof item.children === 'number'
                            ? item.unit
                                ? `${item.children} ${item.unit}`
                                : String(item.children)
                            : undefined
                    }
                >
                    {item.unit && !(item.span && item.span > 1) ? (
                        <>
                            <span className="min-w-0 truncate">{item.children}</span>
                            <span className="shrink-0 whitespace-nowrap">{item.unit}</span>
                        </>
                    ) : (
                        item.children
                    )}
                </dd>
            </div>
        ))}
    </dl>
);

const DeviceCard = ({
    title,
    subtitle,
    items,
    column = 4,
    extra,
    onClick,
    ariaLabel,
}: DeviceCardProps) => {
    const sections = useMemo(() => buildSections(items), [items]);
    const hasGroupSections = sections.some((section) => section.key !== UNGROUPED_GROUP_KEY);

    const content = (
        <>
            <div className="min-w-0 text-[13px] font-semibold leading-4 text-foreground">
                {title}
            </div>
            {subtitle && <div className="text-[11px] leading-4 text-muted">{subtitle}</div>}
            <div className="h-px bg-default" />
            <div className="flex flex-col gap-1">
                {hasGroupSections ? (
                    sections.map((section) => (
                        <section
                            key={section.key}
                            className="flex flex-col border-t border-separator pt-0.5 first:border-0 first:pt-0"
                        >
                            <div className="flex shrink-0 items-center gap-1.5">
                                <span className="min-w-0 truncate whitespace-nowrap text-[11px] font-semibold leading-4 text-secondary">
                                    {section.label}
                                </span>
                                <span className="h-px flex-1 bg-default" />
                            </div>
                            <DeviceValues
                                items={section.items}
                                wide={column >= 8}
                                columns={column}
                            />
                        </section>
                    ))
                ) : (
                    <DeviceValues items={items} wide={column >= 8} columns={column} />
                )}
            </div>
            {extra && (
                <div className="mt-auto border-t border-separator pt-1 text-[11px] leading-4 text-muted">
                    {extra}
                </div>
            )}
        </>
    );
    const className =
        'flex h-full w-full flex-col gap-1 rounded-lg border border-separator/90 bg-surface px-2.5 py-2 text-left shadow-[0_2px_8px_rgba(15,23,42,0.05)] transition-[border-color,box-shadow,transform] duration-150 ease-out hover:border-border hover:shadow-[0_6px_16px_rgba(15,23,42,0.09)] motion-reduce:transition-none';

    if (onClick) {
        return (
            <button
                type="button"
                className={`${className} cursor-pointer active:scale-[0.99] motion-reduce:active:scale-100 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-focus`}
                aria-label={ariaLabel}
                onClick={onClick}
            >
                {content}
            </button>
        );
    }

    return <div className={className}>{content}</div>;
};

export default memo(DeviceCard);
