import { Card } from '@heroui/react/card';
import { Separator } from '@heroui/react/separator';
import type { CSSProperties, ReactNode } from 'react';
import { twMerge } from 'tailwind-merge';

interface PanelProps {
    title?: ReactNode;
    extra?: ReactNode;
    children: ReactNode;
    size?: 'small';
    hoverable?: boolean;
    className?: string;
    classNames?: { body: string };
    styles?: { header?: CSSProperties; body?: CSSProperties };
}

export function Panel({
    title,
    extra,
    children,
    size,
    hoverable,
    className,
    classNames,
    styles,
}: PanelProps) {
    const compact = size === 'small';
    return (
        <Card
            className={twMerge(
                'min-w-0 gap-0 rounded-xl border border-border p-0 text-sm shadow-sm',
                hoverable && 'transition-shadow hover:shadow-md motion-reduce:transition-none',
                className
            )}
        >
            {(title != null || extra != null) && (
                <Card.Header
                    className={twMerge(
                        'shrink-0 flex-row flex-wrap items-center gap-2 border-b border-separator',
                        compact ? 'min-h-10 px-3 py-2' : 'min-h-12 px-4 py-3'
                    )}
                    style={styles?.header}
                >
                    {title != null && (
                        <Card.Title className="min-w-0 grow font-semibold">{title}</Card.Title>
                    )}
                    {extra}
                </Card.Header>
            )}
            <Card.Content
                className={twMerge(
                    'block min-h-0 min-w-0 flex-1 gap-0',
                    compact ? 'p-3' : 'p-4',
                    classNames?.body
                )}
                style={styles?.body}
            >
                {children}
            </Card.Content>
        </Card>
    );
}

interface DetailsListProps {
    items: { key: string; label: ReactNode; children: ReactNode; span?: 2 }[];
    column: 1 | { xs: 1; sm?: 2; lg?: 2 | 3 | 4 };
    bordered?: boolean;
    className?: string;
    styles?: { label: CSSProperties; content: CSSProperties };
}

const wideColumns = {
    2: 'lg:grid-cols-[repeat(2,fit-content(22%)_minmax(0,1fr))]',
    3: 'lg:grid-cols-[repeat(3,fit-content(15%)_minmax(0,1fr))]',
    4: 'lg:grid-cols-[repeat(4,fit-content(11%)_minmax(0,1fr))]',
};

export function DetailsList({ items, column, bordered, className, styles }: DetailsListProps) {
    const columns = column === 1 ? undefined : column;
    return (
        <dl
            className={twMerge(
                'grid grid-cols-[fit-content(40%)_minmax(0,1fr)] text-sm wrap-anywhere',
                columns?.sm && 'sm:grid-cols-[repeat(2,fit-content(22%)_minmax(0,1fr))]',
                columns?.lg && wideColumns[columns.lg],
                bordered
                    ? 'gap-px overflow-hidden rounded-lg border border-separator bg-surface'
                    : 'gap-x-3 gap-y-2',
                className
            )}
        >
            {items.map(({ key, label, children, span }) => (
                <div
                    key={key}
                    className={twMerge(
                        'col-span-2 grid grid-cols-subgrid',
                        span === 2 &&
                            (columns?.sm ? 'sm:col-span-4' : columns?.lg && 'lg:col-span-4'),
                        bordered && 'outline outline-separator'
                    )}
                >
                    <dt
                        className={twMerge(
                            'min-w-0 content-center text-muted',
                            bordered && 'bg-surface-secondary px-3 py-2 outline outline-separator'
                        )}
                        style={styles?.label}
                    >
                        {label}
                    </dt>
                    <dd
                        className={twMerge(
                            'col-start-2 -col-end-1 min-w-0 content-center text-foreground',
                            bordered && 'px-3 py-2'
                        )}
                        style={styles?.content}
                    >
                        {children}
                    </dd>
                </div>
            ))}
        </dl>
    );
}

interface SectionDividerProps {
    children?: ReactNode;
    plain?: boolean;
    className?: string;
    style?: CSSProperties;
}

export function SectionDivider({ children, plain, className, style }: SectionDividerProps) {
    if (children == null) {
        return (
            <Separator
                className={twMerge('my-4 border-t border-separator bg-transparent', className)}
                style={style}
            />
        );
    }
    return (
        <div className={twMerge('my-4 flex items-center gap-3', className)} style={style}>
            <h3 className={plain ? 'text-sm font-normal' : 'text-base font-medium'}>{children}</h3>
            <span aria-hidden="true" className="h-px flex-1 bg-separator" />
        </div>
    );
}
