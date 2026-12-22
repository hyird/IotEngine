import { Tabs } from '@heroui/react/tabs';
import { type CSSProperties, type ReactNode, use, useState } from 'react';
import { TabListStateContext } from 'react-aria-components/Tabs';
import { twMerge } from 'tailwind-merge';

interface PageTab {
    key: string;
    label: ReactNode;
    children: ReactNode;
    forceRender?: boolean;
}

interface PageTabsProps {
    items: PageTab[];
    activeKey?: string;
    onChange?: (key: string) => void;
    size?: 'small';
    className?: string;
    classNames?: { body: string };
    styles?: { header: CSSProperties; body: CSSProperties };
}

function PageTabPanel({
    item,
    className,
    style,
}: {
    item: PageTab;
    className?: string;
    style?: CSSProperties;
}) {
    const selected = use(TabListStateContext)?.selectedKey === item.key;
    // Editors register fields eagerly; other panels retain their state after the first visit.
    const [visited, setVisited] = useState(selected);
    if (selected && !visited) setVisited(true);
    if (!visited && !item.forceRender) return null;

    return (
        <Tabs.Panel
            id={item.key}
            shouldForceMount
            hidden={!selected}
            className={twMerge(
                'mt-0 min-w-0 p-0 focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-focus',
                selected && className
            )}
            style={style}
        >
            {item.children}
        </Tabs.Panel>
    );
}

export function PageTabs({
    items,
    activeKey,
    onChange,
    size,
    className,
    classNames,
    styles,
}: PageTabsProps) {
    const compact = size === 'small';
    const selectedKey =
        activeKey === undefined || items.some((item) => item.key === activeKey)
            ? activeKey
            : items[0]?.key;
    return (
        <Tabs
            selectedKey={selectedKey}
            onSelectionChange={(key) => onChange?.(String(key))}
            keyboardActivation={onChange ? 'manual' : 'automatic'}
            className={twMerge('min-w-0', compact ? 'gap-2' : 'gap-4', className)}
        >
            <Tabs.List
                aria-label="内容分类"
                className="w-full min-w-0 shrink-0 overflow-x-auto border-b border-separator p-0"
                style={styles?.header}
            >
                {items.map(({ key, label }) => (
                    <Tabs.Tab
                        key={key}
                        id={key}
                        className={twMerge(
                            'w-auto flex-none rounded-none whitespace-nowrap data-[selected]:text-accent',
                            compact ? 'h-8 px-3' : 'h-10 px-4'
                        )}
                    >
                        {label}
                        <Tabs.Indicator className="top-auto bottom-0 h-0 rounded-none border-b-2 border-accent bg-transparent shadow-none" />
                    </Tabs.Tab>
                ))}
            </Tabs.List>
            {items.map((item) => (
                <PageTabPanel
                    key={item.key}
                    item={item}
                    className={classNames?.body}
                    style={styles?.body}
                />
            ))}
        </Tabs>
    );
}
