import { Button } from '@heroui/react/button';
import { Popover } from '@heroui/react/popover';
import { FileTree } from '@heroui-pro/react/file-tree';
import { ChevronDown, X } from 'lucide-react';
import {
    type AriaAttributes,
    type MouseEvent,
    type ReactElement,
    type ReactNode,
    useId,
    useMemo,
    useRef,
    useState,
} from 'react';

export interface DataNode {
    key: string;
    title: string;
    children?: readonly TreeDataNode[];
}

export type TreeDataNode = DataNode | { key: string; textValue: string; title: ReactElement };

interface GroupOption {
    value: string;
    title: string;
    disabled?: boolean;
    children?: readonly GroupOption[];
}

export interface TreeProps {
    'aria-label': string;
    treeData: readonly (TreeDataNode | GroupOption)[];
    titleRender?: (node: DataNode) => ReactNode;
    autoFocus?: boolean;
    showLine?: boolean;
    defaultExpandAll?: boolean;
    expandedKeys?: readonly string[];
    onExpand?: (keys: string[]) => void;
    selectedKeys: readonly string[];
    onSelect: (keys: string[]) => void;
}

// The keyboard context-menu command targets the focused row rather than its title.
function openRowMenu(event: MouseEvent<HTMLDivElement>) {
    const button = event.currentTarget.querySelector<HTMLButtonElement>(
        'button[aria-haspopup="menu"]'
    );
    if (button) {
        event.preventDefault();
        button.click();
    }
}

export function Tree({
    'aria-label': label,
    treeData,
    titleRender,
    showLine = false,
    autoFocus,
    defaultExpandAll,
    expandedKeys,
    onExpand,
    selectedKeys,
    onSelect,
}: TreeProps) {
    const { items, defaultExpandedKeys } = useMemo(() => {
        const defaultExpandedKeys: string[] = [];
        function renderItems(nodes: TreeProps['treeData']): ReactElement[] {
            return nodes.map((node) => {
                const key = 'value' in node ? node.value : node.key;
                const disabled = 'value' in node && node.disabled;
                const children = 'children' in node ? node.children : undefined;
                if (defaultExpandAll && children?.length) defaultExpandedKeys.push(key);
                const title =
                    titleRender && 'key' in node && !('textValue' in node)
                        ? titleRender(node)
                        : node.title;
                const text = 'textValue' in node ? node.textValue : node.title;
                return (
                    <FileTree.Item
                        key={key}
                        id={key}
                        textValue={disabled ? `${text}（已停用）` : text}
                        title={
                            disabled ? <span className="text-muted">{title}（已停用）</span> : title
                        }
                        onContextMenu={titleRender ? openRowMenu : undefined}
                        isDisabled={disabled}
                        className="min-w-0 data-[selected]:bg-accent-soft"
                    >
                        {children?.length ? renderItems(children) : null}
                    </FileTree.Item>
                );
            });
        }
        return { items: renderItems(treeData), defaultExpandedKeys };
    }, [treeData, defaultExpandAll, titleRender]);

    return (
        <FileTree
            aria-label={label}
            autoFocus={autoFocus}
            className="min-w-0 gap-0.5 [&_[data-slot=file-tree-checkbox]]:hidden [&:not(:has([data-has-child-items]))_[slot=chevron]]:hidden"
            showGuideLines={showLine}
            expandedKeys={expandedKeys}
            defaultExpandedKeys={defaultExpandedKeys}
            onExpandedChange={onExpand && ((keys) => onExpand(Array.from(keys, String)))}
            selectionMode="single"
            selectionBehavior="toggle"
            disabledBehavior="selection"
            shouldSelectOnPressUp
            escapeKeyBehavior="none"
            keyboardNavigationBehavior="tab"
            selectedKeys={selectedKeys}
            onSelectionChange={(keys) => {
                if (keys !== 'all') onSelect(Array.from(keys, String));
            }}
            renderEmptyState={() => `暂无${label}`}
        >
            {items}
        </FileTree>
    );
}

interface TreeSelectProps
    extends Pick<
        AriaAttributes,
        'aria-label' | 'aria-labelledby' | 'aria-describedby' | 'aria-required' | 'aria-invalid'
    > {
    id?: string;
    disabled?: boolean;
    value?: string;
    onChange?: (value: string | undefined) => void;
    treeData: readonly GroupOption[];
    allowClear?: boolean;
    treeDefaultExpandAll?: boolean;
    placeholder: string;
}

function groupName(nodes: readonly GroupOption[], value: string): string | undefined {
    for (const node of nodes) {
        if (node.value === value) return node.title;
        if (node.children) {
            const match = groupName(node.children, value);
            if (match !== undefined) return match;
        }
    }
}

export function TreeSelect({
    treeData,
    allowClear,
    treeDefaultExpandAll,
    value,
    onChange,
    placeholder,
    disabled,
    'aria-labelledby': labelledBy,
    'aria-required': required,
    'aria-invalid': invalid,
    ...field
}: TreeSelectProps) {
    const [open, setOpen] = useState(false);
    const trigger = useRef<HTMLButtonElement>(null);
    const textId = useId();
    const name = useMemo(
        () => (value ? (groupName(treeData, value) ?? value) : undefined),
        [treeData, value]
    );
    const canClear = allowClear && value && !disabled;
    return (
        <div className="relative w-full min-w-0">
            <Popover isOpen={open} onOpenChange={setOpen}>
                <Button
                    {...field}
                    ref={trigger}
                    aria-labelledby={labelledBy ? `${labelledBy} ${textId}` : undefined}
                    isDisabled={disabled}
                    fullWidth
                    variant="secondary"
                    className="justify-between border border-field-border bg-field px-3 font-normal text-field-foreground aria-invalid:border-danger"
                    render={(button) => (
                        <button
                            {...button}
                            type="button"
                            role="combobox"
                            aria-expanded={open}
                            aria-controls={button['aria-controls']}
                            aria-invalid={invalid}
                            aria-required={required}
                            aria-keyshortcuts={canClear ? 'Backspace Delete' : undefined}
                            onKeyDown={(event) => {
                                if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
                                    event.preventDefault();
                                    setOpen(true);
                                } else if (
                                    canClear &&
                                    (event.key === 'Backspace' || event.key === 'Delete')
                                ) {
                                    event.preventDefault();
                                    onChange?.(undefined);
                                } else {
                                    button.onKeyDown?.(event);
                                }
                            }}
                        />
                    )}
                >
                    <span id={textId} className={value ? 'truncate' : 'truncate text-muted'}>
                        {name ?? placeholder}
                    </span>
                    <ChevronDown
                        aria-hidden
                        className={
                            canClear ? 'invisible size-4 shrink-0' : 'size-4 shrink-0 text-muted'
                        }
                    />
                </Button>
                <Popover.Content placement="bottom start" className="w-(--trigger-width) p-0">
                    <Popover.Dialog aria-label="选择分组" className="max-h-72 overflow-y-auto p-1">
                        <Tree
                            aria-label="分组"
                            autoFocus
                            treeData={treeData}
                            defaultExpandAll={treeDefaultExpandAll}
                            selectedKeys={value ? [value] : []}
                            onSelect={([key]) => {
                                if (key !== undefined) onChange?.(key);
                                setOpen(false);
                            }}
                        />
                    </Popover.Dialog>
                </Popover.Content>
            </Popover>
            {canClear && (
                <Button
                    isIconOnly
                    size="sm"
                    variant="ghost"
                    aria-label="清空分组选择"
                    className="absolute end-1 top-1/2 size-7 min-w-7 -translate-y-1/2 text-muted"
                    onPress={() => {
                        onChange?.(undefined);
                        trigger.current?.focus();
                    }}
                >
                    <X aria-hidden className="size-4" />
                </Button>
            )}
        </div>
    );
}
