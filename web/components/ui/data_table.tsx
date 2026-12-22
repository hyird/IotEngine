import { Button } from '@heroui/react/button';
import { Spinner } from '@heroui/react/spinner';
import { Table } from '@heroui/react/table';
import { DataGrid, type DataGridColumn, type DataGridSelection } from '@heroui-pro/react/data-grid';
import { ChevronRight } from 'lucide-react';
import {
    type ComponentType,
    type CSSProperties,
    Fragment,
    type HTMLAttributes,
    type ReactNode,
    useEffect,
    useMemo,
    useRef,
    useState,
} from 'react';
import { Pagination, type PaginationProps } from '@/components/ui/pagination';

type RowKey = string | number;

type CellRenderer<T, Value> = {
    render?(value: Value, record: T, index: number): ReactNode;
};

type FieldColumn<T> = {
    [K in keyof T & string]: { dataIndex: K } & CellRenderer<T, T[K]>;
}[keyof T & string];

type Column<T> = {
    title: string;
    key?: string;
    width?: number;
    fixed?: 'left' | 'right';
    align?: 'right';
    ellipsis?: boolean;
} & (
    | FieldColumn<T>
    | ({ dataIndex: [keyof T & string, string] } & CellRenderer<T, unknown>)
    | ({ dataIndex?: never } & Required<CellRenderer<T, undefined>>)
);

export type ColumnsType<T> = Column<T>[];
export type TablePaginationConfig = Omit<
    PaginationProps,
    'current' | 'total' | 'simple' | 'onChange'
> & {
    current?: number;
    total?: number;
};

interface SortableRowProps extends HTMLAttributes<HTMLTableRowElement> {
    'data-row-key': string;
    'data-sort-disabled': boolean;
}

export interface TableProps<T extends object> {
    columns: ColumnsType<T>;
    dataSource?: readonly T[];
    rowKey: (keyof T & string) | ((record: T, index: number) => RowKey);
    className?: string;
    size?: 'small' | 'middle';
    tableLayout?: 'auto';
    scroll?: { x: number | 'max-content'; y?: number };
    sticky?: boolean | { getContainer: () => HTMLElement | Window };
    loading?: boolean;
    locale?: { emptyText: ReactNode };
    pagination: false | TablePaginationConfig;
    onChange?: (page: TablePaginationConfig) => void;
    selectedKey?: RowKey;
    onRowAction?: (record: T) => void;
    rowSelection?: {
        selectedRowKeys: RowKey[];
        onChange: (keys: RowKey[]) => void;
        getCheckboxProps?: (record: T) => { disabled: boolean };
    };
    expandable?: {
        expandedRowKeys: RowKey[];
        onExpandedRowsChange: (keys: RowKey[]) => void;
        expandedRowRender: (record: T, index: number) => ReactNode;
    };
    components?: { body: { row: ComponentType<SortableRowProps> } };
    onRow?: (record: T) => Pick<SortableRowProps, 'data-sort-disabled' | 'className'>;
}

interface Row<T> {
    id: RowKey;
    record: T;
    index: number;
}

function renderCell<T extends object>(column: Column<T>, { record, index }: Row<T>) {
    const { dataIndex } = column;
    let value: unknown;
    if (typeof dataIndex === 'string') {
        value = record[dataIndex];
    } else if (dataIndex) {
        const parent = record[dataIndex[0]];
        if (parent && typeof parent === 'object') value = Reflect.get(parent, dataIndex[1]);
    }
    const { render }: CellRenderer<T, unknown> = column;
    const cell = render ? render(value, record, index) : String(value ?? '');
    if (!column.ellipsis) return cell;
    return (
        <div
            className="truncate"
            style={{ maxWidth: column.width ?? '22rem' }}
            title={typeof cell === 'string' ? cell : undefined}
        >
            {cell}
        </div>
    );
}

function gridColumn<T extends object>(column: Column<T>): DataGridColumn<Row<T>> {
    const { width, title, fixed } = column;
    return {
        id: column.key ?? title,
        // 非可调整列的宽度由浏览器布局；预留两侧各 0.75rem 的单元格内边距。
        header: width ? (
            <span
                className="block truncate"
                style={{ width: `calc(${width}px - 1.5rem)` }}
                title={title}
            >
                {title}
            </span>
        ) : (
            title
        ),
        width,
        pinned: fixed === 'left' ? 'start' : fixed === 'right' ? 'end' : undefined,
        align: column.align === 'right' ? 'end' : undefined,
        cell: (row) => renderCell(column, row),
    };
}

// 详情抽屉的多个表格共用一个纵向滚区。横向滚区会截断 sticky 的包含块，
// 仅在这种嵌套布局下跟随外层滚动平移表头，不复制表头或同步横向滚动。
function useSharedHeader(sticky: TableProps<object>['sticky']) {
    const ref = useRef<HTMLDivElement>(null);
    useEffect(() => {
        const root = ref.current;
        if (!root || typeof sticky !== 'object') return;
        const container = sticky.getContainer();
        const update = () => {
            const table = root.querySelector('table');
            const header = table?.tHead;
            if (!table || !header) return;
            const top =
                container instanceof HTMLElement ? container.getBoundingClientRect().top : 0;
            const bounds = table.getBoundingClientRect();
            const offset = Math.max(
                0,
                Math.min(top - bounds.top, bounds.height - header.offsetHeight)
            );
            header.style.transform = `translateY(${offset}px)`;
        };
        const observer = new ResizeObserver(update);
        observer.observe(root);
        if (container instanceof HTMLElement) observer.observe(container);
        container.addEventListener('scroll', update, { passive: true });
        return () => {
            container.removeEventListener('scroll', update);
            observer.disconnect();
            root.querySelector('thead')?.style.removeProperty('transform');
        };
    }, [sticky]);
    return ref;
}

function cellClass({ fixed, align }: Pick<Column<object>, 'fixed' | 'align'>) {
    const pin =
        fixed === 'left'
            ? 'sticky start-0 z-10 bg-inherit border-e border-separator'
            : fixed === 'right'
              ? 'sticky end-0 z-10 bg-inherit border-s border-separator'
              : '';
    return `${align === 'right' ? 'text-end' : 'text-start'} ${pin}`;
}

// 跨列编辑面板和 dnd-kit 的行 ref 都需要直接控制原生 tr，无法用树形子行表示。
function EditableRows<T extends object>({
    rows,
    columns,
    components,
    onRow,
    expandable,
    tableLayout,
    label,
    empty,
}: Pick<TableProps<T>, 'columns' | 'components' | 'onRow' | 'expandable' | 'tableLayout'> & {
    rows: Row<T>[];
    label: string;
    empty: ReactNode;
}) {
    const BodyRow = components?.body.row ?? 'tr';
    const expanded = expandable && new Set(expandable.expandedRowKeys);
    return (
        <Table.ScrollContainer
            role="region"
            aria-label={label}
            tabIndex={0}
            className="min-h-0 overflow-auto rounded-xl focus-visible:outline-2 focus-visible:-outline-offset-2 focus-visible:outline-focus"
        >
            <table
                className={`w-full min-w-(--table-width) border-separate border-spacing-0 text-start text-sm tabular-nums ${tableLayout === 'auto' ? 'table-auto' : 'table-fixed'}`}
            >
                <caption className="sr-only">{label}</caption>
                <thead className="sticky top-0 z-20 text-xs font-medium text-muted">
                    <tr className="bg-surface-secondary">
                        {expandable && (
                            <th scope="col" className="w-11">
                                <span className="sr-only">展开详情</span>
                            </th>
                        )}
                        {columns.map((column) => (
                            <th
                                key={column.key ?? column.title}
                                scope="col"
                                className={`font-medium ${cellClass(column)}`}
                                style={{ width: column.width }}
                            >
                                {column.title}
                            </th>
                        ))}
                    </tr>
                </thead>
                <tbody className="[&_td]:border-b [&_td]:border-separator">
                    {rows.map((row) => {
                        const { record, id, index } = row;
                        const rowProps = onRow?.(record);
                        const open = expanded?.has(id);
                        return (
                            <Fragment key={id}>
                                <BodyRow
                                    data-row-key={String(id)}
                                    data-sort-disabled={rowProps?.['data-sort-disabled'] ?? false}
                                    className={`bg-surface hover:bg-surface-secondary ${rowProps?.className ?? ''}`}
                                >
                                    {expandable && (
                                        <td className="px-1! text-center">
                                            <Button
                                                isIconOnly
                                                size="sm"
                                                variant="ghost"
                                                aria-label={`${open ? '收起' : '展开'}第 ${index + 1} 行详情`}
                                                aria-expanded={open}
                                                onPress={() => {
                                                    const keys = expandable.expandedRowKeys;
                                                    expandable.onExpandedRowsChange(
                                                        open
                                                            ? keys.filter((key) => key !== id)
                                                            : [...keys, id]
                                                    );
                                                }}
                                            >
                                                <ChevronRight
                                                    aria-hidden
                                                    className={`size-4 ${open ? 'rotate-90' : ''}`}
                                                />
                                            </Button>
                                        </td>
                                    )}
                                    {columns.map((column) => (
                                        <td
                                            key={column.key ?? column.title}
                                            className={cellClass(column)}
                                        >
                                            {renderCell(column, row)}
                                        </td>
                                    ))}
                                </BodyRow>
                                {expandable && open && (
                                    <tr className="bg-surface-secondary">
                                        <td colSpan={columns.length + 1}>
                                            {expandable.expandedRowRender(record, index)}
                                        </td>
                                    </tr>
                                )}
                            </Fragment>
                        );
                    })}
                    {rows.length === 0 && (
                        <tr>
                            <td
                                colSpan={columns.length + Number(Boolean(expandable))}
                                className="py-12! text-center text-muted"
                            >
                                {empty}
                            </td>
                        </tr>
                    )}
                </tbody>
            </table>
        </Table.ScrollContainer>
    );
}

export function DataTable<T extends object>({
    columns,
    dataSource,
    rowKey,
    size,
    className,
    loading,
    pagination,
    onChange,
    rowSelection,
    selectedKey,
    onRowAction,
    scroll,
    sticky,
    locale,
    tableLayout,
    expandable,
    components,
    onRow,
}: TableProps<T>) {
    const root = useSharedHeader(sticky);
    const [localPage, setLocalPage] = useState(1);
    const total = pagination ? (pagination.total ?? dataSource?.length ?? 0) : 0;
    const pageSize = pagination ? pagination.pageSize : 0;
    const current = pagination
        ? (pagination.current ?? Math.min(localPage, Math.max(1, Math.ceil(total / pageSize))))
        : 1;
    const local = pagination && pagination.total === undefined;
    const start = local ? (current - 1) * pageSize : 0;
    const rows = useMemo(() => {
        const result: Row<T>[] = [];
        if (!dataSource) return result;
        const end = local ? Math.min(start + pageSize, dataSource.length) : dataSource.length;
        for (let i = start; i < end; i++) {
            const record = dataSource[i];
            const index = i - start;
            const key = typeof rowKey === 'function' ? rowKey(record, index) : record[rowKey];
            result.push({ record, index, id: typeof key === 'number' ? key : String(key) });
        }
        return result;
    }, [dataSource, rowKey, start, local, pageSize]);
    const editable = Boolean(expandable || components);
    const gridColumns = useMemo(
        () => (editable ? [] : columns.map(gridColumn<T>)),
        [columns, editable]
    );
    const disabled = rowSelection?.getCheckboxProps;
    const disabledKeys = disabled && new Set<RowKey>();
    if (disabled && disabledKeys) {
        for (const { id, record } of rows) {
            if (disabled(record).disabled) disabledKeys.add(id);
        }
    }
    const onSelectionChange = (keys: DataGridSelection) => {
        if (rowSelection) {
            const selected: RowKey[] = [];
            for (const { id } of rows) {
                if (!disabledKeys?.has(id) && (keys === 'all' || keys.has(id))) selected.push(id);
            }
            rowSelection.onChange(selected);
        } else if (onRowAction && keys !== 'all') {
            const row = rows.find(({ id }) => keys.has(id));
            if (row) onRowAction(row.record);
        }
    };
    const label = `${columns[0].title}列表`;
    const empty = loading ? null : (locale?.emptyText ?? '暂无数据');
    const density =
        size === 'small' ? '[&_td]:py-2' : size === 'middle' ? '[&_td]:py-3' : '[&_td]:py-4';
    const style = {
        '--table-width': typeof scroll?.x === 'number' ? `${scroll.x}px` : scroll?.x,
        maxHeight: scroll?.y ?? (sticky === true ? '100%' : undefined),
    } as CSSProperties;
    return (
        <div
            ref={root}
            aria-busy={loading}
            style={style}
            className={`relative flex min-h-0 min-w-0 flex-col [&_th]:whitespace-nowrap [&_th]:px-3 [&_th]:py-2.5 [&_td]:px-3 ${density} ${className ?? ''}`}
        >
            {editable ? (
                <EditableRows
                    rows={rows}
                    columns={columns}
                    label={label}
                    empty={empty}
                    expandable={expandable}
                    components={components}
                    onRow={onRow}
                    tableLayout={tableLayout}
                />
            ) : (
                <DataGrid
                    variant="secondary"
                    aria-label={label}
                    data={rows}
                    columns={gridColumns}
                    getRowId={(row) => row.id}
                    className="min-h-0 grid-rows-[minmax(0,1fr)] [&_tr[data-selected=true]>td]:bg-accent-soft"
                    contentClassName={`min-w-(--table-width) tabular-nums ${tableLayout === 'auto' ? 'table-auto' : ''}`}
                    scrollContainerClassName="@container min-h-0 overflow-auto"
                    stickyHeader={Boolean(sticky || scroll?.y)}
                    selectionMode={rowSelection ? 'multiple' : onRowAction ? 'single' : 'none'}
                    selectionBehavior={onRowAction ? 'replace' : 'toggle'}
                    selectedKeys={
                        rowSelection
                            ? new Set(rowSelection.selectedRowKeys)
                            : onRowAction
                              ? new Set(selectedKey == null ? [] : [selectedKey])
                              : undefined
                    }
                    onSelectionChange={rowSelection || onRowAction ? onSelectionChange : undefined}
                    showSelectionCheckboxes={Boolean(rowSelection)}
                    disabledKeys={disabledKeys}
                    renderEmptyState={() => (
                        <div className="sticky start-3 me-auto w-[calc(100cqi-1.5rem)] max-w-full whitespace-normal">
                            {empty}
                        </div>
                    )}
                />
            )}
            {pagination && (
                <div className="shrink-0 pt-3">
                    <Pagination
                        {...pagination}
                        total={total}
                        current={current}
                        onChange={(page, nextSize) => {
                            if (local) setLocalPage(page);
                            onChange?.({ ...pagination, current: page, pageSize: nextSize, total });
                        }}
                    />
                </div>
            )}
            {loading && (
                <div className="absolute inset-0 z-30 grid place-items-center bg-surface/65">
                    <Spinner aria-label="加载中" />
                </div>
            )}
        </div>
    );
}
