import { Input } from '@heroui/react/input';
import { ListBox } from '@heroui/react/list-box';
import { Pagination as Pager } from '@heroui/react/pagination';
import { Select } from '@heroui/react/select';
import type { ReactNode } from 'react';

export interface PaginationProps {
    current: number;
    pageSize: number;
    total: number;
    size?: 'small';
    simple?: boolean;
    showSizeChanger?: boolean;
    showTotal?: (total: number, range: [number, number]) => ReactNode;
    onChange: (page: number, pageSize: number) => void;
}

const pageSizes = [5, 10, 20, 50, 100];

function pageLinks(current: number, last: number) {
    if (last <= 7) return Array.from({ length: last }, (_, index) => index + 1);
    if (current <= 4) return [1, 2, 3, 4, 5, 'next', last] as const;
    if (current >= last - 3)
        return [1, 'prev', last - 4, last - 3, last - 2, last - 1, last] as const;
    return [1, 'prev', current - 1, current, current + 1, 'next', last] as const;
}

export function Pagination({
    current,
    pageSize,
    total,
    size,
    simple,
    showSizeChanger,
    showTotal,
    onChange,
}: PaginationProps) {
    const last = Math.max(1, Math.ceil(total / pageSize));
    const page = Math.min(current, last);
    const goTo = (next: number) => {
        const target = Math.max(1, Math.min(next, last));
        if (target !== page) onChange(target, pageSize);
    };

    return (
        <Pager
            aria-label="分页"
            size={size === 'small' ? 'sm' : 'md'}
            className="@container min-w-0 flex-row flex-wrap justify-end gap-2 tabular-nums"
        >
            {showTotal && (
                <Pager.Summary className="self-center whitespace-nowrap" aria-live="polite">
                    {showTotal(total, [
                        total ? (page - 1) * pageSize + 1 : 0,
                        Math.min(page * pageSize, total),
                    ])}
                </Pager.Summary>
            )}
            <Pager.Content className="self-center">
                <Pager.Item>
                    <Pager.Previous
                        aria-label="上一页"
                        isDisabled={page === 1}
                        onPress={() => goTo(page - 1)}
                    >
                        <Pager.PreviousIcon />
                    </Pager.Previous>
                </Pager.Item>
                {!simple &&
                    pageLinks(page, last).map((link) => (
                        <Pager.Item key={link} className="@max-md:hidden">
                            {typeof link === 'number' ? (
                                <Pager.Link
                                    aria-label={`第 ${link} 页`}
                                    isActive={page === link}
                                    onPress={() => goTo(link)}
                                    className="min-w-fit px-1.5"
                                >
                                    {link}
                                </Pager.Link>
                            ) : (
                                <Pager.Link
                                    aria-label={link === 'prev' ? '向前 5 页' : '向后 5 页'}
                                    onPress={() => goTo(page + (link === 'prev' ? -5 : 5))}
                                >
                                    <Pager.Ellipsis />
                                </Pager.Link>
                            )}
                        </Pager.Item>
                    ))}
                <Pager.Item className={`items-center gap-2 text-sm ${simple ? '' : '@md:hidden'}`}>
                    <Input
                        key={page}
                        aria-label="跳转页码"
                        className="h-8 w-14 px-1 text-center"
                        inputMode="numeric"
                        defaultValue={String(page)}
                        onKeyDown={(event) => {
                            if (event.key === 'Enter') {
                                event.preventDefault();
                                event.currentTarget.blur();
                            }
                        }}
                        onBlur={({ currentTarget }) => {
                            const next = Number(currentTarget.value);
                            currentTarget.value = String(page);
                            if (Number.isInteger(next) && next > 0) goTo(next);
                        }}
                    />
                    <span className="text-muted">/ {last}</span>
                </Pager.Item>
                <Pager.Item>
                    <Pager.Next
                        aria-label="下一页"
                        isDisabled={page === last}
                        onPress={() => goTo(page + 1)}
                    >
                        <Pager.NextIcon />
                    </Pager.Next>
                </Pager.Item>
            </Pager.Content>
            {showSizeChanger && (
                <Select
                    aria-label="每页条数"
                    value={pageSize}
                    onChange={(key) => {
                        if (typeof key === 'number' && key !== pageSize) {
                            onChange(Math.min(page, Math.max(1, Math.ceil(total / key))), key);
                        }
                    }}
                >
                    <Select.Trigger className="h-8 min-w-26 gap-1 px-2 text-sm">
                        <Select.Value />
                        <Select.Indicator />
                    </Select.Trigger>
                    <Select.Popover>
                        <ListBox>
                            {pageSizes.map((count) => (
                                <ListBox.Item key={count} id={count} textValue={`${count} 条/页`}>
                                    {count} 条/页
                                </ListBox.Item>
                            ))}
                        </ListBox>
                    </Select.Popover>
                </Select>
            )}
        </Pager>
    );
}
