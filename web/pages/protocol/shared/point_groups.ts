import { useMemo, useState } from 'react';
import { getGroupKey } from '@/utils/group_key';

export function countPointGroups(items: readonly { group?: string }[]) {
    const groups = new Set<string>();
    for (const item of items) groups.add(getGroupKey(item.group));
    return groups.size;
}

/** 拖拽结果与当前列表的条目顺序及所属分组完全相同，无需保存。 */
export const hasSameGroupedOrder = <T extends { id: string; group?: string }>(
    next: readonly T[],
    current: readonly T[]
) =>
    next.length === current.length &&
    next.every(
        (item, index) =>
            item.id === current[index]?.id &&
            getGroupKey(item.group) === getGroupKey(current[index]?.group)
    );

export const useFilterableGroupOptions = (groups: string[]) => {
    const [searchText, setSearchText] = useState('');
    const [showAllOnOpen, setShowAllOnOpen] = useState(false);
    const options = useMemo(
        () =>
            groups
                .map((value) => value.trim())
                .filter(Boolean)
                .sort((a, b) => a.localeCompare(b, 'zh-Hans-CN'))
                .map((value) => ({ value })),
        [groups]
    );
    const filteredOptions = useMemo(() => {
        if (showAllOnOpen || !searchText.trim()) {
            return options;
        }
        const keyword = searchText.trim().toLowerCase();
        return options.filter((option) => option.value.toLowerCase().includes(keyword));
    }, [options, searchText, showAllOnOpen]);
    return {
        options: filteredOptions,
        onOpenChange: (open: boolean) => {
            setShowAllOnOpen(open);
            if (!open) {
                setSearchText('');
            }
        },
        onSearch: (value: string) => {
            setSearchText(value);
            setShowAllOnOpen(false);
        },
    };
};
