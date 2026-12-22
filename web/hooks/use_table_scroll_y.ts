import { type RefObject, useEffect, useRef, useState } from 'react';

interface TableScrollYOptions {
    /** 最小表格高度（px），避免矮屏或首帧折叠为 0。 */
    minHeight?: number;
    /** 预留底部缓冲（px），避免边界 1px 触发外层溢出。 */
    offset?: number;
    /** 为 false 时跳过监听（例如弹窗未打开）。 */
    enabled?: boolean;
}

/**
 * 测量表格外层弹性容器的可用总高度。表头在滚区内吸顶，分页由弹性布局预留，
 * 无需监听表体增删或在每次数据刷新后重新测量。
 */
export function useTableScrollY<T extends HTMLElement = HTMLDivElement>({
    minHeight = 160,
    offset = 2,
    enabled = true,
}: TableScrollYOptions = {}): { containerRef: RefObject<T | null>; scrollY: number | undefined } {
    const containerRef = useRef<T | null>(null);
    const [scrollY, setScrollY] = useState<number>();

    useEffect(() => {
        if (!enabled) return;
        const container = containerRef.current;
        if (!container) return;

        const observer = new ResizeObserver(([entry]) => {
            const height = entry.contentRect.height;
            if (height > 0) setScrollY(Math.max(minHeight, Math.floor(height - offset)));
        });
        observer.observe(container);
        return () => observer.disconnect();
    }, [enabled, minHeight, offset]);

    return { containerRef, scrollY };
}
