import { type RefObject, useEffect, useRef, useState } from 'react';

interface TableScrollYOptions {
    /** 最小表体滚动高度（px），避免矮屏或首帧折叠为 0。 */
    minHeight?: number;
    /** 预留底部缓冲（px），避免边界 1px 触发外层溢出。 */
    offset?: number;
    /** 为 false 时跳过监听（例如弹窗未打开）。 */
    enabled?: boolean;
}

/**
 * 测量表格外层弹性容器剩余高度，自动扣除 AntD 表头与表内分页高度，
 * 避免硬编码 `calc(100vh - ...)` 在 Header 折行或窄屏下裁切表底。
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

        let observedHeader: Element | null = null;
        let observedPagination: Element | null = null;

        const measure = () => {
            const containerHeight = container.clientHeight;
            if (containerHeight <= 0) return;

            const header = container.querySelector('.ant-table-header, .ant-table-thead');
            const pagination = container.querySelector('.ant-table-pagination');
            const headerHeight = header?.getBoundingClientRect().height ?? 0;
            let paginationHeight = 0;
            if (pagination) {
                const style = window.getComputedStyle(pagination);
                paginationHeight =
                    pagination.getBoundingClientRect().height +
                    Number.parseFloat(style.marginTop || '0') +
                    Number.parseFloat(style.marginBottom || '0');
            }
            const next = Math.max(
                minHeight,
                Math.floor(containerHeight - headerHeight - paginationHeight - offset)
            );
            setScrollY((prev) => (prev === next ? prev : next));
        };

        let rafId: number | null = null;
        const scheduleMeasure = () => {
            if (rafId !== null) return;
            rafId = requestAnimationFrame(() => {
                rafId = null;
                measure();
            });
        };
        const resizeObserver = new ResizeObserver(scheduleMeasure);
        resizeObserver.observe(container);

        const syncChildren = (records?: MutationRecord[]) => {
            if (records && observedHeader?.isConnected && observedPagination?.isConnected) {
                return;
            }
            const nextHeader = container.querySelector('.ant-table-header, .ant-table-thead');
            const nextPagination = container.querySelector('.ant-table-pagination');
            const changed = nextHeader !== observedHeader || nextPagination !== observedPagination;
            if (nextHeader !== observedHeader) {
                if (observedHeader) resizeObserver.unobserve(observedHeader);
                if (nextHeader) resizeObserver.observe(nextHeader);
                observedHeader = nextHeader;
            }
            if (nextPagination !== observedPagination) {
                if (observedPagination) resizeObserver.unobserve(observedPagination);
                if (nextPagination) resizeObserver.observe(nextPagination);
                observedPagination = nextPagination;
            }
            if (!records || changed) {
                scheduleMeasure();
            }
        };

        const mutationObserver = new MutationObserver(syncChildren);
        mutationObserver.observe(container, { childList: true, subtree: true });
        syncChildren();

        return () => {
            if (rafId !== null) cancelAnimationFrame(rafId);
            mutationObserver.disconnect();
            resizeObserver.disconnect();
        };
    }, [enabled, minHeight, offset]);

    return { containerRef, scrollY };
}
