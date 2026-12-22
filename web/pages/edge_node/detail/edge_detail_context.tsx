import { createContext } from 'react';

export const EDGE_DETAIL_DRAWER_Z_INDEX = 1000;
export const EDGE_ACTION_MODAL_Z_INDEX = EDGE_DETAIL_DRAWER_Z_INDEX + 100;

// 详情中的表格共用下半部分 Tabs 内容区的纵向滚动，仅保留表格横向滚动。
export const EdgeDetailTableStickyContext = createContext<
    { getContainer: () => HTMLElement | Window } | undefined
>(undefined);
