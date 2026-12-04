import { Tag } from 'antd';
import { createContext } from 'react';
import type { GroupFormValues } from '@/components/group_form_modal';
import { normalizeReportedNetwork } from '../edge_node.service';
import type { Edge } from '../edge_node.types';

export const EDGE_DETAIL_DRAWER_Z_INDEX = 1000;
export const EDGE_ACTION_MODAL_Z_INDEX = EDGE_DETAIL_DRAWER_Z_INDEX + 100;
export const EDGE_CARD_GRID_CLASS =
    'grid grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-3 xl:grid-cols-4 2xl:grid-cols-5';

// 详情中的表格共用下半部分 Tabs 内容区的纵向滚动，仅保留表格横向滚动。
export const EdgeDetailTableStickyContext = createContext<
    { getContainer: () => HTMLElement | Window } | undefined
>(undefined);

export type NetworkDraftItem = Edge.NetworkConfig & {
    sourceName?: string;
    original: boolean;
    dirty: boolean;
    up?: boolean;
};

export const DHCP_SERVER_LABEL = 'DHCPv4 服务器';
export const dhcpServerColumn = {
    title: DHCP_SERVER_LABEL,
    dataIndex: 'dhcpServer',
    render: (value: boolean | undefined) =>
        value === undefined ? '未上报' : value ? '已开启' : '已关闭',
};

export const toGroupFormValues = (group: Edge.GroupTreeItem): GroupFormValues => ({
    id: group.id,
    name: group.name,
    parentId: group.parentId || undefined,
    sortOrder: group.sortOrder,
    status: group.status,
    remark: group.remark,
});

export function groupSelectOptions(groups: Edge.GroupTreeItem[]): {
    value: string;
    title: string;
    disabled: boolean;
    children?: ReturnType<typeof groupSelectOptions>;
}[] {
    return groups.map((group) => ({
        value: group.id,
        title: group.name,
        disabled: group.status === 'disabled',
        children: group.children?.length ? groupSelectOptions(group.children) : undefined,
    }));
}

export function statusTag(status: string) {
    const map: Record<string, { color: string; text: string }> = {
        pending: { color: 'processing', text: '待处理' },
        approved: { color: 'success', text: '已批准' },
        rejected: { color: 'error', text: '已拒绝' },
        applied: { color: 'success', text: '已应用' },
        succeeded: { color: 'success', text: '成功' },
        accepted: { color: 'processing', text: '已接收' },
        running: { color: 'processing', text: '执行中' },
        failed: { color: 'error', text: '失败' },
        idle: { color: 'default', text: '未下发' },
    };
    const item = map[status] ?? { color: 'default', text: status || '-' };
    return <Tag color={item.color}>{item.text}</Tag>;
}

export function logLevelTag(level: string) {
    const map: Record<string, string> = {
        debug: 'default',
        info: 'processing',
        warn: 'warning',
        error: 'error',
    };
    return <Tag color={map[level] ?? 'default'}>{level || '-'}</Tag>;
}

export function networkDraftFromReported(
    item: Edge.Network,
    interfaces: Edge.NetworkInterface[]
): NetworkDraftItem {
    const binding = normalizeReportedNetwork(item, interfaces);
    return {
        operation: 'upsert',
        name: item.name,
        sourceName: item.name,
        mode: item.mode === 'static' ? 'static' : 'dhcp',
        device: binding.device,
        bridge: binding.bridge,
        bridgePorts: binding.bridgePorts,
        ip: item.mode === 'static' ? item.ipv4 : '',
        prefixLength: item.mode === 'static' ? item.prefixLength : 0,
        gateway: item.mode === 'static' ? item.gateway : '',
        dhcpServer: item.dhcpServer,
        original: true,
        dirty: false,
        up: item.up,
    };
}

export function formatBytes(value: number) {
    if (value < 1024) return `${value} B`;
    if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KiB`;
    return `${(value / 1024 / 1024).toFixed(1)} MiB`;
}

export function validConfigTimestamp(value: number) {
    return value >= Date.UTC(2020, 0, 1);
}

export function formatConfigVersions(active: number, desired: number) {
    const activeValid = validConfigTimestamp(active);
    const desiredValid = validConfigTimestamp(desired);
    if (activeValid && desiredValid && active === desired) return String(active);
    if (activeValid && desiredValid) {
        return `已应用 ${active} · 目标 ${desired}`;
    }
    if (desiredValid) return `${desired}（等待节点应用）`;
    if (activeValid) return `已应用 ${active}`;
    return '--';
}

export function simStateText(state: Edge.Mobile['simState']) {
    const values: Record<Edge.Mobile['simState'], string> = {
        unknown: '未知',
        ready: '就绪',
        not_inserted: '未插卡',
        pin_required: '需要 PIN',
        puk_required: '需要 PUK',
        blocked: '已锁定',
    };
    return values[state] ?? '未知';
}

export function mobileState(node: Edge.Node) {
    const mobile = node.mobile;
    if (!mobile.available) return '未检测到';
    if (mobile.simState !== 'ready') return `SIM ${simStateText(mobile.simState)}`;
    if (mobile.connected) return `已连接${mobile.ipv4 ? ` · ${mobile.ipv4}` : ''}`;
    return mobile.registered ? '已注册，未拨号' : '未注册';
}

function compactBytes(value: number) {
    if (value < 1024) return `${value}B`;
    if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)}KiB`;
    if (value < 1024 * 1024 * 1024) return `${(value / 1024 / 1024).toFixed(1)}MiB`;
    return `${(value / 1024 / 1024 / 1024).toFixed(1)}GiB`;
}

export function trafficPair(traffic: Edge.TcpTraffic | undefined, period: 'daily' | 'monthly') {
    const format = (bytes: string | undefined) =>
        bytes === undefined || bytes === '' ? '-' : compactBytes(Number(bytes));
    return period === 'daily'
        ? `${format(traffic?.dailyUploadBytes)}|${format(traffic?.dailyDownloadBytes)}`
        : `${format(traffic?.monthlyUploadBytes)}|${format(traffic?.monthlyDownloadBytes)}`;
}
