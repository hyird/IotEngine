import { Tabs } from 'antd';
import { useMemo, useRef, useState } from 'react';
import { LiveQueryError } from '@/components/live_query_error';
import { usePermissions } from '@/hooks/use_permission';
import { SerialPorts, type SerialTarget } from '../debug/serial_ports';
import { DtuPanel } from '../dtu/dtu_panel';
import type { Edge } from '../edge_node.types';
import { FirmwareTab } from '../firmware/firmware_tab';
import { NodeIoTab } from '../io/node_io_tab';
import { ModbusGatewayPanel } from '../modbus_gateway/modbus_gateway_panel';
import { EdgeMobile } from '../network/edge_mobile';
import { EdgeNetworks, PhysicalInterfaces } from '../network/edge_networks';
import { physicalNetworkInterfaces } from '../network/interfaces';
import { EdgeVpnPanel } from '../vpn/edge_vpn_panel';
import { EdgeConfig } from './edge_config';
import { EdgeDetailTableStickyContext } from './edge_detail_context';
import { EdgeLogs } from './edge_logs';
import { EdgeOverview } from './edge_overview';
import { TaskHistory } from './task_history';
import { useEdgeLogs } from './use_edge_logs';

export interface EdgeTabActions {
    operatorName: (value: string) => string;
    onNetworkManager: (node: Edge.Node) => void;
    onFirmware: (node: Edge.Node) => void;
    onSerialDebug: (target: SerialTarget) => void;
}

export function EdgeDetailTabs({
    detail,
    operatorName,
    onNetworkManager,
    onFirmware,
    onSerialDebug,
    detailError,
    retryDetail,
    inventoryConnectionError,
    refetchInventory,
}: EdgeTabActions & {
    detail: Edge.Node;
    detailError?: Error | null;
    retryDetail: () => Promise<unknown>;
    inventoryConnectionError?: Error | null;
    refetchInventory: () => Promise<unknown>;
}) {
    const { has } = usePermissions();
    const canConfig = has('iot:edge:config');
    const [detailTab, setDetailTab] = useState('networks');
    const detailContentRef = useRef<HTMLDivElement>(null);
    const detailTableSticky = useMemo(
        () => ({
            getContainer: () =>
                detailContentRef.current?.querySelector<HTMLElement>(
                    '.edge-node-detail-tab-scroll'
                ) ?? window,
        }),
        []
    );
    const logs = useEdgeLogs(detail, detailTab === 'events');
    const interfaces = useMemo(
        () => physicalNetworkInterfaces(detail.interfaces ?? []),
        [detail.interfaces]
    );
    return (
        <>
            <LiveQueryError
                error={detailError ?? logs.error ?? inventoryConnectionError}
                retry={detailError ? retryDetail : logs.error ? logs.refresh : refetchInventory}
                loading={Boolean(!detailError && logs.error && logs.loading)}
            />
            <EdgeDetailTableStickyContext value={detailTableSticky}>
                <div ref={detailContentRef} className="flex min-h-0 min-w-0 flex-1 flex-col">
                    <EdgeOverview detail={detail} />
                    <Tabs
                        className="mt-3 min-h-0 min-w-0 flex-1 [&>.ant-tabs-body-holder]:flex [&>.ant-tabs-body-holder]:min-h-0 [&>.ant-tabs-body-holder]:flex-col [&_.ant-table-sticky-scroll]:hidden"
                        classNames={{ body: 'edge-node-detail-tab-scroll' }}
                        styles={{
                            header: { flexShrink: 0 },
                            body: {
                                flex: '1 1 0',
                                minHeight: 0,
                                minWidth: 0,
                                overflowX: 'hidden',
                                overflowY: 'auto',
                            },
                        }}
                        activeKey={detailTab}
                        onChange={setDetailTab}
                        items={[
                            ...(detail.capability.externalIo?.supported
                                ? [
                                      {
                                          key: 'io',
                                          label: 'IO',
                                          children: (
                                              <NodeIoTab
                                                  nodeId={detail.id}
                                                  enabled={detailTab === 'io'}
                                                  canControl={canConfig}
                                              />
                                          ),
                                      },
                                  ]
                                : []),
                            {
                                key: 'networks',
                                label: `逻辑接口 (${detail.networks?.length ?? 0})`,
                                children: (
                                    <EdgeNetworks
                                        detail={detail}
                                        canConfig={canConfig}
                                        onNetworkManager={onNetworkManager}
                                    />
                                ),
                            },
                            {
                                key: 'interfaces',
                                label: `物理网卡 (${interfaces.length})`,
                                children: <PhysicalInterfaces interfaces={interfaces} />,
                            },
                            {
                                key: 'serial',
                                label: `串口 (${detail.serialPorts?.length ?? 0})`,
                                children: (
                                    <SerialPorts detail={detail} onSerialDebug={onSerialDebug} />
                                ),
                            },
                            {
                                key: 'dtu',
                                label: 'DTU 透传',
                                children: detailTab === 'dtu' ? <DtuPanel node={detail} /> : null,
                            },
                            {
                                key: 'modbus_gateway',
                                label: 'Modbus 网关',
                                children:
                                    detailTab === 'modbus_gateway' ? (
                                        <ModbusGatewayPanel node={detail} canConfig={canConfig} />
                                    ) : null,
                            },
                            {
                                key: 'config',
                                label: '设备配置',
                                children: <EdgeConfig detail={detail} canConfig={canConfig} />,
                            },
                            {
                                key: 'mobile',
                                label: '移动网络',
                                children: (
                                    <EdgeMobile detail={detail} operatorName={operatorName} />
                                ),
                            },
                            {
                                key: 'vpn',
                                label: 'VPN',
                                children: (
                                    <EdgeVpnPanel node={detail} enabled={detailTab === 'vpn'} />
                                ),
                            },
                            {
                                key: 'tasks',
                                label: '任务记录',
                                children: <TaskHistory tasks={detail.tasks} />,
                            },
                            {
                                key: 'firmware',
                                label: '固件',
                                children: <FirmwareTab detail={detail} onFirmware={onFirmware} />,
                            },
                            {
                                key: 'events',
                                label: '运行事件',
                                children: (
                                    <EdgeLogs detail={detail} canConfig={canConfig} logs={logs} />
                                ),
                            },
                        ]}
                    />
                </div>
            </EdgeDetailTableStickyContext>
        </>
    );
}
