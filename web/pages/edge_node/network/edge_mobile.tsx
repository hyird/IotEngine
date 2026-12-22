import { Descriptions } from 'antd';
import type { Edge } from '../edge_node.types';
import { mobileSignal, mobileState, simStateText } from '../logic/node_format';

export function EdgeMobile({
    detail,
    operatorName,
}: {
    detail: Edge.Node;
    operatorName: (value: string) => string;
}) {
    return (
        <Descriptions
            bordered
            size="small"
            column={{ xs: 1, sm: 2 }}
            items={[
                {
                    key: 'state',
                    label: '4G 状态',
                    children: mobileState(detail),
                },
                {
                    key: 'sim',
                    label: 'SIM 状态',
                    children: simStateText(detail.mobile.simState),
                },
                {
                    key: 'iccid',
                    label: 'ICCID',
                    span: 2,
                    children: (
                        <span className="break-all font-mono">{detail.mobile.iccid || '-'}</span>
                    ),
                },
                {
                    key: 'operator',
                    label: '运营商',
                    children: operatorName(detail.mobile.operator) || '-',
                },
                {
                    key: 'signal',
                    label: '信号',
                    children: <span className="tabular-nums">{mobileSignal(detail.mobile)}</span>,
                },
                {
                    key: 'apn',
                    label: 'APN',
                    children: detail.mobile.apn || '-',
                },
                {
                    key: 'registered',
                    label: '网络注册',
                    children: detail.mobile.registered ? '已注册' : '未注册',
                },
                {
                    key: 'ipv4',
                    label: 'IPv4',
                    children: <span className="tabular-nums">{detail.mobile.ipv4 || '-'}</span>,
                },
            ]}
        />
    );
}
