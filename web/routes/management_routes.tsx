import { useRoutes, Navigate } from 'react-router-dom';
import type { ReactElement } from 'react';
import AdminLayout from '@/layouts/admin_layout';
import { getAppTitle } from '@/config/app';
import { usePermission } from '@/hooks/use_permission';
import AlertPage from '@/pages/alert';
import DeptPage from '@/pages/dept';
import DevicePage from '@/pages/device';
import EdgeNodePage from '@/pages/edge_node';
import { configureEdgeDebugConnection } from '@/pages/edge_node/edge_node.service';
import Gb28181Page from '@/pages/gb28181';
import { useGb28181Health } from '@/pages/gb28181/gb28181.service';
import LinkPage from '@/pages/link';
import { useCurrentUser, useLogout } from '@/pages/login/login.service';
import AccessPage from '@/pages/open_access';
import {
    ModbusConfigPage,
    SL651ConfigPage,
    S7ConfigPage,
    Dlt645ConfigPage,
    MqttConfigPage,
    FinsConfigPage,
    McConfigPage,
    ExternalIoConfigPage,
} from '@/pages/protocol';
import RolePage from '@/pages/role';
import SyncPage from '@/pages/sync';
import UserPage from '@/pages/user';
import { DEFAULT_MANAGEMENT_PATH, type ManagementPageId, managementPages } from './navigation';

configureEdgeDebugConnection();

const pageElements = {
    link: <LinkPage />,
    edge_node: <EdgeNodePage />,
    sl651: <SL651ConfigPage />,
    modbus: <ModbusConfigPage />,
    s7: <S7ConfigPage />,
    dlt645: <Dlt645ConfigPage />,
    fins: <FinsConfigPage />,
    mqtt: <MqttConfigPage />,
    mc: <McConfigPage />,
    external_io: <ExternalIoConfigPage />,
    device: <DevicePage />,
    alert: <AlertPage />,
    sync: <SyncPage />,
    gb28181: <Gb28181Page />,
    open_access: <AccessPage />,
    role: <RolePage />,
    dept: <DeptPage />,
    user: <UserPage />,
} satisfies Record<ManagementPageId, ReactElement>;

/** 应用入口装配布局所需的会话、退出与功能开关，布局本身不依赖页面 Service。 */
function AdminShell() {
    const { data: user, isLoading } = useCurrentUser();
    const logout = useLogout();
    const canQueryGb28181 = usePermission('iot:gb28181:query');
    const { data: gb28181Health } = useGb28181Health({ enabled: canQueryGb28181 });
    return (
        <AdminLayout
            user={user}
            userLoading={isLoading}
            features={{ gb28181: gb28181Health?.enabled === true }}
            onLogout={() => logout.mutate()}
        />
    );
}

/** 管理端共用一个加载边界，页面及其依赖随管理端一起加载。 */
export default function ManagementRoutes() {
    return useRoutes([
        {
            path: '/',
            element: <AdminShell />,
            children: [
                { index: true, element: <Navigate to={DEFAULT_MANAGEMENT_PATH} replace /> },
                ...managementPages.map((page) => ({
                    path: page.path.slice(1),
                    element: (
                        <>
                            <title>{getAppTitle(page.title)}</title>
                            {pageElements[page.id]}
                        </>
                    ),
                })),
            ],
        },
        { path: '*', element: <Navigate to="/" replace /> },
    ]);
}
