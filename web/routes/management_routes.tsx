import type { ReactElement } from 'react';
import { lazy, Suspense } from 'react';
import { Navigate, useRoutes } from 'react-router-dom';
import { Loading } from '@/components/ui/feedback';
import { getAppTitle } from '@/config/app';
import { usePermission } from '@/hooks/use_permission';
import AdminLayout from '@/layouts/admin_layout';
import { useGb28181Health } from '@/pages/gb28181/gb28181.service';
import { useCurrentUser, useLogout } from '@/pages/login/login.service';
import { protocolConfigPages } from '@/pages/protocol';
import { DEFAULT_MANAGEMENT_PATH, type ManagementPageId, managementPages } from './navigation';

const AlertPage = lazy(() => import('@/pages/alert'));
const DeptPage = lazy(() => import('@/pages/dept'));
const DevicePage = lazy(() => import('@/pages/device'));
const EdgeNodePage = lazy(() => import('@/pages/edge_node'));
const Gb28181Page = lazy(() => import('@/pages/gb28181'));
const LinkPage = lazy(() => import('@/pages/link'));
const AccessPage = lazy(() => import('@/pages/open_access'));
const RolePage = lazy(() => import('@/pages/role'));
const SyncPage = lazy(() => import('@/pages/sync'));
const UserPage = lazy(() => import('@/pages/user'));

const pageFallback = (
    <div className="flex h-full min-h-60 items-center justify-center">
        <Loading />
    </div>
);

const pageElements = {
    link: <LinkPage />,
    edge_node: <EdgeNodePage />,
    ...protocolConfigPages,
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

/** 管理端主框架随登录按需加载，各业务页面与协议配置页按路由懒加载。 */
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
                            <Suspense fallback={pageFallback}>{pageElements[page.id]}</Suspense>
                        </>
                    ),
                })),
            ],
        },
        { path: '*', element: <Navigate to="/" replace /> },
    ]);
}
