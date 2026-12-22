import { Button, Result, Spin } from 'antd';
import { lazy, Suspense } from 'react';
import { createHashRouter, Navigate, Outlet, RouterProvider, useLocation } from 'react-router-dom';
import { getAppTitle } from '@/config/app';
import { useAuthStore } from '@/store/auth_store';
import LoginPage from '@/pages/login';

const ManagementRoutes = lazy(() => import('./management_routes'));

const routeErrorElement = (
    <div className="flex h-screen items-center justify-center p-6">
        <Result
            status="error"
            title="页面加载失败"
            subTitle="页面运行时出现异常，请刷新后重试。"
            extra={
                <Button type="primary" onClick={() => window.location.reload()}>
                    刷新页面
                </Button>
            }
        />
    </div>
);

function AuthGuard() {
    const token = useAuthStore((state) => state.token);
    const location = useLocation();
    if (!token) {
        return <Navigate to="/login" replace state={{ from: { pathname: location.pathname } }} />;
    }
    return <Outlet />;
}

const router = createHashRouter([
    {
        path: '/login',
        element: (
            <>
                <title>{getAppTitle('登录系统')}</title>
                <LoginPage />
            </>
        ),
        errorElement: routeErrorElement,
    },
    {
        element: <AuthGuard />,
        errorElement: routeErrorElement,
        children: [{ path: '/*', element: <ManagementRoutes /> }],
    },
]);

export function AppRoutes() {
    return (
        <Suspense
            fallback={
                <div className="flex h-screen items-center justify-center">
                    <Spin size="large" />
                </div>
            }
        >
            <RouterProvider router={router} />
        </Suspense>
    );
}
