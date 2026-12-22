import {
    AlertOutlined,
    ApartmentOutlined,
    ApiOutlined,
    AppstoreOutlined,
    CloudServerOutlined,
    ClusterOutlined,
    DownOutlined,
    HddOutlined,
    LinkOutlined,
    LogoutOutlined,
    MenuFoldOutlined,
    MenuUnfoldOutlined,
    SafetyCertificateOutlined,
    SettingOutlined,
    SyncOutlined,
    UserOutlined,
    VideoCameraOutlined,
} from '@ant-design/icons';
import {
    Avatar,
    Button,
    Drawer,
    Dropdown,
    Grid,
    Layout,
    Menu,
    type MenuProps,
    Spin,
    theme,
} from 'antd';
import { type ReactNode, useEffect, useMemo, useState } from 'react';
import { Outlet, useLocation, useNavigate } from 'react-router-dom';
import { APP_NAME } from '@/config/app';
import { usePermissions } from '@/hooks/use_permission';
import {
    getVisibleNavigationGroups,
    type NavigationFeatures,
    type NavigationIcon,
    navigationGroups,
} from '@/routes/navigation';
import type { SessionUser } from '@/types/session';

const { Header, Sider, Content } = Layout;

const navigationIcons: Record<NavigationIcon, ReactNode> = {
    link: <LinkOutlined />,
    edge_node: <CloudServerOutlined />,
    protocol: <ClusterOutlined />,
    device: <HddOutlined />,
    alert: <AlertOutlined />,
    sync: <SyncOutlined />,
    gb28181: <VideoCameraOutlined />,
    open_access: <ApiOutlined />,
    system: <SettingOutlined />,
    role: <SafetyCertificateOutlined />,
    dept: <ApartmentOutlined />,
    user: <UserOutlined />,
};

/** 会话与功能开关由路由层注入，布局不依赖页面 Service。 */
export interface AdminLayoutProps {
    user?: SessionUser;
    userLoading: boolean;
    features: NavigationFeatures;
    onLogout: () => void;
}

export default function AdminLayout({ user, userLoading, features, onLogout }: AdminLayoutProps) {
    const { md, lg } = Grid.useBreakpoint();
    const mobile = md === false;
    const [drawerOpen, setDrawerOpen] = useState(false);
    const [collapsed, setCollapsed] = useState(false);
    const navigate = useNavigate();
    const { pathname } = useLocation();
    const { has } = usePermissions();
    const { gb28181 } = features;
    const { token } = theme.useToken();
    const visibleGroups = useMemo(
        () => getVisibleNavigationGroups(has, { gb28181 }),
        [has, gb28181]
    );
    const group = navigationGroups.find((item) =>
        item.pages.some((page) => page.path === pathname)
    );
    const title = group?.pages.find((page) => page.path === pathname)?.title;
    const siblings = visibleGroups.find((item) => item.key === group?.key)?.pages;
    const [openKey, setOpenKey] = useState(group?.menuKey);
    useEffect(() => {
        if (!mobile) {
            setCollapsed(lg === false);
            setDrawerOpen(false);
        }
    }, [lg, mobile]);
    useEffect(() => {
        setOpenKey(group?.menuKey);
    }, [group?.menuKey]);

    const menuItems = useMemo(() => {
        const items: NonNullable<MenuProps['items']> = [];
        for (const group of visibleGroups) {
            const children = group.pages.map((page) => ({
                key: page.path,
                label: page.title,
                icon: page.icon ? navigationIcons[page.icon] : undefined,
            }));
            if (group.menuKey) {
                items.push({
                    key: group.menuKey,
                    icon: navigationIcons[group.icon],
                    label: group.title,
                    children,
                });
            } else {
                items.push(...children);
            }
        }
        return items;
    }, [visibleGroups]);

    if (userLoading && !user) {
        return (
            <div className="flex h-dvh items-center justify-center">
                <Spin size="large" />
            </div>
        );
    }

    const compact = !mobile && collapsed;
    const menu = (
        <Menu
            key={compact ? 'icons' : 'inline'}
            aria-label="管理菜单"
            theme={mobile ? 'light' : 'dark'}
            mode="inline"
            inlineIndent={18}
            selectedKeys={[pathname]}
            openKeys={compact ? undefined : openKey ? [openKey] : []}
            onOpenChange={compact ? undefined : (keys) => setOpenKey(keys.at(-1))}
            items={menuItems}
            onClick={({ key }) => {
                setDrawerOpen(false);
                if (key !== pathname) navigate(key);
            }}
            className="min-h-0 flex-1 overflow-y-auto border-none py-1 [scrollbar-width:thin]"
        />
    );
    const name = user?.nickname || user?.username;
    return (
        <Layout className="h-dvh overflow-hidden">
            {mobile ? (
                <Drawer
                    title={<span className="block text-sm text-balance">{APP_NAME}</span>}
                    placement="left"
                    size="min(300px, 88vw)"
                    open={drawerOpen}
                    onClose={() => setDrawerOpen(false)}
                    styles={{ body: { padding: 0 } }}
                >
                    {menu}
                </Drawer>
            ) : (
                <Sider
                    width={216}
                    collapsedWidth={64}
                    collapsible
                    collapsed={collapsed}
                    trigger={null}
                >
                    <div className="flex h-full flex-col">
                        <div
                            title={APP_NAME}
                            className="flex h-14 shrink-0 items-center justify-center gap-2.5 px-4 text-white"
                        >
                            <AppstoreOutlined className="text-xl" />
                            {!collapsed && (
                                <span className="line-clamp-2 text-sm font-semibold leading-5 text-balance">
                                    {APP_NAME}
                                </span>
                            )}
                        </div>
                        {menu}
                    </div>
                </Sider>
            )}
            <Layout className="min-w-0">
                <Header className="flex shrink-0 items-center gap-2 px-3 sm:px-5">
                    <Button
                        type="text"
                        aria-label={
                            mobile ? '打开管理菜单' : collapsed ? '展开侧边栏' : '收起侧边栏'
                        }
                        aria-expanded={mobile ? drawerOpen : !collapsed}
                        icon={mobile || collapsed ? <MenuUnfoldOutlined /> : <MenuFoldOutlined />}
                        onClick={() => (mobile ? setDrawerOpen(true) : setCollapsed(!collapsed))}
                    />
                    <h1 className="m-0 min-w-0 flex-1 truncate text-lg font-semibold leading-7">
                        {siblings && siblings.length > 1 ? (
                            <Dropdown
                                trigger={['click']}
                                autoFocus
                                menu={{
                                    items: siblings.map((page) => ({
                                        key: page.path,
                                        label: page.title,
                                    })),
                                    selectedKeys: [pathname],
                                    onClick: ({ key }) => {
                                        if (key !== pathname) navigate(key);
                                    },
                                }}
                            >
                                <button
                                    type="button"
                                    aria-haspopup="menu"
                                    title={`切换${group?.title}页面`}
                                    className="inline-flex max-w-full cursor-pointer items-center gap-2 rounded border-0 bg-transparent p-0 align-top text-lg font-semibold text-inherit hover:text-blue-600 focus-visible:outline-2"
                                >
                                    <span className="truncate">{title}</span>
                                    <DownOutlined className="text-xs text-slate-500" />
                                </button>
                            </Dropdown>
                        ) : (
                            title
                        )}
                    </h1>
                    <Dropdown
                        trigger={['click']}
                        menu={{
                            items: [{ key: 'logout', icon: <LogoutOutlined />, label: '退出登录' }],
                            onClick: onLogout,
                        }}
                    >
                        <Button type="text" className="h-10 px-2" aria-label={`账户：${name}`}>
                            <Avatar
                                size={30}
                                icon={<UserOutlined />}
                                style={{
                                    background: token.colorPrimaryBg,
                                    color: token.colorPrimary,
                                }}
                            />
                            <span className="hidden max-w-44 truncate sm:inline">{name}</span>
                        </Button>
                    </Dropdown>
                </Header>
                <Content
                    className="min-h-0 overflow-hidden md:m-4"
                    style={{
                        background: token.colorBgContainer,
                        borderRadius: mobile ? 0 : token.borderRadiusLG,
                    }}
                >
                    <Outlet />
                </Content>
            </Layout>
        </Layout>
    );
}
