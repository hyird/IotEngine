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
    Breadcrumb,
    Button,
    Dropdown,
    Layout,
    Menu,
    type MenuProps,
    Space,
    Spin,
    theme,
} from 'antd';
import { type ReactNode, useMemo, useState } from 'react';
import { Outlet, useLocation, useNavigate } from 'react-router-dom';
import { APP_NAME } from '@/config/app';
import { APP_PALETTE } from '@/config/theme';
import { usePermissions } from '@/hooks/use_permission';
import {
    expandedMenuKeys,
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
    const [collapsed, setCollapsed] = useState(false);
    const [breadcrumbOpen, setBreadcrumbOpen] = useState(false);
    const navigate = useNavigate();
    const location = useLocation();
    const { has } = usePermissions();
    const gb28181Enabled = features.gb28181;
    const { token } = theme.useToken();
    const visibleGroups = useMemo(
        () => getVisibleNavigationGroups(has, { gb28181: gb28181Enabled }),
        [has, gb28181Enabled]
    );
    const currentBreadcrumbGroup = navigationGroups.find((group) =>
        group.pages.some((route) => route.path === location.pathname)
    );
    const currentBreadcrumbRoute = currentBreadcrumbGroup?.pages.find(
        (route) => route.path === location.pathname
    );
    const siblingRoutes =
        visibleGroups.find((group) => group.key === currentBreadcrumbGroup?.key)?.pages ?? [];

    const breadcrumbItems = currentBreadcrumbGroup
        ? [
              {
                  title:
                      siblingRoutes.length > 1 ? (
                          <Dropdown
                              trigger={['click']}
                              open={breadcrumbOpen}
                              onOpenChange={setBreadcrumbOpen}
                              autoFocus
                              menu={{
                                  items: siblingRoutes.map((route) => ({
                                      key: route.path,
                                      label: route.title,
                                      disabled: route.path === location.pathname,
                                      onClick: () => {
                                          setBreadcrumbOpen(false);
                                          navigate(route.path);
                                      },
                                  })),
                              }}
                          >
                              <button
                                  type="button"
                                  aria-haspopup="menu"
                                  aria-expanded={breadcrumbOpen}
                                  className="inline-flex cursor-pointer items-center gap-1 rounded border-0 bg-transparent p-0 align-top hover:opacity-75 focus-visible:outline-2 focus-visible:outline-offset-2"
                                  style={{ color: token.colorTextSecondary }}
                              >
                                  {navigationIcons[currentBreadcrumbGroup.icon]}
                                  {currentBreadcrumbGroup.title}
                                  <DownOutlined className="text-[10px]" />
                              </button>
                          </Dropdown>
                      ) : (
                          <span className="inline-flex items-center gap-1 align-top">
                              {navigationIcons[currentBreadcrumbGroup.icon]}
                              {currentBreadcrumbGroup.title}
                          </span>
                      ),
              },
              {
                  title: (
                      <span
                          className="inline-flex items-center gap-1 align-top font-medium"
                          style={{ color: token.colorText }}
                      >
                          {currentBreadcrumbRoute?.title}
                      </span>
                  ),
              },
          ]
        : [
              {
                  title: (
                      <span className="inline-flex items-center gap-1 align-top">
                          <AppstoreOutlined />
                          运营控制台
                      </span>
                  ),
              },
          ];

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

    return (
        <Layout className="h-dvh overflow-hidden" style={{ background: token.colorBgLayout }}>
            <Sider
                theme="dark"
                width={200}
                collapsedWidth={64}
                collapsible
                collapsed={collapsed}
                trigger={null}
                breakpoint="lg"
                onBreakpoint={(broken) => setCollapsed(broken)}
                style={{
                    background: APP_PALETTE.sidebarBg,
                    borderInlineEnd: `1px solid ${APP_PALETTE.sidebarBorder}`,
                }}
            >
                <div className="flex h-full flex-col overflow-hidden">
                    <div
                        className={`flex h-[60px] shrink-0 items-center ${
                            collapsed ? 'justify-center px-2' : 'px-3.5'
                        }`}
                        style={{ borderBlockEnd: `1px solid ${APP_PALETTE.sidebarBorder}` }}
                    >
                        <div
                            className="flex size-8 shrink-0 items-center justify-center rounded-md text-base"
                            style={{
                                background: APP_PALETTE.sidebarBrandBg,
                                color: '#fff',
                                boxShadow: '0 4px 12px rgba(2, 6, 23, 0.28)',
                            }}
                        >
                            <AppstoreOutlined />
                        </div>
                        {!collapsed && (
                            <div className="ml-2.5 min-w-0">
                                <div
                                    className="truncate text-[14px] font-semibold tracking-wide"
                                    style={{ color: '#fff' }}
                                >
                                    {APP_NAME}
                                </div>
                                <div
                                    className="mt-0.5 text-[10px] tracking-[0.12em]"
                                    style={{ color: APP_PALETTE.sidebarTextMuted }}
                                >
                                    INDUSTRIAL IOT
                                </div>
                            </div>
                        )}
                    </div>
                    {!collapsed && (
                        <div
                            className="px-4 pb-1.5 pt-4 text-[11px] font-medium tracking-[0.14em]"
                            style={{ color: APP_PALETTE.sidebarTextMuted }}
                        >
                            运营控制台
                        </div>
                    )}
                    <Menu
                        theme="dark"
                        mode="inline"
                        inlineIndent={16}
                        selectedKeys={[location.pathname]}
                        defaultOpenKeys={expandedMenuKeys}
                        items={menuItems}
                        onClick={({ key }) => navigate(key)}
                        className="min-h-0 flex-1 overflow-y-auto border-none py-1 [scrollbar-width:none] [&::-webkit-scrollbar]:hidden"
                        style={{ background: APP_PALETTE.sidebarBg }}
                    />
                </div>
            </Sider>
            <Layout className="min-w-0" style={{ background: token.colorBgLayout }}>
                <Header
                    className="z-10 flex h-[60px] shrink-0 items-center justify-between px-3 sm:px-5"
                    style={{
                        background: token.colorBgContainer,
                        borderBlockEnd: `1px solid ${token.colorBorderSecondary}`,
                    }}
                >
                    <div className="flex min-w-0 flex-1 items-center gap-2">
                        <Button
                            type="text"
                            aria-label={collapsed ? '展开侧边栏' : '收起侧边栏'}
                            icon={collapsed ? <MenuUnfoldOutlined /> : <MenuFoldOutlined />}
                            onClick={() => setCollapsed((value) => !value)}
                        />
                        <div className="hidden min-w-0 sm:block">
                            <Breadcrumb items={breadcrumbItems} />
                        </div>
                    </div>
                    <Dropdown
                        trigger={['click']}
                        menu={{
                            items: [
                                {
                                    key: 'logout',
                                    icon: <LogoutOutlined />,
                                    label: '退出登录',
                                },
                            ],
                            onClick: onLogout,
                        }}
                    >
                        <Button type="text" className="h-10 px-2">
                            <Space size={10}>
                                <Avatar
                                    size={30}
                                    icon={<UserOutlined />}
                                    style={{
                                        background: token.colorPrimaryBg,
                                        color: token.colorPrimary,
                                    }}
                                />
                                <span
                                    className="hidden text-sm font-medium sm:inline"
                                    style={{ color: token.colorText }}
                                >
                                    {user?.nickname || user?.username}
                                </span>
                            </Space>
                        </Button>
                    </Dropdown>
                </Header>
                <Content
                    className="m-3 min-h-0 overflow-hidden rounded-lg sm:m-4"
                    style={{
                        background: token.colorBgContainer,
                        border: `1px solid ${token.colorBorderSecondary}`,
                        boxShadow: token.boxShadowTertiary,
                    }}
                >
                    <Outlet />
                </Content>
            </Layout>
        </Layout>
    );
}
