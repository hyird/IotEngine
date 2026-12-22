import { Button, Drawer, Dropdown, Spinner } from '@heroui/react';
import { Sidebar, useSidebar } from '@heroui-pro/react/sidebar';
import {
    BellRing,
    ChevronDown,
    HardDrive,
    Link2,
    LogOut,
    type LucideIcon,
    Network,
    Plug,
    RefreshCw,
    Server,
    Settings,
    ShieldCheck,
    UserRound,
    Video,
    Workflow,
} from 'lucide-react';
import { useEffect, useMemo, useState } from 'react';
import { Outlet, useLocation, useNavigate } from 'react-router-dom';
import { Brand } from '@/components/brand';
import { ThemeMenu } from '@/components/theme_menu';
import { usePermissions } from '@/hooks/use_permission';
import {
    getVisibleNavigationGroups,
    type NavigationFeatures,
    type NavigationGroup,
    type NavigationIcon,
    navigationGroups,
} from '@/routes/navigation';
import type { SessionUser } from '@/types/session';

const icons: Record<NavigationIcon, LucideIcon> = {
    link: Link2,
    edge_node: Server,
    protocol: Workflow,
    device: HardDrive,
    alert: BellRing,
    sync: RefreshCw,
    gb28181: Video,
    open_access: Plug,
    system: Settings,
    role: ShieldCheck,
    dept: Network,
    user: UserRound,
};

export interface AdminLayoutProps {
    user?: SessionUser;
    userLoading: boolean;
    features: NavigationFeatures;
    onLogout: () => void;
}

function Navigation({ groups, path }: { groups: NavigationGroup[]; path: string }) {
    const { isMobile, isOpen, setOpen } = useSidebar();
    const activeGroup = groups.find((group) =>
        group.pages.some((page) => page.path === path)
    )?.menuKey;
    const [expanded, setExpanded] = useState(activeGroup);
    useEffect(() => setExpanded(activeGroup), [activeGroup]);
    const menu = (
        <>
            <Sidebar.Header className="min-h-16 px-4">
                <Brand compact={!isMobile && !isOpen} />
            </Sidebar.Header>
            <Sidebar.Content>
                <nav aria-label="管理菜单">
                    {groups.map((group) => {
                        const Icon = icons[group.icon];
                        const links = group.pages.map((page) => {
                            const PageIcon = page.icon && icons[page.icon];
                            const active = path === page.path;
                            return (
                                <Sidebar.MenuItem
                                    key={page.id}
                                    id={page.id}
                                    textValue={page.title}
                                    href={`#${page.path}`}
                                    isCurrent={active}
                                >
                                    <Sidebar.MenuItemContent
                                        className={
                                            active ? 'bg-accent-soft font-semibold' : undefined
                                        }
                                    >
                                        {PageIcon && (
                                            <Sidebar.MenuIcon>
                                                <PageIcon size={17} />
                                            </Sidebar.MenuIcon>
                                        )}
                                        <Sidebar.MenuLabel
                                            className={
                                                active ? 'text-accent-soft-foreground' : undefined
                                            }
                                        >
                                            {page.title}
                                        </Sidebar.MenuLabel>
                                    </Sidebar.MenuItemContent>
                                </Sidebar.MenuItem>
                            );
                        });
                        return (
                            <Sidebar.Group key={group.key} className="py-1">
                                {!group.menuKey && (
                                    <Sidebar.GroupLabel>{group.title}</Sidebar.GroupLabel>
                                )}
                                <Sidebar.Menu
                                    aria-label={group.title}
                                    expandedKeys={
                                        group.menuKey && expanded === group.menuKey
                                            ? [expanded]
                                            : []
                                    }
                                    onExpandedChange={(keys) =>
                                        setExpanded(keys.size ? group.menuKey : undefined)
                                    }
                                >
                                    {group.menuKey ? (
                                        <Sidebar.MenuItem
                                            id={group.menuKey}
                                            textValue={group.title}
                                            onAction={
                                                !isOpen && !isMobile
                                                    ? () => {
                                                          setOpen(true);
                                                          setExpanded(group.menuKey);
                                                      }
                                                    : undefined
                                            }
                                        >
                                            <Sidebar.MenuIcon>
                                                <Icon size={17} />
                                            </Sidebar.MenuIcon>
                                            <Sidebar.MenuLabel>{group.title}</Sidebar.MenuLabel>
                                            <Sidebar.MenuTrigger>
                                                <Sidebar.MenuIndicator />
                                            </Sidebar.MenuTrigger>
                                            <Sidebar.Submenu>{links}</Sidebar.Submenu>
                                        </Sidebar.MenuItem>
                                    ) : (
                                        links
                                    )}
                                </Sidebar.Menu>
                            </Sidebar.Group>
                        );
                    })}
                </nav>
            </Sidebar.Content>
        </>
    );
    return isMobile ? (
        <Sidebar.Mobile className="bg-surface">
            <Drawer.Heading className="sr-only">管理菜单</Drawer.Heading>
            {menu}
        </Sidebar.Mobile>
    ) : (
        <Sidebar className="border-e border-separator bg-surface">{menu}</Sidebar>
    );
}

function TopBar({
    groups,
    user,
    onLogout,
    path,
}: Pick<AdminLayoutProps, 'user' | 'onLogout'> & { groups: NavigationGroup[]; path: string }) {
    const { isMobile, isMobileOpen, isOpen } = useSidebar();
    const expanded = isMobile ? isMobileOpen : isOpen;
    const navigate = useNavigate();
    const current = navigationGroups.find((group) =>
        group.pages.some((page) => page.path === path)
    );
    const title = current?.pages.find((page) => page.path === path)?.title;
    const siblings = groups.find((group) => group.key === current?.key)?.pages ?? [];
    const name = user?.nickname || user?.username;
    return (
        <header className="flex h-14 shrink-0 items-center gap-2 border-b border-separator bg-surface px-3 sm:px-5">
            <Sidebar.Trigger
                aria-label={expanded ? '收起侧边栏' : '展开侧边栏'}
                aria-expanded={expanded}
            />
            <nav aria-label="当前位置" className="flex min-w-0 flex-1 items-center gap-2 text-sm">
                {current && (
                    <div className="hidden items-center gap-2 text-muted sm:flex">
                        {siblings.length > 1 ? (
                            <Dropdown>
                                <Button variant="ghost" size="sm" className="text-secondary">
                                    {current.title}
                                    <ChevronDown size={14} />
                                </Button>
                                <Dropdown.Popover>
                                    <Dropdown.Menu
                                        aria-label={current.title}
                                        disabledKeys={[path]}
                                        onAction={(key) => navigate(String(key))}
                                    >
                                        {siblings.map((page) => (
                                            <Dropdown.Item id={page.path} key={page.id}>
                                                {page.title}
                                            </Dropdown.Item>
                                        ))}
                                    </Dropdown.Menu>
                                </Dropdown.Popover>
                            </Dropdown>
                        ) : (
                            current.title
                        )}
                        <span aria-hidden="true">/</span>
                    </div>
                )}
                <span aria-current="page" className="truncate font-medium">
                    {title ?? '运营控制台'}
                </span>
            </nav>
            <ThemeMenu />
            <Dropdown>
                <Button
                    variant="ghost"
                    className="max-w-48 px-1.5"
                    aria-label={`账户：${name ?? ''}`}
                >
                    <span className="grid size-7 shrink-0 place-items-center rounded-full bg-accent-soft text-accent-soft-foreground">
                        <UserRound size={16} />
                    </span>
                    <span className="hidden truncate sm:inline">{name}</span>
                    <ChevronDown size={14} />
                </Button>
                <Dropdown.Popover placement="bottom end">
                    <Dropdown.Menu aria-label="账户操作" onAction={onLogout}>
                        <Dropdown.Item id="logout" textValue="退出登录" variant="danger">
                            <LogOut size={16} />
                            退出登录
                        </Dropdown.Item>
                    </Dropdown.Menu>
                </Dropdown.Popover>
            </Dropdown>
        </header>
    );
}

export default function AdminLayout({ user, userLoading, features, onLogout }: AdminLayoutProps) {
    const { pathname } = useLocation();
    const { has } = usePermissions();
    const { gb28181 } = features;
    const groups = useMemo(() => getVisibleNavigationGroups(has, { gb28181 }), [has, gb28181]);
    if (userLoading && !user)
        return (
            <div className="grid h-dvh place-items-center">
                <Spinner aria-label="正在获取用户信息" />
            </div>
        );
    return (
        <Sidebar.Provider
            className="h-dvh min-h-0 overflow-hidden bg-background [--sidebar-width:15rem]"
            toggleShortcut={false}
        >
            <Navigation groups={groups} path={pathname} />
            <Sidebar.Main className="flex h-full min-h-0 min-w-0 flex-col overflow-hidden bg-background">
                <TopBar groups={groups} path={pathname} user={user} onLogout={onLogout} />
                <div className="m-2 min-h-0 flex-1 overflow-hidden rounded-xl border border-separator bg-surface shadow-surface sm:m-4">
                    <Outlet />
                </div>
            </Sidebar.Main>
        </Sidebar.Provider>
    );
}
