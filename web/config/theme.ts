import type { ThemeConfig } from 'antd';

/**
 * 工业物联网控制室统一色板（与 DESIGN.md 及 Tailwind Slate 色系保持一致）。
 */
export const APP_PALETTE = {
    canvas: '#f1f5f9',
    surface: '#ffffff',
    subtleSurface: '#f8fafc',
    sidebarBg: '#0f172a',
    textPrimary: '#0f172a',
    textSecondary: '#475569',
    textTertiary: '#64748b',
    border: '#cbd5e1',
    borderSecondary: '#e2e8f0',
    primary: '#2563eb',
    primaryHover: '#1d4ed8',
    primaryBg: '#eff6ff',
} as const;

export const appTheme: ThemeConfig = {
    token: {
        colorPrimary: APP_PALETTE.primary,
        colorInfo: '#0284c7',
        colorSuccess: '#16a34a',
        colorWarning: '#d97706',
        colorError: '#dc2626',
        colorText: APP_PALETTE.textPrimary,
        colorTextHeading: APP_PALETTE.textPrimary,
        colorTextSecondary: APP_PALETTE.textSecondary,
        colorTextTertiary: APP_PALETTE.textTertiary,
        colorBgLayout: APP_PALETTE.canvas,
        colorBgContainer: APP_PALETTE.surface,
        colorBgElevated: APP_PALETTE.surface,
        colorBorder: APP_PALETTE.border,
        colorBorderSecondary: APP_PALETTE.borderSecondary,
        colorSplit: APP_PALETTE.borderSecondary,
        borderRadius: 6,
        borderRadiusLG: 10,
        borderRadiusSM: 4,
        boxShadowTertiary: '0 1px 3px rgba(15, 23, 42, 0.06), 0 1px 2px rgba(15, 23, 42, 0.04)',
        boxShadowSecondary: '0 10px 30px -10px rgba(15, 23, 42, 0.14)',
        fontFamily:
            '-apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", sans-serif',
        fontFamilyCode:
            'ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace',
    },
    components: {
        Layout: {
            bodyBg: APP_PALETTE.canvas,
            headerBg: APP_PALETTE.surface,
            headerHeight: 56,
            siderBg: APP_PALETTE.sidebarBg,
        },
        Menu: {
            darkItemBg: APP_PALETTE.sidebarBg,
            darkSubMenuItemBg: APP_PALETTE.sidebarBg,
            collapsedWidth: 64,
            itemHeight: 38,
            itemMarginBlock: 4,
            itemMarginInline: 8,
            itemBorderRadius: 6,
            darkItemSelectedBg: APP_PALETTE.primary,
            darkItemHoverBg: 'rgba(148, 163, 184, 0.14)',
        },
        Table: {
            headerBg: APP_PALETTE.subtleSurface,
            headerColor: '#334155',
            headerSplitColor: APP_PALETTE.borderSecondary,
            borderColor: APP_PALETTE.borderSecondary,
            rowHoverBg: '#f8fafc',
        },
        Form: {
            itemMarginBottom: 20,
            verticalLabelPadding: '0 0 6px',
            labelColor: '#334155',
        },
        Card: {
            headerBg: APP_PALETTE.surface,
        },
        Modal: {
            titleColor: APP_PALETTE.textPrimary,
        },
        Drawer: {
            colorBgElevated: APP_PALETTE.surface,
        },
    },
};
