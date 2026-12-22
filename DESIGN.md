# Design System: IotEngine 工业物联网管控平台

## 1. Visual Theme & Atmosphere

冷静、精密、高信息密度的工业控制室仪表盘（Cockpit Balanced，密度 7/10，动效克制 3/10）。
界面以高可读性与操作确定性为核心，使用统一的冷石板中性色体系（Slate）承托高频遥测数据、设备状态与多协议配置表单，避免装饰性渐变与高饱和视觉噪音。

## 2. Color Palette & Roles

所有表面、边框与文字严格锁定单一 Slate 中性色系，禁止冷暖灰混用与纯黑（`#000000`）：

- **Canvas Slate** (`#F1F5F9`) — 应用外壳与页面底层画布（`colorBgLayout`）
- **Elevated Surface** (`#FFFFFF`) — 主内容区、卡片、表单弹窗与顶部栏表面（`colorBgContainer`）
- **Subtle Panel** (`#F8FAFC`) — 表头底色、设备分组面板与只读摘要区底色
- **Navigation Slate** (`#0F172A`) — 左侧深色导航栏底色，与全站 Slate 色系一致
- **Charcoal Ink** (`#0F172A`) — 主标题、数值与正文文字（`colorText`）
- **Muted Steel** (`#475569`) — 次级标签、说明文本与元数据（`colorTextSecondary`）
- **Quiet Caption** (`#64748B`) — 弱提示与占位信息（`colorTextTertiary`）
- **Hairline Border** (`#E2E8F0` / `#CBD5E1`) — 容器分隔线（`colorBorderSecondary`）与控件描边（`colorBorder`）
- **Precision Cobalt** (`#2563EB`) — 唯一主强调色（`colorPrimary`，主按钮、选中状态、焦点环），悬停 `#1D4ED8`，浅底 `#EFF6FF`
- **Semantic Status** — 仅用于运行态与告警分级：成功 `#16A34A`、警告 `#D97706`、危险 `#DC2626`、信息 `#0284C7`

## 3. Typography Rules

- **UI Sans**：系统现代无衬线字体栈（`-apple-system, BlinkMacSystemFont, "Segoe UI", "PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", sans-serif`），禁止在后台中使用衬线体。
- **Numeric & Telemetry**：所有实时指标、地址、端口、时间戳、统计数字统一使用 `tabular-nums` 等宽数字对齐，避免 SSE 刷新时数字横向抖动。
- **Code & Protocol Mono**：协议表达式、JSON 模板、IMEI/ICCID、原始报文统一使用等宽字体（`ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace`）。
- **Hierarchy**：页面标题 `18px / 600`，区块标题 `14px / 600`，正文与表单 `14px / 400`，卡片高密度遥测 `11px–12px`。

## 4. Component Stylings

- **Buttons & Interactive Cards**：克制扁平，不使用霓虹外发光；可点击设备卡片仅对 `border-color`、`box-shadow`、`transform` 做 `150ms ease-out` 过渡，按下 `scale(0.99)` 给出清晰物理触感，并带高对比 `:focus-visible` 焦点环。
- **Tables**：表头固定且使用 `#F8FAFC` 轻底色区分正文；分页固定在 `PageContainer.footer`，滚动高度由 `useTableScrollY` 自适应测量。
- **Forms & Modals**：统一通过 `FormModal` 承载（默认宽 `720px`、最大高 `min(720px, 90dvh)`，短表单自适应紧凑高度，长表单固定头尾与独立内容滚动），标签纵排、`itemMarginBottom: 20`，所有必填项显式标注红星，单位统一使用输入框 `suffix`。
- **Loading & Feedback**：首屏加载使用语义化 `<progress>` 与 `role="status"`；列表加载优先骨架屏匹配布局尺寸；错误提示内联展示并附带一键重试。

## 5. Layout & Responsive Principles

- **Viewport Units**：整页壳层使用 `h-dvh` / `min-h-dvh`，避免移动端地址栏引起的高度跳动。
- **管理布局**：顶栏只显示一次当前页名，可从页名切换同组页面；侧栏一次展开一个分组，窄屏用抽屉。单一内容面承载筛选、操作、列表和分页，分栏用间距或分隔线，不逐层套卡片。
- **Single-Layer Scroll**：`PageContainer` 内容区为 `flex-col` 弹性容器，子滚区用 `min-h-0 flex-1` 承接，禁止多重嵌套垂直滚动与硬编码 `calc(100vh - ...)`。
- **Grid-First Responsive**：多列表单与指标卡片采用 CSS Grid（如 `grid-cols-1 gap-x-4 sm:grid-cols-2`），窄屏（`< 640px`）折叠为单列且无意外横向溢出。

## 6. Motion & Accessibility

- 仅对合成器属性（`transform`、`opacity`）及色彩/边框做过渡，禁用 `transition-all`。
- 所有持续或位移型动画均尊重 `prefers-reduced-motion`（在减弱动态下放慢或停用，且保持最终可见状态），并在 `forced-colors: active` 高对比模式下保持控件与进度指示清晰可见。
- 登录与用户表单按现代 Web 规范配置 `type`、`inputMode`、`autoComplete`、`spellCheck` 与 `enterKeyHint`。

## 7. Anti-Patterns (Banned)

- 禁止 AI 紫色霓虹发光渐变与多主色混用。
- 禁止冷暖灰混搭（例如 `#f5f5f5` 与 Tailwind `slate-*` 混用）或纯黑 `#000000`。
- 禁止在 `web/styles/index.css` 编写 Ant Design 组件覆盖样式（主题调整归 [web/config/theme.ts](web/config/theme.ts)）。
- 禁止在弹窗退场动画期间同帧清空 `editing` 或 `resetFields()`，禁止在 `useEffect` 监听易变列表/SSE 时重置编辑中表单。
