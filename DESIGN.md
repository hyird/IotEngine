# Design System: IotEngine 工业物联网管控平台

## 1. Visual Theme & Atmosphere

高信息密度的工业控制台，优先保证设备状态、遥测数据和操作结果易读。登录页和管理端使用同一套 HeroUI Pro 主题，默认跟随系统，可在主题菜单切换并记住偏好。

## 2. Color Palette & Roles

以 [全局主题](web/styles/index.css) 为明暗两套 OKLCH 令牌的唯一来源。布局与状态使用 Tailwind CSS 语义工具类，不在业务页定义独立色板或覆盖组件库样式。

- 画布 `bg-background`，面板 `bg-surface`，次级区域 `bg-surface-secondary`，浮层 `bg-overlay`。
- 主文字 `text-foreground`，说明 `text-secondary`，弱提示 `text-muted`，边框 `border-border`，分隔线 `border-separator`。
- 主操作 `bg-accent text-accent-foreground`，焦点 `outline-focus`。状态使用 `success`、`warning`、`danger` 及相应的前景色，不单靠颜色区分。
- 编辑器与图表使用主题令牌；终端、原始报文和视频保留固定反色显示。

## 3. Typography Rules

- **UI Sans**：本地加载 Inter Variable，中文回退到苹方、微软雅黑或系统无衬线字体。
- **Numeric & Telemetry**：所有实时指标、地址、端口、时间戳、统计数字统一使用 `tabular-nums` 等宽数字对齐，避免 SSE 刷新时数字横向抖动。
- **Code & Protocol Mono**：协议表达式、JSON 模板、IMEI/ICCID、原始报文统一使用等宽字体（`ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace`）。
- **Hierarchy**：页面标题 `18px / 600`，区块标题 `14px / 600`，正文与表单 `14px / 400`，卡片高密度遥测 `11px–12px`。

## 4. Component Stylings

- **Buttons & Interactive Cards**：克制扁平，不使用霓虹外发光；可点击设备卡片仅对 `border-color`、`box-shadow`、`transform` 做 `150ms ease-out` 过渡，按下 `scale(0.99)` 给出清晰物理触感，并带高对比 `:focus-visible` 焦点环。
- **Tables**：表头固定且使用 `bg-surface-secondary` 区分正文；分页固定在 `PageContainer.footer`，滚动高度由 `useTableScrollY` 自适应测量。
- **Forms & Modals**：统一通过 `FormModal` 承载（默认宽 `720px`、最大高 `min(720px, 90dvh)`，短表单自适应紧凑高度，长表单固定头尾与独立内容滚动），标签纵排、`itemMarginBottom: 20`，所有必填项显式标注红星，单位统一使用输入框 `suffix`。
- **Loading & Feedback**：首屏加载使用语义化 `<progress>` 与 `role="status"`；列表加载优先骨架屏匹配布局尺寸；错误提示内联展示并附带一键重试。

## 5. Layout & Responsive Principles

- **Viewport Units**：整页壳层使用 `h-dvh` / `min-h-dvh`，避免移动端地址栏引起的高度跳动。
- **Single-Layer Scroll**：`PageContainer` 内容区为 `flex-col` 弹性容器，子滚区用 `min-h-0 flex-1` 承接，禁止多重嵌套垂直滚动与硬编码 `calc(100vh - ...)`。
- **Grid-First Responsive**：多列表单与指标卡片采用 CSS Grid（如 `grid-cols-1 gap-x-4 sm:grid-cols-2`），窄屏（`< 640px`）折叠为单列且无意外横向溢出。

## 6. Motion & Accessibility

- 仅对合成器属性（`transform`、`opacity`）及色彩/边框做过渡，禁用 `transition-all`。
- 所有持续或位移型动画均尊重 `prefers-reduced-motion`（在减弱动态下放慢或停用，且保持最终可见状态），并在 `forced-colors: active` 高对比模式下保持控件与进度指示清晰可见。
- 登录与用户表单按现代 Web 规范配置 `type`、`inputMode`、`autoComplete`、`spellCheck` 与 `enterKeyHint`。

## 7. Anti-Patterns (Banned)

- 禁止 AI 紫色霓虹发光渐变与多主色混用。
- 禁止用自定义组件选择器覆盖 HeroUI 样式；优先使用组件属性、Tailwind 工具类和主题令牌。
- 禁止在弹窗退场动画期间同帧清空 `editing` 或 `resetFields()`，禁止在 `useEffect` 监听易变列表/SSE 时重置编辑中表单。
