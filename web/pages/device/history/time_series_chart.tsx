import { LineChart, type LineSeriesOption } from 'echarts/charts';
import {
    DataZoomComponent,
    type DataZoomComponentOption,
    GridComponent,
    type GridComponentOption,
    LegendComponent,
    type LegendComponentOption,
    ToolboxComponent,
    type ToolboxComponentOption,
    TooltipComponent,
    type TooltipComponentOption,
} from 'echarts/components';
import { type ComposeOption, type EChartsType, init, use } from 'echarts/core';
import { CanvasRenderer } from 'echarts/renderers';
import type { CSSProperties } from 'react';
import { useEffect, useLayoutEffect, useRef } from 'react';

use([
    LineChart,
    GridComponent,
    TooltipComponent,
    LegendComponent,
    DataZoomComponent,
    ToolboxComponent,
    CanvasRenderer,
]);

export type TimeSeriesChartOption = ComposeOption<
    | LineSeriesOption
    | GridComponentOption
    | TooltipComponentOption
    | LegendComponentOption
    | DataZoomComponentOption
    | ToolboxComponentOption
>;

/** 图例开关后的选中状态，键为序列名称。 */
export type TimeSeriesLegendSelection = Record<string, boolean>;

/**
 * 按需引入的 ECharts 折线图容器：挂载时创建实例，容器尺寸变化时重排，卸载时释放。
 * 更新选项时整体替换序列与 Y 轴，其余组件（如缩放位置）保留；需要重置缩放时由调用方更换 key 重新挂载。
 * 图例开关通过 onLegendSelectChanged 回传，供调用方据此调整坐标轴与提示内容。
 */
export function TimeSeriesChart({
    option,
    className,
    style,
    onLegendSelectChanged,
}: {
    option: TimeSeriesChartOption;
    className?: string;
    style?: CSSProperties;
    onLegendSelectChanged?: (selected: TimeSeriesLegendSelection) => void;
}) {
    const container = useRef<HTMLDivElement>(null);
    const chart = useRef<EChartsType | null>(null);
    const legendHandler = useRef(onLegendSelectChanged);
    legendHandler.current = onLegendSelectChanged;
    useLayoutEffect(() => {
        const element = container.current;
        if (!element) return;
        const root = document.documentElement;
        const chartTheme = () => {
            const style = getComputedStyle(root);
            return {
                darkMode: root.dataset.theme === 'dark',
                backgroundColor: style.getPropertyValue('--surface'),
                textStyle: {
                    color: style.getPropertyValue('--foreground'),
                    fontFamily: style.fontFamily,
                },
                legend: { textStyle: { color: style.getPropertyValue('--foreground') } },
                tooltip: {
                    backgroundColor: style.getPropertyValue('--overlay'),
                    borderColor: style.getPropertyValue('--border'),
                    textStyle: { color: style.getPropertyValue('--overlay-foreground') },
                },
            };
        };
        const instance = init(element, chartTheme(), { renderer: 'canvas' });
        const themeObserver = new MutationObserver(() => instance.setTheme(chartTheme()));
        themeObserver.observe(root, { attributeFilter: ['data-theme'] });
        chart.current = instance;
        instance.on('legendselectchanged', (event: unknown) => {
            if (
                event &&
                typeof event === 'object' &&
                'selected' in event &&
                event.selected &&
                typeof event.selected === 'object'
            ) {
                legendHandler.current?.({ ...(event.selected as TimeSeriesLegendSelection) });
            }
        });
        const observer = new ResizeObserver(() => instance.resize());
        observer.observe(element);
        return () => {
            observer.disconnect();
            themeObserver.disconnect();
            instance.dispose();
            chart.current = null;
        };
    }, []);
    useEffect(() => {
        chart.current?.setOption(option, { replaceMerge: ['series', 'yAxis'] });
    }, [option]);
    return <div ref={container} className={className} style={style} />;
}
