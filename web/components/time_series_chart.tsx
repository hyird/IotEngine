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

/**
 * 按需引入的 ECharts 折线图容器：挂载时创建实例，容器尺寸变化时重排，卸载时释放。
 * 更新选项时整体替换序列与 Y 轴，其余组件（如缩放位置）保留；需要重置缩放时由调用方更换 key 重新挂载。
 */
export function TimeSeriesChart({
    option,
    className,
    style,
}: {
    option: TimeSeriesChartOption;
    className?: string;
    style?: CSSProperties;
}) {
    const container = useRef<HTMLDivElement>(null);
    const chart = useRef<EChartsType | null>(null);
    useLayoutEffect(() => {
        const element = container.current;
        if (!element) return;
        const instance = init(element, undefined, { renderer: 'canvas' });
        chart.current = instance;
        const observer = new ResizeObserver(() => instance.resize());
        observer.observe(element);
        return () => {
            observer.disconnect();
            instance.dispose();
            chart.current = null;
        };
    }, []);
    useEffect(() => {
        chart.current?.setOption(option, { replaceMerge: ['series', 'yAxis'] });
    }, [option]);
    return <div ref={container} className={className} style={style} />;
}
