import { Flex } from 'antd';
import type { ReactNode } from 'react';

interface PageContainerProps {
    /** 固定的筛选和操作控件。 */
    header?: ReactNode;
    /** 页面主体内容 - 可滚动 */
    children: ReactNode;
    /** 页面底部区域（如分页） - 固定不滚动 */
    footer?: ReactNode;
}

/** 页面标题归管理外壳；内容区只让列表或网格滚动。 */
export function PageContainer({ header, children, footer }: PageContainerProps) {
    return (
        <section className="flex h-full min-w-0 flex-col gap-3 overflow-hidden p-3 sm:gap-4 sm:p-5">
            {header && (
                <Flex align="center" wrap gap={8} className="shrink-0">
                    {header}
                </Flex>
            )}
            <div className="flex min-h-0 flex-1 flex-col overflow-hidden">{children}</div>
            {footer && <footer className="flex shrink-0 justify-end">{footer}</footer>}
        </section>
    );
}
