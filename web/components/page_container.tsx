import type { ReactNode } from 'react';

interface PageContainerProps {
    title?: string;
    header?: ReactNode;
    children: ReactNode;
    footer?: ReactNode;
}

/** 工具栏和分页固定，仅主体中的列表或网格滚动。 */
export function PageContainer({ title, header, children, footer }: PageContainerProps) {
    return (
        <section className="flex h-full min-w-0 flex-col overflow-hidden bg-surface">
            {(title || header) && (
                <header className="shrink-0 space-y-3 border-b border-separator px-3 py-3 sm:px-5 sm:py-4">
                    {title && <h1 className="text-lg font-semibold tracking-tight">{title}</h1>}
                    {header}
                </header>
            )}
            <div className="flex min-h-0 flex-1 flex-col overflow-hidden p-3 sm:px-5 sm:py-4">
                {children}
            </div>
            {footer && (
                <footer className="shrink-0 border-t border-separator px-3 py-3 sm:px-5">
                    {footer}
                </footer>
            )}
        </section>
    );
}
