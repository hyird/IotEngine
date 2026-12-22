import { Button, toast } from '@heroui/react';
import { Copy } from 'lucide-react';
import type { ReactNode } from 'react';

export function CopyText({
    children,
    text,
    label = '复制',
    className,
}: {
    children: ReactNode;
    text: string;
    label?: string;
    className?: string;
}) {
    async function copy() {
        try {
            await navigator.clipboard.writeText(text);
            toast.success('已复制');
        } catch {
            toast.danger('复制失败，请手动复制');
        }
    }
    return (
        <div className={className}>
            {children}
            <Button
                isIconOnly
                size="sm"
                variant="ghost"
                aria-label={label}
                className="ms-1 align-middle text-inherit"
                onPress={copy}
            >
                <Copy size={14} />
            </Button>
        </div>
    );
}
