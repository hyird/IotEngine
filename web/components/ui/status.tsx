import { Chip, type ChipRootProps } from '@heroui/react/chip';
import type { ComponentPropsWithRef, ReactNode } from 'react';
import { twMerge } from 'tailwind-merge';

export interface TagProps extends ComponentPropsWithRef<'span'> {
    children: ReactNode;
    color?: string;
    variant?: 'filled';
}

const statusColors: Record<string, ChipRootProps['color']> = {
    blue: 'accent',
    geekblue: 'accent',
    purple: 'accent',
    processing: 'accent',
    green: 'success',
    cyan: 'success',
    success: 'success',
    orange: 'warning',
    gold: 'warning',
    warning: 'warning',
    red: 'danger',
    error: 'danger',
};

// Distinguish protocol and permission categories sharing the same theme tone.
const categoryStyles: Record<string, string> = {
    cyan: 'ring-1 ring-inset ring-success/40',
    geekblue: 'ring-1 ring-inset ring-accent/40',
    purple: 'bg-default',
    gold: 'ring-1 ring-inset ring-warning/40',
};

export function StatusChip({
    children,
    color = 'default',
    variant,
    className,
    ...props
}: TagProps) {
    return (
        <Chip
            {...props}
            size="sm"
            color={statusColors[color] ?? 'default'}
            variant={variant === 'filled' ? 'primary' : 'soft'}
            className={twMerge(
                'max-w-full rounded-md px-1.5 align-middle',
                categoryStyles[color],
                className
            )}
        >
            <Chip.Label className="min-w-0 wrap-anywhere">{children}</Chip.Label>
        </Chip>
    );
}
