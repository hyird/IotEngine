import { Alert } from '@heroui/react/alert';
import { CloseButton } from '@heroui/react/close-button';
import { ProgressBar } from '@heroui/react/progress-bar';
import { Skeleton as HeroSkeleton } from '@heroui/react/skeleton';
import { Spinner } from '@heroui/react/spinner';
import { EmptyState as HeroEmptyState } from '@heroui-pro/react/empty-state';
import { CircleX, FileQuestion, Inbox, ShieldAlert, TriangleAlert } from 'lucide-react';
import type { CSSProperties, ReactNode } from 'react';
import { twMerge } from 'tailwind-merge';

const noticeTones = {
    info: { status: 'accent', surface: 'border-accent/20 bg-accent-soft' },
    success: { status: 'success', surface: 'border-success/20 bg-success-soft' },
    warning: { status: 'warning', surface: 'border-warning/20 bg-warning-soft' },
    error: { status: 'danger', surface: 'border-danger/20 bg-danger-soft' },
} as const;

interface NoticeProps {
    type: keyof typeof noticeTones;
    title: ReactNode;
    description?: ReactNode;
    showIcon?: boolean;
    action?: ReactNode;
    role?: 'status';
    closable?: boolean;
    onClose?: () => void;
    className?: string;
}

export function Notice({
    type,
    title,
    description,
    showIcon,
    action,
    role,
    closable,
    onClose,
    className,
}: NoticeProps) {
    const tone = noticeTones[type];
    return (
        <Alert
            status={tone.status}
            role={role ?? (type === 'error' ? 'alert' : type === 'info' ? undefined : 'status')}
            className={twMerge(
                'gap-2 rounded-lg border px-3 py-2 shadow-none',
                tone.surface,
                className
            )}
        >
            {showIcon && <Alert.Indicator aria-hidden="true" className="shrink-0" />}
            <Alert.Content className="h-auto min-w-0 wrap-anywhere">
                <Alert.Title>{title}</Alert.Title>
                {description != null && (
                    <Alert.Description className="text-foreground">{description}</Alert.Description>
                )}
            </Alert.Content>
            {action}
            {closable && (
                <CloseButton aria-label="关闭提示" className="shrink-0" onPress={onClose} />
            )}
        </Alert>
    );
}

export function EmptyState({ description }: { description: ReactNode }) {
    return (
        <HeroEmptyState size="sm">
            <HeroEmptyState.Header>
                <HeroEmptyState.Media variant="icon">
                    <Inbox aria-hidden="true" />
                </HeroEmptyState.Media>
                <HeroEmptyState.Description>{description}</HeroEmptyState.Description>
            </HeroEmptyState.Header>
        </HeroEmptyState>
    );
}

const resultTones = {
    '403': { Icon: ShieldAlert, className: 'bg-warning-soft text-warning-soft-foreground' },
    '404': { Icon: FileQuestion, className: 'bg-default text-muted' },
    warning: { Icon: TriangleAlert, className: 'bg-warning-soft text-warning-soft-foreground' },
    error: { Icon: CircleX, className: 'bg-danger-soft text-danger-soft-foreground' },
};

interface ResultProps {
    status: keyof typeof resultTones;
    title: ReactNode;
    subTitle?: ReactNode;
    extra?: ReactNode;
}

export function Result({ status, title, subTitle, extra }: ResultProps) {
    const { Icon, className } = resultTones[status];
    return (
        <HeroEmptyState size="lg" className="min-w-0 wrap-anywhere">
            <HeroEmptyState.Header>
                <HeroEmptyState.Media className={twMerge('mb-2 size-14 rounded-full', className)}>
                    <Icon aria-hidden="true" className="size-7" />
                </HeroEmptyState.Media>
                <HeroEmptyState.Title>{title}</HeroEmptyState.Title>
                {subTitle != null && (
                    <HeroEmptyState.Description>{subTitle}</HeroEmptyState.Description>
                )}
            </HeroEmptyState.Header>
            {extra && (
                <HeroEmptyState.Content className="flex-row flex-wrap justify-center">
                    {extra}
                </HeroEmptyState.Content>
            )}
        </HeroEmptyState>
    );
}

interface LoadingProps {
    size?: 'small' | 'large';
    className?: string;
    spinning?: boolean;
    wrapperClassName?: string;
    children?: ReactNode;
}

export function Loading({
    size,
    className,
    spinning = true,
    wrapperClassName,
    children,
}: LoadingProps) {
    const indicator = spinning && (
        <Spinner
            role="progressbar"
            aria-label="加载中"
            size={size === 'small' ? 'sm' : size === 'large' ? 'lg' : 'md'}
            color="accent"
            className={twMerge('motion-reduce:animate-[spin_6s_linear_infinite]', className)}
        />
    );
    if (children == null) return indicator;
    return (
        <div className={twMerge('relative', wrapperClassName)}>
            <div aria-busy={spinning} inert={spinning} className="h-full">
                {children}
            </div>
            {spinning && (
                <div className="absolute inset-0 z-10 grid place-items-center bg-surface/60">
                    {indicator}
                </div>
            )}
        </div>
    );
}

interface ProgressProps {
    percent: number;
    status: 'active' | 'exception' | 'success';
    format?: (percent: number) => string;
}

const progressColors = { active: 'accent', exception: 'danger', success: 'success' } as const;

export function Progress({ percent, status, format }: ProgressProps) {
    const value = Math.min(100, Math.max(0, percent));
    return (
        <ProgressBar
            aria-label="固件传输进度"
            value={value}
            valueLabel={format?.(value)}
            size="sm"
            color={progressColors[status]}
            className="flex min-w-0 items-center gap-2"
        >
            <ProgressBar.Track className="min-w-8 flex-1">
                <ProgressBar.Fill />
            </ProgressBar.Track>
            <ProgressBar.Output className="text-xs wrap-anywhere" />
        </ProgressBar>
    );
}

const skeletonStyle =
    'motion-reduce:after:animate-none forced-colors:bg-[GrayText] forced-colors:forced-color-adjust-none';
const skeletonRow = twMerge('h-4 last:w-3/5', skeletonStyle);

export function Skeleton({ paragraph }: { paragraph?: { rows: number } }) {
    const lines = [];
    const rows = paragraph?.rows ?? 3;
    for (let line = 1; line <= rows; line++) {
        lines.push(<HeroSkeleton key={line} animationType="shimmer" className={skeletonRow} />);
    }
    return (
        <div role="progressbar" aria-label="加载中" aria-busy="true" className="w-full space-y-3">
            <HeroSkeleton
                animationType="shimmer"
                className={twMerge('mb-5 h-4 w-2/5', skeletonStyle)}
            />
            {lines}
        </div>
    );
}

export function SkeletonInput({ style }: { style: CSSProperties }) {
    return (
        <HeroSkeleton
            role="progressbar"
            aria-label="加载中"
            aria-busy="true"
            animationType="shimmer"
            className={twMerge('h-6', skeletonStyle)}
            style={style}
        />
    );
}
