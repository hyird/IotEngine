import { Button } from '@heroui/react/button';
import { Popover as HeroPopover, popoverVariants } from '@heroui/react/popover';
import { Tooltip as HeroTooltip } from '@heroui/react/tooltip';
import { mergeProps, mergeRefs } from '@react-aria/utils';
import {
    type ComponentProps,
    type CSSProperties,
    cloneElement,
    type HTMLAttributes,
    isValidElement,
    type ReactElement,
    type ReactNode,
    type Ref,
    useRef,
    useState,
} from 'react';
import { useFocusable } from 'react-aria/useFocusable';
import { Pressable, PreviewTrigger } from 'react-aria-components';
import { ConfirmButtons } from '@/components/ui/dialog';

type TargetProps = HTMLAttributes<HTMLElement> & { ref?: Ref<HTMLElement> };

// Keep native triggers in their original flex/grid/description-list position. HeroUI
// buttons already consume the trigger context and don't need another focus target.
function FocusTarget({ children }: { children: ReactNode }) {
    const ref = useRef<HTMLElement>(null);
    const { focusableProps } = useFocusable({}, ref);
    const target =
        isValidElement<TargetProps>(children) && typeof children.type === 'string' ? (
            children
        ) : (
            <span className="inline-flex min-w-0 items-center">{children}</span>
        );
    return cloneElement(target, {
        ...mergeProps(focusableProps, target.props),
        ref: mergeRefs(ref, target.props.ref),
    });
}

interface TooltipProps {
    title?: ReactNode;
    children: ReactNode;
    placement?: 'right' | 'top';
    styles?: { root?: CSSProperties; container?: CSSProperties };
}

export function Tooltip({ title, children, placement = 'top', styles }: TooltipProps) {
    if (title == null || title === '' || title === false) return children;
    const button =
        isValidElement<ComponentProps<typeof Button>>(children) && children.type === Button
            ? children
            : null;
    const trigger =
        button?.props.isIconOnly &&
        !button.props['aria-label'] &&
        !button.props['aria-labelledby'] &&
        typeof title === 'string'
            ? cloneElement(button, { 'aria-label': title })
            : children;
    return (
        <HeroTooltip delay={350} closeDelay={200}>
            {button && !button.props.isDisabled ? trigger : <FocusTarget>{trigger}</FocusTarget>}
            <HeroTooltip.Content
                placement={placement}
                style={styles?.root}
                className="text-foreground"
            >
                {styles?.container ? <div style={styles.container}>{title}</div> : title}
            </HeroTooltip.Content>
        </HeroTooltip>
    );
}

function isNativeTrigger(
    element: ReactElement
): element is ComponentProps<typeof Pressable>['children'] {
    return typeof element.type === 'string';
}

const placements = {
    bottomLeft: 'bottom start',
    bottomRight: 'bottom end',
    topRight: 'top end',
} as const;

interface PopoverProps {
    children: ReactElement;
    content: ReactNode;
    title?: ReactNode;
    open?: boolean;
    onOpenChange?: (open: boolean) => void;
    placement?: keyof typeof placements;
    trigger?: 'click' | 'hover';
    arrow?: boolean;
    styles?: { container?: CSSProperties };
}

export function Popover({
    children,
    content,
    title,
    open,
    onOpenChange,
    placement,
    trigger = 'hover',
    arrow = true,
    styles,
}: PopoverProps) {
    const position = placement ? placements[placement] : 'top';
    if (trigger === 'hover') {
        // A preview remains interactive without moving focus off the trigger on hover.
        return (
            <PreviewTrigger delay={200} isOpen={open} onOpenChange={onOpenChange}>
                {children.type === Button ? children : <FocusTarget>{children}</FocusTarget>}
                <HeroPopover.Content
                    placement={position}
                    className={popoverVariants().base({
                        className: 'max-w-[calc(100vw-24px)] p-4 text-foreground',
                    })}
                    style={styles?.container}
                    aria-label={typeof title === 'string' ? title : undefined}
                >
                    {arrow && <HeroPopover.Arrow />}
                    {title && <h3 className="mb-2 font-medium">{title}</h3>}
                    {content}
                </HeroPopover.Content>
            </PreviewTrigger>
        );
    }
    return (
        <HeroPopover isOpen={open} onOpenChange={onOpenChange}>
            {children.type === 'span' ? (
                <HeroPopover.Trigger>{children}</HeroPopover.Trigger>
            ) : isNativeTrigger(children) ? (
                <Pressable>{children}</Pressable>
            ) : (
                children
            )}
            <HeroPopover.Content
                placement={position}
                className="max-w-[calc(100vw-24px)] text-foreground"
                style={styles?.container}
            >
                {arrow && <HeroPopover.Arrow />}
                <HeroPopover.Dialog
                    className="max-h-[inherit] overflow-auto overscroll-contain"
                    style={{ padding: styles?.container?.padding }}
                >
                    {title && (
                        <HeroPopover.Heading className="mb-2 wrap-anywhere">
                            {title}
                        </HeroPopover.Heading>
                    )}
                    {content}
                </HeroPopover.Dialog>
            </HeroPopover.Content>
        </HeroPopover>
    );
}

interface ConfirmActionProps {
    children: ReactElement;
    title: ReactNode;
    description?: ReactNode;
    onConfirm: () => unknown;
    disabled?: boolean;
    okText?: string;
    cancelText?: string;
}

export function ConfirmAction({
    children,
    title,
    description,
    onConfirm,
    disabled,
    okText,
    cancelText,
}: ConfirmActionProps) {
    const [open, setOpen] = useState(false);
    const [pending, setPending] = useState(false);
    if (disabled && open) setOpen(false);
    const close = () => setOpen(false);
    return (
        <Popover
            trigger="click"
            open={open && !disabled}
            onOpenChange={(visible) => {
                if (!pending && !disabled) setOpen(visible);
            }}
            title={title}
            content={
                <div className="max-w-xs">
                    {description && <p className="text-sm text-muted">{description}</p>}
                    <div className="mt-3 flex flex-wrap justify-end gap-2">
                        <ConfirmButtons
                            compact
                            okText={okText}
                            cancelText={cancelText}
                            onCancel={close}
                            onOk={onConfirm}
                            onSuccess={close}
                            onPendingChange={setPending}
                        />
                    </div>
                </div>
            }
        >
            {children}
        </Popover>
    );
}
