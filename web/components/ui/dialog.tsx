import { Button } from '@heroui/react/button';
import { Drawer as HeroDrawer } from '@heroui/react/drawer';
import { Modal } from '@heroui/react/modal';
import { Spinner } from '@heroui/react/spinner';
import { CircleAlert, CircleX, Info } from 'lucide-react';
import {
    type CSSProperties,
    type ReactNode,
    useCallback,
    useEffect,
    useEffectEvent,
    useRef,
    useState,
} from 'react';
import { useIsSSR } from 'react-aria/SSRProvider';
import { useKeyboard } from 'react-aria/useKeyboard';
import { createPortal } from 'react-dom';
import { twMerge } from 'tailwind-merge';
import { create } from 'zustand';

interface OverlayProps {
    open: boolean;
    title: ReactNode;
    children?: ReactNode;
    footer?: ReactNode;
    zIndex?: number;
    destroyOnHidden?: boolean;
    afterOpenChange?: (open: boolean) => void;
}

interface LifecycleProps extends OverlayProps {
    forceRender?: boolean;
    afterClose?: () => void;
}

function useOverlay(
    { open, destroyOnHidden, forceRender, afterOpenChange, afterClose }: LifecycleProps,
    dismiss?: () => void
) {
    const [backdrop, setBackdrop] = useState<HTMLDivElement | null>(null);
    const wasVisible = useRef(false);
    const notify = useEffectEvent((visible: boolean) => {
        if (!visible) afterClose?.();
        afterOpenChange?.(visible);
    });
    const watchEnter = Boolean(afterOpenChange);
    useEffect(() => {
        // HeroUI keeps the backdrop mounted during exit, including interrupted transitions.
        if (!backdrop) {
            if (!open && wasVisible.current) {
                wasVisible.current = false;
                notify(false);
            }
            return;
        }
        if (!open) return;
        wasVisible.current = true;
        if (!watchEnter) return;
        let active = true;
        const frame = requestAnimationFrame(() => {
            const animations = backdrop.firstElementChild?.getAnimations?.() ?? [];
            void Promise.allSettled(animations.map((animation) => animation.finished)).then(() => {
                if (active) notify(true);
            });
        });
        return () => {
            active = false;
            cancelAnimationFrame(frame);
        };
    }, [backdrop, open, watchEnter]);

    // Keep form fields and editor refs alive without leaving a hidden focus scope or scroll lock.
    // Only the body is retained; HeroUI still owns the lifetime of the entire modal layer.
    const isSSR = useIsSSR();
    const [host, setHost] = useState<HTMLDivElement | null>(null);
    if (!isSSR && !host && (forceRender || (open && !destroyOnHidden))) {
        const element = document.createElement('div');
        element.className = 'contents';
        setHost(element);
    }
    const attach = useCallback(
        (node: HTMLDivElement | null) => {
            if (!node || !host) return;
            node.append(host);
            return () => host.remove();
        },
        [host]
    );
    // A retained portal is a React sibling of the overlay, so its key events don't
    // bubble through the overlay's shortcut handler. Ignore events from nested portals.
    const { keyboardProps } = useKeyboard({
        isDisabled: !host || !open,
        shortcuts: dismiss ? { Escape: dismiss } : undefined,
    });
    return { setBackdrop, host, attach, keyboardProps, hidden: !open && !backdrop && !host };
}

interface ActionProps {
    okText?: ReactNode;
    cancelText?: ReactNode;
    okButtonProps?: { disabled?: boolean; danger?: boolean };
    cancelButtonProps?: { disabled?: boolean };
    confirmLoading?: boolean;
    onOk?: () => unknown;
}

export function ConfirmButtons({
    okText = '确定',
    cancelText = '取消',
    okButtonProps,
    cancelButtonProps,
    confirmLoading,
    onOk,
    onCancel,
    onSuccess,
    onPendingChange,
    compact,
}: ActionProps & {
    onCancel?: () => void;
    onSuccess?: () => void;
    onPendingChange?: (pending: boolean) => void;
    compact?: boolean;
}) {
    const [pending, setPending] = useState(false);
    const [error, setError] = useState('');
    const busy = pending || confirmLoading;
    const size = compact ? 'sm' : 'md';
    const confirm = () => {
        const result = onOk?.();
        if (!(result instanceof Promise)) {
            onSuccess?.();
            return;
        }
        setError('');
        setPending(true);
        onPendingChange?.(true);
        void result.then(
            () => {
                setPending(false);
                onPendingChange?.(false);
                onSuccess?.();
            },
            (reason: unknown) => {
                setPending(false);
                onPendingChange?.(false);
                setError(
                    reason instanceof Error ? reason.message : '操作未完成，请检查输入后重试。'
                );
            }
        );
    };
    return (
        <>
            {error && (
                <div role="alert" className="w-full text-sm wrap-anywhere text-danger">
                    {error}
                </div>
            )}
            {onCancel && (
                <Button
                    type="button"
                    size={size}
                    variant="secondary"
                    autoFocus={Boolean(onSuccess)}
                    isDisabled={pending || cancelButtonProps?.disabled}
                    onPress={onCancel}
                >
                    {cancelText}
                </Button>
            )}
            <Button
                type="button"
                size={size}
                variant={okButtonProps?.danger ? 'danger' : 'primary'}
                isDisabled={okButtonProps?.disabled}
                isPending={busy}
                onPress={confirm}
            >
                {busy && <Spinner size="sm" aria-label="处理中" />}
                {okText}
            </Button>
        </>
    );
}

export interface DialogProps extends LifecycleProps, ActionProps {
    width?: CSSProperties['width'];
    centered?: boolean;
    closable?: boolean;
    keyboard?: boolean;
    mask?: { closable: boolean };
    maskClosable?: boolean;
    onCancel: () => void;
    style?: CSSProperties;
    styles?: Partial<Record<'container' | 'header' | 'body' | 'footer', CSSProperties>>;
    modalRender?: (panel: ReactNode) => ReactNode;
}

export function Dialog(props: DialogProps) {
    const {
        open,
        title,
        width = 520,
        centered,
        closable = true,
        keyboard = true,
        mask,
        maskClosable = true,
        zIndex,
        onCancel,
        children,
        footer,
        style,
        styles,
        modalRender,
    } = props;
    const { setBackdrop, host, attach, keyboardProps, hidden } = useOverlay(
        props,
        keyboard ? onCancel : undefined
    );
    if (hidden) return null;
    const body = (
        <Modal.Body
            {...keyboardProps}
            className="m-0 min-h-0 flex-auto overflow-x-hidden overflow-y-auto overscroll-contain bg-surface px-6 py-5 text-sm text-foreground"
            style={styles?.body}
        >
            {children}
        </Modal.Body>
    );
    const panel = (
        <Modal.Dialog
            className="max-w-full overflow-hidden bg-surface p-0 text-foreground"
            style={{ width: modalRender ? '100%' : width, ...style, ...styles?.container }}
        >
            <Modal.Header
                className="shrink-0 border-b border-separator px-6 pt-[18px] pe-14 pb-4"
                style={styles?.header}
            >
                <Modal.Heading className="wrap-anywhere">{title}</Modal.Heading>
                {closable && <Modal.CloseTrigger aria-label="关闭" />}
            </Modal.Header>
            {host ? <div className="contents" ref={attach} /> : body}
            {footer !== null && (
                <Modal.Footer
                    className="mt-0 shrink-0 border-t border-separator px-6 pt-3.5 pb-4"
                    style={styles?.footer}
                >
                    {footer === undefined ? <ConfirmButtons {...props} /> : footer}
                </Modal.Footer>
            )}
        </Modal.Dialog>
    );
    return (
        <>
            <Modal.Backdrop
                ref={setBackdrop}
                isOpen={open}
                isDismissable={mask?.closable ?? maskClosable}
                isKeyboardDismissDisabled={!keyboard}
                onOpenChange={(visible) => {
                    if (!visible) onCancel();
                }}
                className="overscroll-contain"
                style={{ zIndex }}
            >
                <Modal.Container placement={centered ? 'center' : 'top'} className="p-2 sm:p-3">
                    {modalRender ? (
                        <div className="pointer-events-auto my-auto max-w-full" style={{ width }}>
                            {modalRender(panel)}
                        </div>
                    ) : (
                        panel
                    )}
                </Modal.Container>
            </Modal.Backdrop>
            {host && createPortal(body, host)}
        </>
    );
}

interface DrawerProps extends OverlayProps {
    onClose: () => void;
    placement?: 'right';
    size: CSSProperties['width'];
    loading?: boolean;
    extra?: ReactNode;
    resizable?: { onResize: (size: number) => void };
    classNames?: Partial<Record<'title' | 'extra' | 'body', string>>;
    styles?: Partial<Record<'wrapper' | 'header' | 'body', CSSProperties>>;
}

function ResizeHandle({ onResize }: NonNullable<DrawerProps['resizable']>) {
    const origin = useRef(0);
    const handle = useRef<HTMLHRElement>(null);
    const [percent, setPercent] = useState(0);
    useEffect(() => {
        const drawer = handle.current?.parentElement;
        if (!drawer) return;
        const observer = new ResizeObserver(() => {
            setPercent(Math.round((drawer.offsetWidth / window.innerWidth) * 100));
        });
        observer.observe(drawer);
        observer.observe(document.documentElement);
        return () => observer.disconnect();
    }, []);
    return (
        <hr
            ref={handle}
            aria-label="调整抽屉宽度"
            aria-orientation="vertical"
            aria-valuenow={percent}
            tabIndex={0}
            className="absolute inset-y-0 -left-1 z-10 h-full w-2 cursor-ew-resize touch-none border-0 select-none hover:bg-accent/20 focus-visible:outline-2 focus-visible:outline-focus"
            onPointerDown={(event) => {
                const drawer = event.currentTarget.parentElement;
                if (event.button !== 0 || !drawer) return;
                event.stopPropagation();
                event.currentTarget.setPointerCapture(event.pointerId);
                origin.current = event.clientX + drawer.offsetWidth;
            }}
            onPointerMove={(event) => {
                if (event.currentTarget.hasPointerCapture(event.pointerId)) {
                    onResize(origin.current - event.clientX);
                }
            }}
            onKeyDown={(event) => {
                const drawer = event.currentTarget.parentElement;
                if (!drawer || (event.key !== 'ArrowLeft' && event.key !== 'ArrowRight')) return;
                event.preventDefault();
                onResize(drawer.offsetWidth + (event.key === 'ArrowLeft' ? 32 : -32));
            }}
        />
    );
}

export function Drawer(props: DrawerProps) {
    const {
        open,
        title,
        onClose,
        children,
        placement = 'right',
        size,
        zIndex,
        loading,
        extra,
        footer,
        resizable,
        classNames,
        styles,
    } = props;
    const { setBackdrop, host, attach, keyboardProps, hidden } = useOverlay(props, onClose);
    if (hidden) return null;
    const body = (
        <HeroDrawer.Body
            {...keyboardProps}
            className={twMerge(
                'm-0 min-h-0 flex-1 overflow-auto overscroll-contain p-6 text-sm text-foreground',
                classNames?.body
            )}
            style={styles?.body}
            aria-busy={loading}
        >
            {loading ? (
                <div className="grid flex-1 place-items-center py-12">
                    <Spinner aria-label="加载中" />
                </div>
            ) : (
                children
            )}
        </HeroDrawer.Body>
    );
    return (
        <>
            <HeroDrawer.Backdrop
                ref={setBackdrop}
                isOpen={open}
                onOpenChange={(visible) => {
                    if (!visible) onClose();
                }}
                className="overscroll-contain"
                style={{ zIndex }}
            >
                <HeroDrawer.Content placement={placement}>
                    <HeroDrawer.Dialog
                        className="bg-surface p-0 text-foreground"
                        style={{
                            width: size,
                            maxWidth: '100vw',
                            touchAction: 'pan-y',
                            ...styles?.wrapper,
                        }}
                    >
                        <HeroDrawer.Header
                            className="shrink-0 flex-row items-center border-b border-separator px-6 py-4 pe-14"
                            style={styles?.header}
                        >
                            <HeroDrawer.Heading
                                className={twMerge('flex-1 wrap-anywhere', classNames?.title)}
                            >
                                {title}
                            </HeroDrawer.Heading>
                            {extra && <div className={classNames?.extra}>{extra}</div>}
                            <HeroDrawer.CloseTrigger aria-label="关闭" />
                        </HeroDrawer.Header>
                        {host ? <div className="contents" ref={attach} /> : body}
                        {footer && (
                            <HeroDrawer.Footer className="mt-0 shrink-0 border-t border-separator px-6 py-4">
                                {footer}
                            </HeroDrawer.Footer>
                        )}
                        {resizable && <ResizeHandle {...resizable} />}
                    </HeroDrawer.Dialog>
                </HeroDrawer.Content>
            </HeroDrawer.Backdrop>
            {host && createPortal(body, host)}
        </>
    );
}

interface NoticeOptions
    extends Pick<ActionProps, 'okText' | 'cancelText' | 'okButtonProps' | 'onOk'> {
    title: ReactNode;
    content?: ReactNode;
    width?: CSSProperties['width'];
    zIndex?: number;
}

interface Notice extends NoticeOptions {
    id: number;
    kind: 'confirm' | 'error' | 'info';
}

const useNotices = create<Notice[]>(() => []);
let nextId = 0;
function show(kind: Notice['kind'], options: NoticeOptions) {
    const notice = { ...options, kind, id: ++nextId };
    useNotices.setState((notices) => [...notices, notice], true);
}

export const dialog = {
    confirm: (options: NoticeOptions) => show('confirm', options),
    error: (options: NoticeOptions) => show('error', options),
    info: (options: NoticeOptions) => show('info', options),
};

function NoticeDialog({ notice }: { notice: Notice }) {
    const [open, setOpen] = useState(true);
    const [pending, setPending] = useState(false);
    const close = () => setOpen(false);
    const { kind, title, content, zIndex, width = 440 } = notice;
    const Icon = kind === 'error' ? CircleX : kind === 'confirm' ? CircleAlert : Info;
    return (
        <Dialog
            open={open}
            centered
            destroyOnHidden
            width={width}
            zIndex={zIndex}
            title={
                <span className="flex items-start gap-2">
                    <Icon
                        aria-hidden="true"
                        className={twMerge(
                            'mt-0.5 size-5 shrink-0',
                            kind === 'error' ? 'text-danger' : 'text-accent'
                        )}
                    />
                    {title}
                </span>
            }
            maskClosable={false}
            keyboard={!pending}
            closable={false}
            onCancel={close}
            afterClose={() =>
                useNotices.setState((items) => items.filter((item) => item.id !== notice.id), true)
            }
            footer={
                <ConfirmButtons
                    {...notice}
                    onCancel={kind === 'confirm' ? close : undefined}
                    onSuccess={close}
                    onPendingChange={setPending}
                />
            }
        >
            {content}
        </Dialog>
    );
}

export function DialogHost() {
    return useNotices().map((notice) => <NoticeDialog key={notice.id} notice={notice} />);
}
