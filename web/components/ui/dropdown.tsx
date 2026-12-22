import { Button } from '@heroui/react/button';
import { Menu } from '@heroui/react/menu';
import { Popover, popoverVariants } from '@heroui/react/popover';
import { ContextMenu } from '@heroui-pro/react/context-menu';
import { Ellipsis } from 'lucide-react';
import {
    type ButtonHTMLAttributes,
    cloneElement,
    type ReactElement,
    type ReactNode,
    use,
    useId,
    useRef,
    useState,
} from 'react';
import { RootMenuTriggerStateContext } from 'react-aria-components/Menu';

export interface MenuProps {
    items: {
        key: string;
        label: string;
        icon?: ReactNode;
        danger?: boolean;
        disabled?: boolean;
    }[];
    onClick: (action: { key: string }) => void;
}

interface SortActionProps {
    children: ReactElement<ButtonHTMLAttributes<HTMLButtonElement>>;
    menu: MenuProps;
    disabled: boolean;
    trigger?: never;
}

interface GroupActionProps {
    children: ReactElement;
    menu: MenuProps;
    trigger: 'contextMenu';
}

function renderAction({ key, label, icon, disabled, danger }: MenuProps['items'][number]) {
    return (
        <Menu.Item
            id={key}
            textValue={label}
            isDisabled={disabled}
            variant={danger ? 'danger' : 'default'}
            onClick={(event) => event.stopPropagation()}
        >
            {icon}
            {label}
        </Menu.Item>
    );
}

function GroupActions({ children, menu }: GroupActionProps) {
    const state = use(RootMenuTriggerStateContext);
    const id = useId();
    return (
        <>
            <ContextMenu.Trigger<'span'>
                render={(props) => <span {...props} />}
                className="flex! w-full items-center justify-between gap-1"
            >
                {children}
                <Button
                    isIconOnly
                    size="sm"
                    variant="ghost"
                    className="size-6 min-w-6 shrink-0 text-muted"
                    aria-label="分组操作"
                    aria-haspopup="menu"
                    aria-expanded={state?.isOpen}
                    aria-controls={state?.isOpen ? id : undefined}
                    onPress={({ target }) => {
                        const { left, bottom } = target.getBoundingClientRect();
                        state?.setPoint({ x: left, y: bottom });
                        state?.open('first');
                    }}
                >
                    <Ellipsis aria-hidden className="size-4" />
                </Button>
            </ContextMenu.Trigger>
            <ContextMenu.Popover>
                <ContextMenu.Menu
                    id={id}
                    aria-label="分组操作"
                    autoFocus="first"
                    items={menu.items}
                    onAction={(key) => menu.onClick({ key: String(key) })}
                >
                    {renderAction}
                </ContextMenu.Menu>
            </ContextMenu.Popover>
        </>
    );
}

// The sort handle is also a drag activator. Opening on pointer down would steal the drag.
function SortActions({ children, menu, disabled }: SortActionProps) {
    const anchor = useRef<HTMLButtonElement>(null);
    const id = useId();
    const [focus, setFocus] = useState<'first' | 'last'>();
    const open = !disabled && focus !== undefined;
    const label = children.props['aria-label'];
    return (
        <>
            {cloneElement(children, {
                disabled,
                'aria-haspopup': 'menu',
                'aria-expanded': open,
                'aria-controls': open ? id : undefined,
                onClick(event) {
                    children.props.onClick?.(event);
                    if (event.defaultPrevented) return;
                    anchor.current = event.currentTarget;
                    anchor.current.focus({ preventScroll: true });
                    setFocus('first');
                },
                onKeyDown(event) {
                    children.props.onKeyDown?.(event);
                    if (event.defaultPrevented || children.props['aria-pressed']) return;
                    if (event.key !== 'ArrowDown' && event.key !== 'ArrowUp') return;
                    event.preventDefault();
                    event.stopPropagation();
                    anchor.current = event.currentTarget;
                    setFocus(event.key === 'ArrowUp' ? 'last' : 'first');
                },
            })}
            <Popover.Content
                aria-label={label}
                triggerRef={anchor}
                isOpen={open}
                onOpenChange={(next) => {
                    if (!next) setFocus(undefined);
                }}
                placement="bottom end"
                className={popoverVariants().base({ className: 'min-w-36 p-1 text-foreground' })}
            >
                <Menu
                    id={id}
                    aria-label={label}
                    autoFocus={focus}
                    items={menu.items}
                    onAction={(key) => menu.onClick({ key: String(key) })}
                    onClose={() => setFocus(undefined)}
                >
                    {renderAction}
                </Menu>
            </Popover.Content>
        </>
    );
}

export function Dropdown(props: GroupActionProps | SortActionProps) {
    return props.trigger === 'contextMenu' ? (
        <ContextMenu>
            <GroupActions {...props} />
        </ContextMenu>
    ) : (
        <SortActions {...props} />
    );
}
