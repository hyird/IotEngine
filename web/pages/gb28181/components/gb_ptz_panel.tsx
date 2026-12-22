import { Button } from '@heroui/react/button';
import { Slider } from '@heroui/react/slider';
import {
    ArrowDown,
    ArrowLeft,
    ArrowRight,
    ArrowUp,
    CircleStop,
    Gamepad2,
    Minus,
    Plus,
} from 'lucide-react';
import type { ReactNode } from 'react';
import { type ButtonHTMLAttributes, useCallback, useEffect, useRef, useState } from 'react';
import { NumberInput } from '@/components/ui/input';
import { SectionDivider } from '@/components/ui/panel';
import { Popover, Tooltip } from '@/components/ui/popover';
import type { GB28181 } from '../gb28181.types';

const PTZ_ACTIONS: Array<{
    action: GB28181.PtzAction;
    title: string;
    icon: ReactNode;
    className?: string;
}> = [
    { action: 'up', title: '上', icon: <ArrowUp size="1em" />, className: 'col-start-2' },
    { action: 'left', title: '左', icon: <ArrowLeft size="1em" />, className: 'col-start-1' },
    { action: 'stop', title: '停止', icon: <CircleStop size="1em" />, className: 'col-start-2' },
    { action: 'right', title: '右', icon: <ArrowRight size="1em" />, className: 'col-start-3' },
    { action: 'down', title: '下', icon: <ArrowDown size="1em" />, className: 'col-start-2' },
];
type PtzPanelProps = {
    speed: number;
    disabled: boolean;
    onSpeedChange: (speed: number) => void;
    onAction: (action: GB28181.PtzAction) => Promise<unknown>;
    onPosition: (
        position: Pick<GB28181.PtzPositionPayload, 'pan' | 'tilt' | 'zoom'>
    ) => Promise<unknown>;
};
export function PtzPanel({ speed, disabled, onSpeedChange, onAction, onPosition }: PtzPanelProps) {
    const [open, setOpen] = useState(false);
    const [pan, setPan] = useState(0);
    const [tilt, setTilt] = useState(0);
    const [zoom, setZoom] = useState(1);
    const [positioning, setPositioning] = useState(false);
    const holdingRef = useRef<GB28181.PtzAction | null>(null);
    const onActionRef = useRef(onAction);
    useEffect(() => {
        onActionRef.current = onAction;
    }, [onAction]);
    const sendAction = useCallback((action: GB28181.PtzAction) => {
        void onActionRef.current(action).catch(() => undefined);
    }, []);
    const stopHolding = useCallback(() => {
        if (!holdingRef.current) return;
        holdingRef.current = null;
        sendAction('stop');
    }, [sendAction]);
    useEffect(() => {
        if (disabled) stopHolding();
    }, [disabled, stopHolding]);
    useEffect(
        () => () => {
            if (!holdingRef.current) return;
            holdingRef.current = null;
            sendAction('stop');
        },
        [sendAction]
    );
    useEffect(() => {
        const stopWhenHidden = () => {
            if (document.hidden) stopHolding();
        };
        window.addEventListener('blur', stopHolding);
        document.addEventListener('visibilitychange', stopWhenHidden);
        return () => {
            window.removeEventListener('blur', stopHolding);
            document.removeEventListener('visibilitychange', stopWhenHidden);
        };
    }, [stopHolding]);
    const startHolding = useCallback(
        (action: GB28181.PtzAction) => {
            if (disabled || holdingRef.current) return;
            holdingRef.current = action;
            sendAction(action);
        },
        [disabled, sendAction]
    );
    function motionButtonProps(action: GB28181.PtzAction): ButtonHTMLAttributes<HTMLButtonElement> {
        return {
            disabled,
            onPointerDown: (event) => {
                if (event.button !== 0) return;
                event.preventDefault();
                startHolding(action);
            },
            onPointerUp: stopHolding,
            onPointerCancel: stopHolding,
            onPointerLeave: stopHolding,
            onBlur: stopHolding,
            onKeyDown: (event) => {
                if (event.key !== 'Enter' && event.key !== ' ') return;
                event.preventDefault();
                if (!event.repeat) startHolding(action);
            },
            onKeyUp: (event) => {
                if (event.key !== 'Enter' && event.key !== ' ') return;
                event.preventDefault();
                stopHolding();
            },
        };
    }
    const panel = (
        <div className="w-[280px] select-none space-y-3 rounded-lg bg-console/75 p-3 text-inverse shadow-xl backdrop-blur-md">
            <div className="flex items-center justify-between">
                <strong className="font-semibold !text-inverse">云台控制</strong>
                <span className="!text-inverse/70 text-xs">速度 {speed}</span>
            </div>
            <span className="!text-inverse/70 block text-center text-xs">
                按住方向或变倍按钮控制，也可按住 Enter 或空格；松开即停止
            </span>
            <div>
                <Slider
                    aria-label="云台速度"
                    minValue={1}
                    maxValue={255}
                    value={speed}
                    onChange={(value) => onSpeedChange(Number(value))}
                >
                    <Slider.Track>
                        <Slider.Fill />
                        <Slider.Thumb />
                    </Slider.Track>
                </Slider>
            </div>
            <div className="grid grid-cols-3 gap-2 w-[210px] mx-auto">
                {PTZ_ACTIONS.map((item) => (
                    <Tooltip title={item.title} key={item.action}>
                        <button
                            {...(item.action === 'stop' ? {} : motionButtonProps(item.action))}
                            className={[
                                'inline-flex items-center justify-center gap-2 rounded-md px-2 py-1.5 text-sm font-medium focus-visible:outline-2 focus-visible:outline-focus disabled:opacity-50 aria-[label=停止]:bg-danger aria-[label=停止]:text-inverse',
                                item.className,
                            ]
                                .filter(Boolean)
                                .join(' ')}
                            aria-label={item.title}
                            disabled={disabled}
                            type="button"
                            onClick={
                                item.action === 'stop'
                                    ? () => {
                                          holdingRef.current = null;
                                          sendAction('stop');
                                      }
                                    : undefined
                            }
                        >
                            {item.icon}
                        </button>
                    </Tooltip>
                ))}
            </div>
            <div className="flex w-full items-stretch gap-1">
                <button
                    className="inline-flex items-center justify-center gap-2 rounded-md px-2 py-1.5 text-sm font-medium focus-visible:outline-2 focus-visible:outline-focus disabled:opacity-50 border border-border bg-surface hover:bg-default"
                    type="button"
                    {...motionButtonProps('zoomin')}
                >
                    <Plus size="1em" />
                    变倍+
                </button>
                <button
                    className="inline-flex items-center justify-center gap-2 rounded-md px-2 py-1.5 text-sm font-medium focus-visible:outline-2 focus-visible:outline-focus disabled:opacity-50 border border-border bg-surface hover:bg-default"
                    type="button"
                    {...motionButtonProps('zoomout')}
                >
                    <Minus size="1em" />
                    变倍-
                </button>
            </div>
            <SectionDivider className="!my-3 !border-inverse/20" />
            <strong className="font-semibold !text-inverse block">绝对定位</strong>
            <div className="grid grid-cols-3 gap-2">
                <div className="space-y-1">
                    <span className="!text-inverse/70 text-xs">水平角</span>
                    <NumberInput
                        aria-label="水平角"
                        className="w-full"
                        min={0}
                        max={360}
                        precision={2}
                        value={pan}
                        disabled={disabled}
                        onChange={(value) => setPan(value ?? 0)}
                    />
                </div>
                <div className="space-y-1">
                    <span className="!text-inverse/70 text-xs">垂直角</span>
                    <NumberInput
                        aria-label="垂直角"
                        className="w-full"
                        min={-30}
                        max={90}
                        precision={2}
                        value={tilt}
                        disabled={disabled}
                        onChange={(value) => setTilt(value ?? 0)}
                    />
                </div>
                <div className="space-y-1">
                    <span className="!text-inverse/70 text-xs">变倍</span>
                    <NumberInput
                        aria-label="变倍"
                        className="w-full"
                        min={1}
                        max={1000}
                        precision={2}
                        value={zoom}
                        disabled={disabled}
                        onChange={(value) => setZoom(value ?? 1)}
                    />
                </div>
            </div>
            <Button
                fullWidth
                isDisabled={disabled}
                isPending={positioning}
                onPress={async () => {
                    setPositioning(true);
                    try {
                        await onPosition({ pan, tilt, zoom });
                    } finally {
                        setPositioning(false);
                    }
                }}
            >
                定位
            </Button>
        </div>
    );
    return (
        <Popover
            trigger="click"
            placement="topRight"
            arrow={false}
            open={open}
            onOpenChange={(nextOpen) => {
                if (!nextOpen) stopHolding();
                setOpen(nextOpen);
            }}
            content={panel}
            styles={{
                container: {
                    padding: 0,
                    background: 'transparent',
                    boxShadow: 'none',
                },
            }}
        >
            <Button
                isDisabled={disabled}
                className="!bg-console/70 !shadow-lg backdrop-blur hover:!bg-console/85"
            >
                <Gamepad2 size="1em" />
                云台
            </Button>
        </Popover>
    );
}
