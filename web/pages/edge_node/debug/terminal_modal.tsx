import { Button } from '@heroui/react/button';
import { FitAddon } from '@xterm/addon-fit';
import { WebglAddon } from '@xterm/addon-webgl';
import { Terminal } from '@xterm/xterm';
import { Dialog } from '@/components/ui/dialog';
import '@xterm/xterm/css/xterm.css';

import { useEffect, useRef, useState } from 'react';
import { EDGE_ACTION_MODAL_Z_INDEX } from '../detail/edge_detail_context';
import type { Edge } from '../edge_node.types';
import { useTerminalSession } from './terminal.service';

export function TerminalModal({
    nodeId,
    open,
    onClose,
    afterClose,
}: {
    nodeId?: string;
    open: boolean;
    onClose: () => void;
    afterClose?: () => void;
}) {
    const terminalHostRef = useRef<HTMLDivElement | null>(null);
    const [screen, setScreen] = useState<Edge.TerminalScreen | null>(null);
    const session = useTerminalSession(open ? nodeId : undefined, screen);
    const { input, resize } = session;
    useEffect(() => {
        const host = terminalHostRef.current;
        if (!open || !nodeId || !host) return;
        let disposed = false;
        let fitFrame: number | undefined;
        const terminal = new Terminal({
            cursorBlink: true,
            fontFamily: "'Cascadia Mono', 'SFMono-Regular', Consolas, 'Liberation Mono', monospace",
            fontSize: 14,
            lineHeight: 1.2,
            scrollback: 2000,
            theme: {
                background: '#020617',
                foreground: '#d1fae5',
                cursor: '#6ee7b7',
                cursorAccent: '#020617',
                selectionBackground: '#164e63',
                black: '#0f172a',
                brightBlack: '#64748b',
                green: '#34d399',
                brightGreen: '#6ee7b7',
            },
        });
        const fitAddon = new FitAddon();
        terminal.loadAddon(fitAddon);
        terminal.open(host);
        try {
            const webgl = new WebglAddon();
            webgl.onContextLoss(() => webgl.dispose());
            terminal.loadAddon(webgl);
        } catch {
            // The default renderer remains available without WebGL.
        }
        const scheduleFit = () => {
            if (disposed || fitFrame !== undefined) return;
            fitFrame = window.requestAnimationFrame(() => {
                fitFrame = undefined;
                if (!host.clientWidth || !host.clientHeight) return;
                fitAddon.fit();
                resize(terminal.cols, terminal.rows);
            });
        };
        const resizeObserver = new ResizeObserver(scheduleFit);
        resizeObserver.observe(host);
        const focus = () => {
            if (disposed || document.visibilityState !== 'visible') return;
            scheduleFit();
            terminal.focus();
        };
        window.addEventListener('focus', focus);
        document.addEventListener('visibilitychange', focus);
        scheduleFit();
        const typed = terminal.onData(input);
        setScreen({
            size: () => ({ columns: terminal.cols, rows: terminal.rows }),
            reset: () => {
                terminal.reset();
                terminal.options.disableStdin = false;
            },
            write: (bytes, written) => {
                if (!disposed) terminal.write(bytes, written);
            },
            ready: () => {
                if (disposed) return;
                terminal.focus();
                scheduleFit();
            },
            closed: () => {
                if (!disposed) terminal.options.disableStdin = true;
            },
        });
        return () => {
            disposed = true;
            setScreen(null);
            if (fitFrame !== undefined) window.cancelAnimationFrame(fitFrame);
            resizeObserver.disconnect();
            window.removeEventListener('focus', focus);
            document.removeEventListener('visibilitychange', focus);
            typed.dispose();
            terminal.dispose();
        };
    }, [nodeId, open, input, resize]);
    return (
        <Dialog
            open={open}
            zIndex={EDGE_ACTION_MODAL_Z_INDEX}
            onCancel={onClose}
            afterClose={afterClose}
            footer={null}
            width="min(960px, 94vw)"
            title={
                <div className="inline-flex items-center gap-2">
                    <span>{`Web 终端 · ${session.state}`}</span>
                    {session.ended && (
                        <Button variant="outline" size="sm" onPress={session.reconnect}>
                            重新连接
                        </Button>
                    )}
                </div>
            }
            forceRender
            destroyOnHidden
            styles={{
                body: {
                    height: 'min(620px, calc(90dvh - 72px))',
                    padding: 0,
                    background: 'var(--console)',
                },
            }}
            style={{ top: 'max(16px, 5dvh)', paddingBottom: 0 }}
        >
            <div
                className="h-full w-full overflow-hidden rounded-md bg-console p-3"
                role="application"
                aria-label="边缘节点终端"
            >
                <div ref={terminalHostRef} className="h-full min-h-0 w-full overflow-hidden" />
            </div>
        </Dialog>
    );
}
