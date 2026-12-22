import { useCallback, useEffect, useRef, useState } from 'react';
import {
    acknowledgeTerminalOutput,
    closeTerminal,
    getTerminalEvents,
    keepTerminalAlive,
    openTerminal,
    resizeTerminal,
    writeTerminal,
} from '../edge_node.api';
import { terminalEventsSchema } from '../edge_node.schema';
import type { Edge } from '../edge_node.types';
import './connection.service';

const TERMINAL_INPUT_LIMIT = 256 * 1024;
const TERMINAL_OUTPUT_LIMIT = 1024 * 1024;
const TERMINAL_CHUNK_BYTES = 16384;

/**
 * Web terminal session on `screen`: open, 20s keepalive, serialized resize, 8ms input batching,
 * in-order output rendered once across resubscription, acknowledged only after rendering, and close.
 */
export function useTerminalSession(nodeId: string | undefined, screen: Edge.TerminalScreen | null) {
    const [state, setState] = useState('正在连接…');
    const [ended, setEnded] = useState(false);
    const [attempt, setAttempt] = useState(0);
    const controlRef = useRef<{
        input: (data: string) => void;
        resize: (columns: number, rows: number) => void;
    } | null>(null);

    useEffect(() => {
        void attempt;
        if (!nodeId || !screen) return;
        const targetNodeId = nodeId;
        screen.reset();
        setEnded(false);
        setState('正在启动终端…');
        let disposed = false;
        let finished = false;
        let ready = false;
        let sessionId: string | undefined;
        let release: (() => void) | undefined;
        let heartbeat: ReturnType<typeof setInterval> | undefined;
        let inputTimer: ReturnType<typeof setTimeout> | undefined;
        let lastSize = '';
        let resizing = false;
        let pendingSize: { columns: number; rows: number } | undefined;
        let lastReceivedSequence = 0;
        let lastRenderedSequence = 0;
        let lastConfirmedSequence = 0;
        let pendingCloseReason: string | undefined;
        let sending = false;
        let rendering = false;
        let inputBytes = 0;
        let outputBytes = 0;
        const inputQueue: Uint8Array[] = [];
        const outputQueue: { bytes: Uint8Array; sequence: number }[] = [];
        const encoder = new TextEncoder();
        const openingTimeout = setTimeout(() => finish('终端启动超时'), 15000);
        function finish(reason: string) {
            if (finished) return;
            finished = true;
            ready = false;
            release?.();
            release = undefined;
            clearTimeout(openingTimeout);
            clearInterval(heartbeat);
            clearTimeout(inputTimer);
            inputQueue.length = 0;
            outputQueue.length = 0;
            inputBytes = 0;
            outputBytes = 0;
            screen?.closed();
            if (sessionId) void closeTerminal(targetNodeId, sessionId).catch(() => undefined);
            if (!disposed) {
                setState(reason);
                setEnded(true);
            }
        }
        function fail(error: unknown) {
            finish(error instanceof Error ? error.message : '终端通信失败');
        }
        async function flushResize() {
            if (resizing || !ready || !sessionId || finished) return;
            resizing = true;
            try {
                while (!finished && pendingSize) {
                    const size = pendingSize;
                    pendingSize = undefined;
                    await resizeTerminal(targetNodeId, sessionId, size.columns, size.rows);
                }
            } catch (error) {
                fail(error);
            } finally {
                resizing = false;
            }
        }
        async function flushInput() {
            inputTimer = undefined;
            if (sending || !ready || !sessionId || finished) return;
            sending = true;
            try {
                while (!finished && inputQueue.length > 0) {
                    const next = inputQueue[0];
                    const chunk =
                        next.length <= TERMINAL_CHUNK_BYTES
                            ? next
                            : next.subarray(0, TERMINAL_CHUNK_BYTES);
                    if (chunk.length === next.length) inputQueue.shift();
                    else inputQueue[0] = next.subarray(chunk.length);
                    inputBytes -= chunk.length;
                    await writeTerminal(targetNodeId, sessionId, chunk);
                }
            } catch (error) {
                fail(error);
            } finally {
                sending = false;
            }
        }
        function acknowledgeOutput(sequence: number) {
            if (disposed || finished || !sessionId) return;
            void acknowledgeTerminalOutput(targetNodeId, sessionId, sequence)
                .then(
                    () => {
                        if (disposed || finished || sequence <= lastConfirmedSequence) return;
                        // A replay ACK can finish a lost original request. Resume only once;
                        // its late reply must not release a newer frame's pending render.
                        lastConfirmedSequence = sequence;
                        rendering = false;
                        renderOutput();
                    },
                    (error: unknown) => {
                        if (sequence > lastConfirmedSequence) fail(error);
                    }
                )
                .catch(fail);
        }
        function renderOutput() {
            if (disposed || finished || rendering) return;
            if (outputQueue.length === 0) {
                if (pendingCloseReason !== undefined) finish(pendingCloseReason);
                return;
            }
            const item = outputQueue.shift();
            if (!item || !sessionId || !screen) return;
            rendering = true;
            screen.write(item.bytes, () => {
                if (disposed || finished || !sessionId) {
                    rendering = false;
                    return;
                }
                outputBytes -= item.bytes.length;
                lastRenderedSequence = item.sequence;
                acknowledgeOutput(item.sequence);
            });
        }
        function receive(value: unknown) {
            if (disposed || finished) return;
            try {
                for (const event of terminalEventsSchema.parse(value).events) {
                    if (event.kind === 'ready') {
                        ready = true;
                        clearTimeout(openingTimeout);
                        setState('已连接');
                        screen?.ready();
                        void flushInput();
                    } else if (event.kind === 'close') {
                        ready = false;
                        screen?.closed();
                        inputQueue.length = 0;
                        inputBytes = 0;
                        pendingCloseReason = event.reason || '终端已关闭';
                        renderOutput();
                        break;
                    } else {
                        const bytes = Uint8Array.from(atob(event.content), (character) =>
                            character.charCodeAt(0)
                        );
                        if (
                            bytes.length > TERMINAL_CHUNK_BYTES ||
                            event.sequence > lastReceivedSequence + 1
                        )
                            throw new Error('终端数据顺序无效，请重新连接');
                        if (event.sequence <= lastReceivedSequence) {
                            // A resubscription replays retained frames, including pending writes.
                            // Only completed renders can safely repeat the cumulative ACK.
                            if (event.sequence <= lastRenderedSequence)
                                acknowledgeOutput(lastRenderedSequence);
                            continue;
                        }
                        lastReceivedSequence = event.sequence;
                        if (outputBytes + bytes.length > TERMINAL_OUTPUT_LIMIT)
                            throw new Error('终端输出超过处理能力，连接已关闭，请重新连接');
                        outputQueue.push({ bytes, sequence: event.sequence });
                        outputBytes += bytes.length;
                        renderOutput();
                    }
                }
            } catch (error) {
                fail(error);
            }
        }
        const control = {
            input(data: string) {
                if (finished) return;
                const bytes = encoder.encode(data);
                if (inputBytes + bytes.length > TERMINAL_INPUT_LIMIT) {
                    finish('终端输入队列已满，连接已关闭，请重新连接');
                    return;
                }
                inputQueue.push(bytes);
                inputBytes += bytes.length;
                if (inputTimer === undefined) inputTimer = setTimeout(() => void flushInput(), 8);
            },
            resize(columns: number, rows: number) {
                const size = `${columns}:${rows}`;
                if (!ready || !sessionId || finished || lastSize === size) return;
                lastSize = size;
                pendingSize = { columns, rows };
                void flushResize();
            },
        };
        controlRef.current = control;
        const size = screen.size();
        void openTerminal(targetNodeId, size.columns, size.rows)
            .then(({ id }) => {
                if (disposed || finished) {
                    void closeTerminal(targetNodeId, id).catch(() => undefined);
                    return;
                }
                sessionId = id;
                release = getTerminalEvents(targetNodeId, id).subscribe({
                    next: receive,
                    error: fail,
                });
                if (finished) {
                    release();
                    return;
                }
                heartbeat = setInterval(() => {
                    if (!finished && !resizing)
                        void keepTerminalAlive(targetNodeId, id).catch(fail);
                }, 20000);
            })
            .catch(fail);
        return () => {
            disposed = true;
            if (controlRef.current === control) controlRef.current = null;
            finish('终端已关闭');
        };
    }, [nodeId, screen, attempt]);

    const input = useCallback((data: string) => controlRef.current?.input(data), []);
    const resize = useCallback(
        (columns: number, rows: number) => controlRef.current?.resize(columns, rows),
        []
    );
    const reconnect = useCallback(() => setAttempt((value) => value + 1), []);
    return { state, ended, input, resize, reconnect };
}
