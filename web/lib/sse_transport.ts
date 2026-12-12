import { HttpRequestError, queryUrl } from './http';
import type { LiveConnection, LiveContext, LiveSink, LiveTransport } from './live_subscriptions';
import type { SnapshotDelta } from './snapshot_stream';
import { consumeServerSentEvents } from './sse';

export type SseTarget = string | { path: string; scope?: Record<string, unknown> };

const SCOPE_RECONNECT = Symbol('sse-scope-reconnect');

function normalizeScope(scope?: Record<string, unknown>): Record<string, unknown> {
    if (!scope) return {};
    const entries = Object.entries(scope)
        .filter(([, value]) => value !== undefined)
        .sort(([a], [b]) => a.localeCompare(b));
    return Object.fromEntries(entries);
}

function canonicalScopeKey(scope: Record<string, unknown>): string {
    return JSON.stringify(normalizeScope(scope));
}

function targetPath(target: SseTarget): string {
    return typeof target === 'string' ? target : target.path;
}

function mergeTargets(targets: readonly SseTarget[]) {
    const first = targets[0];
    if (!first) return { path: '', url: '', scoped: false, scope: {} as Record<string, unknown> };
    if (typeof first === 'string' && targets.every((target) => typeof target === 'string')) {
        return { path: first, url: first, scoped: false, scope: {} as Record<string, unknown> };
    }
    const path = targetPath(first);
    const merged: Record<string, unknown> = {};
    for (const target of targets) {
        if (typeof target === 'string' || !target.scope) continue;
        for (const [key, value] of Object.entries(target.scope)) {
            if (value !== undefined) merged[key] = value;
        }
    }
    const normalized = normalizeScope(merged);
    return { path, url: queryUrl(path, normalized), scoped: true, scope: normalized };
}

/** One fetch-based SSE connection per URL or base path; named events are the channels of that source. */
export class SseTransport implements LiveTransport<SseTarget> {
    private readonly receivers = new Map<AbortController, Promise<void>>();

    constructor(
        private readonly options: {
            fetch: typeof fetch;
            retryDelay?: (attempt: number, signal: AbortSignal) => Promise<void>;
        }
    ) {}

    key(target: SseTarget) {
        const path = targetPath(target);
        return path.startsWith('/v1/') ? path : undefined;
    }

    scopeKey(target: SseTarget) {
        if (typeof target === 'string' || !target.scope) return '';
        const key = canonicalScopeKey(target.scope);
        return key === '{}' ? '' : key;
    }

    open(
        target: SseTarget,
        context: LiveContext,
        sink: LiveSink,
        initialTargets?: readonly SseTarget[]
    ): LiveConnection<SseTarget> {
        const controller = new AbortController();
        let currentTargets = initialTargets?.length ? [...initialTargets] : [target];
        let activeContext = context;
        let activeAttempt: AbortController | undefined;
        let sessionId: string | undefined;
        let syncedScope: Record<string, unknown> = {};
        let updating = false;
        let pendingUpdate = false;

        const requestReconnect = () => {
            if (activeAttempt && !activeAttempt.signal.aborted) {
                activeAttempt.abort(SCOPE_RECONNECT);
            }
        };

        const flushScope = async () => {
            if (updating || controller.signal.aborted) {
                pendingUpdate = true;
                return;
            }
            updating = true;
            try {
                while (!controller.signal.aborted) {
                    pendingUpdate = false;
                    const merged = mergeTargets(currentTargets);
                    if (!merged.scoped) return;
                    if (canonicalScopeKey(merged.scope) === canonicalScopeKey(syncedScope)) {
                        return;
                    }
                    if (!sessionId) {
                        requestReconnect();
                        return;
                    }
                    const payload: Record<string, unknown> = { ...merged.scope };
                    for (const key of Object.keys(syncedScope)) {
                        if (!(key in merged.scope)) payload[key] = null;
                    }
                    const targetSessionId = sessionId;
                    const response = await this.options.fetch(
                        `${merged.path}/${encodeURIComponent(targetSessionId)}`,
                        {
                            method: 'PUT',
                            headers: {
                                'Content-Type': 'application/json',
                                Authorization: `Bearer ${activeContext.token}`,
                            },
                            body: JSON.stringify(payload),
                            signal: controller.signal,
                        }
                    );
                    if (controller.signal.aborted) return;
                    if (response.status === 401) {
                        const error = await response.json().catch(() => ({}));
                        sink.fail(
                            new HttpRequestError(
                                error.message ?? '实时订阅认证已失效',
                                401,
                                error.code
                            ),
                            true
                        );
                        return;
                    }
                    if (response.status === 404) {
                        sessionId = undefined;
                        requestReconnect();
                        return;
                    }
                    if (!response.ok) {
                        const error = await response.json().catch(() => ({}));
                        throw new HttpRequestError(
                            error.message ?? '更新实时订阅范围失败',
                            response.status,
                            error.code
                        );
                    }
                    syncedScope = merged.scope;
                    if (!pendingUpdate) return;
                }
            } catch (failure) {
                if (controller.signal.aborted) return;
                const error = failure instanceof Error ? failure : new Error(String(failure));
                if (error instanceof HttpRequestError && error.status < 500) {
                    sink.fail(error);
                    return;
                }
                requestReconnect();
            } finally {
                updating = false;
            }
        };

        // A replacement connects only after cancelled readers released their connection.
        const closing = [...this.receivers]
            .filter(([previous]) => previous.signal.aborted)
            .map(([, finished]) => finished);
        const finished = Promise.all(closing)
            .then(() => {
                if (!controller.signal.aborted) {
                    return this.receive(
                        () => mergeTargets(currentTargets),
                        () => activeContext,
                        sink,
                        controller.signal,
                        (attempt) => {
                            activeAttempt = attempt;
                        },
                        (nextSessionId, initialScope) => {
                            sessionId = nextSessionId;
                            syncedScope = initialScope;
                            const latest = mergeTargets(currentTargets);
                            if (
                                canonicalScopeKey(latest.scope) !== canonicalScopeKey(syncedScope)
                            ) {
                                void flushScope();
                            }
                        }
                    );
                }
            })
            .finally(() => this.receivers.delete(controller));
        this.receivers.set(controller, finished);
        return {
            close: () => controller.abort(),
            update: (targets, nextContext) => {
                currentTargets = targets.length ? [...targets] : [target];
                activeContext = nextContext;
                const merged = mergeTargets(currentTargets);
                if (!merged.scoped) return;
                if (canonicalScopeKey(merged.scope) === canonicalScopeKey(syncedScope)) {
                    return;
                }
                if (!sessionId) {
                    if (activeAttempt && !activeAttempt.signal.aborted) {
                        requestReconnect();
                    }
                    return;
                }
                void flushScope();
            },
        };
    }

    private async receive(
        getTarget: () => ReturnType<typeof mergeTargets>,
        getContext: () => LiveContext,
        sink: LiveSink,
        stopSignal: AbortSignal,
        onAttempt: (attempt: AbortController | undefined) => void,
        onConnected: (sessionId: string | undefined, scope: Record<string, unknown>) => void
    ) {
        let failures = 0;
        while (!stopSignal.aborted) {
            const connectedAt = Date.now();
            const attemptController = new AbortController();
            const forwardAbort = () => attemptController.abort(stopSignal.reason);
            stopSignal.addEventListener('abort', forwardAbort, { once: true });
            onAttempt(attemptController);
            try {
                const { url, scope } = getTarget();
                const context = getContext();
                const response = await this.options.fetch(url, {
                    headers: {
                        Accept: 'text/event-stream',
                        Authorization: `Bearer ${context.token}`,
                        ...(context.shared ? { 'X-SSE-User': '1' } : {}),
                    },
                    cache: 'no-store',
                    signal: attemptController.signal,
                });
                if (stopSignal.aborted) {
                    await response.body?.cancel();
                    return;
                }
                if (attemptController.signal.aborted) {
                    await response.body?.cancel();
                    if (attemptController.signal.reason === SCOPE_RECONNECT) continue;
                    return;
                }
                if (!response.ok) {
                    const error = await response.json().catch(() => ({}));
                    throw new HttpRequestError(
                        error.message ?? '实时订阅连接失败',
                        response.status,
                        error.code
                    );
                }
                if (
                    !response.body ||
                    !response.headers.get('content-type')?.includes('text/event-stream')
                )
                    throw new HttpRequestError('服务器未返回 SSE 数据流', 406);
                onConnected(response.headers.get('x-sse-session') || undefined, scope);
                await consumeServerSentEvents(
                    response.body,
                    (event) => {
                        if (attemptController.signal.aborted || event.event === 'heartbeat') return;
                        const result = JSON.parse(event.data);
                        if (result.code !== 0 || event.event === 'error') {
                            const error = new HttpRequestError(
                                result.message ?? '实时订阅已中断',
                                result.code === 11005 ? 401 : result.code === 10004 ? 500 : 403,
                                result.code
                            );
                            if (event.event === 'error' || event.event === 'snapshot') throw error;
                            sink.reject(event.event, error);
                            return;
                        }
                        if (result.delta !== undefined)
                            sink.delta(event.event, readSnapshotDelta(result.delta));
                        else sink.next(event.event, result.data);
                    },
                    attemptController.signal
                );
                if (stopSignal.aborted) return;
                if (
                    attemptController.signal.aborted &&
                    attemptController.signal.reason === SCOPE_RECONNECT
                ) {
                    failures = 0;
                    continue;
                }
                throw new Error('实时连接已断开');
            } catch (failure) {
                if (stopSignal.aborted) return;
                if (
                    attemptController.signal.aborted &&
                    attemptController.signal.reason === SCOPE_RECONNECT
                ) {
                    failures = 0;
                    continue;
                }
                const error = failure instanceof Error ? failure : new Error(String(failure));
                if (error instanceof HttpRequestError && error.status === 401) {
                    sink.fail(error, true);
                    return;
                }
                if (
                    (error instanceof HttpRequestError && error.status < 500) ||
                    error instanceof SyntaxError
                ) {
                    sink.fail(error);
                    return;
                }
                // Reconnect only after a failed connection, never on a healthy-stream timer.
                if (Date.now() - connectedAt >= 30000) failures = 0;
                if (++failures > 8) {
                    sink.fail(error);
                    return;
                }
                sink.interrupted(error);
                try {
                    await (this.options.retryDelay ?? waitBeforeReconnect)(failures, stopSignal);
                } catch {
                    if (!stopSignal.aborted) sink.fail(error);
                    return;
                }
            } finally {
                stopSignal.removeEventListener('abort', forwardAbort);
                onAttempt(undefined);
            }
        }
    }
}

function waitBeforeReconnect(attempt: number, signal: AbortSignal): Promise<void> {
    return new Promise((resolve, reject) => {
        const abort = () => {
            clearTimeout(timer);
            signal.removeEventListener('abort', abort);
            reject(signal.reason);
        };
        const timer = setTimeout(
            () => {
                signal.removeEventListener('abort', abort);
                resolve();
            },
            Math.min(1000 * 2 ** (attempt - 1), 30000)
        );
        signal.addEventListener('abort', abort, { once: true });
        if (signal.aborted) abort();
    });
}

/** Validates a `delta` frame body; a malformed frame is a protocol error that ends the source. */
function readSnapshotDelta(value: unknown): SnapshotDelta {
    if (typeof value === 'object' && value !== null) {
        const { upsert, remove } = value as Record<string, unknown>;
        if (
            Array.isArray(upsert) &&
            Array.isArray(remove) &&
            remove.every((id) => typeof id === 'string')
        )
            return { upsert, remove };
    }
    throw new SyntaxError('实时增量格式无效');
}
