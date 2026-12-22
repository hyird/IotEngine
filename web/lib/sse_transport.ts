import { HttpRequestError, queryUrl } from './http';
import type { LiveConnection, LiveContext, LiveSink, LiveTransport } from './live_subscriptions';
import type { SnapshotDelta } from './snapshot_stream';
import { consumeServerSentEvents } from './sse';

export type SseTarget = string | { path: string; scope?: Record<string, unknown> };

const SCOPE_RECONNECT = Symbol('sse-scope-reconnect');

// SSE envelopes carry the service code, not the HTTP status of the failed query.
function eventStatus(code: number) {
    switch (code) {
        case 11004:
        case 11005:
        case 11006:
            return 401;
        case 10004:
            return 500;
        case 10008:
            return 502;
        case 10009:
            return 503;
        case 10010:
            return 504;
        default:
            return 403;
    }
}

function normalizeScope(scope: Record<string, unknown>): Record<string, unknown> {
    const entries = Object.entries(scope)
        .filter(([, value]) => value !== undefined)
        .sort(([a], [b]) => a.localeCompare(b));
    return Object.fromEntries(entries);
}

interface SseScope {
    scope: Record<string, unknown>;
    key: string;
}

const EMPTY_SCOPE: SseScope = { scope: {}, key: '{}' };

function mergeScope(targets: readonly SseTarget[]): SseScope {
    let merged: Record<string, unknown> | undefined;
    for (const target of targets) {
        if (typeof target === 'string' || !target.scope) continue;
        for (const [key, value] of Object.entries(target.scope)) {
            if (value === undefined) continue;
            merged ??= {};
            merged[key] = value;
        }
    }
    if (!merged) return EMPTY_SCOPE;
    const scope = normalizeScope(merged);
    return { scope, key: JSON.stringify(scope) };
}

interface SseAttempt {
    controller: AbortController;
    sessionId?: string;
    synced: SseScope;
    updating: boolean;
}

interface SseSource {
    path: string;
    context: LiveContext;
    desired: SseScope;
    attempt?: SseAttempt;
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
        const path = typeof target === 'string' ? target : target.path;
        return path.startsWith('/v1/') ? path : undefined;
    }

    scopeKey(target: SseTarget) {
        if (typeof target === 'string' || !target.scope) return '';
        const key = JSON.stringify(normalizeScope(target.scope));
        return key === EMPTY_SCOPE.key ? '' : key;
    }

    open(
        target: SseTarget,
        context: LiveContext,
        sink: LiveSink,
        initialTargets?: readonly SseTarget[]
    ): LiveConnection<SseTarget> {
        const controller = new AbortController();
        const source: SseSource = {
            path: typeof target === 'string' ? target : target.path,
            context,
            desired: mergeScope(initialTargets?.length ? initialTargets : [target]),
        };

        // A replacement connects only after cancelled readers released their connection.
        const closing = [...this.receivers]
            .filter(([previous]) => previous.signal.aborted)
            .map(([, finished]) => finished);
        const finished = Promise.all(closing)
            .then(() => {
                if (!controller.signal.aborted)
                    return this.receive(source, sink, controller.signal);
            })
            .finally(() => this.receivers.delete(controller));
        this.receivers.set(controller, finished);
        return {
            close: () => controller.abort(),
            update: (targets, nextContext) => {
                source.context = nextContext;
                source.desired = mergeScope(targets.length ? targets : [target]);
                const { attempt } = source;
                if (!attempt || attempt.controller.signal.aborted || attempt.updating) return;
                this.syncScope(source, attempt, sink);
            },
        };
    }

    private syncScope(source: SseSource, attempt: SseAttempt, sink: LiveSink) {
        if (attempt.synced.key === source.desired.key) {
            // Overlapping targets can produce the same merged query without a
            // matching baseline. An identical PUT would not trigger a snapshot.
            if (source.context.needsSnapshot) attempt.controller.abort(SCOPE_RECONNECT);
            return;
        }
        void this.flushScope(source, attempt, sink);
    }

    private async flushScope(source: SseSource, attempt: SseAttempt, sink: LiveSink) {
        const { controller, sessionId } = attempt;
        if (!sessionId) {
            controller.abort(SCOPE_RECONNECT);
            return;
        }
        const { context, desired } = source;
        attempt.updating = true;
        try {
            const url = `${source.path}/${encodeURIComponent(sessionId)}`;
            const payload = { ...desired.scope };
            for (const key of Object.keys(attempt.synced.scope)) {
                if (!Object.hasOwn(desired.scope, key)) payload[key] = null;
            }
            context.scopeSent?.();
            const response = await this.options.fetch(url, {
                method: 'PUT',
                headers: {
                    'Content-Type': 'application/json',
                    Authorization: `Bearer ${context.token}`,
                },
                body: JSON.stringify(payload),
                signal: AbortSignal.any([controller.signal, AbortSignal.timeout(30000)]),
            });
            if (controller.signal.aborted) return;
            if (response.status === 404) {
                controller.abort(SCOPE_RECONNECT);
                return;
            }
            if (!response.ok) {
                const error = await response.json().catch(() => ({}));
                const message =
                    response.status === 401 ? '实时订阅认证已失效' : '更新实时订阅范围失败';
                throw new HttpRequestError(error.message ?? message, response.status, error.code);
            }
            attempt.synced = desired;
        } catch (failure) {
            if (controller.signal.aborted) return;
            if (failure instanceof HttpRequestError && failure.status < 500) {
                sink.fail(failure, failure.status === 401);
                return;
            }
            // A failed PUT needs the same bounded backoff as a failed GET.
            controller.abort(failure);
            return;
        } finally {
            attempt.updating = false;
        }
        // Reconcile only newer intents against the selection just acknowledged.
        if (context !== source.context) this.syncScope(source, attempt, sink);
    }

    private async receive(source: SseSource, sink: LiveSink, stopSignal: AbortSignal) {
        let failures = 0;
        while (!stopSignal.aborted) {
            const connectedAt = Date.now();
            const attemptController = new AbortController();
            const forwardAbort = () => attemptController.abort(stopSignal.reason);
            stopSignal.addEventListener('abort', forwardAbort, { once: true });
            const attempt: SseAttempt = {
                controller: attemptController,
                synced: source.desired,
                updating: false,
            };
            source.attempt = attempt;
            let failedChannel: string | undefined;
            try {
                const url = queryUrl(source.path, attempt.synced.scope);
                const { context } = source;
                context.scopeSent?.();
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
                attempt.sessionId = response.headers.get('x-sse-session') || undefined;
                await consumeServerSentEvents(
                    response.body,
                    (event) => {
                        if (attemptController.signal.aborted || event.event === 'heartbeat') return;
                        const result = JSON.parse(event.data);
                        if (result.code !== 0 || event.event === 'error') {
                            const error = new HttpRequestError(
                                result.message ?? '实时订阅已中断',
                                eventStatus(result.code),
                                result.code
                            );
                            // The server may continue with deltas against its old collection.
                            // Stop this reader and recover from a full authorized GET instead.
                            if (error.status >= 500 || error.status === 401) {
                                if (event.event !== 'error') failedChannel = event.event;
                                throw error;
                            }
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
                attemptController.signal.throwIfAborted();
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
                // Retire in-flight PUTs before observers can change scopes during backoff.
                attemptController.abort();
                const error = failure instanceof Error ? failure : new Error(String(failure));
                if (error instanceof HttpRequestError && error.status === 401) {
                    sink.fail(error, true, failedChannel);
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
                sink.interrupted(error, failedChannel);
                try {
                    await (this.options.retryDelay ?? waitBeforeReconnect)(failures, stopSignal);
                } catch {
                    if (!stopSignal.aborted) sink.fail(error);
                    return;
                }
            } finally {
                stopSignal.removeEventListener('abort', forwardAbort);
                source.attempt = undefined;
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
