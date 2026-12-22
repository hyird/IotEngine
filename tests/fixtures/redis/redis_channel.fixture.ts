// Pub/Sub 频道（含按请求或会话的专属频道）必须使用实际 Redis URL 的逻辑数据库；持久键不经过此入口。
export function sharedChannel(redisUrl: string, name: string) {
    const database = Number(new URL(redisUrl).pathname.slice(1) || 0);
    return `iot:db:${database}:${name}`;
}
