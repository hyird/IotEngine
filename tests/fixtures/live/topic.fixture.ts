import { until } from '../integration/integration-helpers-fixture';
import { sharedChannel } from '../redis/redis_channel.fixture';

/** 记录一个实时主题收到的变更通知；每条是逗号分隔的实体 ID，空串表示整个主题。 */
export async function watchTopic(redisUrl: string, topic: string) {
    const subscriber = new Bun.RedisClient(redisUrl);
    const payloads: string[] = [];
    let seen = 0;
    await subscriber.subscribe(sharedChannel(redisUrl, `live:topic:${topic}`), (payload) => {
        payloads.push(payload);
    });
    return {
        payloads,
        /** 等到出现新通知且不再增加，此时各 Worker 也已收到。 */
        async changed() {
            await until(() => payloads.length > seen, `${topic} change was not published`);
            await this.settled();
        },
        async settled() {
            do {
                seen = payloads.length;
                await Bun.sleep(250);
            } while (payloads.length > seen);
        },
        async close() {
            await subscriber.unsubscribe().catch(() => {});
            subscriber.close();
        },
    };
}
