import { z } from 'zod';
import { derivedPointSchema } from '@/utils/derived_point';
import { deviceTypeReportBasicsSchema } from '../shared/common.schema';

export const externalIoConfigSchema = deviceTypeReportBasicsSchema
    .extend({
        edgeNodeModel: z.string().min(1, '请选择边缘节点型号').max(128).optional(),
        points: z
            .array(
                z
                    .object({
                        id: z
                            .uuid()
                            .refine(
                                (value) => value === value.toLowerCase(),
                                '点位 UUID 必须为小写'
                            ),
                        name: z.string().min(1).max(100),
                        group: z.string().optional(),
                        kind: z.enum(['DI', 'DO', 'AI']),
                        channel: z.string().min(1).max(16),
                        unit: z.string().max(32).optional(),
                        visible: z.boolean().optional(),
                    })
                    .refine(
                        (point) =>
                            !point.unit ||
                            (point.kind === 'AI' && (point.unit === 'uA' || point.unit === 'mA')),
                        'AI 单位须为 mA 或旧版 uA，DI 和 DO 不设置单位'
                    )
                    .refine(
                        (point) =>
                            (point.kind === 'DI' && /^di[0-9]+$/.test(point.channel)) ||
                            (point.kind === 'DO' && /^do[0-9]+$/.test(point.channel)) ||
                            (point.kind === 'AI' && /^AI[0-9]+$/.test(point.channel)),
                        '通道与 IO 类型不匹配'
                    )
            )
            .max(15),
        derivedPoints: z
            .array(z.lazy(() => derivedPointSchema))
            .max(32)
            .optional(),
        pointOrder: z.array(z.uuid()).optional(),
        pointVisibility: z.record(z.string(), z.boolean()).optional(),
    })
    .superRefine((config, context) => {
        const ids = new Set<string>();
        const channels = new Set<string>();
        config.points.forEach((point, index) => {
            if (channels.has(point.channel))
                context.addIssue({
                    code: 'custom',
                    path: ['points', index, 'channel'],
                    message: '通道不能重复',
                });
            channels.add(point.channel);
            if (ids.has(point.id))
                context.addIssue({
                    code: 'custom',
                    path: ['points', index, 'id'],
                    message: '点位标识不能重复',
                });
            ids.add(point.id);
        });
    });
