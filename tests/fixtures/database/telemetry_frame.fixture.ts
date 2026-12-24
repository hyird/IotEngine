export type HistoryFrame = {
    id: string;
    at: number;
    backfill: boolean;
    protocol: string;
    source: string;
    modelId: string | null;
    functionCode: string | null;
    rawPayloads: string[] | null;
    values: Record<string, unknown>;
};

// 历史帧按位置保存取值，点位标识在布局中。按观测时间升序返回。
export async function historyFrames(db: Bun.SQL, device: string): Promise<HistoryFrame[]> {
    const rows =
        await db`SELECT frame.id,(extract(epoch FROM frame.report_time)*1000)::float8 AS at,frame.backfill,
            frame.readings,coalesce(telemetry_packet_hex(frame.raw_packets),frame.raw_payloads,
                CASE WHEN packet.id IS NOT NULL THEN jsonb_build_array(upper(encode(packet.payload,'hex'))) END
            ) AS raw_payloads,layout.protocol,layout.source,layout.model_id,
            layout.function_code,layout.points
        FROM telemetry_frame frame JOIN telemetry_layout layout ON layout.id=frame.layout_id
        LEFT JOIN telemetry_packet packet ON packet.id=frame.packet_id
        WHERE frame.device_id=${device} ORDER BY frame.report_time,frame.id`;
    return rows.map(
        (row: {
            id: string;
            at: number;
            backfill: boolean;
            readings: unknown[];
            raw_payloads: string[] | null;
            protocol: string;
            source: string;
            model_id: string | null;
            function_code: string | null;
            points: { id: string }[];
        }) => ({
            id: row.id,
            at: Math.round(row.at),
            backfill: row.backfill,
            protocol: row.protocol,
            source: row.source,
            modelId: row.model_id,
            functionCode: row.function_code,
            rawPayloads: row.raw_payloads,
            values: Object.fromEntries(
                row.points.map((point, index) => [point.id, row.readings[index]])
            ),
        })
    );
}

export type StoredPoint = { name: string; unit: string; value: unknown; type?: 'JPEG' };

/** 直接写入一帧历史，用于无法经采集产生的时间和内容。 */
export async function insertFrame(
    db: Bun.SQL,
    device: string,
    at: string,
    points: Record<string, StoredPoint>,
    options: { id?: string; functionCode?: string; rawPayloads?: string[] } = {}
) {
    const layout = crypto.randomUUID();
    const attributes = Object.entries(points).map(([id, { name, unit, type }]) => ({
        id,
        name,
        unit,
        type,
    }));
    const readings = Object.values(points).map(({ value }) => value);
    await db`INSERT INTO telemetry_layout(id,protocol,source,function_code,points)
        VALUES(${layout},'Modbus','collector',${options.functionCode ?? null},${JSON.stringify(attributes)}::text::jsonb)`;
    await db`INSERT INTO telemetry_frame(device_id,report_time,id,layout_id,received_at,readings,raw_payloads)
        VALUES(${device},${at},${options.id ?? crypto.randomUUID()},${layout},${at},
            ${JSON.stringify(readings)}::text::jsonb,
            ${options.rawPayloads ? JSON.stringify(options.rawPayloads) : null}::text::jsonb)`;
    return layout;
}
