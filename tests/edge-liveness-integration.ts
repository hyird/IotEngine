import { databaseUrl, redisUrl, apiBase } from './architecture-fixture';
// Real WebSocket probes against the disposable fixture; no firmware is changed.
import assert from 'node:assert/strict';
const db=new Bun.SQL(databaseUrl);
const redis=new Bun.RedisClient(redisUrl);
const platform='00000000-0000-7000-8000-000000000001';
const bytes=(id:string)=>Buffer.from(id.replaceAll('-',''),'hex');
function integer(n:bigint|number) {
    let value=BigInt(n);const out:number[]=[];
    do {let byte=Number(value&127n);value>>=7n;if(value)byte|=128;out.push(byte);} while(value);
    return Buffer.from(out);
}
const field=(tag:number,value:bigint|number|Buffer|string)=>{
    if(typeof value==='bigint'||typeof value==='number')return Buffer.concat([integer(tag*8),integer(value)]);
    const data=typeof value==='string'?Buffer.from(value):value;
    return Buffer.concat([integer(tag*8+2),integer(data.length),data]);
};
function decode(data:Buffer) {
    const result=new Map<number,bigint|Buffer>();let position=0;
    const read=()=>{let n=0n,shift=0n;for(;;){const b=data[position++];assert(b!==undefined);n|=BigInt(b&127)<<shift;if(!(b&128))return n;shift+=7n;}};
    while(position<data.length) {const tag=Number(read()),wire=tag&7;
        if(wire===0)result.set(tag>>3,read());
        else if(wire===2){const size=Number(read());result.set(tag>>3,data.subarray(position,position+size));position+=size;}
        else throw Error(`Unexpected probe wire type ${wire}`);
    }return result;
}
function imei() {
    const base='99'+String(Math.floor(Math.random()*1e12)).padStart(12,'0');
    let sum=0;for(let i=0;i<14;i++){let digit=Number(base[i])*(i%2?2:1);if(digit>9)digit-=9;sum+=digit;}
    return base+String((10-sum%10)%10);
}
type Probe = {node:string;imei:string;socket:WebSocket;pings:number;closed:boolean;respond:boolean;heartbeats:number;heartbeatAcks:number;heartbeatTimer?:Timer};
const probes:Probe[]=[];
try {
    for(const legacyVersion of [2,5] as const) {
        const node=crypto.randomUUID(),identity=imei();
        await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${identity},'approved')`;
        await redis.send('SET',[`iot:edge:auth:${identity}`,`${node}|approved`]);
        try {
            const socket=new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');socket.binaryType='arraybuffer';
            let acknowledged=false;
            const {promise,resolve,reject}=Promise.withResolvers<void>();
            const timeout=setTimeout(()=>reject(Error(`Protocol ${legacyVersion} Hello did not close`)),10000);
            socket.onopen=()=>socket.send(Buffer.concat([
                field(1,legacyVersion),field(2,bytes(crypto.randomUUID())),field(3,bytes(node)),field(4,bytes(platform)),
                field(5,0),field(6,Date.now()),field(8,1),
                field(20,Buffer.concat([field(1,identity),field(2,'fixture'),field(3,'0.3.44')])),
            ]));
            socket.onmessage=(event)=>{
                if(decode(Buffer.from(event.data as ArrayBuffer)).has(21))acknowledged=true;
            };
            socket.onerror=()=>undefined;
            socket.onclose=()=>{clearTimeout(timeout);resolve();};
            await promise;
            assert.equal(acknowledged,false,`legacy protocol ${legacyVersion} received HelloAck`);
        } finally {
            await redis.send('DEL',[`iot:edge:auth:${identity}`]);
        }
    }
    for(const respond of [true,false] as const) {
        const node=crypto.randomUUID(),identity=imei();
        await db`INSERT INTO edge_node(id,platform_id,imei,enrollment_status) VALUES(${node},${platform},${identity},'approved')`;
        await redis.send('SET',[`iot:edge:auth:${identity}`,`${node}|approved`]);
        const socket=new WebSocket(apiBase.replace('http:', 'ws:') + '/edge/v1/connect');socket.binaryType='arraybuffer';
        const probe:Probe={node,imei:identity,socket,pings:0,closed:false,respond,heartbeats:0,heartbeatAcks:0};probes.push(probe);
        let sequence=1n,epoch=0n;
        const envelope=(tag:number,payload:Buffer)=>Buffer.concat([
            field(1,6),field(2,bytes(crypto.randomUUID())),field(3,bytes(node)),field(4,bytes(platform)),
            field(5,epoch),field(6,Date.now()),field(8,sequence++),field(tag,payload)]);
        const {promise,resolve,reject}=Promise.withResolvers<void>();
        const timeout=setTimeout(()=>reject(Error('Hello timed out')),10000);
        socket.onopen=()=>socket.send(envelope(20,Buffer.concat([field(1,identity),field(2,'fixture'),field(3,'0.3.70'),field(35,1),field(36,1),field(37,1)])));
        socket.onerror=()=>{clearTimeout(timeout);reject(Error('Fixture WebSocket failed'));};
        socket.onclose=()=>{probe.closed=true;clearInterval(probe.heartbeatTimer);clearTimeout(timeout);reject(Error('Fixture closed before HelloAck'));};
        socket.onmessage=(event)=>{
            const message=decode(Buffer.from(event.data as ArrayBuffer));
            assert.equal(Number(message.get(1)),6,'negotiated protocol version changed');
            if(message.has(21)){
                epoch=message.get(5) as bigint;clearTimeout(timeout);
                const helloAck=decode(message.get(21) as Buffer);
                assert.equal(Number(helloAck.get(4)),900,'heartbeat interval negotiation changed');
                assert.equal(typeof helloAck.get(7),'bigint','HelloAck omitted database_time_ms');
                if(respond && !probe.heartbeatTimer) {
                    probe.heartbeatTimer=setInterval(()=>{
                        if(socket.readyState===WebSocket.OPEN){
                            probe.heartbeats++;
                            socket.send(envelope(24,field(26,BigInt(probe.heartbeats))));
                        }
                    },300000);
                }
                resolve();
            }
            if(message.has(25)){
                const ack=decode(message.get(25) as Buffer);
                assert.equal(ack.get(6),BigInt(probe.heartbeats),'HeartbeatAck nonce mismatch');
                assert.equal(typeof ack.get(7),'bigint','HeartbeatAck omitted database_time_ms');
                probe.heartbeatAcks++;
            }
            if(message.has(80)) {
                probe.pings++;
                if(respond)socket.send(envelope(81,message.get(80) as Buffer));
            }
        };
        await promise;
    }
    await Bun.sleep(65000);
    for (const probe of probes) {
        assert.equal(probe.pings, 0, 'five-minute policy sent early application pings');
        assert.equal(probe.closed, false, 'old one-minute watchdog closed an idle connection');
        assert(Number(await redis.send('TTL', [`iot:edge:session:${probe.node}`])) > 800,
            'routing lease cannot span the heartbeat interval');
    }
    // Real-time test: cross three five-minute intervals, including silent-peer expiry.
    await Bun.sleep(840000);
    for(const probe of probes) {
        assert.equal(probe.pings,0,'node-driven session received unsolicited application probes');
        assert.equal(probe.closed,false,'status-reporting session closed while native WebSocket Pong was active');
        assert.equal(probe.heartbeatAcks,probe.heartbeats,'heartbeat confirmations must match node reports');
        if(probe.respond)assert(probe.heartbeats>=3,'node heartbeat fixture did not run');
        const ttl=Number(await redis.send('TTL',[`iot:edge:session:${probe.node}`]));
        assert(ttl>600,'live transport lease expired');
    }
    console.log('PASS protocol v6 900s session liveness, nonce-correlated HeartbeatAck and native Pong lease renewal');
} finally {
    for(const probe of probes){clearInterval(probe.heartbeatTimer);probe.socket.close();}
    await Bun.sleep(100);
    for(const probe of probes)await redis.send('DEL',[`iot:edge:auth:${probe.imei}`]);
    await db.close();redis.close();
}
