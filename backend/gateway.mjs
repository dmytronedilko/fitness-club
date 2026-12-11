import { domainEvent } from './events.mjs';
import { createServer } from 'node:http';
import { WebSocketServer, WebSocket } from 'ws';
import { db, env, one, digest, delay } from './db.mjs';
import { kafka } from './broker.mjs';
const instance=env.INSTANCE??'gateway';
const origin=env.APP_ORIGIN??'http://localhost:3000';
const consumer=kafka.consumer({groupId:'fitness-'+instance,allowAutoTopicCreation:false});
const wss=new WebSocketServer({noServer:true,maxPayload:1024});
const sockets=new Map();
let draining=false;
const server=createServer((req,res)=>{
  if(req.url==='/metrics'){
    const {rss,heapUsed}=process.memoryUsage();
    return res.writeHead(200,{'Content-Type':'application/json'}).end(JSON.stringify({
      gateway:instance,connections:sockets.size,rss,heap_used:heapUsed,
      max_socket_buffer:Math.max(0,...[...sockets.keys()].map(socket=>socket.bufferedAmount)),
    }));
  }
  return res.writeHead(req.url==='/health'?200:404).end();
});
function deny(socket,status){
  socket.end('HTTP/1.1 '+status+'\r\nConnection: close\r\nContent-Length: 0\r\n\r\n');
}
server.on('upgrade',async(req,socket,head)=>{
  try{
    if(draining)return deny(socket,'503 Service Unavailable');
    const url=new URL(req.url,'http://gateway');
    if(url.pathname!=='/v1/ws'||req.headers.origin!==origin)return deny(socket,'403 Forbidden');
    const value=url.searchParams.get('ticket');
    if(!value||value.length>100)return deny(socket,'401 Unauthorized');
    const user=await one(db,`DELETE FROM ws_tickets t USING sessions s WHERE t.ticket=$1 AND t.expires_at>now()
      AND t.session_token=s.token AND s.expires_at>now() RETURNING s.member_id,s.token`,[digest(value)]);
    if(!user)return deny(socket,'401 Unauthorized');
    if(draining)return deny(socket,'503 Service Unavailable');
    await db.query(`INSERT INTO gateway_presence(gateway,session_token,member_id,expires_at)
      VALUES($1,$2,$3,now()+interval '40 seconds') ON CONFLICT(gateway, session_token)
      DO UPDATE SET expires_at=excluded.expires_at`,[instance,user.token,user.member_id]);
    wss.handleUpgrade(req,socket,head,ws=>{
      sockets.set(ws,{...user,alive:true});
      ws.on('close',()=>sockets.delete(ws));
      ws.on('error',()=>ws.terminate());
      ws.on('pong',()=>{if(sockets.has(ws))sockets.get(ws).alive=true;});
      ws.send(JSON.stringify({type:'subscribed',instance}));
    });
  }catch(error){console.error('gateway.upgrade',error.code??error.name);deny(socket,'503 Service Unavailable');}
});
const heartbeat=setInterval(async()=>{
  for(const [socket,member] of sockets){
    if(!member.alive){socket.terminate();continue;}
    member.alive=false;
    socket.ping();
    try{
      const registration=await one(db,`UPDATE gateway_presence SET expires_at=now()+interval '40 seconds'
        WHERE gateway=$1 AND session_token=$2 AND EXISTS(
          SELECT 1 FROM sessions WHERE token=$2 AND expires_at>now()
        ) RETURNING gateway`,[instance,member.token]);
      if(!registration)socket.close(1008,'session ended');
    }catch(error){console.error('gateway.session',error.code??error.name);}
  }
},15000).unref();
await consumer.connect();
await consumer.subscribe({topic:'notifications',fromBeginning:false});
await consumer.run({eachMessage:async({message})=>{
  const envelope=JSON.parse(message.value.toString());
  if(envelope.gateways&&!envelope.gateways.split(',').includes(instance))return;
  const {type,data}=domainEvent(envelope);
  for(const [socket,member] of sockets){
    if(socket.readyState!==WebSocket.OPEN)continue;
    if(type==='session.revoked'){
      if(member.token===data.session_token)socket.close(1008,'session ended');
    }else if(data.member_id===member.member_id){
      if(socket.bufferedAmount>65536){socket.close(1013,'slow client');continue;}
      socket.send(JSON.stringify(data));
    }
  }
}});
server.listen(8080,'0.0.0.0');
async function shutdown(){
  if(draining)return;
  draining=true;
  clearInterval(heartbeat);
  server.close();
  await consumer.disconnect();
  for(const socket of sockets.keys()){socket.close(1012,'service restart');await delay(15);}
  await delay(500);
  for(const socket of sockets.keys())socket.terminate();
  await db.end();
}
for(const signal of ['SIGTERM','SIGINT'])process.on(signal,()=>shutdown().catch(()=>process.exit(1)));
