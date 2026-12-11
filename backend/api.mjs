import 'reflect-metadata';
import { traces, traceFor } from './events.mjs';
import { Controller, Get, Post, Patch, Delete, Req, Res, Module } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { FastifyAdapter } from '@nestjs/platform-fastify';
import { db, env, randomUUID, serviceAuth, delay } from './db.mjs';
import { webRoutes } from './web.mjs';
import { dpcRoutes, startQueue, stopQueue } from './dpc.mjs';

const dpc=env.APP_MODE==='dpc';
const instance=env.INSTANCE??(dpc?'api':'app');
const origin=env.APP_ORIGIN??'http://localhost:3000';
let draining=false;
const entries=[
  ['GET','/health',async()=>({status:'ok',instance})],
  ['GET','/ready',async()=>{
    if(draining) return {status:503,value:{status:'draining'},headers:{'Retry-After':'1'}};
    await db.query('SELECT 1');
    return {status:'ready',instance};
  }],
  ...(dpc?dpcRoutes:webRoutes),
];
const decorators={GET:Get,POST:Post,PATCH:Patch,DELETE:Delete};
class ApiController {}
for(const [verb,path,handler] of entries){
  const name=verb+path;
  Object.defineProperty(ApiController.prototype,name,{value:async function(request,reply){
    if(dpc&&path!=='/health'&&path!=='/ready') serviceAuth(request);
    const result=await traces.run(request.trace,()=>handler(request,reply));
    if(reply.sent)return;
    if(result && typeof result.status==='number' && Object.hasOwn(result,'value')){
      reply.code(result.status).headers(result.headers??{}).send(result.value);
    } else {
      reply.code(200).send(result);
    }
  }});
  const descriptor=Object.getOwnPropertyDescriptor(ApiController.prototype,name);
  decorators[verb](path)(ApiController.prototype,name,descriptor);
  Req()(ApiController.prototype,name,0);
  Res()(ApiController.prototype,name,1);
}
Controller()(ApiController);
class ApiModule {}
Module({controllers:[ApiController]})(ApiModule);
const adapter=new FastifyAdapter({bodyLimit:65536,requestTimeout:120000,trustProxy:Number(env.TRUST_PROXY_HOPS??0),
  genReqId:request=>/^[A-Za-z0-9_:-]{1,100}$/.test(request.headers['x-request-id']??'')?request.headers['x-request-id']:randomUUID()});
const app=await NestFactory.create(ApiModule,adapter,{logger:['error'],abortOnError:false});
const server=adapter.getInstance();

function problem(reply,status,detail){
  const titles={400:'Bad Request',401:'Unauthorized',403:'Forbidden',404:'Not Found',410:'Gone',409:'Conflict',
    412:'Precondition Failed',413:'Content Too Large',422:'Unprocessable Content',428:'Precondition Required',
    429:'Too Many Requests',500:'Internal Server Error',503:'Service Unavailable'};
  return reply.code(status).type('application/problem+json').send({
    type:'about:blank',title:titles[status]??'Request Failed',status,detail,request_id:reply.request.id,
  });
}
server.addHook('onRequest',async(request,reply)=>{
  request.trace=traceFor(request.headers.traceparent);
  reply.header('X-Request-ID',request.id).header('X-Instance',instance);
  const from=request.headers.origin;
  if(from===origin){
    reply.headers({'Access-Control-Allow-Origin':origin,Vary:'Origin',
      'Access-Control-Allow-Headers':'Authorization, Content-Type, Idempotency-Key, If-Match, X-Request-ID, traceparent, Last-Event-ID',
      'Access-Control-Allow-Methods':'GET, POST, PATCH, DELETE, OPTIONS',
      'Access-Control-Expose-Headers':'Location, ETag, Retry-After, X-Instance, X-Request-ID'});
  } else if(from) return problem(reply,403,'Походження браузерного запиту не дозволено');
  if(request.method==='OPTIONS') return reply.code(204).send();
  if(draining&&!['/ready','/health'].includes(request.url.split('?')[0])){
    reply.header('Retry-After','1');
    return problem(reply,503,'Сервіс завершує роботу');
  }
});
server.addHook('onResponse',async(request,reply)=>{
  console.log(JSON.stringify({time:new Date().toISOString(),instance,request_id:request.id,
    route:request.routeOptions?.url??'unmatched',method:request.method,status:reply.statusCode,
    duration_ms:reply.elapsedTime,trace_id:request.trace?.traceId}));
});
app.useGlobalFilters({
  catch(error,host){
    const reply=host.switchToHttp().getResponse();
    const unavailable=['57P01','57014','53300','ECONNREFUSED','ETIMEDOUT','08006'].includes(error.code)
      || /timeout exceeded when trying to connect|Connection terminated/.test(error.message??'');
    const status=unavailable?503:error.statusCode??error.getStatus?.()??500;
    if(status>=500) console.error('request.error',reply.request.id,error.code??error.name);
    if(error.headers)reply.headers(error.headers);
    if(status===503)reply.header('Retry-After','1');
    problem(reply,status,status===500?'Внутрішня помилка сервісу':status===503?'Сервіс тимчасово недоступний':error.message);
  },
});
if(dpc) await startQueue();
await app.listen(Number(env.PORT??8080),'0.0.0.0');
console.log(JSON.stringify({event:'listening',instance}));
async function shutdown(){
  if(draining)return;
  draining=true;
  console.log(JSON.stringify({event:'draining',instance}));
  const deadline=setTimeout(()=>process.exit(1),58000).unref();
  await delay(3500);
  await Promise.all([app.close(),dpc?stopQueue():Promise.resolve()]);
  await db.end();
  clearTimeout(deadline);
}
for(const signal of ['SIGTERM','SIGINT'])process.on(signal,()=>shutdown().catch(()=>process.exit(1)));
