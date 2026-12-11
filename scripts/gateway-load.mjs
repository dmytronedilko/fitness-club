import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
const WebSocket=createRequire(new URL('../backend/package.json',import.meta.url))('ws');
const base=process.env.API_URL??'http://localhost:8080';
const origin=process.env.APP_ORIGIN??'http://localhost:3000';
const sizes=process.argv.slice(2).map(Number);
const samples=sizes.length?sizes:[20,100];
const login=await fetch(base+'/v1/auth/login',{method:'POST',headers:{'Content-Type':'application/json'},
  body:JSON.stringify({login:'anna',password:'fitness-demo'})});
assert.equal(login.status,200);
const {token}=await login.json();
const headers={Authorization:'Bearer '+token,'Content-Type':'application/json'};
const sockets=[];
async function snapshot(){
  return Promise.all([8085,8086].map(async port=>(await fetch('http://localhost:'+port+'/metrics')).json()));
}
try{
  for(const count of samples){
    const before=await snapshot();
    const results=await Promise.all(Array.from({length:count},async()=>{
      const ticket=await fetch(base+'/v1/ws-tickets',{method:'POST',headers,body:'{}'});
      const issued=await ticket.json();
      const ws=new WebSocket(base.replace(/^http/,'ws')+'/v1/ws?ticket='+issued.ticket,{headers:{Origin:origin}});
      sockets.push(ws);
      return new Promise((resolve,reject)=>{
        const deadline=setTimeout(()=>reject(new Error('gateway timed out')),10000);
        ws.once('error',error=>{clearTimeout(deadline);reject(error);});
        ws.once('message',data=>{clearTimeout(deadline);resolve(JSON.parse(data.toString()).instance);});
      });
    }));
    const tally=Object.fromEntries([...new Set(results)].map(gateway=>[gateway,results.filter(item=>item===gateway).length]));
    assert.equal(results.length,count);
    console.log(JSON.stringify({count,tally,before,during:await snapshot()}));
    sockets.splice(0).forEach(socket=>socket.terminate());
  }
}finally{ sockets.forEach(socket=>socket.terminate()); }
