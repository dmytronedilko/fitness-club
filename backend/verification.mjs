import { Worker } from 'node:worker_threads';
import { fork } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';

export function verificationPool(mode,capacity) {
  if(mode==='async')return {run:delay,close:async()=>{}};
  if(!['threads','processes'].includes(mode))throw new Error('Unknown verification model');
  const entry=new URL('./verification-worker.mjs',import.meta.url);
  let closed=false;
  const clients=Array.from({length:capacity},()=>({worker:null,pending:null}));
  const boot=client=>{
    const worker=mode==='threads'?new Worker(entry):fork(fileURLToPath(entry),[],{stdio:['ignore','inherit','inherit','ipc']});
    client.worker=worker;
    worker.on('message',()=>{
      const pending=client.pending;
      client.pending=null;
      pending?.resolve();
    });
    worker.on('error',error=>{
      const pending=client.pending;
      client.pending=null;
      pending?.reject(error);
    });
    worker.on('exit',()=>{
      const pending=client.pending;
      client.pending=null;
      client.worker=null;
      pending?.reject(new Error('Verification executor exited'));
    });
  };
  for(const client of clients)boot(client);
  return {
    async run(duration) {
      if(closed)throw new Error('Verification pool closed');
      const available=clients.find(client=>!client.pending);
      if(!available)throw new Error('Verification pool has no available executor');
      if(!available.worker)boot(available);
      await new Promise((resolve,reject)=>{
        available.pending={resolve,reject};
        if(mode==='threads')available.worker.postMessage(duration);
        else available.worker.send(duration,error=>{
          if(error){available.pending=null;reject(error);}
        });
      });
    },
    async close(){
      closed=true;
      await Promise.all(clients.flatMap(({worker})=>!worker?[]:
        [mode==='threads'?worker.terminate():worker.kill()]));
    },
  };
}
