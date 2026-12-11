import { parentPort } from 'node:worker_threads';
import { setTimeout as delay } from 'node:timers/promises';
const port=parentPort??process;
port.on('message',async duration=>{
  await delay(duration);
  if(parentPort)parentPort.postMessage(true);
  else process.send(true);
});
