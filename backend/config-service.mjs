import { createServer } from 'node:http';
import { readFile } from 'node:fs/promises';

const server=createServer(async(request,response)=>{
  if(request.method!=='GET'||request.url!=='/v1/flags/pair-booking')return response.writeHead(404).end();
  try{
    const config=JSON.parse(await readFile(process.env.FLAG_FILE??'/config/feature-flags.json','utf8'));
    const name=request.headers['x-instance'];
    const value=typeof name==='string'&&Object.hasOwn(config.instances??{},name)
      ?config.instances[name]:config.default;
    response.writeHead(200,{'Content-Type':'application/json','Cache-Control':'no-store'}).end(JSON.stringify({enabled:value}));
  }catch{
    response.writeHead(503).end();
  }
});
server.listen(8080,'0.0.0.0');
process.on('SIGTERM',()=>server.close());
