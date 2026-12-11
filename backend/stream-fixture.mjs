import { db, env, transaction } from './db.mjs';
import { kafka } from './broker.mjs';

const set=process.argv[2]??'baseline';
const date=value=>new Date(value).toISOString();
const origin=new Date(process.argv[3]??'2026-01-01T10:00:00Z').valueOf();
const club=process.argv[4]??'lab';
const make=(name,minute,direction,club_id=club)=>({
  event_id:set+'-'+origin+'-'+name,member_id:'ana',club_id,direction,event_time:date(origin+minute*60000),
});
let fixture=[make('a',1,'in'),make('b',14,'out'),make('c',15,'in'),make('d',16,'out')];
if(set==='duplicates')fixture.splice(2,0,fixture[0],fixture[1]);
if(set==='late')fixture=[make('a',14,'in'),make('progress',17,'watermark','__control__'),make('late',14.5,'out'),make('finish',44,'watermark','__control__')];
else if(set==='finish')fixture=[make('finish',44,'watermark','__control__')];
else if(set!=='prefix')fixture.push(make('finish',44,'watermark','__control__'));
const producer=kafka.producer();
await producer.connect();
for(const event of fixture){
  await transaction(client=>client.query(`INSERT INTO stream_input VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`,
    [event.event_id,event.club_id,event.member_id,event.direction,event.event_time]));
  await producer.send({topic:'entries',messages:[{key:event.club_id,value:JSON.stringify(event)}]});
  if(set==='late')await new Promise(resolve=>setTimeout(resolve,7000));
}
await producer.disconnect();
await db.end();
console.log(JSON.stringify(fixture,null,2));
