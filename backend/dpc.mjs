import { verificationPool } from './verification.mjs';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { fileURLToPath } from 'node:url';
import { db, env, rows, one, transaction, requireValue, Problem, validate, identifier,
  digest, randomUUID, delay, serviceAuth } from './db.mjs';
const execute = promisify(execFile);
const pythonPath = fileURLToPath(new URL('integrate.py',import.meta.url));
const clock = () => performance.now();
const capacity = Number(env.QUEUE_CAPACITY ?? 16);
const workers = Number(env.WORKERS ?? 4);
const parallelism = Math.min(workers, Number(env.IN_FLIGHT_LIMIT ?? workers));
let stopped = false;
let verification;
let overflows = 0;
let admitting = 0;
let calculating = 0;
let active = 0;
const queue = [];
const pool = [];
const waiters = [];
const measurements = [];
const admissions = new Map();
const wake = () => { for (const waiter of waiters.splice(0)) waiter(); };
async function submit(request) {
  const received=clock();
  const input = request.body;
  validate(input,['entry_id','member_id','club_id','event_time'],['direction']);
  for (const field of ['entry_id','member_id','club_id']) identifier(input[field]);
  const instant = input.event_time;
  requireValue((typeof instant === 'string' && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,3})?Z$/.test(instant))
    || Number.isSafeInteger(instant),422,'event_time має бути UTC ISO 8601 або цілими мілісекундами');
  const date = new Date(instant);
  requireValue(Number.isFinite(date.getTime()) && date.getUTCFullYear() >= 1970 && date.getUTCFullYear() <= 9999,
    422,'Некоректний час події');
  const entry = { ...input,direction:input.direction ?? 'in',event_time:date.toISOString() };
  requireValue(['in','out'].includes(entry.direction),422,'Невідомий напрямок');
  const key = request.headers['idempotency-key'] ?? entry.entry_id;
  requireValue(typeof key === 'string' && /^[\x21-\x7e]{1,150}$/.test(key),400,'Некоректний ключ');
  const result = value => ({ value:{ entry_id:value.entry_id,status:'queued' },status:202,headers:{ Location:'/v1/entries/'+value.entry_id } });
  const previous = admissions.get(key);
  if (previous) {
    try { await previous; } catch { /* The caller below reads the committed state. */ }
  }
  const prior = await one(db,'SELECT * FROM entries WHERE idem_key=$1 OR entry_id=$2',[key,entry.entry_id]);
  if (prior) {
    requireValue(prior.idem_key===key && prior.entry_id===entry.entry_id && prior.member_id===entry.member_id
      && prior.club_id===entry.club_id && prior.direction===entry.direction && prior.event_time.toISOString()===entry.event_time,
    409,'Ключ або ідентифікатор уже використано з іншими параметрами');
    return result(prior);
  }
  if (admissions.has(key)) return submit(request);
  requireValue(!stopped,503,'Сервіс завершує роботу');
  if (queue.length + admitting >= capacity) {
    overflows++;
    throw new Problem(429,'Черга турнікета заповнена',{'Retry-After':'1'});
  }
  admitting++;
  const save = (async () => {
    try {
      const accepted = await one(db,`INSERT INTO entries(entry_id,idem_key,member_id,club_id,direction,event_time,status,timings)
        VALUES($1,$2,$3,$4,$5,$6,'queued',$7) RETURNING *`,[
        entry.entry_id,key,entry.member_id,entry.club_id,entry.direction,entry.event_time,{ received }]);
      queue.push(accepted);
      wake();
      return accepted;
    } catch (error) {
      if (error.code==='23503') throw new Problem(404,'Клуб або учасника не знайдено');
      if (error.code==='23505') throw new Problem(409,'Конфлікт ключа запиту');
      throw error;
    } finally {
      admitting--;
      admissions.delete(key);
      wake();
    }
  })();
  admissions.set(key,save);
  return result(await save);
}
async function recordStream(client, entry) {
  const event = { event_id:entry.entry_id,club_id:entry.club_id,member_id:entry.member_id,
    direction:entry.direction,event_time:new Date(entry.event_time).toISOString() };
  await client.query(`INSERT INTO stream_input VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`,
    [event.event_id,event.club_id,event.member_id,event.direction,event.event_time]);
  await client.query(`INSERT INTO outbox(id,topic,entity_id,payload) VALUES($1,'entries',$2,$3)`,
    ['entry:'+entry.entry_id,entry.club_id,event]);
}
export async function receive(entryId) {
  const entry = await one(db,'SELECT * FROM entries WHERE entry_id=$1',[entryId]);
  requireValue(entry,404,'Запит не знайдено');
  if(env.DEMO_UNSAFE_ENTRY==='on' && entry.club_id==='lab' && entry.direction==='in') {
    const load=await one(db,'SELECT * FROM demo_unlocked_load WHERE club_id=$1',[entry.club_id]);
    if(load && load.inside < load.capacity){
      await delay(200);
      await db.query('UPDATE demo_unlocked_load SET inside=inside+1 WHERE club_id=$1',[entry.club_id]);
      return {status:'done',demo:true};
    }
    return {status:'rejected',reason:'capacity'};
  }
  const response = await transaction(async client => {
    const load = await one(client,`SELECT l.*, c.zone FROM club_load l JOIN clubs c ON c.id=l.club_id
      WHERE l.club_id=$1 FOR UPDATE OF l`,[entry.club_id]);
    const prior = await one(client,'SELECT result FROM entry_effects WHERE entry_id=$1',[entryId]);
    if(prior) return prior.result;
    const presence = await one(client,'SELECT * FROM presences WHERE club_id=$1 AND member_id=$2',[entry.club_id,entry.member_id]);
    const rejected = reason=>({ status:'rejected',reason });
    let result;
    if(entry.direction==='in'){
      if(load.inside>=load.capacity) result=rejected('capacity');
      else if(presence) result=rejected('already_inside');
      else {
        const paid = await one(client,`UPDATE membership SET visits_left=visits_left-1
          WHERE member_id=$1 AND visits_left>0 AND valid_until>=($2::timestamptz AT TIME ZONE $3)::date RETURNING visits_left`,
        [entry.member_id,entry.event_time,load.zone]);
        if(!paid) result=rejected('membership');
        else {
          await client.query('INSERT INTO presences VALUES($1,$2,$3)',[entry.club_id,entry.member_id,entry.event_time]);
          await client.query('UPDATE club_load SET inside=inside+1 WHERE club_id=$1',[entry.club_id]);
          result={status:'done',inside:load.inside+1,visits_left:paid.visits_left};
        }
      }
    } else if(!presence || presence.entered_at>entry.event_time) result=rejected('no_matching_entry');
    else {
      const minutes=Math.floor((entry.event_time-presence.entered_at)/60000);
      await client.query('DELETE FROM presences WHERE club_id=$1 AND member_id=$2',[entry.club_id,entry.member_id]);
      await client.query('UPDATE club_load SET inside=inside-1 WHERE club_id=$1',[entry.club_id]);
      await client.query('INSERT INTO visit_history VALUES($1,$2,$3,$4,$5)',[entryId,entry.club_id,entry.member_id,presence.entered_at,minutes]);
      result={status:'done',inside:load.inside-1,minutes};
    }
    await client.query('INSERT INTO entry_effects VALUES($1,$2)',[entryId,result]);
    if(result.status==='done') await recordStream(client,entry);
    return result;
  });
  return response;
}
async function processItem(item) {
  const timings = { ...item.timings,started:clock() };
  let result;
  try {
    await db.query("UPDATE entries SET status='processing',timings=$2 WHERE entry_id=$1",[item.entry_id,timings]);
    if(env.ENTRY_MODE === 'ray') {
      const response=await fetch(env.RAY_SUBMIT ?? 'http://ray-driver:8090/task',{
        method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify({entry_id:item.entry_id}),signal:AbortSignal.timeout(45000),
      });
      if(!response.ok) throw new Error('Ray task returned '+response.status);
      result=await response.json();
    } else {
      await verification.run(Number(env.VERIFY_MS || 100 + Number.parseInt(digest(item.entry_id).slice(0,4),16)%301));
      result=await receive(item.entry_id);
    }
  } catch(error) {
    console.error('entry.error',item.entry_id,error.message);
    const committed=await one(db,'SELECT result FROM entry_effects WHERE entry_id=$1',[item.entry_id]);
    result=committed?.result ?? {status:'failed',reason:'processing_error'};
  }
  timings.finished=clock();
  await db.query('UPDATE entries SET status=$2,timings=$3,result=$4 WHERE entry_id=$1',[item.entry_id,result.status,timings,result]);
  measurements.push(timings.finished-timings.received);
  if (measurements.length>10000) measurements.shift();
}
async function worker() {
  while (!stopped || queue.length || admitting) {
    if (!queue.length || active>=parallelism) {
      await new Promise(resolve=>waiters.push(resolve));
      continue;
    }
    active++;
    const item=queue.shift();
    try {
      await processItem(item);
    } catch (error) {
      console.error('entry.worker',item.entry_id,error.message);
    } finally {
      active--;
      wake();
    }
  }
}
export async function startQueue() {
  // No previous monotonic timestamp can be compared across process restarts.
  await db.query(`UPDATE entries SET status=coalesce(entry_effects.result->>'status','failed'),
    result=coalesce(entry_effects.result,'{"status":"failed","reason":"restart"}'::jsonb)
    FROM (SELECT e.entry_id, f.result FROM entries e LEFT JOIN entry_effects f USING(entry_id)
    WHERE e.status IN ('queued','processing')) entry_effects WHERE entries.entry_id=entry_effects.entry_id`);
  if(env.ENTRY_MODE!=='ray')verification=verificationPool(env.VERIFY_MODEL??'async',parallelism);
  for(let index=0;index<workers;index++) pool.push(worker());
}
export async function stopQueue() {
  stopped=true;
  wake();
  await Promise.all(pool);
  await verification?.close();
}
export function computeParams(body) {
  validate(body,[],['a','b','n','workers','method','order','mode','A','B','async','schedule','engine']);
  const values={a:0,b:16,n:200000,workers:2,method:'midpoint',order:'forward',mode:'local',schedule:'static',engine:'process',A:8,B:24,...body};
  const {a,b,n,workers,method,order,mode,A,B,schedule,engine}=values;
  requireValue([a,b,A,B].every(Number.isFinite) && a>=0 && b>a && b<=16 && A>=0 && B>=0 && A<=10000 && B<=10000
    && Number.isSafeInteger(n) && n>=4 && n<=100000000 && [1,2,4].includes(workers)
    && ['midpoint','trapezoid','simpson'].includes(method) && (method!=='simpson'||n%2===0)
    && ['forward','reverse','pairwise','compensated'].includes(order) && ['local','locked','race'].includes(mode)
    && ['static','dynamic'].includes(schedule) && ['process','ray'].includes(engine)
    && (engine!=='ray'||(schedule==='static'&&mode==='local'&&!values.async))
    && (values.async===undefined || typeof values.async==='boolean'),422,'Некоректні параметри інтегрування');
  return values;
}
const computeJobs=new Map();
async function compute(request) {
  const values=computeParams(request.body ?? {});
  if(calculating>=2) throw new Problem(429,'Усі слоти обчислень зайняті',{'Retry-After':'1'});
  calculating++;
  const controller=new AbortController();
  const job={id:randomUUID(),status:'running'};
  const run=values.engine==='ray'
    ?fetch(new URL('/compute',env.RAY_SUBMIT??'http://ray-driver:8090/task'),{
      method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(values),signal:AbortSignal.timeout(60000),
    }).then(async response=>{
      requireValue(response.ok,503,'Ray тимчасово недоступний');
      return response.json();
    })
    :execute(env.PYTHON??'python3',[pythonPath,JSON.stringify(values)],{timeout:120000,signal:controller.signal})
      .then(({stdout})=>JSON.parse(stdout));
  const promise=run
    .then(result=>{job.status='done';job.result=result;return result;})
    .catch(error=>{if(job.status!=='cancelled')job.status='failed';throw error;})
    .finally(()=>{ calculating--; });
  if(!values.async) return await promise;
  computeJobs.set(job.id,{job,controller});
  promise.catch(()=>{}).finally(()=>setTimeout(()=>computeJobs.delete(job.id),900000).unref());
  return {status:202,value:job,headers:{Location:'/v1/compute/'+job.id}};
}
export const panelBatch=`SELECT club_id,date_bin('15 minutes',event_time,'1970-01-01 00:00:00+00'::timestamptz) AS window_start,
  date_bin('15 minutes',event_time,'1970-01-01 00:00:00+00'::timestamptz)+interval '15 minutes' AS window_end,
  count(*) FILTER (WHERE direction='in') AS ins, count(*) FILTER (WHERE direction='out') AS outs
  FROM stream_input WHERE direction<>'watermark' GROUP BY 1,2 HAVING
  date_bin('15 minutes',event_time,'1970-01-01 00:00:00+00'::timestamptz)+interval '15 minutes' <=
  (SELECT max(event_time) FROM stream_input)-$1::interval ORDER BY 2,1`;
const latestReport = () => one(db,'SELECT * FROM report_runs ORDER BY created_at DESC LIMIT 1');
export const dpcRoutes=[
  ['POST','/v1/entries',submit],
  ['GET','/v1/entries/:id',async request=>{
    const row=await one(db,`UPDATE entries SET timings=CASE WHEN status IN ('done','rejected','failed')
      AND timings ? 'finished' AND NOT (timings ? 'delivered') THEN jsonb_set(timings,'{delivered}',to_jsonb(greatest($2::float8,(timings->>'finished')::float8)))
      ELSE timings END WHERE entry_id=$1 RETURNING entry_id,member_id,club_id,direction,event_time,status,timings,result`,
    [request.params.id,clock()]);
    requireValue(row,404,'Запит не знайдено');
    const t=row.timings;
    row.durations_ms={queue:t.started===undefined?null:t.started-t.received,
      processing:t.finished===undefined?null:t.finished-t.started,
      delivery:t.delivered===undefined?null:t.delivered-t.finished};
    return row;
  }],
  ['GET','/v1/club-load/:id',async request=>{
    const row=await one(db,'SELECT * FROM club_load WHERE club_id=$1',[request.params.id]);
    requireValue(row,404,'Клуб не знайдено');
    return row;
  }],
  ['GET','/metrics',async ()=>{
    const sorted=[...measurements].sort((a,b)=>a-b);
    const percentile=p=>sorted[Math.ceil(sorted.length*p)-1]??null;
    return {queue:queue.length,active,overflows,capacity,workers,in_flight_limit:parallelism,
      sample:sorted.length,unit:'ms',interval:'received_to_finished',
      p50:percentile(.5),p95:percentile(.95),p99:percentile(.99)};
  }],
  ['POST','/v1/compute',compute],
  ['GET','/v1/compute/:id',async request=>{
    const state=computeJobs.get(request.params.id);
    requireValue(state,404,'Розрахунок не знайдено');
    return state.job;
  }],
  ['DELETE','/v1/compute/:id',async request=>{
    const state=computeJobs.get(request.params.id);
    requireValue(state,404,'Розрахунок не знайдено');
    if(state.job.status==='running'){state.job.status='cancelled';state.controller.abort();}
    return state.job;
  }],
  ['GET','/v1/histogram',async request=>{
    const parts=Number(request.query.workers??4);
    requireValue([1,2,4].includes(parts),422,'Кількість частин гістограми має бути 1, 2 або 4');
    const shards=await Promise.all(Array.from({length:parts},(_,shard)=>rows(db,`SELECT
      15*(minutes/15) AS start,count(*) AS count FROM visit_history
      WHERE mod(abs(hashtext(visit_id)::bigint),$1)=$2 GROUP BY 1`,[parts,shard])));
    const sums=new Map();
    for(const shard of shards)for(const {start,count} of shard)sums.set(start,(sums.get(start)??0n)+BigInt(count));
    return {items:[...sums].sort(([a],[b])=>a-b).map(([start,count])=>({start,count:count.toString()}))};
  }],
  ['POST','/v1/reports/main/refresh',async request=>{
    validate(request.body??{},[],['size','salt','partitions','hot','join','aqe']);
    const {size=600,salt=false,partitions=8,hot=30,join='broadcast',aqe=false}=request.body??{};
    requireValue(Number.isInteger(size)&&size>=1&&size<=2000000&&typeof salt==='boolean'
      &&Number.isInteger(partitions)&&partitions>=2&&partitions<=64
      &&Number.isInteger(hot)&&hot>=0&&hot<=100&&['broadcast','shuffle'].includes(join)
      &&typeof aqe==='boolean',422,'Некоректні параметри звіту');
    const id=randomUUID();
    await db.query("INSERT INTO report_runs(id,status,result) VALUES($1,'pending',$2)",[id,{size,salt,partitions,hot,join,aqe}]);
    return {status:202,value:{id,status:'pending'},headers:{Location:'/v1/reports/main'}};
  }],
  ['GET','/v1/reports/main',async ()=>await latestReport()??{status:'idle'}],
  ['GET','/v1/reports/main/published',async ()=>{
    const report=await one(db,`SELECT p.directory,p.published_at,r.id,r.result FROM report_publication p
      JOIN report_runs r ON r.id=p.run_id WHERE p.name='main'`);
    requireValue(report,404,'Звіт ще не опубліковано');
    return report;
  }],
  ['GET','/v1/reports/main/reference',async ()=>{
    const report=await latestReport();
    return {id:report?.id??null,status:report?.status??'idle',items:report?.reference??[]};
  }],
  ['GET','/v1/panel',async ()=>({items:await rows(db,'SELECT * FROM stream_panel ORDER BY window_start,club_id')})],
  ['GET','/v1/panel/short',async ()=>({items:await rows(db,
    'SELECT * FROM stream_panel_short ORDER BY window_start,club_id')})],
  ['GET','/v1/panel/sessions',async ()=>({items:await rows(db,
    'SELECT * FROM stream_sessions ORDER BY started_at,club_id,member_id')})],
  ['GET','/v1/panel/batch',async ()=>({items:await rows(db,panelBatch,[env.WATERMARK_DELAY??'3 minutes'])})],
  ['GET','/v1/coordinator',async ()=>one(db,"SELECT * FROM coordinator_fence WHERE role='seat-distributor'")],
  ['GET','/v1/history',async ()=>({items:await rows(db,'SELECT * FROM coordinator_history ORDER BY seq')})],
  ['POST','/internal/effects/:id',async request=>{
    serviceAuth(request);
    const receiverDelay=Number(env.RECEIVER_DELAY_MS??0);
    if(receiverDelay)await delay(receiverDelay);
    return receive(request.params.id);
  }],
];
