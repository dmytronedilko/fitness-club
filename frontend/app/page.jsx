'use client';

import { useCallback, useEffect, useRef, useState } from 'react';
const API=process.env.NEXT_PUBLIC_API_URL??'http://localhost:8080';
const pause=ms=>new Promise(resolve=>setTimeout(resolve,ms));
const dateFormat=new Intl.DateTimeFormat('uk-UA',{day:'numeric',month:'long',hour:'2-digit',minute:'2-digit',timeZone:'Europe/Kyiv'});
const money=new Intl.NumberFormat('uk-UA',{style:'currency',currency:'UAH'});
const labels={enrolled:'Підтверджено',waiting:'У черзі',offered:'Місце запропоновано',expired:'Пропозиція спливла',cancelled:'Скасовано'};
const notificationLabels={'seat.offered':'Для вас є вільне місце','enrollment.confirmed':'Запис підтверджено','class.cancelled':'Тренування скасовано','visit.charged':'Відвідування списано','visit.declined':'Списання відхилено'};
const terminal=new Set(['succeeded','failed','done','rejected']);
const demoUsers={anna:'Анна',max:'Максим',ira:'Ірина',oleg:'Олег',trainer:'Тренер'};

async function api(path,{token,body,headers={},method=body===undefined?'GET':'POST',signal}={}){
  let response;
  try{
    response=await fetch(API+path,{method,signal:signal??AbortSignal.timeout(15000),
      headers:{...(token?{Authorization:'Bearer '+token}:{}),...(body===undefined?{}:{'Content-Type':'application/json'}),...headers},
      body:body===undefined?undefined:JSON.stringify(body)});
  }catch(error){error.transport=true;throw error;}
  const data=response.status===204?null:await response.json().catch(()=>null);
  if(!response.ok){
    const error=new Error(data?.detail??'HTTP '+response.status);
    error.status=response.status;
    error.retry=Number(response.headers.get('Retry-After')??0);
    error.problem=data;
    throw error;
  }
  return {data,retry:Number(response.headers.get('Retry-After')??0),location:response.headers.get('Location')};
}

function connection(token,onItems,onState){
  let alive=true,socket,last=0n;
  async function reconnect(){
    let attempts=0;
    while(alive){
      try{
        const {data}=await api('/v1/ws-tickets',{token,body:{}});
        if(!alive)return;
        await new Promise((resolve,reject)=>{
          let collecting=true;
          let buffered=[];
          socket=new WebSocket(API.replace(/^http/,'ws')+'/v1/ws?ticket='+encodeURIComponent(data.ticket));
          const consume=items=>{
            const unseen=items.sort((left,right)=>BigInt(left.position)<BigInt(right.position)?-1:1)
              .filter(item=>{
                const position=BigInt(item.position);
                if(position<=last)return false;
                last=position;
                return true;
              });
            if(unseen.length&&alive)onItems(unseen);
          };
          socket.onmessage=async message=>{
            const item=JSON.parse(message.data);
            if(item.type==='subscribed'){
              try{
                attempts=0;
                const {data:{head}}=await api('/v1/me/notifications/head',{token});
                while(alive&&last<BigInt(head)){
                  const requestPage=()=>api('/v1/me/notifications?after='+last+'&through='+head,{token});
                  let page;
                  try { page=await requestPage(); }
                  catch(error){
                    if(error.status!==410)throw error;
                    last=0n;
                    onItems([]);
                    page=await requestPage();
                  }
                  const {data:{items}}=page;
                  if(!items.length)break;
                  consume(items);
                }
                consume(buffered);
                buffered=[];
                collecting=false;
                if(alive)onState('Онлайн');
              }catch(error){
                socket.close();
                reject(error);
              }
            }else if(item.position){
              if(collecting)buffered.push(item);
              else consume([item]);
            }
          };
          socket.onclose=()=>{
            if(alive)onState('Перепідключення');
            resolve();
          };
          socket.onerror=()=>socket.close();
        });
      }catch(error){
        if(error.status===401){onState('Сесію завершено');return;}
      }
      if(alive)await pause(Math.min(10000,400*2**attempts++)+Math.random()*200);
    }
  }
  reconnect().catch(()=>{if(alive)onState('Поза мережею');});
  return ()=>{alive=false;socket?.close();};
}
function offerTime(expires,now){
  const seconds=Math.max(0,Math.ceil((new Date(expires).getTime()-now)/1000));
  return Math.floor(seconds/60)+':'+String(seconds%60).padStart(2,'0');
}

export default function Club(){
  const [tab,setTab]=useState('schedule');
  const [classes,setClasses]=useState(null);
  const [records,setRecords]=useState([]);
  const [notifications,setNotifications]=useState([]);
  const [auth,setAuth]=useState(null);
  const [login,setLogin]=useState('anna');
  const [password,setPassword]=useState('');
  const [error,setError]=useState('');
  const [message,setMessage]=useState('');
  const [busy,setBusy]=useState(false);
  const [status,setStatus]=useState('Вхід не виконано');
  const [partner,setPartner]=useState('');
  const [now,setNow]=useState(()=>Date.now());
  const [serviceToken,setServiceToken]=useState('');
  const [analytics,setAnalytics]=useState(null);
  const [member,setMember]=useState('ana');
  const [direction,setDirection]=useState('in');
  const [workers,setWorkers]=useState(2);
  const [filter,setFilter]=useState('all');
  const pending=useRef(null);
  const refresh=useCallback(async()=>{
    const {data}=await api('/v1/classes');
    setClasses(data.items);
    if(auth){
      let next=null;
      const items=[];
      do{
        const {data}=await api('/v1/enrollments'+(next?'?cursor='+encodeURIComponent(next):''),{token:auth.token});
        items.push(...data.items);
        next=data.next_cursor;
      }while(next);
      setRecords(items);
    }
  },[auth]);
  useEffect(()=>{
    const code=new URLSearchParams(window.location.hash.slice(1)).get('oidc');
    if(!code)return;
    window.history.replaceState(null,'',window.location.pathname+window.location.search);
    api('/v1/auth/oidc/exchange',{body:{code}})
      .then(({data})=>{setAuth(data);setStatus('З’єднання');})
      .catch(error=>setError(error.message));
  },[]);
  useEffect(()=>{
    refresh().catch(error=>setError(error.transport?'Не вдалося з’єднатися з API клубу':error.message));
  },[refresh]);
  useEffect(()=>{
    const timer=setInterval(()=>setNow(Date.now()),1000);
    return ()=>clearInterval(timer);
  },[]);
  useEffect(()=>{
    if(!auth)return;
    return connection(auth.token,items=>{
      setNotifications(old=>items.length?[...items.reverse(),...old].slice(0,200):[]);
      refresh().catch(()=>{});
    },setStatus);
  },[auth,refresh]);
  async function action(work){
    setBusy(true);setError('');setMessage('');
    try{await work();}catch(error){setError(error.problem?error.problem.detail:error.message);}
    finally{setBusy(false);}
  }
  const authorized=()=>{if(!auth)throw new Error('Увійдіть, щоб записатися на тренування');return auth.token;};
  async function logIn(event){
    event.preventDefault();
    await action(async()=>{
      const {data}=await api('/v1/auth/login',{body:{login,password}});
      setAuth(data);setPassword('');setStatus('З’єднання');setMessage('Ви увійшли до клубу');
    });
  }
  async function logOut(){
    await action(async()=>{
      await api('/v1/auth/logout',{token:authorized(),body:{}});
      setAuth(null);setStatus('Вхід не виконано');setRecords([]);setNotifications([]);pending.current=null;
    });
  }
  async function enroll(id){
    await action(async()=>{
      const token=authorized();
      const body={class_id:id,...(partner.trim()?{partner_id:partner.trim()}:{})};
      const identity=JSON.stringify(body);
      const key=pending.current?.identity===identity?pending.current.key:crypto.randomUUID();
      pending.current={identity,key};
      const deadline=Date.now()+8000;
      for(let index=0;index<4;index++){
        try{
          const {data}=await api('/v1/enrollments',{token,body,headers:{'Idempotency-Key':key},
            signal:AbortSignal.timeout(Math.max(1,Math.min(2200,deadline-Date.now())))});
          pending.current=null;
          setMessage(data.status==='waiting'?'Ви в черзі очікування':'Місце заброньовано');
          await refresh();
          return;
        }catch(error){
          const retryable=error.transport||(error.status===409&&error.retry>0)||[429,502,503,504].includes(error.status);
          if(!retryable){pending.current=null;throw error;}
          const wait=Math.max(error.retry*1000||0,180*2**index+Math.random()*150);
          if(index===3||Date.now()+wait>=deadline)throw new Error('Результат невідомий. Повторіть ту саму дію, щоб перевірити її.');
          await pause(wait);
        }
      }
    });
  }
  async function change(record,operation){
    await action(async()=>{
      await api('/v1/enrollments/'+record.id+'/'+operation,{
        token:authorized(),body:{},headers:operation==='accept'?{'If-Match':'"'+record.version+'"'}:{},
      });
      setMessage(operation==='accept'?'Пропозицію прийнято':'Запис скасовано');
      await refresh();
    });
  }
  async function poll(location,token,retry){
    for(let attempt=0;attempt<50;attempt++){
      await pause(Math.max(300,retry*1000));
      const state=await api(location,{token});
      if(terminal.has(state.data.status))return state.data;
      retry=state.retry||1;
    }
    throw new Error('Операція ще виконується. Перевірте її стан пізніше.');
  }
  async function charge(record){
    await action(async()=>{
      const token=authorized();
      const job=await api('/v1/enrollments/'+record.id+'/visits',{token,body:{},headers:{'Idempotency-Key':crypto.randomUUID()}});
      const data=await poll(job.location,token,job.retry);
      setMessage(data.status==='succeeded'?'Відвідування списано. Залишок: '+data.result.visits_left:data.result?.reason??'Списання відхилено');
    });
  }
  async function runAnalytics(kind){
    await action(async()=>{
      if(!serviceToken)throw new Error('Введіть службовий токен');
      const token=serviceToken;
      if(kind==='entry'){
        const id=crypto.randomUUID();
        const response=await api('/v1/entries',{token,body:{entry_id:id,club_id:'kyiv',member_id:member,direction,event_time:new Date().toISOString()},headers:{'Idempotency-Key':id}});
        const result=await poll(response.location,token,0);
        setAnalytics({kind,data:result});
      }else if(kind==='integral'){
        const {data}=await api('/v1/compute',{token,body:{workers,n:200000}});
        setAnalytics({kind,data});
      }else if(kind==='report'){
        await api('/v1/reports/main/refresh',{token,body:{}});
        setAnalytics({kind,data:await poll('/v1/reports/main',token,1)});
      }else{
        const paths={load:'/v1/club-load/kyiv',panel:'/v1/panel',coordinator:'/v1/coordinator'};
        const {data}=await api(paths[kind],{token});
        setAnalytics({kind,data});
      }
    });
  }
  const upcoming=classes?.filter(item=>item.club_id==='kyiv'&&(filter==='all'||!item.cancelled&&item.available>0))??[];
  const chosen=classes?.find(item=>item.id===records[0]?.class_id);
  return <div className="shell">
    <header className="mast">
      <div className="brand"><span className="mark" aria-hidden="true">↗</span><strong>РУХ<span>.</span></strong><span className="brand-detail">Фітнес-клуб</span></div>
      <nav aria-label="Головне меню">
        {[['schedule','Розклад'],['records','Мої записи'],['notifications','Сповіщення'],['analytics','Аналітика']].map(([key,label])=><button key={key} aria-current={tab===key?'page':undefined} onClick={()=>setTab(key)}>{label}{key==='notifications'&&notifications.length>0&&<span className="notice-dot"/>}</button>)}
      </nav>
      <div className="session">
        {auth?<><span>{demoUsers[auth.user.login]??auth.user.login}</span><button className="outline" onClick={logOut} disabled={busy}>Вийти</button></>:
          <a className="outline" href="#account" onClick={()=>setTimeout(()=>document.querySelector('#account select')?.focus(),0)}>Увійти</a>}
      </div>
    </header>

    <main>
      {tab==='schedule'&&<section className="hero">
        <div className="hero-art" aria-hidden="true"><i/><i/><i/></div>
        <div className="hero-content"><p className="overline"><span/> РУХ · КИЇВ</p><h1>Групові<br/>тренування<span>.</span></h1><p>Обирайте заняття та бронюйте місце. Якщо група заповнена, долучайтеся до черги.</p></div>
      </section>}
      <div className="layout">
        <section className="workspace" aria-label="Робоча область">
          {error&&<p className="feedback error" role="alert">{error}</p>}
          {message&&<p className="feedback success" role="status">{message}</p>}
          {tab==='schedule'&&<>
            <div className="section-title"><div><p className="eyebrow">КЛУБНИЙ РОЗКЛАД</p><h2>Заняття</h2></div><select aria-label="Фільтр розкладу" value={filter} onChange={e=>setFilter(e.target.value)}><option value="all">Усі заняття</option><option value="available">Є вільні місця</option></select></div>
            {!classes&&<p>Завантаження розкладу…</p>}
            {classes&&!upcoming.length&&<p>Занять за цим фільтром немає.</p>}
            <div className="cards">
              {upcoming.map((item,index)=><article className="class-card" key={item.id}>
                <div className={'class-icon tone-'+index%3} aria-hidden="true">{['↗','∿','◉'][index%3]}</div>
                <div className="class-info"><h3>{item.title}</h3><p>{dateFormat.format(new Date(item.starts_at))} · {item.duration_min} хв</p><span>{money.format(item.price_minor/100)}</span></div>
                <div className="class-action"><span className={item.available>0&&!item.cancelled?'pill':'pill muted'}>{item.cancelled?'Скасовано':item.available>0?'Місць: '+item.available:'Група повна'}</span><button disabled={busy||item.cancelled} onClick={()=>enroll(item.id)}>{item.available>0?'Записатися':'Стати в чергу'}</button>
                  {auth?.user.role==='staff'&&<button className="small" disabled={busy||item.cancelled} onClick={()=>action(async()=>{await api('/v1/classes/'+item.id+'/close',{token:authorized(),body:{}});await refresh();})}>Скасувати заняття</button>}
                </div>
              </article>)}
            </div>
          </>}
          {tab==='records'&&<>
            <div className="section-title"><div><p className="eyebrow">ОСОБИСТИЙ КАБІНЕТ</p><h2>Мої записи</h2></div><button className="outline" onClick={()=>action(refresh)} disabled={busy}>Оновити</button></div>
            {!records.length&&<p>{auth?'Записів поки немає.':'Увійдіть, щоб побачити свої записи.'}</p>}
            <div className="cards">{records.map(record=><article className="class-card" key={record.id}>
              <div className="class-info"><h3>{classes?.find(item=>item.id===record.class_id)?.title??record.class_id}</h3><p>{labels[record.status]} · {record.seats} {record.seats===1?'місце':'місця'}</p>{record.offer_expires_at&&<span>Залишилось {offerTime(record.offer_expires_at,now)}</span>}</div>
              <div className="class-action">
                {record.status==='offered'&&<button disabled={busy||new Date(record.offer_expires_at).getTime()<=now} onClick={()=>change(record,'accept')}>Прийняти</button>}
                {record.status==='enrolled'&&<button disabled={busy} onClick={()=>charge(record)}>Списати заняття</button>}
                {['offered','enrolled','waiting'].includes(record.status)&&<button className="outline" disabled={busy} onClick={()=>change(record,'cancel')}>Скасувати</button>}
              </div>
            </article>)}</div>
          </>}
          {tab==='notifications'&&<>
            <div className="section-title"><div><p className="eyebrow">ОСОБИСТИЙ КАБІНЕТ</p><h2>Сповіщення</h2></div><span className="pill">{status}</span></div>
            {!notifications.length&&<p>Сповіщень поки немає.</p>}
            <ul className="cards notices">{notifications.map(item=><li className="class-card" key={item.id}><div className="class-info"><h3>{notificationLabels[item.type]??item.type}</h3>{item.offer_expires_at&&<p>Діє до {dateFormat.format(new Date(item.offer_expires_at))}</p>}{item.reason&&<p>{item.reason}</p>}</div></li>)}</ul>
          </>}
          {tab==='analytics'&&<>
            <div className="section-title"><div><p className="eyebrow">СЛУЖБОВА ПАНЕЛЬ</p><h2>Аналітика клубу</h2></div></div>
            <div className="analytics">
              <label>Токен сервісу<input type="password" value={serviceToken} onChange={e=>setServiceToken(e.target.value)}/></label>
              <div className="actions"><label>Учасник<input value={member} onChange={e=>setMember(e.target.value)}/></label><label>Напрямок<select value={direction} onChange={e=>setDirection(e.target.value)}><option value="in">Вхід</option><option value="out">Вихід</option></select></label><button disabled={busy} onClick={()=>runAnalytics('entry')}>Турнікет</button></div>
              <div className="actions"><label>Процеси<select value={workers} onChange={e=>setWorkers(Number(e.target.value))}>{[1,2,4].map(n=><option key={n}>{n}</option>)}</select></label><button disabled={busy} onClick={()=>runAnalytics('integral')}>Прогноз</button><button disabled={busy} onClick={()=>runAnalytics('report')}>Звіт Spark</button></div>
              <div className="actions">{[['load','Місткість'],['panel','Потік'],['coordinator','Координатор']].map(([id,label])=><button key={id} className="outline" disabled={busy} onClick={()=>runAnalytics(id)}>{label}</button>)}</div>
              {analytics&&<pre>{JSON.stringify(analytics.data,null,2)}</pre>}
            </div>
          </>}
        </section>
        <aside id="account">
          {auth?<><p className="eyebrow">ВАШ ПРОФІЛЬ</p><h2>{demoUsers[auth.user.login]??auth.user.login}</h2><span className="pill">{status}</span>
            {chosen&&<p>Останній запис<br/><strong>{chosen.title}</strong></p>}
            <label>Партнер для парного запису<input placeholder="ID учасника" value={partner} onChange={e=>setPartner(e.target.value)}/></label>
            <p className="fine">Поле потрібне лише для парного тренування.</p>
          </>:<><p className="eyebrow">ОСОБИСТИЙ КАБІНЕТ</p><h2>Вхід до клубу</h2><form onSubmit={logIn}>
            <label>Обліковий запис<select value={login} onChange={e=>setLogin(e.target.value)}>{Object.entries(demoUsers).map(([key,label])=><option key={key} value={key}>{label}</option>)}</select></label>
            <label>Пароль<input required type="password" autoComplete="current-password" value={password} onChange={e=>setPassword(e.target.value)} /></label>
            <button disabled={busy}>Увійти</button>{process.env.NEXT_PUBLIC_OIDC==='on'&&
              <a className="outline" href={API+'/v1/auth/oidc/start'}>Увійти через Keycloak</a>}<p className="fine">Пароль демоакаунтів <code>fitness-demo</code></p>
          </form></>}
        </aside>
      </div>
    </main>
    <footer><strong>РУХ<span>.</span></strong><span>Фітнес-клуб · Київ</span></footer>
  </div>;
}
