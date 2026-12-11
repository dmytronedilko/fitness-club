import { env } from './db.mjs';
let cache={until:0,value:null};

export async function pairBookingEnabled() {
  const local=env.PAIR_BOOKING==='on';
  if(!env.FEATURE_FLAGS_URL)return local;
  if(cache.until>Date.now())return cache.value??local;
  try{
    const response=await fetch(env.FEATURE_FLAGS_URL+'/v1/flags/pair-booking',
      {headers:{'X-Instance':env.INSTANCE??'app'},signal:AbortSignal.timeout(750)});
    if(!response.ok)throw new Error('flag service unavailable');
    const {enabled}=await response.json();
    cache={until:Date.now()+3000,value:typeof enabled==='boolean'?enabled:null};
  }catch{
    cache={until:Date.now()+750,value:null};
  }
  return cache.value??local;
}
