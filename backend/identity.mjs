import { createHash, randomBytes } from 'node:crypto';
import { db, digest, env, one, Problem, requireValue, validate } from './db.mjs';
import { signSession, verifyProvider } from './jwt.mjs';

const issuer=env.OIDC_ISSUER?.replace(/\/$/,'');
const internal=(env.OIDC_BACKCHANNEL||issuer)?.replace(/\/$/,'');
const redirect=env.OIDC_REDIRECT_URI;
const clientId=env.OIDC_CLIENT_ID??'fitness-club';
const clientOrigin=env.APP_ORIGIN??'http://localhost:3000';
const cookie='fitness_oidc_state';
const random=()=>randomBytes(32).toString('base64url');
const cookieFlags='; Path=/v1/auth/oidc/callback; HttpOnly; SameSite=Lax'+(redirect?.startsWith('https:')?'; Secure':'');
const sessionKey=env.SESSION_JWT_SECRET;
const authUrl = name => '/protocol/openid-connect/'+name;
const emptyRedirect = (location, headers={}) => ({status:303,value:undefined,headers:{Location:location,'Cache-Control':'no-store',...headers}});
const requireEnabled=()=>requireValue(issuer && internal && redirect,404,'Вхід через OpenID Connect не налаштовано');

export async function issueSession(user,format='opaque') {
  if(format==='jwt')requireValue(sessionKey?.length>=32,422,'JWT не ввімкнено');
  const token=format==='jwt'?signSession(user.id,sessionKey):random();
  await db.query("INSERT INTO sessions VALUES ($1,$2,now()+interval '8 hours')",[digest(token),user.id]);
  return {token,user,expires_in:28800};
}

async function start() {
  requireEnabled();
  const state=random(), nonce=random(), verifier=random();
  await db.query("INSERT INTO oidc_flows VALUES($1,$2,$3,now()+interval '5 minutes')",[digest(state),verifier,nonce]);
  const query=new URLSearchParams({response_type:'code',client_id:clientId,scope:'openid',state,nonce,
    redirect_uri:redirect,code_challenge_method:'S256',code_challenge:createHash('sha256').update(verifier).digest('base64url')});
  return emptyRedirect(issuer+authUrl('auth')+'?'+query,{'Set-Cookie':cookie+'='+state+cookieFlags+'; Max-Age=300'});
}

async function callback(request) {
  requireEnabled();
  const {state,code}=request.query;
  const browserState=request.headers.cookie?.split(';').map(value=>value.trim())
    .find(value=>value.startsWith(cookie+'='))?.slice(cookie.length+1);
  requireValue(typeof state==='string'&&browserState===state&&typeof code==='string',400,'Некоректний стан входу OpenID Connect');
  const flow=await one(db,'DELETE FROM oidc_flows WHERE state=$1 AND expires_at>now() RETURNING verifier,nonce',[digest(state)]);
  requireValue(flow,400,'Спроба входу прострочена або вже використана');
  const grant={grant_type:'authorization_code',client_id:clientId,code,code_verifier:flow.verifier,redirect_uri:redirect};
  if (env.OIDC_CLIENT_SECRET) grant.client_secret=env.OIDC_CLIENT_SECRET;
  let claims;
  try {
    const [tokens,certs]=await Promise.all([
      fetch(internal+authUrl('token'),{method:'POST',body:new URLSearchParams(grant),signal:AbortSignal.timeout(5000)}),
      fetch(internal+authUrl('certs'),{signal:AbortSignal.timeout(5000)}),
    ]);
    if(!tokens.ok||!certs.ok)throw new Error('Provider rejected the request');
    claims=verifyProvider((await tokens.json()).id_token,await certs.json(),{issuer,clientId,nonce:flow.nonce});
  }catch{
    throw new Problem(401,'Постачальник OpenID Connect не підтвердив вхід');
  }
  const user=await one(db,'SELECT id FROM members WHERE login=$1',[claims.preferred_username??null]);
  requireValue(user,403,'Користувача ще не додано до клубу');
  const exchange=random();
  await db.query("INSERT INTO oidc_grants VALUES($1,$2,now()+interval '60 seconds')",[digest(exchange),user.id]);
  return emptyRedirect(new URL('/#oidc='+exchange,clientOrigin).href,{'Set-Cookie':cookie+'='+cookieFlags+'; Max-Age=0'});
}

async function exchange(request) {
  requireEnabled();
  validate(request.body,['code']);
  requireValue(typeof request.body.code==='string'&&/^[A-Za-z0-9_-]{43}$/.test(request.body.code),422,'Некоректний код обміну');
  const user=await one(db,`DELETE FROM oidc_grants g USING members m WHERE code=$1 AND g.member_id=m.id
    AND expires_at>now() RETURNING m.id,m.role,m.login`,[digest(request.body.code)]);
  requireValue(user,401,'Код обміну прострочений або вже використаний');
  return issueSession(user);
}

export const identityRoutes=[
  ['GET','/v1/auth/oidc/start',start],
  ['GET','/v1/auth/oidc/callback',callback],
  ['POST','/v1/auth/oidc/exchange',exchange],
];
