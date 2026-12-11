import { createHmac, createPublicKey, randomUUID, timingSafeEqual, verify } from 'node:crypto';

const encode = value => Buffer.from(JSON.stringify(value)).toString('base64url');
const decode = value => JSON.parse(Buffer.from(value,'base64url').toString('utf8'));
const signature = (input,key) => createHmac('sha256',key).update(input).digest();
const nowSeconds = () => Math.floor(Date.now()/1000);

export function signSession(memberId,key) {
  const iat=nowSeconds();
  const input=encode({alg:'HS256',typ:'JWT'})+'.'+encode({sub:memberId,jti:randomUUID(),iss:'fitness-club',iat,exp:iat+28800});
  return input+'.'+signature(input,key).toString('base64url');
}

export function verifySession(token,key,now=nowSeconds()) {
  try {
    const [header,body,mac,extra]=token.split('.');
    if (extra!==undefined || !mac || decode(header).alg!=='HS256') return null;
    const provided=Buffer.from(mac,'base64url'), expected=signature(header+'.'+body,key);
    if (provided.length!==expected.length || !timingSafeEqual(provided,expected)) return null;
    const claims=decode(body);
    return claims.iss==='fitness-club'&&typeof claims.sub==='string'
      && Number.isInteger(claims.exp)&&claims.exp>now ? claims : null;
  } catch { return null; }
}

export function verifyProvider(token,jwks,expected,now=nowSeconds()) {
  const [head,body,sig,extra]=token.split('.');
  if(extra!==undefined||!sig)throw new Error('Invalid ID token');
  const header=decode(head);
  const key=jwks.keys.find(key=>key.kid===header.kid && key.kty==='RSA' && (!key.use||key.use==='sig'));
  if(header.alg!=='RS256'||!key||!verify('RSA-SHA256',Buffer.from(head+'.'+body),createPublicKey({key,format:'jwk'}),Buffer.from(sig,'base64url')))
    throw new Error('Invalid ID token signature');
  const claims=decode(body), audiences=Array.isArray(claims.aud)?claims.aud:[claims.aud];
  if(claims.iss!==expected.issuer || !audiences.includes(expected.clientId)
      || ((audiences.length>1||claims.azp) && claims.azp!==expected.clientId)
      || claims.nonce!==expected.nonce || !Number.isInteger(claims.exp) || claims.exp<=now
      || (claims.nbf!==undefined && (!Number.isInteger(claims.nbf)||claims.nbf>now))
      || typeof claims.sub!=='string' || !claims.sub)
    throw new Error('Invalid ID token claims');
  return claims;
}
