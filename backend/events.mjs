import { AsyncLocalStorage } from 'node:async_hooks';
import { randomBytes } from 'node:crypto';
import { traceContext } from './rules.mjs';

export const traces=new AsyncLocalStorage();
export function traceFor(parent) {
  const incoming=traceContext(parent);
  const traceId=incoming?.traceId??randomBytes(16).toString('hex');
  return {traceId, parentId:incoming?.parentId, traceparent:'00-'+traceId+'-'+randomBytes(8).toString('hex')+'-'+(incoming?.flags??'01')};
}
export function cloudEvent(event) {
  if(event.specversion==='1.0')return event;
  return {
    specversion:'1.0',id:event.id,source:'urn:fitness-club',type:event.type,
    subject:event.entity_id,time:event.event_time,datacontenttype:'application/json',
    ...(event.traceparent?{traceparent:event.traceparent}:{}),
    data:{entity_id:event.entity_id,version:event.version,payload:event.data},
  };
}
export function domainEvent(event) {
  if(event?.specversion!=='1.0')return event;
  return {
    id:event.id,type:event.type,entity_id:event.data?.entity_id??event.subject,
    version:event.data?.version,event_time:event.time,data:event.data?.payload,traceparent:event.traceparent,
  };
}
