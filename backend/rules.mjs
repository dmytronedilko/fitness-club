const calendar = new Map();

export function bookingIsOpen(slot, now) {
  return !slot.cancelled && new Date(slot.starts_at).getTime() > now;
}

export function clubDate(instant, zone) {
  if (!calendar.has(zone)) {
    calendar.set(zone, new Intl.DateTimeFormat('en-CA', {
      timeZone: zone, year: 'numeric', month: '2-digit', day: '2-digit',
    }));
  }
  const fields = Object.fromEntries(calendar.get(zone).formatToParts(instant).map(({type,value}) => [type,value]));
  return [fields.year, fields.month, fields.day].join('-');
}

export function traceContext(header) {
  const match = typeof header === 'string' && /^00-([a-f0-9]{32})-([a-f0-9]{16})-([a-f0-9]{2})$/.exec(header);
  if (!match || /^0+$/.test(match[1]) || /^0+$/.test(match[2])) return null;
  return { traceId: match[1], parentId: match[2], flags: match[3] };
}
