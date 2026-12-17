/** Money and time for display. Money stays integer: kopecks are split without floating point. */

export function formatMoney(money: { amount_minor: number; currency: string }): string {
  const minor = BigInt(money.amount_minor);
  const hryvnias = minor / BigInt(100);
  const kopecks = String(minor % BigInt(100)).padStart(2, "0");
  return `${hryvnias},${kopecks} ${money.currency === "UAH" ? "грн" : money.currency}`;
}

/** A moment (ISO 8601) as date and time in the zone of the club, whatever the zone of the browser. */
export function formatMoment(iso: string, timeZone: string): string {
  return new Intl.DateTimeFormat("uk-UA", {
    timeZone,
    day: "2-digit",
    month: "2-digit",
    year: "numeric",
    hour: "2-digit",
    minute: "2-digit",
    hourCycle: "h23",
  }).format(new Date(iso));
}
