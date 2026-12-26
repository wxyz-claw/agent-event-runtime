// HTTP date parsing and retry hints from Agent Event Runtime (MIT).
const MAX_RETRY_HINT_MS = 3_600_000;

// Normalize the two historical HTTP-date forms to IMF-fixdate, then round-trip
// the calendar fields and weekday. Date.parse alone accepts unrelated strings.
function parseHttpDate(value, now) {
  let normalized = value;
  const rfc850 = /^(Monday|Tuesday|Wednesday|Thursday|Friday|Saturday|Sunday), (\d{2})-([A-Z][a-z]{2})-(\d{2}) (\d{2}:\d{2}:\d{2}) GMT$/.exec(value);
  const asctime = /^([A-Z][a-z]{2}) ([A-Z][a-z]{2}) ( [1-9]|\d{2}) (\d{2}:\d{2}:\d{2}) (\d{4})$/.exec(value);
  if (rfc850) {
    const [, weekday, day, month, shortYear, time] = rfc850;
    const cutoff = new Date(now);
    cutoff.setUTCFullYear(cutoff.getUTCFullYear() + 50);
    const latestYear = cutoff.getUTCFullYear();
    let year = latestYear - (latestYear - Number(shortYear)) % 100;
    if (Date.parse(`${day} ${month} ${year} ${time} GMT`) > cutoff.getTime()) year -= 100;
    normalized = `${weekday.slice(0, 3)}, ${day} ${month} ${year} ${time} GMT`;
  } else if (asctime) {
    const [, weekday, month, day, time, year] = asctime;
    normalized = `${weekday}, ${day.replace(' ', '0')} ${month} ${year} ${time} GMT`;
  }
  if (normalized.length !== 29) return NaN;
  const timestamp = Date.parse(normalized);
  return Number.isFinite(timestamp) && new Date(timestamp).toUTCString() === normalized ? timestamp : NaN;
}

export function retryDelay(value, now) {
  if (typeof value !== 'string') return undefined;
  if (/^\d+$/.test(value)) return Math.min(MAX_RETRY_HINT_MS, Number(value) * 1000);
  const timestamp = parseHttpDate(value, now);
  if (Number.isFinite(timestamp)) return Math.min(MAX_RETRY_HINT_MS, Math.max(0, timestamp - now));
}

// A receiver may ask for a longer wait. Only a limited delay, never
// the raw header, enters the durable outbox.
export function deliveryRetryDelay(response, attempts, now) {
  const hint = [429, 503].includes(response.status) ? retryDelay(response.retryAfter, now) : undefined;
  return Math.min(MAX_RETRY_HINT_MS, Math.max(60_000 * 2 ** (attempts - 1), hint ?? 0));
}
