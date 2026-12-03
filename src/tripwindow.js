// TripWindow — flight price tracking & deal alert service with an event-driven core.
// Plain Node.js standard library only.
//
// Architecture (comparable to a Java backend service, implemented in Node):
//   FareObservation events -> append-only EventLog -> Projector (consumer, with offset)
//   Projector maintains per route+date stats and evaluates alert rules.
//   Alerts go to an Outbox with per-rule dedupe (24h of *event time*).
//   Replaying the log from offset 0 rebuilds identical stats and alerts.

import { appendFileSync, readFileSync, existsSync } from 'node:fs';

export const DAY_MS = 24 * 60 * 60 * 1000;

export function keyFor(route, date) {
  return `${route}|${date}`;
}

export function medianOf(sorted) {
  const n = sorted.length;
  if (n === 0) return null;
  const mid = Math.floor(n / 2);
  return n % 2 === 1 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

function insertSorted(arr, value) {
  let lo = 0, hi = arr.length;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (arr[mid] < value) lo = mid + 1; else hi = mid;
  }
  arr.splice(lo, 0, value);
}

export function validateEvent(raw) {
  if (raw === null || typeof raw !== 'object') throw new TypeError('event must be an object');
  const { route, date, airline, price, cabin } = raw;
  if (typeof route !== 'string' || !/^[A-Z]{3}-[A-Z]{3}$/.test(route)) {
    throw new TypeError('route must look like "JFK-LAX"');
  }
  if (typeof date !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(date) || Number.isNaN(Date.parse(date))) {
    throw new TypeError('date must be a YYYY-MM-DD flight date');
  }
  if (typeof airline !== 'string' || airline.length === 0) throw new TypeError('airline is required');
  if (typeof price !== 'number' || !Number.isFinite(price) || price <= 0) {
    throw new TypeError('price must be a positive finite number');
  }
  if (cabin !== undefined && typeof cabin !== 'string') throw new TypeError('cabin must be a string');
  const tsRaw = raw.timestamp ?? raw.eventTime;
  const ts = tsRaw === undefined ? Date.now() : (typeof tsRaw === 'number' ? tsRaw : Date.parse(tsRaw));
  if (!Number.isFinite(ts)) throw new TypeError('timestamp/eventTime must be an ISO string or epoch ms');
  return {
    route, date, airline, price,
    cabin: cabin ?? 'economy',
    timestamp: ts,
    eventTime: new Date(ts).toISOString(),
  };
}

// ---------------------------------------------------------------- EventLog
export class EventLog {
  /** Append-only log. Optionally mirrors each event as a JSON line to a file. */
  constructor(filePath = null) {
    this.filePath = filePath;
    this.events = [];
    if (filePath && existsSync(filePath)) {
      for (const line of readFileSync(filePath, 'utf8').split('\n')) {
        if (line.trim()) this.events.push(JSON.parse(line));
      }
    }
  }
  append(event) {
    const stored = { seq: this.events.length, ...event };
    this.events.push(stored);
    if (this.filePath) appendFileSync(this.filePath, JSON.stringify(stored) + '\n');
    return stored;
  }
  readFrom(offset = 0) { return this.events.slice(offset); }
  get length() { return this.events.length; }
}

// ---------------------------------------------------------------- Projector
export class Projector {
  /**
   * Consumer of the event log. `offset` is the next seq to process, so a
   * projector can stop, resume, or rebuild (reset + replay) deterministically.
   * options: { dropPercentThreshold=20, minSamplesForDrop=3, targetPrices={} }
   * targetPrices maps "ROUTE|YYYY-MM-DD" -> target price.
   */
  constructor(options = {}) {
    this.dropPercentThreshold = options.dropPercentThreshold ?? 20;
    this.minSamplesForDrop = options.minSamplesForDrop ?? 3;
    this.targetPrices = { ...(options.targetPrices ?? {}) };
    this.reset();
  }

  reset() {
    this.offset = 0;
    this.state = new Map();   // key -> { route, date, prices(sorted), min, count, lastPrice, lastTimestamp, lastAirline }
    this.outbox = [];         // emitted alerts, in emission order
    this.dedupe = new Map();  // `${type}|${key}` -> eventTime (ms) of last fired alert
    this.alertSeq = 0;
  }

  setTarget(route, date, price) {
    if (!(price > 0)) throw new TypeError('target price must be positive');
    this.targetPrices[keyFor(route, date)] = price;
  }

  statsFor(route, date) {
    const s = this.state.get(keyFor(route, date));
    return s ? snapshot(s) : null;
  }

  allStats() {
    return [...this.state.values()].map(snapshot).sort((a, b) => (a.route + a.date).localeCompare(b.route + b.date));
  }

  /** Apply one stored event (must carry seq). Returns alerts fired by it. */
  apply(stored) {
    const ev = stored;
    const key = keyFor(ev.route, ev.date);
    let s = this.state.get(key);
    if (!s) {
      s = { route: ev.route, date: ev.date, prices: [], min: null, count: 0, lastPrice: null, lastTimestamp: null, lastAirline: null };
      this.state.set(key, s);
    }

    // Snapshot "before" values the rules are evaluated against.
    const medianBefore = medianOf(s.prices);
    const minBefore = s.min;
    const countBefore = s.count;
    const fired = [];

    const tryFire = (type, extra) => {
      const dKey = `${type}|${key}`;
      const lastFired = this.dedupe.get(dKey);
      // Dedupe: same rule+route+date at most once per 24h of event time.
      // An out-of-order event earlier than the last firing is also inside the window.
      if (lastFired !== undefined && ev.timestamp - lastFired < DAY_MS) return;
      this.dedupe.set(dKey, ev.timestamp);
      const alert = {
        id: `alert-${++this.alertSeq}`,
        type, route: ev.route, date: ev.date, airline: ev.airline, cabin: ev.cabin,
        price: ev.price, eventTime: ev.eventTime, timestamp: ev.timestamp,
        sourceSeq: ev.seq, ...extra,
      };
      this.outbox.push(alert);
      fired.push(alert);
    };

    // Rule 1: price drop vs rolling median of prior observations.
    if (medianBefore !== null && countBefore >= this.minSamplesForDrop) {
      const dropPercent = ((medianBefore - ev.price) / medianBefore) * 100;
      if (dropPercent >= this.dropPercentThreshold) {
        tryFire('PRICE_DROP', { medianBefore, dropPercent: round2(dropPercent) });
      }
    }
    // Rule 2: new all-time low for this route+date.
    if (minBefore !== null && ev.price < minBefore) {
      tryFire('ALL_TIME_LOW', { previousMin: minBefore });
    }
    // Rule 3: target price hit.
    const target = this.targetPrices[key];
    if (target !== undefined && ev.price <= target) {
      tryFire('TARGET_PRICE', { targetPrice: target });
    }

    // Update stats. `last` follows event timestamp, not arrival order, so an
    // out-of-order (older) event updates min/median/count but never rewinds `last`.
    insertSorted(s.prices, ev.price);
    s.min = s.prices[0];
    s.count += 1;
    if (s.lastTimestamp === null || ev.timestamp >= s.lastTimestamp) {
      s.lastPrice = ev.price;
      s.lastTimestamp = ev.timestamp;
      s.lastAirline = ev.airline;
    }
    this.offset = ev.seq + 1;
    return fired;
  }
}

function snapshot(s) {
  return {
    route: s.route, date: s.date,
    count: s.count, min: s.prices[0], median: medianOf(s.prices),
    last: s.lastPrice, lastTimestamp: s.lastTimestamp,
    lastEventTime: s.lastTimestamp === null ? null : new Date(s.lastTimestamp).toISOString(),
    lastAirline: s.lastAirline,
  };
}
function round2(n) { return Math.round(n * 100) / 100; }

// ---------------------------------------------------------------- Service
export class TripWindowService {
  constructor(options = {}) {
    this.log = new EventLog(options.logFile ?? null);
    this.projector = new Projector(options);
    // If a file-backed log was loaded, project it so state matches the log.
    if (this.log.length > 0) this.replay();
  }

  ingest(raw) {
    const event = validateEvent(raw);
    const stored = this.log.append(event);
    const alerts = this.projector.apply(stored);
    return { event: stored, alerts };
  }

  /** Rebuild projector state + outbox by replaying the whole log from offset 0. */
  replay() {
    this.projector.reset();
    for (const ev of this.log.readFrom(0)) this.projector.apply(ev);
    return {
      replayed: this.log.length,
      offset: this.projector.offset,
      stats: this.projector.allStats(),
      alerts: this.projector.outbox.length,
    };
  }

  stats(route, date) {
    return date ? this.projector.statsFor(route, date) : this.projector.allStats().filter((s) => s.route === route);
  }
  alerts(filter = {}) {
    return this.projector.outbox.filter((a) =>
      (!filter.route || a.route === filter.route) && (!filter.type || a.type === filter.type));
  }
  setTarget(route, date, price) { this.projector.setTarget(route, date, price); }
}
