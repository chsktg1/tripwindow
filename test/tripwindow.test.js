import { test } from 'node:test';
import assert from 'node:assert/strict';
import { TripWindowService, medianOf } from '../src/tripwindow.js';
import { createTripWindowServer } from '../src/server.js';

const T0 = Date.parse('2026-03-01T00:00:00Z');
const H = 60 * 60 * 1000;
const ev = (price, offsetMs, extra = {}) => ({
  route: 'JFK-LAX', date: '2026-06-15', airline: 'AA', cabin: 'economy',
  price, timestamp: T0 + offsetMs, ...extra,
});

test('median/min math is correct (odd and even counts)', () => {
  assert.equal(medianOf([100, 200, 300]), 200);
  assert.equal(medianOf([100, 200, 300, 400]), 250);
  const svc = new TripWindowService();
  svc.ingest(ev(100, 0));
  svc.ingest(ev(300, H));
  svc.ingest(ev(200, 2 * H));
  let s = svc.stats('JFK-LAX', '2026-06-15');
  assert.equal(s.min, 100);
  assert.equal(s.median, 200);
  assert.equal(s.count, 3);
  assert.equal(s.last, 200);
  svc.ingest(ev(400, 3 * H));
  s = svc.stats('JFK-LAX', '2026-06-15');
  assert.equal(s.median, 250); // (200 + 300) / 2
  assert.equal(s.min, 100);
  assert.equal(s.count, 4);
  assert.equal(s.last, 400);
});

test('price drop alert fires at the threshold and not below it', () => {
  // Prior prices 190, 210, 200, 200 -> median 200, min 190.
  const seed = (svc) => [190, 210, 200, 200].forEach((p, i) => svc.ingest(ev(p, i * H)));

  const atSvc = new TripWindowService({ dropPercentThreshold: 20 });
  seed(atSvc);
  const at = atSvc.ingest(ev(160, 4 * H)); // exactly 20% below median 200
  const drops = at.alerts.filter((a) => a.type === 'PRICE_DROP');
  assert.equal(drops.length, 1);
  assert.equal(drops[0].medianBefore, 200);
  assert.equal(drops[0].dropPercent, 20);

  const belowSvc = new TripWindowService({ dropPercentThreshold: 20 });
  seed(belowSvc);
  const below = belowSvc.ingest(ev(161, 4 * H)); // 19.5% below median 200
  assert.equal(below.alerts.filter((a) => a.type === 'PRICE_DROP').length, 0);
});

test('all-time low fires once per 24h window (dedupe), then fires again after it', () => {
  const svc = new TripWindowService();
  svc.ingest(ev(300, 0));
  const first = svc.ingest(ev(250, H));            // new low -> fires
  assert.equal(first.alerts.filter((a) => a.type === 'ALL_TIME_LOW').length, 1);
  const second = svc.ingest(ev(240, 2 * H));        // new low, but within 24h -> deduped
  assert.equal(second.alerts.filter((a) => a.type === 'ALL_TIME_LOW').length, 0);
  const later = svc.ingest(ev(230, 26 * H));        // new low, 25h after first firing -> fires
  assert.equal(later.alerts.filter((a) => a.type === 'ALL_TIME_LOW').length, 1);
  assert.equal(svc.alerts({ type: 'ALL_TIME_LOW' }).length, 2);
});

test('replay reproduces stats and alerts exactly', () => {
  const svc = new TripWindowService({
    dropPercentThreshold: 20,
    targetPrices: { 'JFK-LAX|2026-06-15': 170 },
  });
  [300, 310, 290, 300, 240, 180, 175, 320].forEach((p, i) => svc.ingest(ev(p, i * H)));
  [450, 430, 470].forEach((p, i) => svc.ingest(ev(p, i * H, { route: 'SFO-ORD', date: '2026-07-04' })));

  const statsBefore = svc.stats('JFK-LAX'); // array form
  const allBefore = JSON.stringify([svc.projector.allStats(), svc.alerts()]);
  const result = svc.replay();
  assert.equal(result.replayed, 11);
  assert.equal(result.offset, 11);
  assert.equal(JSON.stringify([svc.projector.allStats(), svc.alerts()]), allBefore);
  assert.deepEqual(svc.stats('JFK-LAX'), statsBefore);
});

test('out-of-order event is handled by event timestamp (last does not rewind)', () => {
  const svc = new TripWindowService();
  svc.ingest(ev(300, 48 * H)); // newer event arrives first
  svc.ingest(ev(250, 24 * H)); // older event arrives second
  const s = svc.stats('JFK-LAX', '2026-06-15');
  assert.equal(s.count, 2);
  assert.equal(s.min, 250);
  assert.equal(s.median, 275);
  assert.equal(s.last, 300); // latest by event timestamp, not arrival order
  assert.equal(s.lastTimestamp, T0 + 48 * H);
});

test('target price rule fires at/below target and dedupes within 24h', () => {
  const svc = new TripWindowService();
  svc.setTarget('JFK-LAX', '2026-06-15', 199);
  const above = svc.ingest(ev(210, 0));
  assert.equal(above.alerts.filter((a) => a.type === 'TARGET_PRICE').length, 0);
  const hit = svc.ingest(ev(199, H));
  const targets = hit.alerts.filter((a) => a.type === 'TARGET_PRICE');
  assert.equal(targets.length, 1);
  assert.equal(targets[0].targetPrice, 199);
  const again = svc.ingest(ev(190, 2 * H)); // still below target, inside dedupe window
  assert.equal(again.alerts.filter((a) => a.type === 'TARGET_PRICE').length, 0);
});

test('invalid events are rejected', () => {
  const svc = new TripWindowService();
  assert.throws(() => svc.ingest(ev(-5, 0)), /price/);
  assert.throws(() => svc.ingest({ ...ev(100, 0), route: 'NOWHERE' }), /route/);
  assert.throws(() => svc.ingest({ ...ev(100, 0), date: '15-06-2026' }), /date/);
  assert.equal(svc.log.length, 0);
});

test('REST API: POST /events, GET stats, GET /alerts, POST /replay', async (t) => {
  const svc = new TripWindowService({ dropPercentThreshold: 20 });
  const server = createTripWindowServer(svc);
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  t.after(() => server.close());
  const base = `http://127.0.0.1:${server.address().port}`;
  const post = async (path, body) => {
    const res = await fetch(base + path, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body ?? {}),
    });
    return { status: res.status, body: await res.json() };
  };

  for (const [i, p] of [300, 310, 290, 300].entries()) {
    const r = await post('/events', ev(p, i * H));
    assert.equal(r.status, 201);
  }
  const dropped = await post('/events', ev(200, 4 * H)); // 33% below median 300, also a new low
  assert.equal(dropped.status, 201);
  assert.ok(dropped.body.alerts.some((a) => a.type === 'PRICE_DROP'));

  const statsRes = await fetch(`${base}/routes/JFK-LAX/stats?date=2026-06-15`);
  assert.equal(statsRes.status, 200);
  const stats = await statsRes.json();
  assert.equal(stats.count, 5);
  assert.equal(stats.min, 200);
  assert.equal(stats.last, 200);

  const alertsRes = await fetch(`${base}/alerts?type=PRICE_DROP`);
  const alerts = await alertsRes.json();
  assert.equal(alerts.length, 1);

  const missing = await fetch(`${base}/routes/JFK-LAX/stats?date=2026-01-01`);
  assert.equal(missing.status, 404);

  const replay = await post('/replay');
  assert.equal(replay.status, 200);
  assert.equal(replay.body.replayed, 5);
  assert.equal(replay.body.stats.find((s) => s.route === 'JFK-LAX').count, 5);
});
