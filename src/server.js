// REST API for TripWindow via node:http (no frameworks).
//   POST /events                 {route, date, airline, price, cabin, timestamp}
//   GET  /routes/:route/stats    ?date=YYYY-MM-DD (optional; omit for all dates)
//   GET  /alerts                 ?route=JFK-LAX&type=PRICE_DROP (both optional)
//   POST /replay                 rebuild projector state from the event log
import { createServer } from 'node:http';
import { TripWindowService } from './tripwindow.js';

function send(res, status, body) {
  const data = JSON.stringify(body);
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(data);
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let buf = '';
    req.on('data', (c) => { buf += c; if (buf.length > 1_000_000) reject(new Error('body too large')); });
    req.on('end', () => resolve(buf));
    req.on('error', reject);
  });
}

export function createTripWindowServer(service = new TripWindowService()) {
  return createServer(async (req, res) => {
    try {
      const url = new URL(req.url, 'http://localhost');
      const path = url.pathname;

      if (req.method === 'POST' && path === '/events') {
        const raw = JSON.parse((await readBody(req)) || '{}');
        const { event, alerts } = service.ingest(raw);
        return send(res, 201, { event, alerts });
      }
      if (req.method === 'POST' && path === '/replay') {
        await readBody(req).catch(() => '');
        return send(res, 200, service.replay());
      }
      const statsMatch = path.match(/^\/routes\/([^/]+)\/stats$/);
      if (req.method === 'GET' && statsMatch) {
        const route = decodeURIComponent(statsMatch[1]);
        const date = url.searchParams.get('date') ?? undefined;
        const result = service.stats(route, date);
        if (result === null) return send(res, 404, { error: `no stats for ${route} on ${date}` });
        return send(res, 200, result);
      }
      if (req.method === 'GET' && path === '/alerts') {
        return send(res, 200, service.alerts({
          route: url.searchParams.get('route') ?? undefined,
          type: url.searchParams.get('type') ?? undefined,
        }));
      }
      if (req.method === 'GET' && path === '/health') return send(res, 200, { ok: true });
      return send(res, 404, { error: 'not found' });
    } catch (err) {
      const status = err instanceof SyntaxError ? 400 : (err instanceof TypeError ? 422 : 500);
      return send(res, status, { error: String(err.message ?? err) });
    }
  });
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const port = Number(process.env.PORT ?? 3000);
  createTripWindowServer().listen(port, () => console.log(`TripWindow listening on :${port}`));
}
