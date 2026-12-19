// API penyimpanan link untuk Kirim Link.
// Data disimpan di Upstash Redis (sambungkan lewat Vercel → Storage).
//   GET    /api/links?code=KODE            → daftar link (7 hari terakhir)
//   POST   /api/links  {code, urls:[...]}  → simpan link baru
//   DELETE /api/links?code=KODE&id=ID      → hapus satu link (id=all → hapus semua)

const KEEP = 7 * 24 * 3600;       // simpan 7 hari
const MAX_ITEMS = 300;            // batas link per kode
const MAX_PER_SEND = 20;          // batas link sekali kirim
const CODE_RE = /^[A-Z0-9]{6,12}$/;

const R_URL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const R_TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;

async function redis(cmds) {
  const r = await fetch(R_URL.replace(/\/$/, '') + '/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + R_TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmds),
  });
  if (!r.ok) throw new Error('Database error ' + r.status);
  const out = await r.json();
  return out.map(x => { if (x.error) throw new Error(x.error); return x.result; });
}

function send(res, status, obj) {
  res.statusCode = status;
  res.setHeader('Content-Type', 'application/json; charset=utf-8');
  res.setHeader('Cache-Control', 'no-store');
  res.end(JSON.stringify(obj));
}

async function readBody(req) {
  if (req.body !== undefined) return typeof req.body === 'string' ? JSON.parse(req.body || '{}') : req.body;
  let data = '';
  for await (const chunk of req) { data += chunk; if (data.length > 100000) throw new Error('too big'); }
  return data ? JSON.parse(data) : {};
}

function validUrl(s) {
  if (typeof s !== 'string' || s.length > 2048) return null;
  try { const u = new URL(s.trim()); return /^https?:$/.test(u.protocol) ? u.href : null; }
  catch (e) { return null; }
}

module.exports = async function handler(req, res) {
  try {
    if (!R_URL || !R_TOKEN) return send(res, 500, { error: 'Database belum disambungkan (Vercel → Storage → Upstash Redis).' });

    const q = new URL(req.url, 'http://localhost').searchParams;
    const body = req.method === 'POST' ? await readBody(req) : {};
    const code = String(q.get('code') || body.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
    if (!CODE_RE.test(code)) return send(res, 400, { error: 'Kode tidak valid.' });
    const key = 'kl:' + code;
    const now = Math.floor(Date.now() / 1000);

    if (req.method === 'GET') {
      const [flat] = await redis([['HGETALL', key]]);
      const items = [], stale = [];
      for (let i = 0; i < (flat || []).length; i += 2) {
        try {
          const it = JSON.parse(flat[i + 1]);
          if (now - it.time < KEEP) items.push(it); else stale.push(flat[i]);
        } catch (e) { stale.push(flat[i]); }
      }
      if (stale.length) await redis([['HDEL', key, ...stale]]);
      items.sort((a, b) => b.time - a.time || (a.id < b.id ? 1 : -1));
      return send(res, 200, { items, now });
    }

    if (req.method === 'POST') {
      const urls = [...new Set((Array.isArray(body.urls) ? body.urls : []).map(validUrl).filter(Boolean))];
      if (!urls.length) return send(res, 400, { error: 'Link tidak valid.' });
      if (urls.length > MAX_PER_SEND) return send(res, 400, { error: 'Maksimal ' + MAX_PER_SEND + ' link sekali kirim.' });
      const [count] = await redis([['HLEN', key]]);
      if (count + urls.length > MAX_ITEMS) return send(res, 400, { error: 'Daftar penuh, hapus beberapa link dulu.' });
      const base = now.toString(36) + Math.random().toString(36).slice(2, 7);
      // urutan id dibuat menurun supaya link pertama tampil paling atas
      const items = urls.map((url, i) => ({ id: base + '-' + String(urls.length - i).padStart(2, '0'), url, time: now }));
      const fields = items.flatMap(it => [it.id, JSON.stringify(it)]);
      await redis([['HSET', key, ...fields], ['EXPIRE', key, String(KEEP)]]);
      return send(res, 200, { items });
    }

    if (req.method === 'DELETE') {
      const id = q.get('id');
      if (!id) return send(res, 400, { error: 'id kosong.' });
      await redis([id === 'all' ? ['DEL', key] : ['HDEL', key, id]]);
      return send(res, 200, { ok: true });
    }

    res.setHeader('Allow', 'GET, POST, DELETE');
    return send(res, 405, { error: 'Method tidak didukung.' });
  } catch (e) {
    return send(res, 500, { error: e.message || 'Server error' });
  }
};
