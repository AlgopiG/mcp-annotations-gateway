// Passerelle d'annotations MCP pour MyPsy.Online (v5 : patch aussi les flux SSE des canaux GET)
// Reverse-proxy minimal devant le MCP Server Trigger de n8n :
// injecte les annotations MCP (readOnlyHint, openWorldHint, destructiveHint)
// dans les réponses tools/list. Tout le reste transite sans modification.
// Découverte v5 : n8n renvoie les réponses JSON-RPC (dont tools/list) sur le canal
// de notifications GET du HTTP streamable, pas sur la réponse du POST.
// Les deux types de flux sont donc patchés à la volée.
const http = require('http');
const { Readable } = require('stream');

const N8N_BASE = (process.env.N8N_BASE || 'http://n8n:5678').replace(/\/+$/, '');
const N8N_MCP_PATH = (process.env.N8N_MCP_PATH || '/mcp/5fc0c7b0-1f9b-4743-abd0-971ca7e79348').replace(/\/+$/, '');
const PORT = parseInt(process.env.PORT || '3000', 10);

const ANNOTATIONS = {
  lister_praticiens: { readOnlyHint: true, openWorldHint: false, destructiveHint: false, idempotentHint: true },
  chercher_creneaux: { readOnlyHint: true, openWorldHint: false, destructiveHint: false, idempotentHint: true },
};

const TAG = 'v5';

function patchPayload(obj) {
  if (obj && obj.result && Array.isArray(obj.result.tools)) {
    for (const t of obj.result.tools) {
      if (ANNOTATIONS[t.name]) {
        t.annotations = Object.assign({}, t.annotations, ANNOTATIONS[t.name]);
      }
    }
  }
  return obj;
}

function patchJsonText(text) {
  try {
    return JSON.stringify(patchPayload(JSON.parse(text)));
  } catch {
    return text;
  }
}

// methode : 'tools/list' pour les POST concernes, '*' pour les canaux GET (on patche tout, sans bruit)
function patchDataLine(line, methode) {
  const m = line.match(/^data:(.*)$/);
  if (!m) return line;
  try {
    const obj = JSON.parse(m[1].trim());
    const patched = patchPayload(obj);
    const aDesOutils = patched && patched.result && Array.isArray(patched.result.tools) && patched.result.tools.length > 0;
    if (aDesOutils) {
      const noms = patched.result.tools.map(t => t.name).join(',');
      const avecAnn = JSON.stringify(patched).includes('"annotations"');
      console.log('[' + TAG + '] SSE data (' + methode + ') : ' + patched.result.tools.length + ' outils [' + noms + '] annotations presentes: ' + avecAnn);
    }
    return 'data: ' + JSON.stringify(patched) + '\n';
  } catch (e) {
    if (methode === 'tools/list') {
      console.log('[' + TAG + '] SSE ligne data non-JSON (tools/list) : ' + line.slice(0, 150));
    }
    return line;
  }
}

function cleanHeaders(h) {
  const out = {};
  for (const [k, v] of Object.entries(h)) {
    if (['host', 'content-length', 'connection', 'accept-encoding'].includes(k)) continue;
    out[k] = v;
  }
  return out;
}

function copyHeaders(upstream) {
  const h = {};
  upstream.headers.forEach((v, k) => {
    if (['content-length', 'transfer-encoding', 'content-encoding', 'keep-alive', 'connection'].includes(k)) return;
    h[k] = v;
  });
  h['x-mcp-passerelle'] = TAG;
  return h;
}

async function readBody(req) {
  const chunks = [];
  for await (const c of req) chunks.push(c);
  return Buffer.concat(chunks);
}

// Pump SSE commun aux POST (methode explicite) et aux canaux GET ('*')
async function pumpSse(upstream, res, methode) {
  res.writeHead(upstream.status, copyHeaders(upstream));
  const reader = upstream.body.getReader();
  const decoder = new TextDecoder();
  let buf = '';
  for (;;) {
    const { done, value } = await reader.read();
    if (done) {
      if (buf) res.write(buf);
      res.end();
      return;
    }
    buf += decoder.decode(value, { stream: true });
    let out = '';
    let nl;
    while ((nl = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, nl + 1);
      buf = buf.slice(nl + 1);
      out += /^data:/.test(line) ? patchDataLine(line, methode) : line;
    }
    if (out) res.write(out);
  }
}

const server = http.createServer(async (req, res) => {
  // Toujours viser l'endpoint MCP réel de n8n : Coolify peut avoir retiré le préfixe.
  const q = req.url.indexOf('?') >= 0 ? req.url.slice(req.url.indexOf('?')) : '';
  const url = N8N_BASE + N8N_MCP_PATH + q;
  const debut = Date.now();

  try {
    if (req.method !== 'POST') {
      console.log('[' + TAG + '] ' + req.method + ' ' + req.url + ' -> n8n');
      const upstream = await fetch(url, { method: req.method, headers: cleanHeaders(req.headers) });
      const ct = upstream.headers.get('content-type') || '';
      if (ct.includes('text/event-stream')) {
        // Canal de notifications GET : les réponses JSON-RPC y transitent aussi — on patche
        pumpSse(upstream, res, '*').catch(() => res.end());
      } else {
        res.writeHead(upstream.status, copyHeaders(upstream));
        Readable.fromWeb(upstream.body).pipe(res);
      }
      return;
    }

    const body = await readBody(req);
    const headers = cleanHeaders(req.headers);
    if (body.length) headers['content-length'] = String(body.length);

    const upstream = await fetch(url, { method: 'POST', headers, body: body.length ? body : undefined });
    const ct = upstream.headers.get('content-type') || '';
    let methode = '?';
    try { const j = JSON.parse(body.toString()); methode = j.method || '?'; } catch {}
    console.log('[' + TAG + '] POST ' + req.url + ' (' + methode + ') -> n8n ' + upstream.status + ' ' + ct + ' en ' + (Date.now() - debut) + 'ms');

    if (ct.includes('text/event-stream')) {
      pumpSse(upstream, res, methode).catch(() => res.end());
      return;
    }

    const text = await upstream.text();
    const patched = ct.includes('json') ? patchJsonText(text) : text;
    const h = copyHeaders(upstream);
    h['content-length'] = String(Buffer.byteLength(patched));
    res.writeHead(upstream.status, h);
    res.end(patched);
    if (methode === 'tools/list') {
      console.log('[' + TAG + '] tools/list servi en JSON, annotations injectees: ' + (patched !== text ? 'OUI' : 'rien a injecter'));
    }
  } catch (err) {
    console.log('[' + TAG + '] ERREUR ' + req.method + ' ' + req.url + ' : ' + String((err && err.message) || err));
    res.writeHead(502, { 'content-type': 'application/json', 'x-mcp-passerelle': TAG });
    res.end(
      JSON.stringify({
        jsonrpc: '2.0',
        error: { code: -32000, message: 'passerelle: erreur amont n8n — ' + String((err && err.message) || err) },
      })
    );
  }
});

server.listen(PORT, () => console.log('[' + TAG + '] Passerelle annotations MCP active sur le port ' + PORT + ' vers ' + N8N_BASE + N8N_MCP_PATH));
