// Passerelle d'annotations MCP pour MyPsy.Online (v6 : parseur d'evenements SSE complet)
// Reverse-proxy minimal devant le MCP Server Trigger de n8n :
// injecte les annotations MCP (readOnlyHint, openWorldHint, destructiveHint)
// dans les réponses tools/list. Tout le reste transite sans modification.
// v6 : les evenements SSE sont buffers jusqu'a leur ligne vide de fin,
// les lignes data: sont recollees (le JSON peut etre etale sur plusieurs lignes),
// patchees, puis re-emises. Chaque evenement data est journalise (parse OK ou non).
const http = require('http');
const { Readable } = require('stream');

const N8N_BASE = (process.env.N8N_BASE || 'http://n8n:5678').replace(/\/+$/, '');
const N8N_MCP_PATH = (process.env.N8N_MCP_PATH || '/mcp/5fc0c7b0-1f9b-4743-abd0-971ca7e79348').replace(/\/+$/, '');
const PORT = parseInt(process.env.PORT || '3000', 10);

const ANNOTATIONS = {
  lister_praticiens: { readOnlyHint: true, openWorldHint: false, destructiveHint: false, idempotentHint: true },
  chercher_creneaux: { readOnlyHint: true, openWorldHint: false, destructiveHint: false, idempotentHint: true },
};

const TAG = 'v6';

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

// Traite un evenement SSE complet (ses lignes, chacune terminee par \n, sans la ligne vide finale).
// Retourne le texte a emettre, se terminant par la ligne vide de fin d'evenement.
function traiteEvenement(block, methode) {
  const lignes = block.split('\n');
  const dataLines = [];
  const autres = [];
  for (const l of lignes) {
    if (l.length === 0) continue;
    if (/^data:/.test(l)) dataLines.push(l); else autres.push(l);
  }
  if (dataLines.length === 0) return block + '\n'; // ping/commentaire : tel quel
  const brut = dataLines.map(l => l.replace(/^data:\s?/, '')).join('\n');
  try {
    const obj = JSON.parse(brut);
    const patched = patchPayload(obj);
    const aDesOutils = patched && patched.result && Array.isArray(patched.result.tools) && patched.result.tools.length > 0;
    if (aDesOutils) {
      const noms = patched.result.tools.map(t => t.name).join(',');
      const avecAnn = JSON.stringify(patched).includes('"annotations"');
      console.log('[' + TAG + '] EVENEMENT SSE (' + methode + ') : ' + patched.result.tools.length + ' outils [' + noms + '] annotations presentes: ' + avecAnn);
    } else {
      const extrait = brut.length > 60 ? brut.slice(0, 60) + '...' : brut;
      console.log('[' + TAG + '] evenement SSE (' + methode + ') sans outils : ' + extrait);
    }
    let out = '';
    for (const l of autres) out += l + '\n';
    out += 'data: ' + JSON.stringify(patched) + '\n\n';
    return out;
  } catch (e) {
    console.log('[' + TAG + '] SSE data non-JSON (' + methode + ') : ' + brut.slice(0, 100));
    return block + '\n';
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

// Pump SSE : bufferise jusqu'au separateur d'evenement (ligne vide), traite, emet.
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
    let sep;
    while ((sep = buf.indexOf('\n\n')) >= 0) {
      const block = buf.slice(0, sep + 1);
      buf = buf.slice(sep + 2);
      out += traiteEvenement(block, methode);
    }
    if (out) res.write(out);
  }
}

const server = http.createServer(async (req, res) => {
  const q = req.url.indexOf('?') >= 0 ? req.url.slice(req.url.indexOf('?')) : '';
  const url = N8N_BASE + N8N_MCP_PATH + q;
  const debut = Date.now();

  try {
    if (req.method !== 'POST') {
      console.log('[' + TAG + '] ' + req.method + ' ' + req.url + ' -> n8n');
      const upstream = await fetch(url, { method: req.method, headers: cleanHeaders(req.headers) });
      const ct = upstream.headers.get('content-type') || '';
      if (ct.includes('text/event-stream')) {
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
