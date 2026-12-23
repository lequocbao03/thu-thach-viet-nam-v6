import { createServer } from 'node:http';
import { mkdirSync } from 'node:fs';
import { resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import worker from './game.mjs';

const port = Number(process.env.PORT || 10000);
const dir = resolve(process.env.DATA_DIR || './data');
mkdirSync(dir, { recursive: true });
const sqlite = new DatabaseSync(resolve(dir, 'rooms.sqlite'));
sqlite.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000; CREATE TABLE IF NOT EXISTS rooms (code TEXT PRIMARY KEY, version INTEGER NOT NULL DEFAULT 0, state TEXT NOT NULL, updated_at INTEGER NOT NULL);");
// A small compatibility interface for the portable game engine.
const DB = {
  prepare(sql) {
    const stmt = sqlite.prepare(sql);
    return {
      bind(...args) {
        return {
          async first() { return stmt.get(...args) || null; },
          async run() { const result = stmt.run(...args); return { meta: { changes: Number(result.changes) } }; }
        };
      }
    };
  }
};

// Bounded local photo cache, keeps repeated requests from 50 players inexpensive.
const entries = new Map();
let cacheBytes = 0;
const MAX_BYTES = 48 * 1024 * 1024, MAX_ENTRY = 5 * 1024 * 1024, MAX_AGE = 24*60*60*1000;
function evict(key) { const e = entries.get(key); if(e){cacheBytes -= e.bytes.byteLength;entries.delete(key);} }
globalThis.caches = {
  default: {
    async match(request) {
      const key = request.url, e = entries.get(key);
      if (!e) return undefined;
      if (Date.now() > e.expiry) { evict(key); return undefined; }
      entries.delete(key); entries.set(key, e);
      return new Response(e.bytes, { status: e.status, headers: e.headers });
    },
    async put(request, response) {
      const declared = Number(response.headers.get('content-length') || 0);
      if (declared > MAX_ENTRY) { await response.body?.cancel().catch(()=>{}); return; }
      const reader=response.body?.getReader();if(!reader)return;
      const chunks=[];let bytes=0;
      try {
        while(true){const {done,value}=await reader.read();if(done)break;bytes+=value.byteLength;if(bytes>MAX_ENTRY){await reader.cancel();return;}chunks.push(value);}
      } catch { return; }
      const data=Buffer.concat(chunks);
      const key=request.url;evict(key);
      while(cacheBytes+data.byteLength>MAX_BYTES&&entries.size)evict(entries.keys().next().value);
      entries.set(key,{bytes:data,status:response.status,headers:[...response.headers.entries()],expiry:Date.now()+MAX_AGE});
      cacheBytes+=data.byteLength;
    }
  }
};

const MAX_BODY = 64 * 1024;
const server = createServer(async (req, res) => {
  if (!req.url) { res.writeHead(400); return res.end('Bad request'); }
  const path = new URL(req.url, 'http://localhost').pathname;
  if(path==='/healthz'){res.writeHead(200,{'content-type':'text/plain; charset=utf-8'});return res.end('ok');}
  try {
    const chunks=[];let size=0;
    for await(const chunk of req){size+=chunk.length;if(size>MAX_BODY){res.writeHead(413,{'content-type':'application/json'});return res.end(JSON.stringify({error:'Dữ liệu quá lớn.'}));}chunks.push(chunk);}
    const origin='http://localhost';
    const headers = new Headers();
    for (const [k,v] of Object.entries(req.headers)) if (v!=null) headers.set(k,Array.isArray(v)?v.join(', '):v);
    const method=req.method||'GET';
    const init={method,headers};
    if(method!=='GET'&&method!=='HEAD')init.body=Buffer.concat(chunks);
    const request=new Request(new URL(req.url,origin),init);
    const response=await worker.fetch(request,{DB},{});
    const resultHeaders={};
    response.headers.forEach((v,k)=>{resultHeaders[k]=v;});
    res.writeHead(response.status,resultHeaders);
    if(method==='HEAD'||!response.body){res.end();return;}
    const reader=response.body.getReader();
    try{while(true){const {done,value}=await reader.read();if(done)break;if(!res.write(Buffer.from(value)))await new Promise(resolve=>res.once('drain',resolve));}res.end();}
    finally{try{await reader.cancel();}catch{}}
  } catch(error) {
    console.error('Request error:',error);
    if(!res.headersSent)res.writeHead(500,{'content-type':'application/json; charset=utf-8'});
    res.end(JSON.stringify({error:'Máy chủ gặp sự cố. Vui lòng thử lại.'}));
  }
});
server.listen(port,'0.0.0.0',()=>console.log('Thử thách Việt Nam - listening on port '+port));
const shutdown=()=>server.close(()=>{sqlite.close();process.exit(0);});
process.on('SIGTERM',shutdown);process.on('SIGINT',shutdown);
