// SILUET 0.32 — hosted lobby service. Node.js 20+, no dependencies.
import http from 'node:http';
import fs from 'node:fs/promises';
import {createHash,randomBytes,timingSafeEqual} from 'node:crypto';
import {gzip} from 'node:zlib';
import {promisify} from 'node:util';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const root=path.dirname(fileURLToPath(import.meta.url));
const port=Number(process.env.PORT||8765),publicOrigin=process.env.PUBLIC_ORIGIN?new URL(process.env.PUBLIC_ORIGIN).origin:null;
const clientOrigins=new Set((process.env.CLIENT_ORIGINS||'').split(',').map(x=>x.trim()).filter(Boolean).map(x=>new URL(x).origin));
const allowedHosts=new Set((process.env.ALLOWED_HOSTS||'').split(',').map(x=>x.trim()).filter(Boolean));if(publicOrigin)allowedHosts.add(new URL(publicOrigin).host);
const sessions=new Map(),rooms=new Map(),ipRates=new Map();
const maxSessions=256,maxRooms=64,maxBody=262144,ttl=60000;
const hostOnly=new Set(['room','welcome','denied','start','sync','finish','closed']);
const types=new Set([...hostOnly,'join','leave','ready','profile','state']);
const volatile=new Set(['profile','state','sync','room']);
const now=()=>performance.now();
class APIError extends Error{constructor(status,message){super(message);this.status=status;}}
const fail=(status,message)=>{throw new APIError(status,message);};
function json(res,data,status=200){if(res.destroyed||res.writableEnded)return;const text=JSON.stringify(data);res.writeHead(status,{'Content-Type':'application/json; charset=utf-8','Content-Length':Buffer.byteLength(text),'Cache-Control':'no-store','X-Content-Type-Options':'nosniff','Referrer-Policy':'no-referrer'});res.end(text);}
function cleanupPoll(s){if(!s.poll)return;clearTimeout(s.poll.timer);const p=s.poll;s.poll=null;return p;}
function drain(s){if(!s.poll||!s.events.length)return;const p=cleanupPoll(s),events=s.events.splice(0,64);s.bytes=s.events.reduce((a,e)=>a+e.bytes,0);json(p.res,{events:events.map(e=>e.msg)});}
function push(token,msg){const s=sessions.get(token);if(!s)return;const bytes=Buffer.byteLength(JSON.stringify(msg));if(volatile.has(msg.type)){const i=s.events.findIndex(e=>e.msg.type===msg.type&&e.msg.from===msg.from&&e.msg.to===msg.to);if(i>=0){s.bytes-=s.events[i].bytes;s.events.splice(i,1);}}s.events.push({msg,bytes});s.bytes+=bytes;if(s.events.length>128||s.bytes>512*1024){detach(token);s.events=[];s.bytes=0;return;}drain(s);}
function broadcast(r,msg,except){for(const t of [...r.members])if(t!==except)push(t,msg);}
function detach(token){const s=sessions.get(token);if(!s)return;const r=rooms.get(s.room);s.room=null;s.loadingUntil=0;if(r){if(r.owner===token){rooms.delete(r.code);for(const t of r.members){const other=sessions.get(t);if(other)other.room=null;}broadcast(r,{type:'closed',from:s.id,at:Date.now()},token);}else{r.members.delete(token);broadcast(r,{type:'leave',from:s.id,at:Date.now()},token);}}const p=cleanupPoll(s);if(p)json(p.res,{events:[{type:'transport-left'}]});}
function getSession(req){const token=(req.headers.authorization||'').replace(/^Bearer /,''),s=sessions.get(token);if(!s)fail(401,'Соединение истекло. Открой список лобби заново.');s.seen=now();return[token,s];}
function roomOf(s){const r=rooms.get(s.room);if(!r)fail(409,'Лобби больше не существует');return r;}
function rate(req){const ip=req.socket.remoteAddress||'unknown',n=now();let r=ipRates.get(ip);if(!r||n-r.at>60000){r={at:n,count:0,sessions:0};ipRates.set(ip,r);}if(++r.count>30000)fail(429,'Слишком много запросов. Подожди немного.');return r;}
function guard(req){const host=req.headers.host||'';if(!host||/[\s/@\\]/.test(host))fail(400,'Неверный адрес');if(allowedHosts.size&&!allowedHosts.has(host))fail(403,'Недопустимый адрес сервера');const origin=req.headers.origin;if(origin){let u;try{u=new URL(origin);}catch{fail(403,'Запрос с другого сайта запрещён');}if(!clientOrigins.has(u.origin)&&(publicOrigin?u.origin!==publicOrigin:u.host!==host))fail(403,'Запрос с другого сайта запрещён');}}
async function body(req){if(!(req.headers['content-type']||'').startsWith('application/json'))fail(415,'Нужен JSON');const declared=Number(req.headers['content-length']||0);if(declared>maxBody)fail(413,'Слишком большой запрос');let bytes=0;const chunks=[];for await(const chunk of req){bytes+=chunk.length;if(bytes>maxBody)fail(413,'Слишком большой запрос');chunks.push(chunk);}try{const j=JSON.parse(Buffer.concat(chunks).toString('utf8'));if(!j||Array.isArray(j)||typeof j!=='object')throw Error();return j;}catch{fail(400,'Некорректный JSON');}}
function validSecret(value,secret){const a=Buffer.from(String(value||'')),b=Buffer.from(secret);return a.length===b.length&&timingSafeEqual(a,b);}
function roomMetadata(r){return{code:r.code,name:r.name,count:r.members.size,chapter:r.chapter,difficulty:r.difficulty,playing:r.playing};}
function sessionRate(s){const n=now();s.rate=s.rate.filter(t=>n-t<1000);if(s.rate.length>=80)fail(429,'Слишком много сообщений');s.rate.push(n);}

let html,compressed,etag;
try{html=await fs.readFile(path.join(root,'SILUET.html'));compressed=await promisify(gzip)(html,{level:6});etag='"'+createHash('sha256').update(html).digest('hex')+'"';}catch(e){if(e.code!=='ENOENT')throw e;html=null;console.log('API-only mode: game HTML is hosted separately.');}
const server=http.createServer(async(req,res)=>{
 try{
  const parsed=new URL(req.url,'http://localhost'),p=parsed.pathname;
  if(req.method==='GET'&&p==='/healthz'){json(res,{ok:true,version:'0.32.0'});return;}guard(req);
  if(p.startsWith('/api/')&&req.headers.origin){res.setHeader('Access-Control-Allow-Origin',req.headers.origin);res.setHeader('Vary','Origin');}
  if(req.method==='OPTIONS'&&p.startsWith('/api/')){const method=req.headers['access-control-request-method'];const headers=(req.headers['access-control-request-headers']||'').toLowerCase().split(',').map(x=>x.trim()).filter(Boolean);if(!['GET','POST'].includes(method)||headers.some(h=>!['authorization','content-type'].includes(h)))fail(403,'Недопустимый CORS-запрос');res.writeHead(204,{'Access-Control-Allow-Methods':'GET, POST','Access-Control-Allow-Headers':'Authorization, Content-Type','Access-Control-Max-Age':'600'});res.end();return;}
  if((req.method==='GET'||req.method==='HEAD')&&['/','/SILUET.html','/index.html'].includes(p)){
   if(!html){json(res,{service:'SILUET online',version:'0.32.0',game:'Open the game on its static website.'});return;}
   const zipped=/\bgzip\b/.test(req.headers['accept-encoding']||''),data=zipped?compressed:html;
   const headers={'Content-Type':'text/html; charset=utf-8','Content-Length':data.length,'Cache-Control':'no-cache','ETag':etag,'Vary':'Accept-Encoding','Referrer-Policy':'no-referrer','X-Content-Type-Options':'nosniff',...(zipped?{'Content-Encoding':'gzip'}:{})};
   if(req.headers['if-none-match']===etag){delete headers['Content-Length'];res.writeHead(304,headers);res.end();return;}res.writeHead(200,headers);res.end(req.method==='HEAD'?undefined:data);return;
  }
  if(req.method==='GET'&&p==='/favicon.ico'){res.writeHead(204);res.end();return;}
  if(req.method==='GET'&&p==='/api/info'){json(res,{protocol:'siluet-lan-1',mode:'hosted',addresses:[],port});return;}
  if(!p.startsWith('/api/'))fail(404,'Не найдено');
  const ipRate=rate(req);
  if(req.method==='POST'){
   const data=await body(req);
   if(p==='/api/session'){
    if(sessions.size>=maxSessions||++ipRate.sessions>60)fail(503,'Сервер занят. Попробуй позже.');
    const token=randomBytes(32).toString('base64url'),id=randomBytes(16).toString('hex');sessions.set(token,{id,room:null,seen:now(),loadingUntil:0,events:[],bytes:0,poll:null,rate:[]});json(res,{token,id});return;
   }
   const[token,s]=getSession(req);sessionRate(s);
   if(p==='/api/leave'){detach(token);json(res,{ok:true});return;}
   if(p==='/api/create'){
    if(rooms.size>=maxRooms)fail(503,'Достигнут предел лобби');detach(token);s.events=[];s.bytes=0;
    let code;do{code=randomBytes(3).toString('hex').toUpperCase();}while(rooms.has(code));
    const r={code,owner:token,members:new Set([token]),invite:randomBytes(24).toString('base64url'),private:!!data.private,name:String(data.name||'Игрок').slice(0,24),chapter:1,difficulty:'normal',playing:false};rooms.set(code,r);s.room=code;json(res,{code,invite:r.invite,private:r.private});return;
   }
   if(p==='/api/join'){
    const r=rooms.get(String(data.code||'').toUpperCase());if(!r||(r.private&&!validSecret(data.invite,r.invite)))fail(403,'Лобби недоступно. Для закрытого лобби нужна ссылка-приглашение.');
    if(r.members.size>=4&&!r.members.has(token))fail(409,'В лобби уже четыре игрока');if(s.room!==r.code)detach(token);r.members.add(token);s.room=r.code;s.loadingUntil=r.playing?now()+240000:0;s.events=[];s.bytes=0;json(res,{code:r.code,private:r.private});return;
   }
   const r=roomOf(s);
   if(p==='/api/privacy'){if(r.owner!==token)fail(403,'Только ведущий меняет доступ');r.private=!!data.private;json(res,{private:r.private,invite:r.invite});return;}
   if(p!=='/api/send')fail(404,'Не найдено');const msg=data.message;
   if(!msg||Array.isArray(msg)||typeof msg!=='object'||!types.has(msg.type))fail(400,'Неизвестное сообщение');const kind=msg.type;
   if(hostOnly.has(kind)&&r.owner!==token)fail(403,'Сообщение разрешено только ведущему');
   if((kind==='room'||kind==='start')&&(!msg.room||Array.isArray(msg.room)||typeof msg.room!=='object'))fail(400,'Неверные параметры лобби');
   if(kind==='join'&&typeof msg.name!=='string')fail(400,'Неверное имя');
   if(kind==='start')for(const t of r.members){const m=sessions.get(t);if(m)m.loadingUntil=now()+240000;}
   else if(kind==='state'||kind==='sync')s.loadingUntil=0;
   msg.from=s.id;msg.at=Date.now();
   if(kind==='room'||kind==='start'){delete msg.room.invite;msg.room.private=r.private;r.chapter=msg.room.chapter===2?2:1;if(['easy','normal','hard','extreme'].includes(msg.room.difficulty))r.difficulty=msg.room.difficulty;r.playing=!!msg.room.run;}
   if(kind==='denied'&&msg.to){const target=[...r.members].find(t=>sessions.get(t)?.id===msg.to);if(target){push(target,msg);detach(target);}}
   else broadcast(r,msg,token);json(res,{ok:true});return;
  }
  if(req.method!=='GET')fail(405,'Метод не поддерживается');const[token,s]=getSession(req);
  if(p==='/api/rooms'){json(res,{rooms:[...rooms.values()].filter(r=>!r.private).map(roomMetadata)});return;}
  if(p!=='/api/events')fail(404,'Не найдено');if(s.poll)fail(409,'Канал уже открыт');
  const poll={res,timer:null};s.poll=poll;poll.timer=setTimeout(()=>{if(s.poll===poll){cleanupPoll(s);s.seen=now();json(res,{events:[]});}},18000);
  res.once('close',()=>{if(s.poll===poll)cleanupPoll(s);});drain(s);
 }catch(e){if(!res.headersSent)json(res,{error:e instanceof APIError?e.message:'Внутренняя ошибка сервера'},e.status||500);else res.end();if(!(e instanceof APIError))console.error('Request failed:',e.message);}
});
server.requestTimeout=30000;server.headersTimeout=15000;server.keepAliveTimeout=25000;server.maxHeadersCount=40;server.maxConnections=512;
const reaper=setInterval(()=>{const n=now();for(const[t,s]of sessions)if(n-s.seen>ttl&&n>s.loadingUntil){detach(t);sessions.delete(t);}for(const[ip,r]of ipRates)if(n-r.at>120000)ipRates.delete(ip);},3000);reaper.unref();
server.listen(port,'0.0.0.0',()=>console.log(`SILUET 0.32 listening on 0.0.0.0:${server.address().port}; HTML ${html?.length||0} bytes, gzip ${compressed?.length||0} bytes`));
function shutdown(){clearInterval(reaper);for(const[t,s]of sessions)detach(t);server.close(()=>process.exit(0));setTimeout(()=>process.exit(0),5000).unref();}
process.on('SIGTERM',shutdown);process.on('SIGINT',shutdown);
