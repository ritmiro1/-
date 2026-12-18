// SILUET 0.33: Cloudflare Worker + a SQLite-backed Durable Object.
// No Node server, no dependencies at runtime. Game remains on GitHub Pages.
import {DurableObject} from 'cloudflare:workers';
const VERSION='0.33.0',MAX_BODY=262144,TTL=60000;
const encoder=new TextEncoder();
const hostOnly=new Set(['room','welcome','denied','start','sync','finish','closed']);
const types=new Set([...hostOnly,'join','leave','ready','profile','state']);
const volatile=new Set(['room','sync','profile','state']);
class APIError extends Error{constructor(status,message){super(message);this.status=status;}}
const fail=(status,message)=>{throw new APIError(status,message);};
const secret=(bytes=32)=>Array.from(crypto.getRandomValues(new Uint8Array(bytes)),b=>b.toString(16).padStart(2,'0')).join('');
const json=(data,status=200)=>new Response(JSON.stringify(data),{status,headers:{'Content-Type':'application/json; charset=utf-8','Cache-Control':'no-store','Referrer-Policy':'no-referrer','X-Content-Type-Options':'nosniff'}});
function permitted(req,env){const origin=req.headers.get('Origin');if(!origin)return true;return origin===new URL(req.url).origin||(env.CLIENT_ORIGINS||'https://ritmiro1.github.io').split(',').map(s=>s.trim()).includes(origin);}
function cors(req,res){const origin=req.headers.get('Origin');const headers=new Headers(res.headers);if(origin){headers.set('Access-Control-Allow-Origin',origin);headers.set('Vary','Origin');}return new Response(res.body,{status:res.status,statusText:res.statusText,headers});}
async function body(req){if(!(req.headers.get('Content-Type')||'').startsWith('application/json'))fail(415,'Нужен JSON');if(Number(req.headers.get('Content-Length'))>MAX_BODY)fail(413,'Слишком большой запрос');const reader=req.body?.getReader();let size=0;const chunks=[];if(reader){while(true){const r=await reader.read();if(r.done)break;size+=r.value.byteLength;if(size>MAX_BODY){await reader.cancel();fail(413,'Слишком большой запрос');}chunks.push(r.value);}}const data=new Uint8Array(size);let offset=0;for(const c of chunks){data.set(c,offset);offset+=c.length;}try{const j=JSON.parse(new TextDecoder().decode(data));if(!j||Array.isArray(j)||typeof j!=='object')throw Error();return j;}catch{fail(400,'Некорректный JSON');}}
function equalSecret(value,key){if(typeof value!=='string'||value.length!==key.length)return false;let n=0;for(let i=0;i<key.length;i++)n|=value.charCodeAt(i)^key.charCodeAt(i);return n===0;}
export default{
 async fetch(req,env){
  if(!permitted(req,env))return json({error:'Этот сайт не разрешён сервером лобби'},403);
  const url=new URL(req.url),path=url.pathname;
  if(req.method==='OPTIONS'){
   const method=req.headers.get('Access-Control-Request-Method'),headers=(req.headers.get('Access-Control-Request-Headers')||'').toLowerCase().split(',').map(s=>s.trim()).filter(Boolean);
   if(!path.startsWith('/api/')||!['GET','POST'].includes(method)||headers.some(s=>!['authorization','content-type'].includes(s)))return cors(req,json({error:'Недопустимый CORS-запрос'},403));
   return cors(req,new Response(null,{status:204,headers:{'Access-Control-Allow-Methods':'GET, POST','Access-Control-Allow-Headers':'Authorization, Content-Type','Access-Control-Max-Age':'600'}}));
  }
  if(path==='/'||path==='/healthz'||path==='/api/info'){
   const configured=!!env.LOBBY;
   const result=path==='/api/info'?{protocol:'siluet-lan-1',mode:'hosted',transport:'websocket',version:VERSION,configured,addresses:[]}: {service:'SILUET online',version:VERSION,configured,ok:configured};
   if(path==='/api/info'&&!configured)return cors(req,json({error:'Не настроен Durable Object LOBBY. Нужен деплой всего проекта с wrangler.jsonc.'},503));
   return cors(req,json(result,configured?200:503));
  }
  if(!path.startsWith('/api/'))return cors(req,json({error:'Не найдено'},404));
  if(!env.LOBBY)return cors(req,json({error:'Нет привязки Durable Object LOBBY'},503));
  try{const stub=env.LOBBY.get(env.LOBBY.idFromName('siluet-lobbies-v1'));const response=await stub.fetch(req);return response.status===101?response:cors(req,response);}catch(e){console.error('Lobby request failed',e.message);return cors(req,json({error:'Сервер лобби временно недоступен. Попробуй снова.'},503));}
 }
};
export class LobbyService extends DurableObject{
 constructor(ctx,env){
  super(ctx,env);this.sessions=new Map();this.rooms=new Map();this.ips=new Map();this.dirty=false;
  ctx.blockConcurrencyWhile(async()=>{
   const saved=await ctx.storage.get('metadata');
   if(saved){for(const [t,s]of saved.sessions)this.sessions.set(t,{...s,events:[],bytes:0,poll:null,rate:[],socket:null});for(const [code,r]of saved.rooms)this.rooms.set(code,{...r,members:new Set(r.members)});}
   for(const ws of ctx.getWebSockets()){const a=ws.deserializeAttachment();const s=a?.token&&this.sessions.get(a.token);if(s){s.socket=ws;s.seen=Date.now();}else{try{ws.close(1008,'Session expired');}catch{}}}
   this.reap();
  });
 }
 async save(){if(!this.dirty)return;this.dirty=false;const sessions=[...this.sessions].map(([t,s])=>[t,{id:s.id,room:s.room,seen:s.seen,loadingUntil:s.loadingUntil}]);const rooms=[...this.rooms].map(([c,r])=>[c,{...r,members:[...r.members]}]);await this.ctx.storage.put('metadata',{sessions,rooms});if(this.sessions.size&&await this.ctx.storage.getAlarm()===null)await this.ctx.storage.setAlarm(Date.now()+30000);}
 reap(){const n=Date.now();for(const ws of this.ctx.getWebSockets()){const a=ws.deserializeAttachment();if(!a?.token&&n-(a?.created||0)>30000){try{ws.close(1008,'Authentication timeout');}catch{}}}for(const[t,s]of this.sessions)if(n-s.seen>TTL&&n>s.loadingUntil){this.detach(t);this.sessions.delete(t);this.dirty=true;}for(const[ip,r]of this.ips)if(n-r.at>120000)this.ips.delete(ip);}
 async alarm(){this.reap();await this.save();if(this.sessions.size)await this.ctx.storage.setAlarm(Date.now()+30000);}
 rate(ip){const n=Date.now();let r=this.ips.get(ip);if(!r||n-r.at>60000){if(this.ips.size>2048)this.ips.clear();r={at:n,count:0,sessions:0};this.ips.set(ip,r);}if(++r.count>10000)fail(429,'Слишком много запросов');return r;}
 sessionRate(s){const n=Date.now();s.rate=s.rate.filter(t=>n-t<1000);if(s.rate.length>=60)fail(429,'Слишком много сообщений');s.rate.push(n);}
 getSession(req){const token=(req.headers.get('Authorization')||'').replace(/^Bearer /,'');return this.authenticate(token);}
 authenticate(token){const s=this.sessions.get(token);if(!s)fail(401,'Соединение истекло. Открой список лобби заново.');s.seen=Date.now();return[token,s];}
 roomOf(s){const r=this.rooms.get(s.room);if(!r)fail(409,'Лобби больше не существует');return r;}
 flush(s){if(!s.poll||!s.events.length)return;const p=s.poll;s.poll=null;clearTimeout(p.timer);const events=s.events.splice(0,64);s.bytes=s.events.reduce((n,e)=>n+e.bytes,0);p.resolve(json({events:events.map(e=>e.msg)}));}
 push(token,msg){const s=this.sessions.get(token);if(!s)return;if(s.socket){try{s.socket.send(JSON.stringify({events:[msg]}));return;}catch{this.closeSocket(s);}}
  const bytes=encoder.encode(JSON.stringify(msg)).length;if(volatile.has(msg.type)){const i=s.events.findIndex(e=>e.msg.type===msg.type&&e.msg.from===msg.from&&e.msg.to===msg.to);if(i>=0){s.bytes-=s.events[i].bytes;s.events.splice(i,1);}}s.events.push({msg,bytes});s.bytes+=bytes;
  if(s.events.length>128||s.bytes>524288){s.events=[];s.bytes=0;this.detach(token);return;}this.flush(s);
 }
 broadcast(r,msg,except){for(const t of [...r.members])if(t!==except)this.push(t,msg);}
 closeSocket(s){if(!s.socket)return;const ws=s.socket;s.socket=null;try{ws.serializeAttachment({retired:true});ws.close(1000,'Left lobby');}catch{}}
 detach(token){const s=this.sessions.get(token);if(!s)return;const r=this.rooms.get(s.room);s.room=null;s.loadingUntil=0;this.closeSocket(s);this.dirty=true;
  if(r){if(r.owner===token){this.rooms.delete(r.code);for(const t of r.members){const other=this.sessions.get(t);if(other)other.room=null;}this.broadcast(r,{type:'closed',from:s.id,at:Date.now()},token);}else{r.members.delete(token);this.broadcast(r,{type:'leave',from:s.id,at:Date.now()},token);}}
  if(s.poll){clearTimeout(s.poll.timer);s.poll.resolve(json({events:[{type:'transport-left'}]}));s.poll=null;}
 }
 send(token,s,msg){const r=this.roomOf(s);if(!msg||Array.isArray(msg)||typeof msg!=='object'||!types.has(msg.type))fail(400,'Неизвестное сообщение');this.sessionRate(s);const kind=msg.type;
  if(hostOnly.has(kind)&&r.owner!==token)fail(403,'Сообщение разрешено только ведущему');
  if((kind==='room'||kind==='start')&&(!msg.room||Array.isArray(msg.room)||typeof msg.room!=='object'))fail(400,'Неверные параметры лобби');if(kind==='join'&&typeof msg.name!=='string')fail(400,'Неверное имя');
  if(kind==='start'){for(const t of r.members){const m=this.sessions.get(t);if(m)m.loadingUntil=Date.now()+240000;}this.dirty=true;}else if(kind==='state'||kind==='sync')s.loadingUntil=0;
  msg.from=s.id;msg.at=Date.now();
  if(kind==='room'||kind==='start'){delete msg.room.invite;msg.room.private=r.private;const chapter=msg.room.chapter===2?2:1,difficulty=['easy','normal','hard','extreme'].includes(msg.room.difficulty)?msg.room.difficulty:r.difficulty,playing=!!msg.room.run;if(chapter!==r.chapter||difficulty!==r.difficulty||playing!==r.playing)this.dirty=true;Object.assign(r,{chapter,difficulty,playing});}
  if(kind==='denied'&&msg.to){const t=[...r.members].find(t=>this.sessions.get(t)?.id===msg.to);if(t){this.push(t,msg);this.detach(t);}}else this.broadcast(r,msg,token);
 }
 async fetch(req){let response;try{
  this.reap();if(!permitted(req,this.env))fail(403,'Этот сайт не разрешён');const path=new URL(req.url).pathname;
  if(path==='/api/socket'){
   if(req.headers.get('Upgrade')?.toLowerCase()!=='websocket')fail(426,'Нужен WebSocket');
   // Keep bearer tokens out of URL/access logs. Authenticate with first frame.
   this.rate(req.headers.get('CF-Connecting-IP')||'local');if(this.ctx.getWebSockets().length>=160)fail(503,'Слишком много соединений');
   const pair=new WebSocketPair(),[client,ws]=Object.values(pair);this.ctx.acceptWebSocket(ws);ws.serializeAttachment({created:Date.now()});response=new Response(null,{status:101,webSocket:client});
  }else if(req.method==='POST'){
   const data=await body(req),ipRate=this.rate(req.headers.get('CF-Connecting-IP')||'local');
   if(path==='/api/session'){
    if(this.sessions.size>=128||++ipRate.sessions>60)fail(503,'Сервер занят. Попробуй позже.');const token=secret(),id=secret(16);this.sessions.set(token,{id,room:null,seen:Date.now(),loadingUntil:0,events:[],bytes:0,poll:null,rate:[],socket:null});this.dirty=true;response=json({token,id});
   }else{const[token,s]=this.getSession(req);
    if(path==='/api/send'){this.send(token,s,data.message);response=json({ok:true});}
    else{this.sessionRate(s);
     if(path==='/api/leave'){this.detach(token);response=json({ok:true});}
     else if(path==='/api/create'){
      if(this.rooms.size>=32)fail(503,'Достигнут предел лобби');this.detach(token);s.events=[];s.bytes=0;let code;do{code=secret(3).toUpperCase();}while(this.rooms.has(code));const r={code,owner:token,members:new Set([token]),invite:secret(24),private:!!data.private,name:String(data.name||'Игрок').slice(0,24),chapter:1,difficulty:'normal',playing:false};this.rooms.set(code,r);s.room=code;this.dirty=true;response=json({code,invite:r.invite,private:r.private});
     }else if(path==='/api/join'){
      const r=this.rooms.get(String(data.code||'').toUpperCase());if(!r||(r.private&&!equalSecret(data.invite,r.invite)))fail(403,'Лобби недоступно. Для закрытого лобби нужна ссылка-приглашение.');if(r.members.size>=4&&!r.members.has(token))fail(409,'В лобби уже четыре игрока');if(s.room!==r.code)this.detach(token);r.members.add(token);s.room=r.code;s.loadingUntil=r.playing?Date.now()+240000:0;s.events=[];s.bytes=0;this.dirty=true;response=json({code:r.code,private:r.private});
     }else if(path==='/api/privacy'){const r=this.roomOf(s);if(r.owner!==token)fail(403,'Только ведущий меняет доступ');r.private=!!data.private;this.dirty=true;response=json({private:r.private,invite:r.invite});}
     else fail(404,'Не найдено');
    }
   }
  }else if(req.method==='GET'){
   const[token,s]=this.getSession(req);this.rate(req.headers.get('CF-Connecting-IP')||'local');
   if(path==='/api/rooms')response=json({rooms:[...this.rooms.values()].filter(r=>!r.private).map(r=>({code:r.code,name:r.name,count:r.members.size,chapter:r.chapter,difficulty:r.difficulty,playing:r.playing}))});
   else if(path==='/api/events'){
    if(s.socket)fail(409,'WebSocket уже открыт');if(s.poll)fail(409,'Канал уже открыт');
    // Compatibility fallback; upgraded frontend uses a hibernating WebSocket.
    response=new Promise(resolve=>{const poll={resolve,timer:null};s.poll=poll;poll.timer=setTimeout(()=>{if(s.poll===poll){s.poll=null;s.seen=Date.now();resolve(json({events:[]}));}},18000);req.signal.addEventListener('abort',()=>{if(s.poll===poll){clearTimeout(poll.timer);s.poll=null;resolve(json({events:[]}));}},{once:true});this.flush(s);});
   }else fail(404,'Не найдено');
  }else fail(405,'Метод не поддерживается');
 }catch(e){if(!(e instanceof APIError))console.error(e);response=json({error:e instanceof APIError?e.message:'Ошибка сервера'},e.status||500);}
 await this.save();return response;
 }
 async webSocketMessage(ws,data){try{
  if(typeof data!=='string'||encoder.encode(data).length>MAX_BODY)fail(413,'Слишком большой пакет');const packet=JSON.parse(data),a=ws.deserializeAttachment();
  if(!a?.token){if(packet.type!=='auth'||typeof packet.token!=='string')fail(401,'Нужна авторизация');const[token,s]=this.authenticate(packet.token);if(!s.room)fail(409,'Сначала войди в лобби');if(s.socket&&s.socket!==ws)fail(409,'Канал уже открыт');s.socket=ws;ws.serializeAttachment({token});ws.send(JSON.stringify({type:'connected'}));if(s.events.length){const events=s.events.splice(0).map(e=>e.msg);s.bytes=0;ws.send(JSON.stringify({events}));}return;}
  const[token,s]=this.authenticate(a.token);if(s.socket!==ws)fail(401,'Канал истёк');if(packet.type==='ping'){this.sessionRate(s);ws.send(JSON.stringify({type:'pong'}));return;}if(packet.type!=='send')fail(400,'Неизвестная команда');this.send(token,s,packet.message);await this.save();
 }catch(e){try{ws.send(JSON.stringify({type:'error',status:e.status||400,error:e instanceof APIError?e.message:'Некорректный пакет'}));if([401,413].includes(e.status)){ws.close(1008,'Protocol error');}}catch{}}
 }
 async webSocketClose(ws){const a=ws.deserializeAttachment();if(a?.token){const s=this.sessions.get(a.token);if(s?.socket===ws){s.socket=null;this.detach(a.token);await this.save();}}}
 async webSocketError(ws){await this.webSocketClose(ws);}
}
