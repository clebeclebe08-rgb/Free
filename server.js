/**
 * ARENA ZERO — servidor para o Render (sem dependências)
 * ---------------------------------------------------------------------------
 * Faz duas coisas na mesma porta:
 *   1) serve o jogo (public/index.html) em  https://SEU-APP.onrender.com
 *   2) é o servidor de salas em tempo real (WebSocket) usado pelo modo Online
 *
 * Funciona como um "retransmissor" de salas: cada sala (mapa + código) reúne
 * até MAX_PLAYERS jogadores; o servidor repassa a presença (posição, rotação,
 * animação) e os eventos de tiro, acerto e empurrão entre eles.
 *
 * Variáveis de ambiente (todas opcionais):
 *   PORT         porta (o Render define sozinho; padrão 10000)
 *   MAX_PLAYERS  jogadores por sala (padrão 8)
 *   ORIGINS      sites autorizados a abrir WebSocket, separados por vírgula
 *                (vazio = qualquer um). Ex.: https://meu-jogo.onrender.com
 */
'use strict';
const http=require('http'),fs=require('fs'),path=require('path'),crypto=require('crypto');

const PORT=+process.env.PORT||10000;
const MAX_PLAYERS=Math.max(2,+process.env.MAX_PLAYERS||8);
const ORIGINS=(process.env.ORIGINS||'').split(',').map(s=>s.trim()).filter(Boolean);
const TOPICS=new Set(['shot','hit','push']);       // únicos eventos permitidos
const MAX_PRES_BYTES=1024,MAX_EVT_BYTES=512,MAX_MSG_BYTES=4096;
const EVT_PER_SEC=40,PRES_FLUSH_MS=33;               // presença é coalescida a ~30 vezes por segundo

// ============================ WebSocket mínimo (RFC 6455) ============================
const GUID='258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
function frame(op,payload){
  const n=payload.length;let h;
  if(n<126){h=Buffer.alloc(2);h[1]=n;}
  else if(n<65536){h=Buffer.alloc(4);h[1]=126;h.writeUInt16BE(n,2);}
  else{h=Buffer.alloc(10);h[1]=127;h.writeBigUInt64BE(BigInt(n),2);}
  h[0]=0x80|op;return Buffer.concat([h,payload]);
}
class Conn{
  constructor(socket,onMessage,onClose){
    this.s=socket;this.buf=Buffer.alloc(0);this.parts=[];this.alive=true;this.closed=false;this.onMessage=onMessage;this.onClose=onClose;
    socket.on('data',d=>{this.alive=true;this.feed(d);});
    socket.on('close',()=>this.finish());socket.on('error',()=>this.finish());
  }
  feed(chunk){
    this.buf=Buffer.concat([this.buf,chunk]);
    for(;;){
      const b=this.buf;if(b.length<2)return;
      const fin=!!(b[0]&0x80),op=b[0]&0x0f,masked=!!(b[1]&0x80);let len=b[1]&0x7f,off=2;
      if(len===126){if(b.length<4)return;len=b.readUInt16BE(2);off=4;}
      else if(len===127){if(b.length<10)return;const big=b.readBigUInt64BE(2);if(big>BigInt(MAX_MSG_BYTES)){return this.close(1009);}len=Number(big);off=10;}
      if(len>MAX_MSG_BYTES)return this.close(1009);
      if(!masked)return this.close(1002);                       // clientes de navegador sempre mascaram
      if(b.length<off+4+len)return;
      const mask=b.subarray(off,off+4),data=Buffer.from(b.subarray(off+4,off+4+len));
      for(let i=0;i<len;i++)data[i]^=mask[i&3];
      this.buf=b.subarray(off+4+len);
      if(op===0x8){this.close(1000);return;}
      if(op===0x9){this.raw(frame(0xA,data));continue;}          // ping -> pong
      if(op===0xA)continue;
      if(op===0x1||op===0x0||op===0x2){
        if(op!==0x0)this.parts=[];                                // início de mensagem
        this.parts.push(data);
        if(this.parts.reduce((a,p)=>a+p.length,0)>MAX_MSG_BYTES)return this.close(1009);
        if(fin){const all=Buffer.concat(this.parts);this.parts=[];if(op!==0x2||this.isText)this.onMessage(all.toString('utf8'));}
      }
    }
  }
  raw(buf){if(!this.closed&&this.s.writable&&this.s.writableLength<1048576)this.s.write(buf);}
  send(text){this.raw(frame(0x1,Buffer.from(text)));}
  ping(){this.raw(frame(0x9,Buffer.alloc(0)));}
  close(code){
    if(this.closed)return;
    const p=Buffer.alloc(2);p.writeUInt16BE(code||1000,0);
    try{this.s.write(frame(0x8,p));this.s.end();}catch(e){}
    this.finish();
  }
  finish(){if(this.closed)return;this.closed=true;try{this.s.destroy();}catch(e){}this.onClose();}
}

// ============================ Salas ============================
const rooms=new Map();                    // nome -> Map(peerId -> cliente)
let nextPeer=1;
const stats={joined:0,msgs:0};

function broadcast(room,msg,exceptId){
  const text=JSON.stringify(msg);
  for(const c of room.values())if(c.id!==exceptId)c.conn.send(text);
}
function handleMessage(c,text){
  stats.msgs++;
  if(text.length>MAX_MSG_BYTES)return;
  let m;try{m=JSON.parse(text);}catch(e){return;}
  if(!m||typeof m.t!=='string')return;

  if(!c.room){
    if(m.t!=='join')return;
    const name=String(m.room||'').toLowerCase();
    if(!/^[a-z0-9-]{3,32}$/.test(name)){c.conn.send(JSON.stringify({t:'error',code:'bad_room',msg:'Código de sala inválido.'}));return;}
    let room=rooms.get(name);if(!room){room=new Map();rooms.set(name,room);}
    if(room.size>=MAX_PLAYERS){c.conn.send(JSON.stringify({t:'error',code:'room_full',msg:'Sala cheia.'}));return;}
    c.id='p'+(nextPeer++);c.room=name;c.presence={};c.name=String(m.name||'Jogador').slice(0,14);
    const others=[];for(const o of room.values())others.push({peer:o.id,presence:o.presence});
    room.set(c.id,c);stats.joined++;
    clearTimeout(c.joinTimer);
    c.conn.send(JSON.stringify({t:'welcome',peer:c.id,peers:others}));
    broadcast(room,{t:'joined',peer:c.id,presence:{}},c.id);
    return;
  }
  const room=rooms.get(c.room);if(!room)return;
  const now=Date.now();
  if(m.t==='pres'){
    if(!m.data||typeof m.data!=='object'||Array.isArray(m.data))return;
    if(JSON.stringify(m.data).length>MAX_PRES_BYTES)return;
    c.presence=m.data;c.dirty=true;                              // enviado pelo temporizador (coalescido)
  }else if(m.t==='emit'){
    if(!TOPICS.has(m.topic))return;
    if(now-c.evWin>1000){c.evWin=now;c.evCount=0;}
    if(++c.evCount>EVT_PER_SEC)return;                          // limite de taxa
    if(JSON.stringify(m.data===undefined?null:m.data).length>MAX_EVT_BYTES)return;
    broadcast(room,{t:'ev',topic:m.topic,peer:c.id,data:m.data},c.id);
  }
}
function removeClient(c){
  clearTimeout(c.joinTimer);
  if(!c.room)return;
  const room=rooms.get(c.room);if(!room)return;
  room.delete(c.id);
  broadcast(room,{t:'left',peer:c.id});
  if(room.size===0)rooms.delete(c.room);
  c.room=null;
}
// Presença: a cada ~33 ms envia só o que mudou
setInterval(()=>{
  for(const room of rooms.values())for(const c of room.values()){
    if(c.dirty){c.dirty=false;broadcast(room,{t:'pres',peer:c.id,data:c.presence},c.id);}
  }
},PRES_FLUSH_MS);
// Batimento: derruba conexões mortas e mantém as vivas ativas atrás do proxy do Render
setInterval(()=>{
  for(const room of rooms.values())for(const c of room.values()){
    if(!c.conn.alive){c.conn.close(1001);continue;}
    c.conn.alive=false;c.conn.ping();
  }
},25000);

// ============================ HTTP ============================
let page=null;
function loadPage(){try{page=fs.readFileSync(path.join(__dirname,'public','index.html'));}catch(e){page=null;}}
loadPage();

const server=http.createServer((req,res)=>{
  const url=(req.url||'/').split('?')[0];
  if(url==='/health'){
    let players=0;for(const r of rooms.values())players+=r.size;
    res.writeHead(200,{'Content-Type':'application/json','Cache-Control':'no-store'});
    res.end(JSON.stringify({ok:true,rooms:rooms.size,players:players,uptime:Math.round(process.uptime())}));return;
  }
  if(url==='/'||url==='/index.html'){
    if(!page)loadPage();
    if(!page){res.writeHead(404,{'Content-Type':'text/plain; charset=utf-8'});res.end('public/index.html não encontrado');return;}
    res.writeHead(200,{'Content-Type':'text/html; charset=utf-8','Cache-Control':'no-cache'});res.end(page);return;
  }
  res.writeHead(404,{'Content-Type':'text/plain; charset=utf-8'});res.end('Não encontrado');
});

server.on('upgrade',(req,socket)=>{
  const key=req.headers['sec-websocket-key'],origin=req.headers.origin||'';
  const ok=String(req.headers.upgrade||'').toLowerCase()==='websocket'&&key&&(!ORIGINS.length||ORIGINS.includes(origin));
  if(!ok){socket.write('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n');socket.destroy();return;}
  const accept=crypto.createHash('sha1').update(key+GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+accept+'\r\n\r\n');
  socket.setNoDelay(true);
  const c={id:null,room:null,presence:{},dirty:false,evWin:0,evCount:0,conn:null,joinTimer:null};
  c.conn=new Conn(socket,text=>handleMessage(c,text),()=>removeClient(c));
  c.joinTimer=setTimeout(()=>{if(!c.room)c.conn.close(1008);},10000);   // precisa entrar numa sala em 10 s
});

if(require.main===module){
  server.listen(PORT,'0.0.0.0',()=>console.log('Arena Zero ouvindo na porta '+PORT));
  const bye=()=>{console.log('Encerrando...');for(const r of rooms.values())for(const c of r.values())c.conn.close(1001);server.close(()=>process.exit(0));setTimeout(()=>process.exit(0),3000);};
  process.on('SIGTERM',bye);process.on('SIGINT',bye);
}
module.exports={server,rooms,stats};
