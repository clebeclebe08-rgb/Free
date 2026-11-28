/**
 * Teste do servidor: sobe o servidor, abre conexões WebSocket de verdade e confere as regras.
 *   node test.js        (precisa do Node 22+, que já traz WebSocket de cliente)
 */
const {spawn}=require('child_process'),http=require('http'),path=require('path'),fs=require('fs');
const PORT=3055;let fails=0;
const check=(n,c,i)=>{console.log((c?'  PASS ':'  FAIL ')+n+(i?'  → '+i:''));if(!c)fails++;};
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
const get=(p)=>new Promise((res,rej)=>http.get({host:'127.0.0.1',port:PORT,path:p},r=>{let b='';r.on('data',d=>b+=d);r.on('end',()=>res({status:r.statusCode,type:r.headers['content-type'],body:b}));}).on('error',rej));
function client(room,name){
  return new Promise((resolve,reject)=>{
    const ws=new WebSocket('ws://127.0.0.1:'+PORT);const c={ws,msgs:[],peer:null,closed:false};
    ws.onmessage=e=>{const m=JSON.parse(e.data);c.msgs.push(m);if(m.t==='welcome')c.peer=m.peer;if(m.t==='error'||m.t==='welcome')resolve(c);};
    ws.onopen=()=>ws.send(JSON.stringify({t:'join',room:room,name:name}));
    ws.onclose=()=>{c.closed=true;};ws.onerror=()=>reject(new Error('erro de conexão'));
    c.send=o=>ws.send(JSON.stringify(o));c.of=t=>c.msgs.filter(m=>m.t===t);
  });
}
(async()=>{
  const srv=spawn(process.execPath,[path.join(__dirname,'server.js')],{env:Object.assign({},process.env,{PORT:String(PORT),MAX_PLAYERS:'3'}),stdio:'ignore'});
  await sleep(500);
  try{
    console.log('HTTP');
    const idx=await get('/');check('GET / serve o jogo (public/index.html)',idx.status===200&&idx.body.includes('<title>')&&idx.body.length>50000&&/text\/html/.test(idx.type),'status '+idx.status+', '+idx.body.length+' bytes');
    const h=await get('/health');check('GET /health responde 200',h.status===200&&JSON.parse(h.body).ok===true,h.body);
    const nf=await get('/qualquer');check('rota desconhecida responde 404',nf.status===404);

    console.log('\nSalas em tempo real (WebSocket)');
    const A=await client('x1-abcd','Ana'),B=await client('x1-abcd','Beto');
    await sleep(100);
    check('cada jogador recebe um id único',A.peer&&B.peer&&A.peer!==B.peer,A.peer+' / '+B.peer);
    check('quem entra depois vê quem já estava',B.of('welcome')[0].peers.length===1&&B.of('welcome')[0].peers[0].peer===A.peer);
    check('quem já estava é avisado da entrada',A.of('joined').length===1&&A.of('joined')[0].peer===B.peer);
    A.send({t:'pres',data:{t:1000,x:1.5,y:0,z:-2,f:.5,hp:100,n:'Ana'}});await sleep(120);
    const pr=B.of('pres');check('a presença (posição/rotação/animação) chega aos outros',pr.length===1&&pr[0].peer===A.peer&&pr[0].data.x===1.5,JSON.stringify(pr[0]));
    check('a presença NÃO volta para quem enviou',A.of('pres').length===0);
    for(let i=0;i<30;i++)A.send({t:'pres',data:{t:2000+i,x:i}});await sleep(250);
    const n=B.of('pres').length;check('várias atualizações seguidas são coalescidas (≈30/s)',n<=12,n+' mensagens recebidas para 30 enviadas (agrupadas)');
    check('o último estado enviado sempre chega',B.of('pres').pop().data.x===29);
    A.send({t:'emit',topic:'shot',data:{q:1,o:[0,1.6,0],d:[0,0,-1],e:[0,1,-9],v:{}}});await sleep(100);
    const sh=B.of('ev').filter(m=>m.topic==='shot');check('evento de tiro chega aos outros com o id de quem atirou',sh.length===1&&sh[0].peer===A.peer&&sh[0].data.q===1);
    check('o evento NÃO volta para quem atirou',A.of('ev').length===0);
    A.send({t:'emit',topic:'hack',data:{}});await sleep(80);check('tópico não permitido é ignorado',B.of('ev').filter(m=>m.topic==='hack').length===0);
    A.send({t:'emit',topic:'hit',data:{lixo:'x'.repeat(2000)}});await sleep(80);check('evento grande demais é ignorado',B.of('ev').filter(m=>m.topic==='hit').length===0);
    for(let i=0;i<80;i++)A.send({t:'emit',topic:'push',data:{to:B.peer,vx:1,vz:0}});await sleep(250);
    const pushes=B.of('ev').filter(m=>m.topic==='push').length;check('limite de taxa de eventos (≤ 40 por segundo)',pushes<=40,pushes+' de 80 passaram');

    console.log('\nSalas separadas, lotação e saída');
    const C=await client('fluxo-zzzz','Cris');await sleep(80);
    check('salas diferentes não se misturam',C.of('welcome')[0].peers.length===0&&C.of('pres').length===0);
    const bad=await client('a!','X');check('código de sala inválido é recusado',bad.of('error')[0]&&bad.of('error')[0].code==='bad_room');
    const D=await client('x1-abcd','Duda');const E=await client('x1-abcd','Edu');
    check('a sala lota no limite (MAX_PLAYERS=3)',E.of('error')[0]&&E.of('error')[0].code==='room_full');
    B.ws.close();await sleep(150);
    check('quando alguém sai, os outros são avisados',A.of('left').some(m=>m.peer===B.peer)&&D.of('left').some(m=>m.peer===B.peer));
    const h2=JSON.parse((await get('/health')).body);check('o /health conta salas e jogadores',h2.rooms>=2&&h2.players>=3,JSON.stringify(h2));
    for(const c of [A,C,D])c.ws.close();
  }catch(e){check('execução sem erros',false,e.message);}
  srv.kill();await sleep(100);
  console.log('\n'+(fails?fails+' teste(s) FALHARAM':'Todos os testes passaram')+'\n');process.exit(fails?1:0);
})();
