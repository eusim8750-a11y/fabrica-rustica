const http=require('http'),fs=require('fs'),path=require('path'),{WebSocketServer}=require('ws');
const PORT=process.env.PORT||3000,MAX=30,RESPAWN=25000,NODES=80;
const page=fs.readFileSync(path.join(__dirname,'public','index.html'));
const srv=http.createServer((q,r)=>{
  if(q.url==='/health'){r.end('ok');return}
  r.writeHead(200,{'Content-Type':'text/html; charset=utf-8'});r.end(page)});
const wss=new WebSocketServer({server:srv,maxPayload:8192});
const clients=new Map(); // id -> {ws, p, last}
const dead={};           // nodeId -> instante de renascimento
let nextId=1;
const num=(v,lim)=>typeof v==='number'&&isFinite(v)?Math.max(-lim,Math.min(lim,v)):0;
function clean(p){
  if(!p||typeof p!=='object')return null;
  const m=Array.isArray(p.m)?p.m.slice(0,8).map(a=>Array.isArray(a)?[a[0]===1?1:0,num(a[1],80),num(a[2],80),a[3]?1:0]:[0,0,0,0]):[];
  return{x:num(p.x,80),z:num(p.z,80),r:num(p.r,10),n:String(p.n||'Jogador').slice(0,16),c:num(p.c,16777215),$:Math.max(0,num(p.$,1e9)),m};
}
wss.on('connection',ws=>{
  if(clients.size>=MAX){ws.close(1013,'cheio');return}
  const id=String(nextId++),c={ws,p:null,hits:0,alive:true};clients.set(id,c);
  const t=Date.now();
  ws.send(JSON.stringify({t:'w',id,dead:Object.keys(dead).filter(k=>dead[k]>t).map(k=>[+k,dead[k]-t])}));
  ws.on('pong',()=>c.alive=true);
  ws.on('message',raw=>{
    let m;try{m=JSON.parse(raw)}catch(e){return}
    if(m.t==='p'){const p=clean(m.p);if(p)c.p=p}
    else if(m.t==='e'&&m.d&&Number.isInteger(m.d.id)&&m.d.id>=0&&m.d.id<NODES){
      if(++c.hits>10)return; // limite por segundo
      dead[m.d.id]=Date.now()+RESPAWN;
      const o=JSON.stringify({t:'h',d:{id:m.d.id}});
      for(const[k,o2]of clients)if(k!==id&&o2.ws.readyState===1)o2.ws.send(o);
    }
  });
  ws.on('close',()=>clients.delete(id));
  ws.on('error',()=>{});
});
setInterval(()=>{for(const c of clients.values())c.hits=0},1000);
setInterval(()=>{ // envia o estado de todos os jogadores 10x por segundo
  const all={};for(const[k,c]of clients)if(c.p)all[k]=c.p;
  for(const[k,c]of clients){
    if(c.ws.readyState!==1)continue;
    const o={};for(const j in all)if(j!==k)o[j]=all[j];
    c.ws.send(JSON.stringify({t:'s',p:o}));
  }
},100);
setInterval(()=>{ // derruba conexões mortas e mantém a conexão ativa
  for(const[k,c]of clients){if(!c.alive){c.ws.terminate();clients.delete(k);continue}c.alive=false;try{c.ws.ping()}catch(e){}}
},30000);
srv.listen(PORT,()=>console.log('Fábrica Rústica Online na porta '+PORT));
