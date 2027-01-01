export default {fetch(req,env){
 const path=new URL(req.url).pathname;
 if(path==='/')return new Response('Away Club V7 · ready');
 if(/^\/v7\/[A-F0-9]{10}$/.test(path)&&req.headers.get('Origin')==='https://awayore9.github.io'&&(req.method==='POST'||req.headers.get('Upgrade')?.toLowerCase()==='websocket'))return env.ROOMS.get(env.ROOMS.idFromName(path)).fetch(req);
 if(!/^\/[A-F0-9]{10}$/.test(path)||req.headers.get('Upgrade')?.toLowerCase()!=='websocket'||req.headers.get('Origin')!=='https://awayore9.github.io')return new Response('Forbidden',{status:403});
 return env.ROOMS.get(env.ROOMS.idFromName(path)).fetch(req)
}};
export class Room {
 constructor(ctx){
  this.ctx=ctx;this.clients=new Map();
  ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping','pong'));
 }
 get sockets(){return this.ctx.getWebSockets().filter(s=>s.readyState===1)}
 async fetch(req){
 if(new URL(req.url).pathname.startsWith('/v7/')){
 if(req.method==='POST')return Response.json(this.exchange(await req.text()),{headers:{'Access-Control-Allow-Origin':'https://awayore9.github.io','Cache-Control':'no-store'}});
 const [client,s]=Object.values(new WebSocketPair());s.accept();
 s.addEventListener('message',e=>{try{s.send(JSON.stringify(this.exchange(e.data)))}catch{s.close(1011,'Retry')}});
 return new Response(null,{status:101,webSocket:client})
 }
 const host=new URL(req.url).searchParams.has('host'),list=this.sockets;
 const [client,s]=Object.values(new WebSocketPair());
 const error=host?(list.length?'Room busy':''):!list.some(w=>w.deserializeAttachment()==='H')?'Room not found':list.length>=12?'Room full':'';
 if(error){s.accept();s.close(4000,error)}else{
 this.ctx.acceptWebSocket(s);s.serializeAttachment(host?'H':crypto.randomUUID());s.send('["ready"]')}
 return new Response(null,{status:101,webSocket:client})
 }
 exchange(raw){
 const bad=error=>({error});if(typeof raw!=='string'||raw.length>6500000)return bad('Size');
 let d;try{d=JSON.parse(raw)}catch{return bad('Invalid')}
 if(!d||!/^[-a-f0-9]{36}$/.test(d.key)||typeof d.key!=='string'||!Number.isSafeInteger(d.seq)||d.seq<1)return bad('Invalid');
 const m=this.clients,now=Date.now();
 const drop=id=>{if(id==='H'){m.clear();return}m.delete(id);const h=m.get('H');if(h&&h.q.length<256)h.q.push([id,null])};
 for(const [id,p] of m)if(now-p.time>75000)drop(id);
 let p=[...m.values()].find(v=>v.key===d.key);
 if(d.leave){if(p)drop(p.id);return {left:true}}
 if(!p){if(d.seq!==1)return bad('Room expired');if(d.host&&m.has('H'))return bad('Room busy');if(!d.host&&!m.has('H'))return bad('Room not found');if(m.size>=12)return bad('Room full');
 p={key:d.key,id:d.host?'H':crypto.randomUUID(),time:now,q:[],seq:0,bytes:0};m.set(p.id,p)}
 if(p.seq===d.seq)return p.reply;
 if(d.seq!==p.seq+1||!Array.isArray(d.out)||d.out.length>32||p.id!=='H'&&raw.length>550000)return bad('Invalid batch');
 p.time=now;
 for(const pair of d.out){if(!Array.isArray(pair))continue;const [to,v]=pair,target=m.get(p.id==='H'?to:'H');if(!target||target===p||target.done)continue;
 if(v===null&&p.id==='H'){target.done=true;continue}
 const size=JSON.stringify(pair).length;if(target.bytes+size>8500000||target.q.length>=256){drop(target.id);if(target.id==='H')return bad('Overflow');continue}
 target.bytes+=size;target.q.push([p.id,v])}
 if(p.done&&!p.q.length)return bad('Rejected');
 p.seq=d.seq;p.reply={seq:p.seq,inbox:p.q};p.q=[];p.bytes=0;return p.reply
 }
 webSocketMessage(s,raw){
 const id=s.deserializeAttachment();if(raw==='ping'){s.send('pong');return}
 if(typeof raw!=='string'||raw.length>(id==='H'?6200000:510000))return s.close(1009,'Size');
 let v;try{v=JSON.parse(raw)}catch{return s.close(1003,'Invalid')}
 if(!Array.isArray(v))return;
 const dest=id==='H'?v[0]:'H',peer=this.sockets.find(w=>w.deserializeAttachment()===dest);
 if(!peer||peer===s)return;
 if(id==='H'&&v[1]===null)return peer.close(4001,'Rejected');
 peer.send(JSON.stringify([id,v[1]]))
 }
 webSocketClose(s){const id=s.deserializeAttachment();for(const w of this.sockets){if(w===s)continue;if(id==='H')w.close(4002,'Host left');else if(w.deserializeAttachment()==='H')w.send(JSON.stringify([id,null]))}}
 webSocketError(s){this.webSocketClose(s)}
}
