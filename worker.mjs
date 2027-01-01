export default {fetch(req,env){
 const path=new URL(req.url).pathname;
 if(path==='/')return new Response('Away Club V6.2 · ready');
 if(!/^\/[A-F0-9]{10}$/.test(path)||req.headers.get('Upgrade')?.toLowerCase()!=='websocket'||req.headers.get('Origin')!=='https://awayore9.github.io')return new Response('Forbidden',{status:403});
 return env.ROOMS.get(env.ROOMS.idFromName(path)).fetch(req)
}};
export class Room {
 constructor(ctx){
  this.ctx=ctx;
  ctx.setWebSocketAutoResponse(
    new WebSocketRequestResponsePair('ping','pong')
  );
}
 get sockets(){return this.ctx.getWebSockets().filter(s=>s.readyState===1)}
 fetch(req){
 const host=new URL(req.url).searchParams.has('host'),list=this.sockets;
 const [client,s]=Object.values(new WebSocketPair());
 const error=host?(list.length?'Room busy':''):!list.some(w=>w.deserializeAttachment()==='H')?'Room not found':list.length>=12?'Room full':'';
 if(error){s.accept();s.close(4000,error)}else{
 this.ctx.acceptWebSocket(s);s.serializeAttachment(host?'H':crypto.randomUUID());s.send('["ready"]')}
 return new Response(null,{status:101,webSocket:client})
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
