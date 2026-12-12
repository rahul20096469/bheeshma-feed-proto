// Phase 2 प्रोटोटाइप (अलग Worker: bheeshma-feed-proto)। प्रोडक्शन वर्कर/ऐप से कोई जुड़ाव नहीं।
import{DurableObject}from"cloudflare:workers";import{FeedHubCore}from"./hub.js";import{makeDeps,teq}from"./wiring.js";
const ORIGIN=env=>env.ALLOWED_ORIGIN||"https://rahul20096469.github.io";
export class FeedHub extends DurableObject{
  constructor(ctx,env){super(ctx,env);this.ws=new Map();
    this.core=new FeedHubCore(makeDeps(env,{setAlarm:ms=>(ms==null?ctx.storage.deleteAlarm():ctx.storage.setAlarm(ms)).catch(()=>{}),
      persist:c=>{const w=this.ws.get(c.id);if(w)try{w.serializeAttachment({id:c.id,symbols:[...c.symbols],authed:!!c.authed})}catch(e){}}}));
    const list=[];for(const w of ctx.getWebSockets()){const a=w.deserializeAttachment();if(a&&a.id){this.ws.set(a.id,w);list.push(this._cl(w,a))}}
    if(list.length)ctx.waitUntil(this.core.restore(list))}
  _cl(w,a){return{id:a.id,symbols:new Set(a.symbols||[]),authed:!!a.authed,send:o=>{try{w.send(JSON.stringify(o))}catch(e){}},close:(c,r)=>{try{w.close(c,r)}catch(e){}}}}
  async fetch(req){const u=new URL(req.url);
    if(u.pathname==="/status")return Response.json({configured:{token:!!this.env.UPSTOX_ANALYTICS_TOKEN,accessKey:!!this.env.APP_ACCESS_KEY},...this.core.status()});
    if(u.pathname!=="/ws"||req.headers.get("Upgrade")!=="websocket")return new Response("not found",{status:404});
    const [client,server]=Object.values(new WebSocketPair()),id=crypto.randomUUID();
    this.ctx.acceptWebSocket(server);server.serializeAttachment({id,symbols:[],authed:false});this.ws.set(id,server);
    this.core.addClient(this._cl(server,{id,symbols:[],authed:false}));return new Response(null,{status:101,webSocket:client})}
  async webSocketMessage(w,m){const a=w.deserializeAttachment();if(a)await this.core.onClientMessage(a.id,m)}
  async webSocketClose(w){const a=w.deserializeAttachment();if(a){this.ws.delete(a.id);this.core.removeClient(a.id)}}
  async webSocketError(w){return this.webSocketClose(w)}
  async alarm(){await this.core.onTimer()}}
export default{async fetch(req,env){const u=new URL(req.url),stub=env.FEED_HUB.get(env.FEED_HUB.idFromName("hub"));
  if(u.pathname==="/health")return Response.json({ok:true,service:"bheeshma-feed-proto"});
  if(u.pathname==="/ws"){if(req.headers.get("Origin")!==ORIGIN(env))return new Response("forbidden",{status:403});return stub.fetch(req)}
  if(u.pathname==="/status"){if(!env.APP_ACCESS_KEY||!teq(req.headers.get("X-Access")||"",env.APP_ACCESS_KEY))return Response.json({ok:false,kind:"FORBIDDEN"},{status:403});return stub.fetch(req)}
  return new Response("not found",{status:404})}};

// ===== END OF FILE: src/index.js (यह लाइन न दिखे तो फाइल अधूरी चिपकी है) =====

