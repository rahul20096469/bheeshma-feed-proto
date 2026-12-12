// FeedHubCore: एक केंद्रीय Upstox कनेक्शन → कई क्लाइंट। Cloudflare से स्वतंत्र (निर्भरताएँ बाहर से), ताकि Node में टेस्ट हो सके।
import{decodeFeedResponse,DecodeError}from"./proto.js";import{normalize,TickBook,CandleBuilder,statusFor,publicTick}from"./ticks.js";
const SUB_MODES=new Set(["ltpc","full"]);
export const DEF={allowedSymbols:["RELIANCE","TCS","HDFCBANK"],maxSymbolsPerClient:10,authTimeoutMs:5000,idleCloseMs:60000,maxAttempts:10,
  backoffBaseMs:1000,backoffMaxMs:60000,rateLimitMinMs:30000,msgDailyCap:60000,decodeErrorLimit:5};
const teq=(a,b)=>{a=String(a);b=String(b);let d=a.length^b.length;for(let i=0;i<Math.max(a.length,b.length);i++)d|=(a.charCodeAt(i)||0)^(b.charCodeAt(i)||0);return d===0};
export class FeedHubCore{
  constructor(d){this.d=d;this.cfg={...DEF,...(d.cfg||{})};this.clients=new Map();this.refs=new Map();this.want=new Map();this.symByKey=new Map();this.keyBySym=new Map();
    this.up={connection:"IDLE",ws:null,attempts:0,backoffUntil:0,lastError:null,lastMessageAt:0,healthy:false,decodeErrors:0,authCalls:0,msgCount:0,msgDay:this._day(),unknownFields:0,capHit:false};
    this.segments={};this.book=new TickBook();this.candles=new CandleBuilder();this.idleSince=null;this.stats={rejected:{}}}
  _day(){return new Date(this.d.now()).toISOString().slice(0,10)}
  _err(kind,msg){this.up.lastError={kind,msg:this.d.mask(msg),at:this.d.now()}}
  // ---------- क्लाइंट ----------
  addClient(c){c.authed=!!c.authed;c.symbols=c.symbols||new Set();c.since=this.d.now();this.clients.set(c.id,c);this.idleSince=null;this._arm()}
  removeClient(id){const c=this.clients.get(id);if(!c)return;this.clients.delete(id);for(const s of[...c.symbols])this._unref(s);this._maybeIdle();this._arm()}
  async onClientMessage(id,raw){const c=this.clients.get(id);if(!c)return;let m;
    try{m=JSON.parse(typeof raw==="string"?raw:new TextDecoder().decode(raw))}catch(e){return c.send({t:"error",code:"BAD_JSON"})}
    if(!c.authed){if(m.t==="auth"&&this.d.accessKey&&teq(m.key||"",this.d.accessKey)){c.authed=true;if(this.d.persist)this.d.persist(c);return c.send({t:"auth_ok"})}return c.close(4401,"unauthorized")}
    if(m.t==="sub")return this._sub(c,m);if(m.t==="unsub"){for(const s of(m.symbols||[]).map(x=>String(x).toUpperCase())){if(c.symbols.delete(s))this._unref(s)}this._maybeIdle();return c.send({t:"unsub_ok",symbols:[...c.symbols]})}
    if(m.t==="status")return c.send({t:"status",...this.status()});c.send({t:"error",code:"UNKNOWN_TYPE"})}
  async _sub(c,m){const mode=SUB_MODES.has(m.mode)?m.mode:"ltpc",syms=[...new Set((m.symbols||[]).map(x=>String(x).toUpperCase()))];
    if(!syms.length||syms.length>this.cfg.maxSymbolsPerClient)return c.send({t:"error",code:"BAD_SYMBOL_COUNT"});
    for(const s of syms)if(!this.cfg.allowedSymbols.includes(s))return c.send({t:"error",code:"SYMBOL_NOT_ALLOWED",symbol:s,message:"कच्ची इंस्ट्रूमेंट-कुंजी नहीं, सिर्फ अनुमत सिंबल"});
    const need=syms.filter(s=>!this.keyBySym.has(s));
    if(need.length){const r=await this.d.resolve(need);if(!r.ok)return c.send({t:"error",code:"INSTRUMENT_NOT_VERIFIED",message:this.d.mask(r.msg||"")});
      for(const s of need){const k=r.map[s];if(!k)return c.send({t:"error",code:"INSTRUMENT_NOT_VERIFIED",symbol:s});this.keyBySym.set(s,k);this.symByKey.set(k,s)}}
    const add=[],up=[];
    for(const s of syms){const k=this.keyBySym.get(s);
      if(!c.symbols.has(s)){c.symbols.add(s);const n=(this.refs.get(s)||0)+1;this.refs.set(s,n);if(n===1)add.push(s)}
      const cur=this.want.get(k);if(mode==="full"&&cur!=="full"){this.want.set(k,"full");if(cur&&!add.includes(s))up.push(k)}else if(!cur)this.want.set(k,mode)}
    this.idleSince=null;if(this.d.persist)this.d.persist(c);
    c.send({t:"sub_ok",resolved:Object.fromEntries(syms.map(s=>[s,this.keyBySym.get(s)])),mode});
    if(this.up.connection==="OPEN"){this._upSubGrouped(add);if(up.length)this._upMode(up,"full")}
    else if(this.up.connection==="IDLE"||this.up.connection==="GAVE_UP"){if(this.up.connection==="GAVE_UP"){this.up.attempts=0;this.up.connection="IDLE"}await this.connectUpstream()}
    for(const s of syms){const t=this.book.last(s);if(t)c.send(publicTick(t,statusFor(t,this._hub(),this.d.now()),this.d.now()))}}
  _unref(s){const n=(this.refs.get(s)||1)-1;if(n>0){this.refs.set(s,n);return}this.refs.delete(s);const k=this.keyBySym.get(s);
    if(k){this.want.delete(k);if(this.up.connection==="OPEN")this._send({guid:this.d.uuid(),method:"unsub",data:{instrumentKeys:[k]}})}}
  _maybeIdle(){if(!this.refs.size&&this.idleSince===null)this.idleSince=this.d.now()}
  // ---------- Upstox कनेक्शन ----------
  _send(o){try{this.up.ws.send(new TextEncoder().encode(JSON.stringify(o)))}catch(e){this._err("SEND_FAILED",String(e&&e.message||e))}} // बाइनरी फ्रेम, टेक्स्ट नहीं
  _upSubGrouped(syms){const g={ltpc:[],full:[]};for(const s of syms){const k=this.keyBySym.get(s);g[this.want.get(k)==="full"?"full":"ltpc"].push(k)}
    for(const m of["ltpc","full"])if(g[m].length)this._send({guid:this.d.uuid(),method:"sub",data:{mode:m,instrumentKeys:g[m]}})}
  _upMode(keys,mode){this._send({guid:this.d.uuid(),method:"change_mode",data:{mode,instrumentKeys:keys}})}
  async connectUpstream(){const u=this.up;if(["AUTHORIZING","CONNECTING","OPEN"].includes(u.connection))return;
    if(this.d.now()<u.backoffUntil){u.connection="BACKOFF";return}
    u.connection="AUTHORIZING";u.authCalls++;const a=await this.d.authorize(); // हर नए/पुनः कनेक्शन के लिए नया authorized_redirect_uri
    if(!a.ok){this._err(a.kind,a.msg);
      if(a.kind==="AUTH"||a.kind==="PERMISSION"){u.connection="FAILED_AUTH";return this._arm()} // टोकन गलत/समाप्त: बार-बार कोशिश नहीं
      return this._fail(a.kind==="RATE_LIMIT"?this.cfg.rateLimitMinMs:0)}
    u.connection="CONNECTING";let ws;try{ws=await this.d.connect(a.url)}catch(e){this._err("CONNECT_FAILED",String(e&&e.message||e));return this._fail(0)}
    u.ws=ws;u.healthy=false;u.decodeErrors=0;ws.addEventListener("message",ev=>this._onUp(ev.data));
    ws.addEventListener("close",ev=>this._onClose(ws,ev));ws.addEventListener("error",()=>this._err("SOCKET_ERROR","upstream socket error"));
    u.connection="OPEN";u.lastMessageAt=this.d.now();
    this._upSubGrouped([...this.refs.keys()]);this._arm()}
  _fail(minMs){const u=this.up;u.attempts++;u.ws=null;
    if(u.attempts>this.cfg.maxAttempts){u.connection="GAVE_UP";return this._arm()}
    const exp=Math.min(this.cfg.backoffMaxMs,this.cfg.backoffBaseMs*2**(u.attempts-1)),jit=0.5+this.d.rand()*0.5;
    u.backoffUntil=this.d.now()+Math.max(minMs,Math.round(exp*jit));u.connection="BACKOFF";this._broadcastStatus();this._arm()}
  _onClose(ws,ev){if(this.up.ws!==ws)return;this.up.ws=null;this._err("UPSTREAM_CLOSED","code "+(ev&&ev.code));
    if(this.up.connection==="CLOSING_IDLE"||this.up.connection==="CAP_REACHED"){return}
    this._fail(0);this._broadcastStatus()}
  _onUp(data){const u=this.up,now=this.d.now();
    if(this._day()!==u.msgDay){u.msgDay=this._day();u.msgCount=0;u.capHit=false}
    if(++u.msgCount>this.cfg.msgDailyCap){u.capHit=true;u.connection="CAP_REACHED";this._err("DAILY_CAP","अपस्ट्रीम संदेश-सीमा पहुँची; कनेक्शन बंद");try{u.ws.close(1000,"cap")}catch(e){}u.ws=null;return this._broadcastStatus()}
    if(typeof data==="string"){this._err("UNEXPECTED_TEXT_FRAME","text frame ignored");return}
    let r;try{r=decodeFeedResponse(data)}catch(e){u.decodeErrors++;this._err("DECODE_ERROR",e instanceof DecodeError?e.message:"decode failed");
      if(u.decodeErrors>=this.cfg.decodeErrorLimit){try{u.ws.close(1002,"decode")}catch(x){}}return} // अधूरा/गलत बाइनरी कभी टिक नहीं बनता
    u.decodeErrors=0;u.lastMessageAt=now;u.unknownFields+=r.unknownFields;
    const n=normalize(r.value,this.symByKey,now);
    if(n.marketInfo){u.healthy=true;u.attempts=0;this.segments={...this.segments,...n.marketInfo.segments};return this._broadcastStatus()}
    u.healthy=true;u.attempts=0;
    for(const x of n.rejected)this.stats.rejected[x.reason]=(this.stats.rejected[x.reason]||0)+1;
    for(const t of n.ticks){const a=this.book.accept(t);if(!a.ok){this.stats.rejected[a.reason]=(this.stats.rejected[a.reason]||0)+1;continue}
      const st=statusFor(t,this._hub(),now),msg=publicTick(t,st,now),closed=this.candles.update(t);
      for(const c of this.clients.values())if(c.authed&&c.symbols.has(t.symbol))c.send(msg);
      if(closed)for(const c of this.clients.values())if(c.authed&&c.symbols.has(t.symbol))c.send({t:"candle",...closed})}}
  _hub(){return{connection:this.up.connection,segments:this.segments,lastMessageAt:this.up.lastMessageAt}}
  _broadcastStatus(){const s={t:"status",...this.status()};for(const c of this.clients.values())if(c.authed)c.send(s)}
  // ---------- समय-आधारित काम (Cloudflare alarm से) ----------
  async onTimer(){const now=this.d.now();
    for(const c of[...this.clients.values()])if(!c.authed&&now-c.since>=this.cfg.authTimeoutMs){c.close(4401,"auth timeout");this.clients.delete(c.id)}
    if(this.refs.size&&this.up.connection==="BACKOFF"&&now>=this.up.backoffUntil){this.up.connection="IDLE";await this.connectUpstream()}
    if(!this.refs.size&&this.idleSince!==null&&now-this.idleSince>=this.cfg.idleCloseMs&&this.up.ws){this.up.connection="CLOSING_IDLE";try{this.up.ws.close(1000,"idle")}catch(e){}this.up.ws=null;this.up.connection="IDLE";this.idleSince=null}
    this._arm()}
  _arm(){if(!this.d.setAlarm)return;const now=this.d.now();let t=null;const m=x=>{t=t===null?x:Math.min(t,x)};
    for(const c of this.clients.values())if(!c.authed)m(c.since+this.cfg.authTimeoutMs);
    if(this.up.connection==="BACKOFF"&&this.refs.size)m(this.up.backoffUntil);
    if(!this.refs.size&&this.idleSince!==null&&this.up.ws)m(this.idleSince+this.cfg.idleCloseMs);
    this.d.setAlarm(t===null?null:Math.max(t,now+1))}
  // पुनर्स्थापना (DO के पुनः-शुरू होने पर): क्लाइंट-अटैचमेंट से सब्सक्रिप्शन फिर बनाना
  async restore(list){for(const c of list){this.addClient(c);if(!c.authed)continue;for(const s of c.symbols){const n=(this.refs.get(s)||0)+1;this.refs.set(s,n);this.want.set(s,this.want.get(s)||"ltpc")}}
    if(this.refs.size){const need=[...this.refs.keys()].filter(s=>!this.keyBySym.has(s));if(need.length){const r=await this.d.resolve(need);if(r.ok)for(const s of need)if(r.map[s]){this.keyBySym.set(s,r.map[s]);this.symByKey.set(r.map[s],s)}}await this.connectUpstream()}}
  status(){const now=this.d.now(),subs={};for(const[s,n]of this.refs)subs[s]=n;const bk={};for(const s of this.refs.keys()){const t=this.book.last(s);bk[s]=t?{ltp:t.ltp,exchangeTs:t.ltt,receivedAt:t.receivedAt,status:statusFor(t,this._hub(),now)}:null}
    const u=this.up;return{provider:"UPSTOX",dataSource:"UPSTREAM_WEBSOCKET",upstream:{connection:u.connection,attempts:u.attempts,backoffMs:Math.max(0,u.backoffUntil-now),lastError:u.lastError,lastMessageAt:u.lastMessageAt||null,authCalls:u.authCalls,msgToday:u.msgCount,msgDailyCap:this.cfg.msgDailyCap,decodeErrors:u.decodeErrors,unknownFields:u.unknownFields},
      segments:this.segments,clients:this.clients.size,subscriptions:subs,ticks:bk,tickStats:this.book.stats,rejected:this.stats.rejected}}}

// ===== END OF FILE: src/hub.js (यह लाइन न दिखे तो फाइल अधूरी चिपकी है) =====
                              
