import{DurableObject}from"cloudflare:workers";
// बंडल: proto.js + ticks.js + wiring.js + hub.js + index.js (build_bundle.py से बना; सीधे संपादित न करें)
// Upstox Market Data Feed V3 — स्कीमा-आधारित Protobuf डिकोडर (सामान्य JSON डिकोडर नहीं)।
// स्कीमा: package com.upstox.marketdatafeederv3udapi.rpc.proto (Upstox SDK की market_data_feed_v3.proto से)।
// नोट: असली .proto में बाद में जुड़े फ़ील्ड (जैसे CAS के iep/rp वगैरह) यहाँ नहीं हैं; अज्ञात फ़ील्ड छोड़ दिए जाते हैं
// (अनुमान से नहीं पढ़े जाते) और unknownFields में गिने जाते हैं। गलत/अधूरा बाइनरी हमेशा DecodeError देता है।
class DecodeError extends Error{constructor(m){super(m);this.name="DecodeError"}}
const ENUMS={Type:["initial_feed","live_feed","market_info"],RequestMode:["ltpc","full_d5","option_greeks","full_d30"],
  MarketStatus:["PRE_OPEN_START","PRE_OPEN_END","NORMAL_OPEN","NORMAL_CLOSE","CLOSING_START","CLOSING_END"]};
const D="double",I="int64",S="string";
const SCHEMA={
  LTPC:{1:["ltp",D],2:["ltt",I],3:["ltq",I],4:["cp",D]},
  Quote:{1:["bidQ",I],2:["bidP",D],3:["askQ",I],4:["askP",D]},
  OptionGreeks:{1:["delta",D],2:["theta",D],3:["gamma",D],4:["vega",D],5:["rho",D]},
  OHLC:{1:["interval",S],2:["open",D],3:["high",D],4:["low",D],5:["close",D],6:["vol",I],7:["ts",I]},
  MarketLevel:{1:["bidAskQuote","msg","Quote",true]},
  MarketOHLC:{1:["ohlc","msg","OHLC",true]},
  MarketFullFeed:{1:["ltpc","msg","LTPC"],2:["marketLevel","msg","MarketLevel"],3:["optionGreeks","msg","OptionGreeks"],4:["marketOHLC","msg","MarketOHLC"],5:["atp",D],6:["vtt",I],7:["oi",D],8:["iv",D],9:["tbq",D],10:["tsq",D]},
  IndexFullFeed:{1:["ltpc","msg","LTPC"],2:["marketOHLC","msg","MarketOHLC"]},
  FullFeed:{1:["marketFF","msg","MarketFullFeed"],2:["indexFF","msg","IndexFullFeed"]},
  FirstLevelWithGreeks:{1:["ltpc","msg","LTPC"],2:["firstDepth","msg","Quote"],3:["optionGreeks","msg","OptionGreeks"],4:["vtt",I],5:["oi",D],6:["iv",D]},
  Feed:{1:["ltpc","msg","LTPC"],2:["fullFeed","msg","FullFeed"],3:["firstLevelWithGreeks","msg","FirstLevelWithGreeks"],4:["requestMode","enum","RequestMode"]},
  MarketInfo:{1:["segmentStatus","map","enum:MarketStatus"]},
  FeedResponse:{1:["type","enum","Type"],2:["feeds","map","msg:Feed"],3:["currentTs",I],4:["marketInfo","msg","MarketInfo"]}};
const MAXDEPTH=8,td=new TextDecoder("utf-8",{fatal:true});
function varint(c){let r=0n,sh=0n;for(let i=0;i<10;i++){if(c.p>=c.e)throw new DecodeError("TRUNCATED_VARINT");const b=c.b[c.p++];r|=BigInt(b&0x7f)<<sh;if(!(b&0x80))return r;sh+=7n}throw new DecodeError("VARINT_TOO_LONG")}
const toNum=v=>{const x=BigInt.asIntN(64,v);if(x>9007199254740991n||x<-9007199254740991n)throw new DecodeError("INT64_UNSAFE");return Number(x)};
function lenDelim(c){const n=Number(varint(c));if(!Number.isSafeInteger(n)||n<0||c.p+n>c.e)throw new DecodeError("BAD_LENGTH");const s=c.p;c.p+=n;return[s,s+n]}
function skip(c,wt){if(wt===0)varint(c);else if(wt===1){if(c.p+8>c.e)throw new DecodeError("TRUNCATED_64");c.p+=8}else if(wt===2)lenDelim(c);else if(wt===5){if(c.p+4>c.e)throw new DecodeError("TRUNCATED_32");c.p+=4}else throw new DecodeError("BAD_WIRETYPE_"+wt)}
function enumName(en,n){const a=ENUMS[en];return a&&a[n]!==undefined?a[n]:"UNKNOWN_"+n}
function msg(b,s,e,name,depth,st){if(depth>MAXDEPTH)throw new DecodeError("TOO_DEEP");const sch=SCHEMA[name],c={b,p:s,e},o={};
  while(c.p<e){const tag=Number(varint(c)),fn=tag>>>3,wt=tag&7;if(fn===0)throw new DecodeError("BAD_FIELD_0");
    const f=sch[fn];if(!f){skip(c,wt);st.unknown++;continue}
    const[nm,kind,ref,rep]=f;let v;
    if(kind===D){if(wt!==1)throw new DecodeError("WT_MISMATCH_"+nm);if(c.p+8>e)throw new DecodeError("TRUNCATED_64");v=new DataView(b.buffer,b.byteOffset+c.p,8).getFloat64(0,true);c.p+=8;if(!Number.isFinite(v))throw new DecodeError("NON_FINITE_"+nm)}
    else if(kind===I){if(wt!==0)throw new DecodeError("WT_MISMATCH_"+nm);v=toNum(varint(c))}
    else if(kind==="enum"){if(wt!==0)throw new DecodeError("WT_MISMATCH_"+nm);v=enumName(ref,Number(varint(c)))}
    else if(kind===S){if(wt!==2)throw new DecodeError("WT_MISMATCH_"+nm);const[a,z]=lenDelim(c);try{v=td.decode(b.subarray(a,z))}catch(x){throw new DecodeError("BAD_UTF8")}}
    else if(kind==="msg"){if(wt!==2)throw new DecodeError("WT_MISMATCH_"+nm);const[a,z]=lenDelim(c);v=msg(b,a,z,ref,depth+1,st)}
    else if(kind==="map"){if(wt!==2)throw new DecodeError("WT_MISMATCH_"+nm);const[a,z]=lenDelim(c),ec={b,p:a,e:z};let k=null,val;
      while(ec.p<z){const t=Number(varint(ec)),n=t>>>3,w=t&7;
        if(n===1){if(w!==2)throw new DecodeError("MAPKEY_WT");const[x,y]=lenDelim(ec);try{k=td.decode(b.subarray(x,y))}catch(q){throw new DecodeError("BAD_UTF8")}}
        else if(n===2){if(ref.startsWith("enum:")){if(w!==0)throw new DecodeError("MAPVAL_WT");val=enumName(ref.slice(5),Number(varint(ec)))}else{if(w!==2)throw new DecodeError("MAPVAL_WT");const[x,y]=lenDelim(ec);val=msg(b,x,y,ref.slice(4),depth+1,st)}}
        else{skip(ec,w);st.unknown++}}
      if(k===null)throw new DecodeError("MAPKEY_MISSING");(o[nm]||(o[nm]={}))[k]=val===undefined?(ref.startsWith("msg:")?{}:undefined):val;continue}
    if(rep)(o[nm]||(o[nm]=[])).push(v);else o[nm]=v}
  return o}
// buf: ArrayBuffer | Uint8Array → {value, unknownFields}
function decodeFeedResponse(buf){const b=buf instanceof Uint8Array?buf:new Uint8Array(buf);if(!b.length)throw new DecodeError("EMPTY");
  const st={unknown:0},value=msg(b,0,b.length,"FeedResponse",0,st);
  if(!value.type&&!value.feeds&&!value.marketInfo)throw new DecodeError("NOT_A_FEED_RESPONSE");return{value,unknownFields:st.unknown}}

// टिक का सामान्यीकरण, वैधता, ताज़गी (freshness), आउट-ऑफ-ऑर्डर पहचान, और 1-मिनट कैंडल (सिर्फ प्रोटोटाइप)।
const PROVIDER="UPSTOX",DATA_SOURCE="UPSTREAM_WEBSOCKET";
const CFG={liveMaxTradeAgeMs:60000,delayedMaxAgeMs:300000,hubSilenceMs:30000,futureSkewMs:60000};
// FeedResponse(value) → {marketInfo|null, ticks[], rejected[]}; symbolByKey: instrumentKey→symbol (सिर्फ सत्यापित कुंजियाँ)
function normalize(resp,symbolByKey,receivedAt){const out={marketInfo:null,ticks:[],rejected:[]};
  if(resp.type==="market_info"){out.marketInfo={segments:(resp.marketInfo&&resp.marketInfo.segmentStatus)||{},feedTs:resp.currentTs||null,receivedAt};return out}
  for(const[key,f]of Object.entries(resp.feeds||{})){
    const sym=symbolByKey.get(key);if(!sym){out.rejected.push({key,reason:"UNVERIFIED_KEY"});continue}
    let l=null,mode="ltpc",full=null,fl=null;
    if(f.ltpc)l=f.ltpc;else if(f.fullFeed){mode="full";full=f.fullFeed.marketFF||f.fullFeed.indexFF;l=full&&full.ltpc}else if(f.firstLevelWithGreeks){mode="greeks";fl=f.firstLevelWithGreeks;l=fl.ltpc}
    if(!l){out.rejected.push({key,reason:"NO_LTPC"});continue}
    const t={instrumentKey:key,symbol:sym,mode,ltp:l.ltp,ltt:l.ltt,ltq:l.ltq||0,cp:l.cp,
      vtt:(full&&full.vtt)||(fl&&fl.vtt)||null,oi:(full&&full.oi)||(fl&&fl.oi)||null,atp:(full&&full.atp)||null,
      exchangeI1:null,feedTs:resp.currentTs||null,receivedAt,provider:PROVIDER,dataSource:DATA_SOURCE};
    const o=full&&full.marketOHLC&&full.marketOHLC.ohlc;if(o){const i1=o.find(x=>x.interval==="I1");if(i1)t.exchangeI1=i1}
    const bad=validate(t);if(bad){out.rejected.push({key,symbol:sym,reason:bad});continue}
    out.ticks.push(t)}
  return out}
function validate(t){
  if(!Number.isFinite(t.ltp)||t.ltp<=0)return"BAD_LTP";
  if(!Number.isInteger(t.ltt)||t.ltt<1e12)return"BAD_EXCHANGE_TIMESTAMP"; // proto3 में 0 = फ़ील्ड गायब → अधूरा टिक
  if(t.ltt>t.receivedAt+CFG.futureSkewMs)return"FUTURE_TIMESTAMP";
  if(!Number.isFinite(t.cp)||t.cp<0)return"BAD_CLOSE_PRICE";if(t.ltq<0)return"BAD_QTY";return null}
class TickBook{constructor(){this.m=new Map();this.stats={accepted:0,outOfOrder:0,duplicate:0,invalid:0}}
  accept(t){const p=this.m.get(t.symbol);
    if(p){if(t.ltt<p.ltt){this.stats.outOfOrder++;return{ok:false,reason:"OUT_OF_ORDER"}}
      if(t.ltt===p.ltt&&t.ltp===p.ltp&&t.ltq===p.ltq){this.stats.duplicate++;return{ok:false,reason:"DUPLICATE"}}}
    this.m.set(t.symbol,t);this.stats.accepted++;return{ok:true}}
  last(sym){return this.m.get(sym)||null}}
// स्थिति: LIVE तभी जब कनेक्शन OPEN, बाज़ार खुला (market_info से), और टिक ताज़ा हो। वरना LIVE नहीं।
function statusFor(tick,hub,now,segment="NSE_EQ"){
  if(!tick)return"NO_DATA";if(hub.connection!=="OPEN")return"DISCONNECTED";
  const seg=hub.segments&&hub.segments[segment];if(!seg)return"UNKNOWN";
  if(seg!=="NORMAL_OPEN")return"HISTORICAL";
  if(now-hub.lastMessageAt>CFG.hubSilenceMs)return"STALE";
  const age=now-tick.ltt;return age<=CFG.liveMaxTradeAgeMs?"LIVE":age<=CFG.delayedMaxAgeMs?"DELAYED":"STALE"}
function publicTick(t,status,now){return{t:"tick",symbol:t.symbol,instrumentKey:t.instrumentKey,provider:t.provider,dataSource:t.dataSource,
  ltp:t.ltp,ltq:t.ltq,prevClose:t.cp,vtt:t.vtt,oi:t.oi,mode:t.mode,exchangeTs:t.ltt,feedTs:t.feedTs,serverReceivedAt:t.receivedAt,
  ageMs:now-t.ltt,status,connection:"OPEN"}}
// 1-मिनट कैंडल: एक्सचेंज-समय (ltt) से बकेट; OHLC सिर्फ LTP से; वॉल्यूम = cumulative vtt का अंतर (ltq जोड़कर नहीं)।
class CandleBuilder{constructor(){this.cur=new Map();this.closed=[]}
  update(t){const b=Math.floor(t.ltt/60000)*60000,c=this.cur.get(t.symbol);let emit=null;
    if(c&&b>c.t){c.complete=!c.startedMidBucket;emit={...c};this.closed.push(emit);if(this.closed.length>500)this.closed.shift()}
    if(!c||b>c.t){const base=c?c.lastVtt:t.vtt;
      this.cur.set(t.symbol,{t:b,symbol:t.symbol,o:t.ltp,h:t.ltp,l:t.ltp,c:t.ltp,ticks:1,startedMidBucket:!c,lastVtt:t.vtt,baseVtt:base,volume:t.vtt==null?null:(c?this._d(t.vtt,base):0),volumeBasis:t.vtt==null?"UNAVAILABLE_IN_LTPC_MODE":"CUMULATIVE_DELTA",volumeFlag:null,complete:false,source:"TICK_BUILT",verifiedAgainstHistorical:false})}
    else{c.h=Math.max(c.h,t.ltp);c.l=Math.min(c.l,t.ltp);c.c=t.ltp;c.ticks++;
      if(t.vtt!=null){const d=this._d(t.vtt,c.baseVtt);if(d===null){c.volume=null;c.volumeFlag="VTT_RESET"}else c.volume=d;c.lastVtt=t.vtt}}
    return emit}
  _d(v,base){if(base==null)return null;const d=v-base;return d<0?null:d}}

// Cloudflare-रनटाइम से स्वतंत्र वायरिंग: Upstox authorize, सिंबल-सत्यापन (Instrument Search), सीक्रेट-मास्किंग।
const UPX="https://api.upstox.com";
const teq=(a,b)=>{a=String(a);b=String(b);let d=a.length^b.length;for(let i=0;i<Math.max(a.length,b.length);i++)d|=(a.charCodeAt(i)||0)^(b.charCodeAt(i)||0);return d===0};
function makeMasker(){const SEC=new Set();
  const add=v=>{if(v&&String(v).length>=6)SEC.add(String(v))};
  const mask=s=>{s=String(s==null?"":s);for(const v of SEC)s=s.split(v).join("***");
    return s.replace(/Bearer\s+[A-Za-z0-9._~+\/=-]+/gi,"Bearer ***").replace(/wss?:\/\/\S+/gi,"wss://***").replace(/eyJ[\w-]{8,}\.[\w-]{8,}\.[\w-]*/g,"***").replace(/\b[A-Za-z0-9_-]{32,}\b/g,"***").slice(0,200)};
  return{add,mask}}
const kindOf=st=>st===401?"AUTH":st===403?"PERMISSION":st===429?"RATE_LIMIT":st>=500?"UPSTREAM":"INVALID";
function makeDeps(env,hooks={},fetchFn=(...a)=>fetch(...a)){
  const M=makeMasker();M.add(env.UPSTOX_ANALYTICS_TOKEN);M.add(env.APP_ACCESS_KEY);const tok=()=>String(env.UPSTOX_ANALYTICS_TOKEN||"");
  return{cfg:hooks.cfg,accessKey:String(env.APP_ACCESS_KEY||""),now:()=>Date.now(),rand:()=>Math.random(),uuid:()=>crypto.randomUUID(),mask:M.mask,setAlarm:hooks.setAlarm,persist:hooks.persist,
    async authorize(){if(!tok())return{ok:false,kind:"AUTH",msg:"UPSTOX_ANALYTICS_TOKEN सेट नहीं है"};
      let r,j=null;try{r=await fetchFn(UPX+"/v3/feed/market-data-feed/authorize",{headers:{Accept:"application/json",Authorization:"Bearer "+tok()}});j=await r.json().catch(()=>null)}
      catch(e){return{ok:false,kind:"NETWORK",msg:M.mask(String(e&&e.message||e))}}
      if(!r.ok||!j||j.status!=="success"){const m=j&&(j.message||(j.errors&&j.errors[0]&&j.errors[0].message));return{ok:false,kind:kindOf(r.status),msg:M.mask(m||"HTTP "+r.status)}}
      const url=j.data&&(j.data.authorized_redirect_uri||j.data.authorizedRedirectUri);
      if(!/^wss:\/\/[a-z0-9.-]+\.upstox\.com\//i.test(String(url||"")))return{ok:false,kind:"INVALID",msg:"authorized URL अपेक्षित रूप में नहीं"};
      M.add(url);const c=/[?&]code=([^&]+)/.exec(url);if(c)M.add(c[1]);return{ok:true,url}}, // एक-बार वाला URL: मास्क में जोड़ा, लॉग में नहीं
    connect:hooks.connect||(async url=>{const r=await fetchFn(url.replace(/^wss:/,"https:"),{headers:{Upgrade:"websocket"}});const ws=r.webSocket;if(!ws)throw new Error("WebSocket नहीं मिला (HTTP "+r.status+")");ws.accept();return ws}),
    async resolve(symbols){const map={};
      for(const s of symbols){let r,j;try{r=await fetchFn(UPX+"/v2/instruments/search?query="+encodeURIComponent(s)+"&exchanges=NSE&segments=EQ&records=30",{headers:{Accept:"application/json",Authorization:"Bearer "+tok()}});j=await r.json().catch(()=>null)}
        catch(e){return{ok:false,msg:M.mask(String(e&&e.message||e))}}
        if(!r.ok||!j||j.status!=="success")return{ok:false,msg:M.mask((j&&j.message)||"HTTP "+r.status)};
        const hit=(j.data||[]).find(x=>String(x.trading_symbol).toUpperCase()===s&&x.exchange==="NSE"&&/^NSE_EQ\|[A-Z0-9]{12}$/.test(String(x.instrument_key)));
        if(!hit)return{ok:false,msg:"Instrument Master में सत्यापित नहीं हुआ: "+s};map[s]=hit.instrument_key}
      return{ok:true,map}}}}

// FeedHubCore: एक केंद्रीय Upstox कनेक्शन → कई क्लाइंट। Cloudflare से स्वतंत्र (निर्भरताएँ बाहर से), ताकि Node में टेस्ट हो सके।
const SUB_MODES=new Set(["ltpc","full"]);
const DEF={allowedSymbols:["RELIANCE","TCS","HDFCBANK"],maxSymbolsPerClient:10,authTimeoutMs:5000,idleCloseMs:60000,maxAttempts:10,
  backoffBaseMs:1000,backoffMaxMs:60000,rateLimitMinMs:30000,msgDailyCap:60000,decodeErrorLimit:5};
class FeedHubCore{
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
    if(++u.msgCount>this.cfg.msgDailyCap){u.capHit=true;u.connection="CAP_REACHED";this._err("DAILY_CAP","अपस्ट्रीम संदेश-सीमा पहुँची; कनेक्शन बंद");try{u.ws.cl
