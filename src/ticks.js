// टिक का सामान्यीकरण, वैधता, ताज़गी (freshness), आउट-ऑफ-ऑर्डर पहचान, और 1-मिनट कैंडल (सिर्फ प्रोटोटाइप)।
export const PROVIDER="UPSTOX",DATA_SOURCE="UPSTREAM_WEBSOCKET";
export const CFG={liveMaxTradeAgeMs:60000,delayedMaxAgeMs:300000,hubSilenceMs:30000,futureSkewMs:60000};
// FeedResponse(value) → {marketInfo|null, ticks[], rejected[]}; symbolByKey: instrumentKey→symbol (सिर्फ सत्यापित कुंजियाँ)
export function normalize(resp,symbolByKey,receivedAt){const out={marketInfo:null,ticks:[],rejected:[]};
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
export function validate(t){
  if(!Number.isFinite(t.ltp)||t.ltp<=0)return"BAD_LTP";
  if(!Number.isInteger(t.ltt)||t.ltt<1e12)return"BAD_EXCHANGE_TIMESTAMP"; // proto3 में 0 = फ़ील्ड गायब → अधूरा टिक
  if(t.ltt>t.receivedAt+CFG.futureSkewMs)return"FUTURE_TIMESTAMP";
  if(!Number.isFinite(t.cp)||t.cp<0)return"BAD_CLOSE_PRICE";if(t.ltq<0)return"BAD_QTY";return null}
export class TickBook{constructor(){this.m=new Map();this.stats={accepted:0,outOfOrder:0,duplicate:0,invalid:0}}
  accept(t){const p=this.m.get(t.symbol);
    if(p){if(t.ltt<p.ltt){this.stats.outOfOrder++;return{ok:false,reason:"OUT_OF_ORDER"}}
      if(t.ltt===p.ltt&&t.ltp===p.ltp&&t.ltq===p.ltq){this.stats.duplicate++;return{ok:false,reason:"DUPLICATE"}}}
    this.m.set(t.symbol,t);this.stats.accepted++;return{ok:true}}
  last(sym){return this.m.get(sym)||null}}
// स्थिति: LIVE तभी जब कनेक्शन OPEN, बाज़ार खुला (market_info से), और टिक ताज़ा हो। वरना LIVE नहीं।
export function statusFor(tick,hub,now,segment="NSE_EQ"){
  if(!tick)return"NO_DATA";if(hub.connection!=="OPEN")return"DISCONNECTED";
  const seg=hub.segments&&hub.segments[segment];if(!seg)return"UNKNOWN";
  if(seg!=="NORMAL_OPEN")return"HISTORICAL";
  if(now-hub.lastMessageAt>CFG.hubSilenceMs)return"STALE";
  const age=now-tick.ltt;return age<=CFG.liveMaxTradeAgeMs?"LIVE":age<=CFG.delayedMaxAgeMs?"DELAYED":"STALE"}
export function publicTick(t,status,now){return{t:"tick",symbol:t.symbol,instrumentKey:t.instrumentKey,provider:t.provider,dataSource:t.dataSource,
  ltp:t.ltp,ltq:t.ltq,prevClose:t.cp,vtt:t.vtt,oi:t.oi,mode:t.mode,exchangeTs:t.ltt,feedTs:t.feedTs,serverReceivedAt:t.receivedAt,
  ageMs:now-t.ltt,status,connection:"OPEN"}}
// 1-मिनट कैंडल: एक्सचेंज-समय (ltt) से बकेट; OHLC सिर्फ LTP से; वॉल्यूम = cumulative vtt का अंतर (ltq जोड़कर नहीं)।
export class CandleBuilder{constructor(){this.cur=new Map();this.closed=[]}
  update(t){const b=Math.floor(t.ltt/60000)*60000,c=this.cur.get(t.symbol);let emit=null;
    if(c&&b>c.t){c.complete=!c.startedMidBucket;emit={...c};this.closed.push(emit);if(this.closed.length>500)this.closed.shift()}
    if(!c||b>c.t){const base=c?c.lastVtt:t.vtt;
      this.cur.set(t.symbol,{t:b,symbol:t.symbol,o:t.ltp,h:t.ltp,l:t.ltp,c:t.ltp,ticks:1,startedMidBucket:!c,lastVtt:t.vtt,baseVtt:base,volume:t.vtt==null?null:(c?this._d(t.vtt,base):0),volumeBasis:t.vtt==null?"UNAVAILABLE_IN_LTPC_MODE":"CUMULATIVE_DELTA",volumeFlag:null,complete:false,source:"TICK_BUILT",verifiedAgainstHistorical:false})}
    else{c.h=Math.max(c.h,t.ltp);c.l=Math.min(c.l,t.ltp);c.c=t.ltp;c.ticks++;
      if(t.vtt!=null){const d=this._d(t.vtt,c.baseVtt);if(d===null){c.volume=null;c.volumeFlag="VTT_RESET"}else c.volume=d;c.lastVtt=t.vtt}}
    return emit}
  _d(v,base){if(base==null)return null;const d=v-base;return d<0?null:d}}

// ===== END OF FILE: src/ticks.js (यह लाइन न दिखे तो फाइल अधूरी चिपकी है) =====
      
