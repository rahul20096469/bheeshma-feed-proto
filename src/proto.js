// Upstox Market Data Feed V3 — स्कीमा-आधारित Protobuf डिकोडर (सामान्य JSON डिकोडर नहीं)।
// स्कीमा: package com.upstox.marketdatafeederv3udapi.rpc.proto (Upstox SDK की market_data_feed_v3.proto से)।
// नोट: असली .proto में बाद में जुड़े फ़ील्ड (जैसे CAS के iep/rp वगैरह) यहाँ नहीं हैं; अज्ञात फ़ील्ड छोड़ दिए जाते हैं
// (अनुमान से नहीं पढ़े जाते) और unknownFields में गिने जाते हैं। गलत/अधूरा बाइनरी हमेशा DecodeError देता है।
export class DecodeError extends Error{constructor(m){super(m);this.name="DecodeError"}}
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
export function decodeFeedResponse(buf){const b=buf instanceof Uint8Array?buf:new Uint8Array(buf);if(!b.length)throw new DecodeError("EMPTY");
  const st={unknown:0},value=msg(b,0,b.length,"FeedResponse",0,st);
  if(!value.type&&!value.feeds&&!value.marketInfo)throw new DecodeError("NOT_A_FEED_RESPONSE");return{value,unknownFields:st.unknown}}

// ===== END OF FILE: src/proto.js (यह लाइन न दिखे तो फाइल अधूरी चिपकी है) =====
               
