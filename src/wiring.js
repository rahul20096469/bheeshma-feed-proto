// Cloudflare-रनटाइम से स्वतंत्र वायरिंग: Upstox authorize, सिंबल-सत्यापन (Instrument Search), सीक्रेट-मास्किंग।
const UPX="https://api.upstox.com";
export const teq=(a,b)=>{a=String(a);b=String(b);let d=a.length^b.length;for(let i=0;i<Math.max(a.length,b.length);i++)d|=(a.charCodeAt(i)||0)^(b.charCodeAt(i)||0);return d===0};
export function makeMasker(){const SEC=new Set();
  const add=v=>{if(v&&String(v).length>=6)SEC.add(String(v))};
  const mask=s=>{s=String(s==null?"":s);for(const v of SEC)s=s.split(v).join("***");
    return s.replace(/Bearer\s+[A-Za-z0-9._~+\/=-]+/gi,"Bearer ***").replace(/wss?:\/\/\S+/gi,"wss://***").replace(/eyJ[\w-]{8,}\.[\w-]{8,}\.[\w-]*/g,"***").replace(/\b[A-Za-z0-9_-]{32,}\b/g,"***").slice(0,200)};
  return{add,mask}}
const kindOf=st=>st===401?"AUTH":st===403?"PERMISSION":st===429?"RATE_LIMIT":st>=500?"UPSTREAM":"INVALID";
export function makeDeps(env,hooks={},fetchFn=(...a)=>fetch(...a)){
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

// ===== END OF FILE: src/wiring.js (यह लाइन न दिखे तो फाइल अधूरी चिपकी है) =====
