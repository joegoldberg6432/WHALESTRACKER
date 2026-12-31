const http=require('http'),fs=require('fs'),zlib=require('zlib');
const M='https://contract.mexc.com/api/v1/contract',HL='https://api.hyperliquid.xyz/info';
const get=async(u,o)=>{const r=await fetch(u,{signal:AbortSignal.timeout(20000),...o});if(!r.ok)throw Error(r.status);return r.json()};
let meta={t:0};
async function markets(){
  if(Date.now()-meta.t>36e5){
    const d=(await get(M+'/detail')).data;meta={t:Date.now(),m:new Map()};
    const bad=/stock|forex|fx|commodit|metal|indices|index|etf|tradfi|pre.?ipo|equit/i;
    const sym=/STOCK|^(XAU|XAUT|PAXG|XAG|GOLD|SILVER|OIL|USOIL|UKOIL|BRENT|WTI|NATGAS|COPPER|EUR|GBP|JPY|AUD|CHF|CAD|NZD|SPX500|NAS100|US30)_/;
    const extra=(process.env.EXCLUDE||'').split(',');
    for(const c of d)if(c.quoteCoin==='USDT'&&c.settleCoin==='USDT'&&!c.state&&!sym.test(c.symbol)&&!extra.includes(c.symbol)&&!(c.conceptPlate||[]).some(x=>bad.test(x))&&!(c.type>1))meta.m.set(c.symbol,c.contractSize);
  }
  return (await get(M+'/ticker')).data.filter(x=>meta.m.has(x.symbol)).map(x=>({s:x.symbol,p:x.lastPrice,c:x.riseFallRate*100,v:x.amount24,f:x.fundingRate,oi:x.holdVol*meta.m.get(x.symbol)*x.lastPrice,size:meta.m.get(x.symbol)}));
}
const DIR=process.env.DATA_DIR||'/data',KEEP={h:+process.env.HEAT_HOURS||1,d:+process.env.DELTA_HOURS||24};
try{fs.mkdirSync(DIR,{recursive:true})}catch{}
const hour=t=>Math.floor(t/36e5),recs=new Map(),whales=new Map();
const save=(k,s,o)=>fs.appendFile(`${DIR}/${k}_${s}_${hour(o.t)}.ndjson`,JSON.stringify(o)+'\n',e=>e&&console.error(e.message));
function load(s,k){const out=[];try{for(const f of fs.readdirSync(DIR).sort())if(f.startsWith(`${k}_${s}_`))for(const l of fs.readFileSync(DIR+'/'+f,'utf8').split('\n'))try{const o=JSON.parse(l);if(o.t>Date.now()-KEEP[k]*36e5)out.push(o)}catch{}}catch{}return out}
function group(levels,step,up){const m=new Map();for(const[p,v]of levels){const k=+((up?Math.ceil(p/step):Math.floor(p/step))*step).toPrecision(10);if(!m.has(k)&&m.size===60)break;m.set(k,(m.get(k)||0)+v)}return[...m]}
const tick=l=>+Math.min(...l.slice(1,30).map((x,i)=>Math.abs(x[0]-l[i][0])).filter(g=>g>0)).toPrecision(6)||0;
function record(s){
  let r=recs.get(s);if(r){r.used=Date.now();return r}
  if(recs.size>=3){const old=[...recs].filter(([k,v])=>k!=='BTC_USDT'&&!v.subs.size).sort((a,b)=>a[1].used-b[1].used)[0];if(old)old[1].stop();else if(recs.size>=6)return null}
  r={heat:load(s,'h'),delta:load(s,'d'),subs:new Set(),ivs:new Set(['Min1']),used:Date.now(),B:0,S:0};recs.set(s,r);
  const send=(k,d)=>{const m=`event: ${k}\ndata: ${JSON.stringify(d)}\n\n`;for(const c of r.subs)c.write(m)};
  let ws,ping,done=false,busy=false,n=0,step=0,min=null;
  const sub=(method,param)=>ws.readyState===1&&ws.send(JSON.stringify({method,param}));
  r.kline=iv=>{r.ivs.add(iv);sub('sub.kline',{symbol:s,interval:iv})};
  const open=()=>{
    ws=new WebSocket('wss://contract.mexc.com/edge');
    ws.onopen=()=>{sub('sub.deal',{symbol:s});r.ivs.forEach(r.kline);ping=setInterval(()=>sub('ping'),15000)};
    ws.onmessage=e=>{try{const m=JSON.parse(e.data);
      if(m.channel==='push.kline')send('kline',m.data);
      if(m.channel!=='push.deal')return;
      const a=[].concat(m.data);send('deal',a);
      for(const d of a){const t=Math.floor(Date.now()/6e4)*6e4;if(!min||min.t!==t){if(min){r.delta.push(min);save('d',s,min)}min={t,v:{}}}
        const k=(+d.p).toPrecision(4),x=min.v[k]||(min.v[k]=[0,0]),b=d.T===1;x[b?0:1]+=+d.v;r[b?'B':'S']+=+d.v;r.p=+d.p}
    }catch{}};
    ws.onclose=()=>{clearInterval(ping);if(!done)setTimeout(open,2000)};ws.onerror=()=>{};
  };
  open();
  const timer=setInterval(async()=>{
    if(s!=='BTC_USDT'&&!r.subs.size&&Date.now()-r.used>18e5)return r.stop();
    if(busy)return;busy=true;
    try{const d=(await get(`${M}/depth/${s}`)).data,mid=(d.asks[0][0]+d.bids[0][0])/2;
      if(!step){const raw=mid*5e-5,e=10**Math.floor(Math.log10(raw));step=Math.max((raw/e<2?1:raw/e<5?2:5)*e,tick(d.asks))}
      const col={t:Date.now(),p:r.p||mid,a:group(d.asks,step,true),b:group(d.bids,step,false),B:r.B,S:r.S};
      send('depth',{asks:d.asks.slice(0,14),bids:d.bids.slice(0,14)});
      if(n++%4===0){r.B=r.S=0;r.heat.push(col);save('h',s,col);send('heat',col);
        r.heat=r.heat.filter(x=>x.t>Date.now()-KEEP.h*36e5);r.delta=r.delta.filter(x=>x.t>Date.now()-KEEP.d*36e5)}
    }catch(e){console.error(s,e.message)}
    busy=false},1000);
  r.stop=()=>{done=true;clearInterval(timer);ws.close();recs.delete(s)};
  return r;
}
setInterval(()=>fs.readdir(DIR,(e,fl)=>{for(const f of fl||[]){const m=f.match(/^([hd])_.*_(\d+)\.ndjson$/);if(m&&+m[2]<hour(Date.now())-KEEP[m[1]])fs.unlink(DIR+'/'+f,()=>{})}}),6e5);
let list=[],i=0,listAt=0;
try{({list,listAt}=JSON.parse(fs.readFileSync(DIR+'/wallets.json')))}catch{}
async function scan(){
  try{
    if(Date.now()-listAt>864e5){const l=await get('https://stats-data.hyperliquid.xyz/Mainnet/leaderboard');list=l.leaderboardRows.sort((a,b)=>b.accountValue-a.accountValue).slice(0,200).map(r=>r.ethAddress);listAt=Date.now();fs.writeFile(DIR+'/wallets.json',JSON.stringify({list,listAt}),()=>{})}
    const a=list[i++%list.length];
    const s=await get(HL,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type:'clearinghouseState',user:a})});
    whales.set(a,s.assetPositions.map(({position:p})=>({a,coin:p.coin,long:+p.szi>0,lev:p.leverage.value,size:+p.positionValue,entry:+p.entryPx,liq:+p.liquidationPx||0,pnl:+p.unrealizedPnl})).filter(p=>p.size>=1e5));
  }catch(e){console.error('whales',e.message)}
  setTimeout(scan,2000);
}
scan();
record('BTC_USDT');
let top=[],topAt=0,ti=0;
async function background(){
  try{
    if(Date.now()-topAt>6e5){top=(await markets()).sort((a,b)=>b.v-a.v).slice(0,+process.env.TOP||20).map(m=>m.s);topAt=Date.now()}
    const s=top[ti++%top.length];
    if(s&&!recs.has(s)){const d=(await get(`${M}/depth/${s}`)).data,mid=(d.asks[0][0]+d.bids[0][0])/2,raw=mid*5e-5,e=10**Math.floor(Math.log10(raw)),step=Math.max((raw/e<2?1:raw/e<5?2:5)*e,tick(d.asks));
      save('h',s,{t:Date.now(),p:mid,a:group(d.asks,step,true),b:group(d.bids,step,false),B:0,S:0})}
  }catch(e){console.error('bg',e.message)}
  setTimeout(background,600);
}
background();
const cache=new Map();
async function wallet(a,light){
  const key=a+light,hit=cache.get(key);if(hit&&Date.now()-hit.t<2e4)return hit.d;
  const ask=type=>get(HL,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type,user:a})});
  const fills=(await ask('userFills')).slice(0,60).map(f=>({t:f.time,coin:f.coin,dir:f.dir,px:+f.px,usd:f.px*f.sz,pnl:+f.closedPnl,liq:f.liquidation?.liquidatedUser?.toLowerCase()===a.toLowerCase()}));
  const d={fills};
  if(!light){d.positions=(await ask('clearinghouseState')).assetPositions.map(({position:p})=>({coin:p.coin,long:+p.szi>0,lev:p.leverage.value,size:+p.positionValue,entry:+p.entryPx,liq:+p.liquidationPx||0,pnl:+p.unrealizedPnl}));d.orders=(await ask('openOrders')).slice(0,40).map(o=>({coin:o.coin,buy:o.side==='B',px:+o.limitPx,usd:o.limitPx*o.sz}))}
  if(cache.size>100)cache.clear();cache.set(key,{t:Date.now(),d});return d;
}
http.createServer(async(req,res)=>{
  const u=new URL(req.url,'http://x'),q=u.searchParams,s=q.get('s'),iv=q.get('i')||'Min1';
  const json=d=>{res.writeHead(200,{'content-type':'application/json'});res.end(JSON.stringify(d))};
  try{
    if(s&&(!/^[A-Z0-9]+_USDT$/.test(s)||!/^(Min(1|5|15|60)|Hour4|Day1)$/.test(iv))){res.writeHead(400);return res.end()}
    if(u.pathname==='/api/markets')return json(await markets());
    if(u.pathname==='/api/whales'){const c=q.get('coin');return json({scanned:whales.size,rows:[...whales.values()].flat().filter(p=>c?p.coin.toUpperCase().includes(c.toUpperCase()):p.size>=1e6).sort((a,b)=>b.size-a.size).slice(0,150)})}
    if(u.pathname==='/api/wallet'){const a=q.get('a')||'';if(!/^0x[0-9a-fA-F]{40}$/.test(a)){res.writeHead(400);return res.end()}return json(await wallet(a,q.has('light')))}
    if(u.pathname==='/api/kline')return json((await get(`${M}/kline/${s}?interval=${iv}`)).data);
    if(u.pathname==='/api/history'&&s){const r=record(s);res.writeHead(200,{'content-type':'application/json','content-encoding':'gzip'});return zlib.gzip(JSON.stringify({heat:r?r.heat.slice(-900):[],delta:r?r.delta:[]}),{level:1},(e,b)=>res.end(b))}
    if(u.pathname==='/api/stream'&&s){const r=record(s);if(!r){res.writeHead(503);return res.end()}res.writeHead(200,{'content-type':'text/event-stream','cache-control':'no-cache','x-accel-buffering':'no'});r.subs.add(res);r.kline(iv);return req.on('close',()=>{r.subs.delete(res);r.used=Date.now()})}
    res.writeHead(200,{'content-type':'text/html; charset=utf-8'});res.end(fs.readFileSync(__dirname+'/index.html'));
  }catch(e){res.writeHead(502);res.end(e.message)}
}).listen(process.env.PORT||3000);
