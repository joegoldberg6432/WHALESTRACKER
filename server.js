const http=require('http'),fs=require('fs');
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
const whales=new Map();let list=[],i=0,listAt=0;
async function scan(){
  try{
    if(Date.now()-listAt>216e5){const l=await get('https://stats-data.hyperliquid.xyz/Mainnet/leaderboard');list=l.leaderboardRows.sort((a,b)=>b.accountValue-a.accountValue).slice(0,200).map(r=>r.ethAddress);listAt=Date.now()}
    const a=list[i++%list.length];
    const s=await get(HL,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({type:'clearinghouseState',user:a})});
    whales.set(a,s.assetPositions.map(({position:p})=>({a,coin:p.coin,long:+p.szi>0,lev:p.leverage.value,size:+p.positionValue,liq:+p.liquidationPx||0,pnl:+p.unrealizedPnl})).filter(p=>p.size>=1e6));
  }catch(e){console.error('whales',e.message)}
  setTimeout(scan,500);
}
scan();
function stream(req,res,s,iv){
  res.writeHead(200,{'content-type':'text/event-stream','cache-control':'no-cache','x-accel-buffering':'no'});
  const send=(k,d)=>res.write(`event: ${k}\ndata: ${JSON.stringify(d)}\n\n`);
  let ws,ping,done=false,busy=false;
  const open=()=>{
    ws=new WebSocket('wss://contract.mexc.com/edge');
    const sub=(method,param)=>ws.send(JSON.stringify({method,param}));
    ws.onopen=()=>{sub('sub.deal',{symbol:s});sub('sub.kline',{symbol:s,interval:iv});ping=setInterval(()=>ws.send('{"method":"ping"}'),15000)};
    ws.onmessage=e=>{try{const m=JSON.parse(e.data);if(m.channel==='push.deal')send('deal',[].concat(m.data));if(m.channel==='push.kline')send('kline',m.data)}catch{}};
    ws.onclose=()=>{clearInterval(ping);if(!done)setTimeout(open,1000)};
    ws.onerror=()=>{};
  };
  open();
  const depth=setInterval(async()=>{if(busy)return;busy=true;try{send('depth',(await get(`${M}/depth/${s}?limit=200`)).data)}catch{}busy=false},1000);
  req.on('close',()=>{done=true;clearInterval(depth);ws.close()});
}
http.createServer(async(req,res)=>{
  const u=new URL(req.url,'http://x'),q=u.searchParams,s=q.get('s'),iv=q.get('i')||'Min1';
  const json=d=>{res.writeHead(200,{'content-type':'application/json'});res.end(JSON.stringify(d))};
  try{
    if(s&&(!/^[A-Z0-9]+_USDT$/.test(s)||!/^(Min(1|5|15|60)|Hour4|Day1)$/.test(iv))){res.writeHead(400);return res.end()}
    if(u.pathname==='/api/markets')return json(await markets());
    if(u.pathname==='/api/whales')return json({scanned:whales.size,rows:[...whales.values()].flat().sort((a,b)=>b.size-a.size)});
    if(u.pathname==='/api/kline')return json((await get(`${M}/kline/${s}?interval=${iv}`)).data);
    if(u.pathname==='/api/stream'&&s)return stream(req,res,s,iv);
    res.writeHead(200,{'content-type':'text/html; charset=utf-8'});res.end(fs.readFileSync(__dirname+'/index.html'));
  }catch(e){res.writeHead(502);res.end(e.message)}
}).listen(process.env.PORT||3000);
