/* GamePulse deterministic event replay. No network, frameworks, or secrets. */
const startEpoch = Date.parse('2026-12-18T09:00:00Z');
const versionNew = '2.0.0', versionOld = '1.9.4';
const low = 'android_low_end', ios = 'ios';
const names = {android_low_end:'Android 저사양', ios:'iOS'};
const pct = row => row && row.started ? 100 * row.completed / row.started : null;
function scenario() {
  const out = [];
  for(let m=0;m<12;m++) for(const device of [low,ios]) for(const version of [versionOld,versionNew]) {
    const incident = device===low && version===versionNew && m>=4 && m<=8;
    const size=device===low?120:1080;
    for(let i=0;i<size;i++) {
      const session_id=[m,device,version,i].join('|');
      const s=startEpoch+m*60000+(i%40)*1000;
      const emit=(event_type,t,delay)=>out.push({session_id,app_version:version,device_family:device,event_type,event_id:session_id+'|'+event_type,event_ts:new Date(t).toISOString(),received_at:new Date(t+delay).toISOString()});
      emit('tutorial_start',s,600);
      if(i<(incident?36:Math.round(size*.85))) emit('tutorial_complete',s+40000,incident && i>=30?210000:900);
    }
  }
  return out;
}
function analyze(events) {
  const sessions=new Map(), seen=new Map(), rows=new Map();
  let duplicates=0;
  for(const e of events) {
    if(!e || !['tutorial_start','tutorial_complete','session_start'].includes(e.event_type)) continue;
    const {event_id:id,session_id:sid,device_family:device,app_version:version,event_type:type}=e;
    const ts=Date.parse(e.event_ts), arrival=Date.parse(e.received_at || e.event_ts);
    if(![id,sid,device,version].every(v=>typeof v==='string' && v) || !Number.isFinite(ts) || !Number.isFinite(arrival)) throw new Error('이벤트 ID·세션·버전·기기·시간을 확인해 주세요.');
    if(type==='session_start') continue;
    const signature=JSON.stringify([sid,device,version,type,ts]);
    if(seen.has(id)) {
      const previous=seen.get(id);
      if(previous.signature!==signature) throw new Error('같은 event_id에 서로 다른 데이터가 있습니다.');
      previous.arrival=Math.min(previous.arrival,arrival);
      duplicates++;
      continue;
    }
    const record={version,device,ts,arrival,signature};
    seen.set(id,record);
    const group=sessions.get(sid) || {tutorial_start:[],tutorial_complete:[]};
    group[type].push(record); sessions.set(sid,group);
  }
  for(const group of sessions.values()) {
    const first=group.tutorial_start.sort((a,b)=>a.ts-b.ts || a.arrival-b.arrival)[0];
    if(!first) continue;
    const t=Math.floor(first.ts/60000)*60000, boundary=t+180000;
    const key=JSON.stringify([t,first.device,first.version]);
    const row=rows.get(key)||{t,device:first.device,version:first.version,live:{started:0,completed:0},official:{started:0,completed:0}};
    const matches=group.tutorial_complete.filter(e=> e.ts>=first.ts && e.ts<=first.ts+120000 && e.device===first.device && e.version===first.version);
    row.official.started++;
    if(matches.length) row.official.completed++;
    const liveStart=group.tutorial_start.filter(e=>e.arrival<=boundary).sort((a,b)=>a.ts-b.ts || a.arrival-b.arrival)[0];
    // The offline demo uses a deterministic arrival cutoff, not a Flink watermark.
    if(liveStart && Math.floor(liveStart.ts/60000)*60000===t && liveStart.device===first.device && liveStart.version===first.version) {
      row.live.started++;
      if(group.tutorial_complete.some(e=>e.ts>=liveStart.ts && e.ts<=liveStart.ts+120000 && e.device===first.device && e.version===first.version && e.arrival<=boundary)) row.live.completed++;
    }
    rows.set(key,row);
  }
  return {rows:[...rows.values()].sort((a,b)=>a.t-b.t),duplicates};
}
function statesFor(rows, times, device, left=versionNew, right=versionOld) {
  let prev=null, count=0;
  return times.map(t=>{
    const a=rows.find(r=>r.t===t && r.device===device && r.version===left)?.live;
    const b=rows.find(r=>r.t===t && r.device===device && r.version===right)?.live;
    const enough=(a?.started||0)>=100 && (b?.started||0)>=100;
    const gap=enough ? pct(b)-pct(a) : null;
    if(enough && gap>=30) count=prev===t-60000?count+1:1; else count=0;
    prev=t;
    return {t, enough, gap, count, alerted:count>=2};
  });
}
if(typeof module!=='undefined') module.exports={scenario,analyze,statesFor,pct,low,ios,versionNew,versionOld};
