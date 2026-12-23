const $=id=>document.getElementById(id);
let data=analyze(scenario()), tIndex=6, timer=null, mode='live', source='합성 리플레이';
let currentDevice=low;
const plotColors={new:'#ff8a86',old:'#61e5bf',all:'#9eabcf'};
const timeLabel=t=>new Intl.DateTimeFormat('en-GB',{timeZone:'Asia/Seoul',hour:'2-digit',minute:'2-digit',hourCycle:'h23'}).format(t);
const fmt=n=>n==null?'—':n.toFixed(1)+'%';
const int=n=>Number(n).toLocaleString('ko-KR');
const escapeHtml=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function init() {
  currentDevice=[...new Set(data.rows.map(r=>r.device))].includes(low)?low:data.rows[0]?.device;
  $('device').innerHTML=[...new Set(data.rows.map(r=>r.device))].map(d=>'<option value="'+escapeHtml(d)+'">'+escapeHtml(names[d]||d)+'</option>').join('');
  render();
}
function times(){return [...new Set(data.rows.map(r=>r.t))]}
function add(rows) {return rows.reduce((a,r)=>({started:a.started+r[mode].started,completed:a.completed+r[mode].completed}),{started:0,completed:0})}
function render(){
  const ts=times();
  if(!ts.length) return;
  tIndex=Math.min(tIndex,ts.length-1);
  const t=ts[tIndex], rows=data.rows, cohort=rows.filter(r=>r.t===t);
  const versions=[...new Set(rows.map(r=>r.version))].sort((a,b)=>a.localeCompare(b,'en',{numeric:true})).reverse();
  const [v2,v1]=versions;
  const x=cohort.find(r=>r.device===currentDevice && r.version===v2), y=cohort.find(r=>r.device===currentDevice && r.version===v1);
  const a=x?.[mode], b=y?.[mode], total=add(cohort);
  const s=statesFor(rows,ts,currentDevice,v2,v1)[tIndex], score=pct(a), base=pct(b);
  const late=x?x.official.completed-x.live.completed:0;
  $('source').textContent=source; $('clock').textContent=timeLabel(t)+' KST';
  $('range').max=ts.length-1; $('range').value=tIndex; $('range').setAttribute('aria-valuetext',timeLabel(t)+' KST');
  $('k1').textContent=fmt(pct(total)); $('k1sub').textContent=int(total.completed)+' / '+int(total.started)+' 세션';
  $('k2').textContent=fmt(score); $('k2sub').textContent=a?int(a.completed)+' / '+int(a.started)+' 세션 · '+v2:'비교 데이터 없음';
  $('k3').textContent=score==null||base==null?'—':((score-base)>0?'+':'')+(score-base).toFixed(1)+'%p';
  $('k3sub').textContent='같은 기기 · 구버전 '+fmt(base);
  $('k4').textContent=(late>=0?'+':'')+int(late);
  $('k4sub').textContent=x?x.live.completed+' → '+x.official.completed+' 완료 세션':'재정산 데이터 없음';
  const kind=!s.enough?'hold':s.alerted?'danger':s.count?'hold':'ok';
  $('incident').dataset.kind=kind;
  $('badge').textContent=!s.enough?'표본 부족':s.alerted?'장애 감지':s.count?'경보 관찰 중':'정상';
  $('incidentTitle').textContent=s.alerted?(names[currentDevice]||currentDevice)+' · '+v2+' 완료율 급락':s.count?'하락 신호가 처음 관측됐어요':!s.enough?'두 버전의 표본이 모두 필요해요':'탐지 기준을 넘은 하락이 없어요';
  $('incidentText').textContent=s.enough?'실시간 기준 구버전 대비 '+Math.round(s.gap)+'%p 차이 · '+s.count+'개 코호트 연속 기준 충족':'각 버전의 시작 세션이 100개 이상이어야 비교합니다.';
  $('modeLabel').textContent=mode==='live'?'도착 마감 기준':'수신 이력 재정산';
  $('modeLive').setAttribute('aria-pressed',mode==='live'); $('modeOfficial').setAttribute('aria-pressed',mode==='official');
  $('audit').textContent=x?'실시간 '+x.live.completed+'/'+x.live.started+'  →  재정산 '+x.official.completed+'/'+x.official.started:'이 코호트의 데이터가 없습니다.';
  $('auditNote').textContent=late>0?'기한 내에 완료했지만 늦게 도착한 이벤트를 다시 반영했습니다.':'이 코호트의 실시간·재정산 완료 건수 차이가 없습니다.';
  $('legendNew').textContent='신버전 '+(v2||'—'); $('legendOld').textContent='구버전 '+(v1||'—');
  $('matrix').innerHTML=cohort.map(r=>{const cell=r[mode], rate=pct(cell), selected=r.device===currentDevice&&r.version===v2;return '<tr'+(selected?' class="focus"':'')+'><td>'+escapeHtml(names[r.device]||r.device)+'</td><td>'+escapeHtml(r.version)+'</td><td>'+int(cell.started)+'</td><td>'+int(cell.completed)+'</td><td><span class="bar"><i style="width:'+(rate||0)+'%"></i></span> '+fmt(rate)+'</td></tr>'}).join('');
  plot(ts,t,[
    ['all',ts.map(p=>pct(add(rows.filter(r=>r.t===p))))],
    ['old',ts.map(p=>pct(rows.find(r=>r.t===p&&r.device===currentDevice&&r.version===v1)?.[mode]))],
    ['new',ts.map(p=>pct(rows.find(r=>r.t===p&&r.device===currentDevice&&r.version===v2)?.[mode]))],
  ]);
}
function plot(ts,t,series){
  const W=760,H=250,L=50,R=20,T=20,B=32;
  const px=i=>L+i*(W-L-R)/Math.max(1,ts.length-1), py=v=>T+(100-v)*(H-T-B)/100;
  const idx=ts.indexOf(t), sel=px(idx);
  let svg='<rect x="'+Math.max(L,sel-10)+'" width="20" y="19" height="200" fill="#fff" opacity=".06"/>';
  for(const v of [0,25,50,75,100]) svg+='<line x1="'+L+'" x2="'+(W-R)+'" y1="'+py(v)+'" y2="'+py(v)+'" stroke="#303850"/><text x="42" y="'+(py(v)+4)+'" text-anchor="end">'+v+'%</text>';
  ts.forEach((p,i)=>{if(i===idx || i%Math.max(1,Math.ceil(ts.length/6))===0) svg+='<text x="'+px(i)+'" y="240" text-anchor="middle">'+timeLabel(p)+'</text>'});
  for(const [name,vs] of series) {
    let d='', prev=false;
    vs.forEach((v,i)=>{if(i>idx||v==null){prev=false;return} d+=(prev?'L':'M')+px(i)+' '+py(v)+' ';prev=true;});
    svg+='<path d="'+d+'" fill="none" stroke="'+plotColors[name]+'" stroke-width="'+(name==='new'?3.5:2)+'" '+(name==='all'?'stroke-dasharray="6 5"':'')+'/>';
    if(vs[idx]!=null) svg+='<circle cx="'+sel+'" cy="'+py(vs[idx])+'" r="'+(name==='new'?6:4)+'" fill="'+plotColors[name]+'" stroke="#131a2c" stroke-width="2"/>';
  }
  $('chart').innerHTML=svg;
}
function stop(){clearInterval(timer);timer=null;$('play').textContent='▶ 재생'}
$('play').onclick=()=>{if(timer){stop();return} if(tIndex===times().length-1)tIndex=0;render();$('play').textContent='❚❚ 일시정지';timer=setInterval(()=>{if(tIndex>=times().length-1){stop();return}tIndex++;render()},700)};
$('reset').onclick=()=>{stop();tIndex=0;mode='live';render()};
$('range').oninput=e=>{stop();tIndex=+e.target.value;render()};
$('device').onchange=e=>{currentDevice=e.target.value;render()};
$('modeLive').onclick=()=>{mode='live';render()}; $('modeOfficial').onclick=()=>{mode='official';render()};
$('file').onchange=async e=>{const file=e.target.files[0];if(!file)return;try{if(file.size>20000000)throw new Error('20MB 이하 JSON 파일을 선택해 주세요.');const candidate=analyze(JSON.parse((await file.text()).replace(/^\uFEFF/,'')));if(!candidate.rows.length)throw new Error('튜토리얼 시작 이벤트가 없습니다.');data=candidate;stop();tIndex=times().length-1;source='로컬 JSON';$('loadStatus').textContent='데이터 불러옴 · 중복 '+int(data.duplicates)+'건 제거';init()}catch(err){$('loadStatus').textContent='읽지 못했습니다: '+err.message} e.target.value=''};
$('fixture').onclick=()=>{data=analyze(scenario());stop();tIndex=6;mode='live';source='합성 리플레이';$('loadStatus').textContent='';init()};
init();
