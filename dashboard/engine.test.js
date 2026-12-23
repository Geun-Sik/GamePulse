const {test}=require('node:test');
const assert=require('node:assert/strict');
const {scenario,analyze,statesFor,pct,low,ios,versionNew}=require('./engine');
const source=scenario(), {rows}=analyze(source);
const times=[...new Set(rows.map(x=>x.t))];
test('weighted overall 82%, Android v2 live 25%, reconciled 30%',()=>{
  const bucket=rows.filter(r=>r.t===times[5]);
  const affected=bucket.find(r=>r.device===low&&r.version===versionNew);
  assert.deepEqual(affected.live,{started:120,completed:30});
  assert.deepEqual(affected.official,{started:120,completed:36});
  assert.equal(100*bucket.reduce((n,r)=>n+r.live.completed,0)/bucket.reduce((n,r)=>n+r.live.started,0),82);
});
test('alert after two consecutive completed cohorts only on affected device',()=>{
  assert.equal(statesFor(rows,times,low).findIndex(s=>s.alerted),5);
  assert.equal(statesFor(rows,times,ios).some(s=>s.alerted),false);
  assert.equal(statesFor(rows,[times[4],times[6]],low)[1].alerted,false);
});
test('duplicate id replay and reversed arrival do not alter metrics',()=>{
  const again=analyze([...source].reverse().concat(source[1]));
  assert.equal(again.duplicates,1);
  const sort=r=>r.slice().sort((a,b)=>JSON.stringify(a).localeCompare(JSON.stringify(b)));
  assert.deepEqual(sort(again.rows),sort(rows));
});
test('conflicting duplicate is rejected',()=>{
  assert.throws(()=>analyze([source[0],{...source[0],app_version:'unexpected'}]),/event_id/);
});
test('small groups are unknown, not healthy',()=>{
  const tiny=analyze(source.slice(0,3)).rows;
  assert.equal(statesFor(tiny,[times[0]],low)[0].enough,false);
});
