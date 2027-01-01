/* Node built-in tests; no browser-test dependency in the application. */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const source = fs.readFileSync(path.join(__dirname, '../static/mobile-charts.js'), 'utf8');
function harness(mobile = true, width = 282) {
  const gd = {id:'test', clientWidth:width, clientHeight:340, style:{height:''},
    nextElementSibling:null, querySelectorAll:()=>[], _fullData:[]};
  let recorded;
  const Plotly = {newPlot:async (target,data,layout,config) => {
    recorded={target,data,layout,config}; return gd;
  }};
  const document={getElementById:()=>gd,documentElement:{clientWidth:width+38}};
  const window={Plotly, matchMedia:()=>({matches:mobile,addEventListener:()=>{}})};
  vm.runInNewContext(source,{window,document});
  return {Plotly,gd,recorded:()=>recorded};
}
test('phone date axes remove fixed annual ticks without mutating desktop options', async () => {
  const h=harness();
  const layout={xaxis:{type:'date',dtick:'M12',tickformat:'%Y'},margin:{l:62,r:24,t:18,b:74}};
  await h.Plotly.newPlot(h.gd,[{name:'series',x:['2015-01-01','2026-01-01'],y:[1,2]}],layout);
  const result=h.recorded().layout;
  assert.equal(result.xaxis.dtick,undefined);assert.equal(result.xaxis.nticks,4);
  assert.equal(layout.xaxis.dtick,'M12');
});
test('phone seasonal axes keep a spaced subset, without dropping observations', async () => {
  const h=harness(true,352);
  const labels=['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
  const data=[{name:'series',x:Array.from({length:12},(_,i)=>i+1),y:Array(12).fill(2)}];
  await h.Plotly.newPlot(h.gd,data,{xaxis:{tickvals:data[0].x,ticktext:labels}});
  assert.deepEqual(Array.from(h.recorded().layout.xaxis.ticktext),['Jan','Mar','May','Jul','Sep','Nov']);
  assert.equal(h.recorded().data[0].y.length,12);
});
test('buyer chart wraps labels and gives bar-end values headroom', async () => {
  const h=harness();
  const data=[{orientation:'h',type:'bar',name:'buyers',y:['Macquarie Commodities Trading US','Alon USA'],x:[11.05,1],text:['11.05','1.00'],textposition:'outside'}];
  await h.Plotly.newPlot(h.gd,data,{margin:{l:190,r:70,t:70,b:50}});
  const {layout}=h.recorded();
  assert.ok(layout.margin.l<126);assert.ok(layout.xaxis.range[1]>11.05);
  assert.match(layout.yaxis.ticktext[0],/<br>/);
  assert.equal(data[0].y[0],'Macquarie Commodities Trading US');
});
test('desktop keeps the original layout', async () => {
  const h=harness(false,900), layout={xaxis:{type:'date',dtick:'M12'},margin:{l:62,r:24}};
  await h.Plotly.newPlot(h.gd,[{name:'series',y:[1,2]}],layout);
  assert.equal(h.recorded().layout,layout);
});
test('transport season follows latest data, including leap days and ISO week rollover', () => {
  const code=fs.readFileSync(path.join(__dirname,'../static/transport-demand/charts.js'),'utf8');
  const ctx={window:{},module:{exports:{}}};
  vm.runInNewContext(code,ctx);
  const {latestSeasonYear}=ctx.module.exports;
  assert.equal(latestSeasonYear([{date:'2024-02-29'},{date:'2026-12-30'}],false),2026);
  assert.equal(latestSeasonYear([{date:'2027-01-03'}],true),2026);
  assert.equal(latestSeasonYear([{date:'2027-01-10'}],true),2027);
});
