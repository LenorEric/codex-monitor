const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const { test } = require("node:test");
const { performance } = require("node:perf_hooks");

const script = fs.readFileSync(`${__dirname}/dashboard.html`, "utf8").match(/<script>([\s\S]*?)<\/script>/)[1].split("restoreSelections();setupControls();setupDataView();")[0];
const flush = () => new Promise(resolve => setImmediate(resolve));

test("unmanaged skill descriptions label their checkboxes and selections survive refreshes", () => {
    const management = fs.readFileSync(`${__dirname}/management.html`, "utf8");
    const scan = { addEventListener(_type, listener) { this.change = listener; } };
    const items = [{ name: "alpha", sources: ["agents"] }, { name: "broken", sources: ["codex"], error: "Invalid skill" }];
    const context = vm.createContext({ scan, document: { getElementById: () => scan }, escapeHtml: String, items });
    const start = management.indexOf('const scan=document.getElementById("scan");');
    vm.runInContext(management.slice(start, management.indexOf("function render(){", start)) + "\nrenderUnmanagedSkills(items);", context);
    assert.match(scan.innerHTML, /<label class="row"><input type="checkbox" data-scan="alpha" checked><span class="grow"><b>alpha/);
    assert.match(scan.innerHTML, /data-scan="broken" disabled/);
    scan.change({ target: { dataset: { scan: "alpha" }, checked: false } });
    items.push({ name: "beta", sources: ["codex"] });
    vm.runInContext("renderUnmanagedSkills(items);", context);
    assert.doesNotMatch(scan.innerHTML, /data-scan="alpha" checked/);
    assert.match(scan.innerHTML, /data-scan="beta" checked/);
});

test("post-operation status refresh waits for an earlier poll", async () => {
    const management = fs.readFileSync(`${__dirname}/management.html`, "utf8");
    const start = management.indexOf("function load(showError");
    const requests = [];
    const context = vm.createContext({ loading: null, refreshStatus: () => new Promise(resolve => requests.push(resolve)) });
    vm.runInContext(management.slice(start, management.indexOf("async function refreshStatus", start)), context);
    const old = vm.runInContext("load()", context);
    const current = vm.runInContext("load(false,true)", context);
    assert.equal(requests.length, 1);
    requests[0]();
    await old;
    await flush();
    assert.equal(requests.length, 2);
    requests[1]();
    await current;
});

test("usage and spending folds require the configured width savings", () => {
    const h = harness();
    h.run(`usageTimeFoldMetrics=ranges=>ranges.map(range=>({...range,width:10}));
        usageTimeFoldCandidates=()=>[{start:100,end:100+candidateWidth,duration:candidateWidth,kind:candidateKind}];
        costTimeFoldCandidates=()=>[{start:100,end:100+candidateWidth,duration:candidateWidth,kind:candidateKind}];
        candidateWidth=0;candidateKind='gap';`);
    for (const [kind, threshold] of [["gap", 30], ["unchanged", 60], ["mixed", 60]]) {
        h.context.candidateKind = kind;
        for (const [width, expected] of [[threshold, 0], [threshold + 1, 1]]) {
            h.context.candidateWidth = width;
            assert.equal(h.run("usageTimeFolds([], 'fiveHour', null, 0, 43200, 0, 43200, 6).length"), expected, `${kind} usage at ${width}px`);
            assert.equal(h.run("costTimeFolds({start:0,end:43200}, [], 0, 43200, 6).length"), expected, `${kind} spending at ${width}px`);
        }
    }
});

test("folding starts at twelve hours for usage and spending", () => {
    const h = harness();
    h.run(`usageTimeFoldMetrics=ranges=>ranges.map(range=>({...range,width:10}));
        usageTimeFoldCandidates=()=>[{start:100,end:1000,duration:900,kind:'gap'}];
        costTimeFoldCandidates=()=>[{start:100,end:1000,duration:900,kind:'gap'}];`);
    for (const [span, expected] of [[43199, 0], [43200, 1]]) {
        h.context.span = span;
        assert.equal(h.run("usageTimeFolds([], 'fiveHour', null, 0, span, 0, span, 6).length"), expected);
        assert.equal(h.run("costTimeFolds({start:0,end:span}, [], 0, span, 6).length"), expected);
    }
});

test("flat usage folds preserve gaps in other selected accounts", () => {
    const h = harness();
    h.run(`point=(timestamp,value)=>({timestamp,fiveHour:{continuous:value}});
        groups=[['a',[point(23400,0),point(37000,0),point(38000,3)]],['b',[point(0,0),{...point(38000,0),breakBefore:false}]]];
        valueOf=point=>point.fiveHour.continuous;`);
    assert.deepEqual(JSON.parse(h.run("JSON.stringify(usageTimeFoldCandidates(groups,'fiveHour',valueOf,0,38000,false,true).map(({start,end})=>[start,end]))")), [[23400, 37000]]);
    assert.deepEqual(JSON.parse(h.run("JSON.stringify(usageTimeFoldCandidates(groups,'fiveHour',valueOf,0,38000,true,true).map(({start,end})=>[start,end]))")), [[0, 37000]]);
    assert.ok(h.run("usageTimeFolds(groups,'fiveHour',valueOf,0,43200,0,800,6,false,true).length") > 0);
    assert.equal(h.run("usageTimeFoldCandidates(groups,'fiveHour',valueOf,0,38000,true,false).length"), 0);
    h.run("groups[1][1]=[point(23400,0),point(37000,0),point(38000,3)]");
    assert.deepEqual(JSON.parse(h.run("JSON.stringify(usageTimeFoldCandidates(groups,'fiveHour',valueOf,0,38000,false,true).map(({start,end})=>[start,end]))")), [[23400, 37000]]);
    assert.deepEqual(JSON.parse(h.run("JSON.stringify(usageTimeFoldCandidates(groups,'fiveHour',valueOf,0,38000,true,false).map(({start,end})=>[start,end]))")), [[0, 23400]]);
});

test("reset baselines stay in their window and sort before simultaneous observations", () => {
    const h = harness();
    h.run(`payload.quotaPoints=[
        {timestamp:0,usageAccountId:'a',fiveHour:{continuous:90},sevenDay:{continuous:10}},
        {timestamp:60,usageAccountId:'a',fiveHour:{continuous:10},sevenDay:{continuous:12}},
        {timestamp:60,usageAccountId:'a',resetWindow:'fiveHour',fiveHour:{continuous:0},sevenDay:{continuous:null}}];
        updateAccountControls(payload.quotaPoints)`);
    assert.deepEqual(JSON.parse(h.run("JSON.stringify(costTimeUsageSeries(0,60).map(item=>item.points.map(item.valueOf)))")), [[90, 0, 10], [10, 12]]);
    assert.equal(h.run("usageTimeAccountTotal(payload.quotaPoints,point=>point.fiveHour.continuous)"), 10);
    assert.equal(h.run("costTimeUsageSeries(61,62)[1].points[0].sevenDay.continuous"), 12);
});

test("cost dots keep at least 10px between centers within each account", () => {
    const h = animationHarness();
    h.elements.get("scatter5h").getBoundingClientRect = () => ({ width: 166, height: 300 });
    h.run(`selected='All';
        mergePoints=[0,8,11,19,28,47,57,100].map((timestamp,index)=>({timestamp,costPer100PercentUsd:index%2?50:100,deltaPercent:index%2?2:1,deltaCostUsd:1}));
        drawDeltaChart('scatter5h','','',mergePoints)`);
    const points = JSON.parse(h.run("JSON.stringify(chartStates.scatter5h.series[0].points)"));
    assert.deepEqual(points.map(point => point.rawKeys), [["0", "8", "11"], ["19", "28"], ["47"], ["57"], ["100"]]);
    assert.ok(points.slice(1).every((point, index) => point.x - points[index].x >= 10));
    assert.equal(points[3].x - points[2].x, 10);
    assert.deepEqual(points.map(point => point.ref.costPer100PercentUsd), [75, 2 / 3 * 100, 50, 100, 50]);
    assert.equal(points.reduce((sum, point) => sum + point.ref.deltaPercent, 0), 12);
    assert.equal(points.reduce((sum, point) => sum + point.ref.deltaCostUsd, 0), 8);
});

function harness(overrides = {}) {
    const elements = new Map(), noop = () => {};
    const element = id => {
        if (!elements.has(id)) elements.set(id, { value: "", textContent: "", style: { setProperty(name, value) { this[name] = value; } }, dataset: {}, width: 800, height: 300,
            classList: { add: noop, remove: noop, toggle: noop, contains: () => false },
            replaceChildren(...children) { this.children = children; this.textContent = children.map(child => child.textContent || "").join(" "); },
            append(...children) { this.textContent += children.map(child => typeof child === "string" ? child : child.textContent || "").join(""); }, appendChild(child) { (this.children ??= []).push(child); }, setAttribute: noop,
            getContext: () => ({ clearRect: noop }), getBoundingClientRect: () => ({ top: 0, bottom: 300, width: 800, height: 300 }) });
        return elements.get(id);
    };
    const context = vm.createContext({ console, performance, URLSearchParams, setTimeout, clearTimeout, requestAnimationFrame: () => 0, cancelAnimationFrame: noop, addEventListener: noop,
        innerHeight: 900, document: { hidden: false, getElementById: element, createElement: () => element(Symbol()), querySelectorAll: () => [] }, ...overrides });
    vm.runInContext(script, context);
    const drawAll = vm.runInContext("drawAll", context);
    vm.runInContext("selected='Date';selectedDate='2030-01-01';drawAll=()=>{drawCount++};connectLive=()=>{};", context);
    context.drawCount = 0;
    return { context, elements, drawAll, run: source => vm.runInContext(source, context) };
}

function animationHarness() {
    const frames = new Map();
    let nextFrame = 0;
    const h = harness({ devicePixelRatio: 1, matchMedia: () => ({ matches: false }),
        requestAnimationFrame: callback => { frames.set(++nextFrame, callback); return nextFrame; },
        cancelAnimationFrame: id => frames.delete(id), getComputedStyle: () => ({ getPropertyValue: () => "#aabbcc" }) });
    const context = canvas => new Proxy({ canvas, images: [], globalAlpha: 1,
        measureText: text => ({ width: String(text).length * 6, actualBoundingBoxAscent: 8, actualBoundingBoxDescent: 2 }),
        drawImage(layer) { this.images.push({ layer, alpha: this.globalAlpha }); } }, { get: (target, key) => key in target ? target[key] : () => {} });
    const attach = canvas => { const ctx = context(canvas); canvas.getContext = () => ctx; return canvas; };
    const createElement = h.context.document.createElement;
    h.context.document.createElement = tag => tag === "canvas" ? attach(createElement(tag)) : createElement(tag);
    for (const id of ["usageTime5h", "usageTime7d", "costTime", "scatter5h", "scatter7d"]) attach(h.context.document.getElementById(id));
    return { ...h, frames, finish() {
        while (frames.size) { const pending = [...frames.values()]; frames.clear(); pending.forEach(callback => callback(performance.now() + 2000)); }
    } };
}

test("double-clicking the date field returns to today, then toggles the full-day axis", () => {
    const h = harness(), transitions = [];
    h.context.drawAll = animate => { transitions.push(animate); };
    h.run("load=()=>{drawCount++};setupControls()");
    const input = h.elements.get("rangeDate"), today = h.run("localDateValue(new Date())");
    input.getBoundingClientRect = () => ({ right: 138 });
    input.matches = () => false;
    input.ondblclick({ clientX: 120 });
    assert.notEqual(input.value, today, "the native picker button does not change the chart");
    input.matches = selector => selector === ":open";
    input.ondblclick({ clientX: 40 });
    assert.notEqual(input.value, today, "the open picker does not change the chart");
    input.matches = () => false;
    input.ondblclick({ clientX: 40 });
    assert.equal(input.value, today);
    assert.equal(h.run("fullDayTimeDomain()"), null);
    input.ondblclick({ clientX: 40 });
    assert.deepEqual(Array.from(h.run("fullDayTimeDomain()")), Array.from(h.run("Object.values(selectedDateBounds()).map(value=>value/1000)")));
    input.ondblclick({ clientX: 40 });
    assert.equal(h.run("fullDayTimeDomain()"), null);
    assert.equal(h.context.drawCount, 1);
    assert.deepEqual(transitions, [true, true]);
});

test("full-day charts end at next midnight and keep future data off the plots", () => {
    const h = animationHarness(), now = new Date(2030, 0, 1, 12).getTime();
    h.context.Date = class extends Date {
        constructor(...args) { super(...(args.length ? args : [now])); }
        static now() { return now; }
    };
    h.context.setTimeout = callback => callback();
    h.run(`fullDayDate=selectedDate;
        fixture=[Date.now()/1000-60,Date.now()/1000+60];
        payload.quotaPoints=fixture.map((timestamp,index)=>({timestamp,usageAccountId:'a',fiveHour:{continuous:index+10}}));
        payload.costUsage.fiveHour=fixture.map((timestamp,index)=>({timestamp,usageAccountId:'a',deltaPercent:1,deltaCostUsd:index+1,costPer100PercentUsd:index+1}));
        payload.costTime=fixture.map((timestamp,index)=>({timestamp,usageAccountId:'a',costByModelUsd:{m:index+1}}));
        costTimeMode='cumulative';`);
    h.context.drawAll = h.drawAll;
    h.run("drawAll()");
    h.finish();
    const bounds = Array.from(h.run("fullDayTimeDomain()"));
    assert.deepEqual(Array.from(h.run("JSON.parse(chartStates.scatter5h.renderSignature).slice(3,5)")), bounds);
    assert.equal(h.run("chartStates.scatter5h.series[0].points.length"), 1);
    assert.equal(h.run("usageTimeChartStates.usageTime5h.series[0].points.length"), 1);
    assert.ok(h.run("usageTimeChartStates.usageTime5h.series[0].points[0].x < (CHART_MARGINS.l+800-CHART_MARGINS.r)/2"));
    assert.deepEqual(Array.from(h.run("JSON.parse(costTimeRenderSignature).slice(4,6)")), bounds);
    assert.equal(h.run("costTimeSeries().total"), 1);
    assert.ok(h.run("costTimeSeries().buckets.at(-1).end <= Date.now()/1000"));
});

test("local to merged keeps identical charts still despite different transport IDs", () => {
    const h = animationHarness(), fixture = bulkFixture(), start = new Date(2030, 0, 1).getTime() / 1000;
    for (const view of ["local", "merged"]) {
        const data = fixture.accounts[0][view];
        data.tokens = [[view, start + 100, [[0, "default", 10, 5, 2, 1, 100000000]]]];
        data["usage:7d"] = [[view, start, start + 200, 20, 1, 1], [view + "2", start + 300, start + 400, 30, 1, 0]];
        data["usage:5h"] = [];
        data["chart:7d"] = [[view, start, start + 300, start + 100, 1, 10, [[0, 100000000, 10]]]];
    }
    h.context.fixture = fixture;
    h.run(`dataView='local';acceptBulk(fixture);updateAccountControls(payload.quotaPoints);
        drawUsageTimeChart('usageTime7d','sevenDay',payload.quotaPoints);drawCostTimeChart();
        drawDeltaChart('scatter7d','', '#aabbcc',payload.costUsage.sevenDay);`);
    const signature = h.run("usageTimeChartStates.usageTime7d.renderSignature");
    h.run(`dataView='merged';showBulkView();
        drawUsageTimeChart('usageTime7d','sevenDay',payload.quotaPoints,true);drawCostTimeChart(true);
        drawDeltaChart('scatter7d','', '#aabbcc',payload.costUsage.sevenDay,true);`);
    assert.equal(h.run("usageTimeChartStates.usageTime7d.renderSignature"), signature);
    assert.equal(h.frames.size, 0, "identical rendered results must not schedule animation");
    assert.equal(typeof h.elements.get("costTime").onmousemove, "function", "tooltips remain usable");
    h.run("payload.costTime[0].costByModelUsd['model-x']=2;drawCostTimeChart(true)");
    assert.equal(h.frames.size, 1, "changed spending still animates");
    h.finish();
    h.run("drawCostTimeChart(true)");
    assert.equal(h.frames.size, 0);
    h.run("costTimeMode='cumulative';drawCostTimeChart(true)");
    assert.equal(h.frames.size, 1, "mode changes still animate");
    h.finish();
});

test("changed quota curves preserve shared segments and identical labels across transport IDs", () => {
    const h = animationHarness();
    h.run(`collapseUsageGaps=false;collapseUsageFlat=false;
        payload.quotaPoints=[10,20,30,40].map((value,index)=>({_key:'local'+index,timestamp:index*60,usageAccountId:'a',sevenDay:{continuous:value}}));
        drawUsageTimeChart('usageTime7d','sevenDay',payload.quotaPoints);`);
    const previous = JSON.parse(h.run("JSON.stringify(usageTimeChartStates.usageTime7d.series[0].points.map(p=>[p.x,p.y]))"));
    h.run(`payload.quotaPoints=payload.quotaPoints.map((point,index)=>({...point,_key:'merged'+index,sevenDay:{continuous:index===2?35:point.sevenDay.continuous}}));
        drawUsageTimeChart('usageTime7d','sevenDay',payload.quotaPoints,true);`);
    assert.equal(h.frames.size, 1, "changed quota still animates");
    assert.equal(h.run("usageTimeChartStates.usageTime7d.series[0].alpha"), 1, "shared curve must not fade in");
    assert.deepEqual(JSON.parse(h.run("JSON.stringify(usageTimeChartStates.usageTime7d.series[0].points.slice(0,2).map(p=>[p.x,p.y]))")), previous.slice(0, 2));
    const labelImages = h.run("usageTimeChartStates.usageTime7d.labelLayer.getContext('2d').images");
    assert.equal(labelImages.length, 1, "identical labels are drawn once without crossfade");
    assert.equal(labelImages[0].alpha, 1);
    h.finish();
    assert.notEqual(h.run("usageTimeChartStates.usageTime7d.series[0].points[2].y"), previous[2][1]);
});

function offscreenChartHarness() {
    const scheduled = [], draws = [];
    const h = harness({ requestAnimationFrame: callback => scheduled.push(callback), setTimeout: callback => scheduled.push(callback),
        IntersectionObserver: class { observe() {} unobserve() {} } });
    h.context.drawAll = h.drawAll;
    h.context.css = () => "blue";
    h.context.drawUsageTimeChart = (id, period, points, animate) => draws.push({ id, range: h.run("selected"), animate });
    h.context.drawDeltaChart = (id, title, color, points, animate) => draws.push({ id, range: h.run("selected"), animate });
    h.context.drawCostTimeChart = animate => draws.push({ id: "costTime", range: h.run("selected"), animate });
    for (const id of ["usageTime5h", "usageTime7d", "scatter5h", "scatter7d", "costTime"]) {
        h.context.document.getElementById(id).getBoundingClientRect = () => ({ top: 1200, bottom: 1500, width: 800, height: 300 });
    }
    return { ...h, draws, drain: () => { while (scheduled.length) scheduled.shift()(); } };
}

test("a newer scope cancels queued chart draws and updates all charts offscreen", () => {
    const h = offscreenChartHarness();
    h.run("drawAll(true);selected='All';drawAll(true)");
    h.drain();
    assert.deepEqual(h.draws, ["usageTime5h", "usageTime7d", "scatter5h", "scatter7d", "costTime"].map(id => ({ id, range: "All", animate: true })));
});

test("cost time bins preserve hourly sums, gaps, exact filters and independent totals", () => {
    const h = harness();
    h.run(`selected='24h';payload={costTimeResolution:3600,costTimeBounds:[1800,10801],costTime:[
        {timestamp:1799,usageAccountId:'a',costByModelUsd:{m:100}},
        {timestamp:1800,usageAccountId:'a',costByModelUsd:{m:.1,n:2}},
        {timestamp:3601,usageAccountId:'a',costByModelUsd:{m:.2}},
        {timestamp:10800,usageAccountId:'b',costByModelUsd:{m:3}},
        {timestamp:10802,usageAccountId:'a',costByModelUsd:{m:100}}],
        costTimeTotals:[{usageAccountId:'a',costByModelUsd:{m:.3,n:2}},{usageAccountId:'b',costByModelUsd:{m:3}}]};`);
    const series = () => JSON.parse(h.run("JSON.stringify(costTimeSeries())"));
    assert.deepEqual(series().buckets.map(row => row.amount), [2.1, .2, 0, 3]);
    assert.equal(series().total, 5.3);
    assert.equal(series().buckets.at(-1).cumulative, 5.3);
    assert.equal(series().buckets[0].start, 1800);
    h.run("selectedModels=new Set(['m']);selectedAccounts=new Set(['a']);normalizedUsage=true;collapseUsageGaps=true;");
    assert.deepEqual(series().buckets.map(row => row.amount), [.1, .2]);
    assert.equal(series().total, .3);
    assert.equal(series().buckets.at(-1).cumulative, .3);
    h.run("payload.costTime=[]");
    assert.equal(series().total, .3);
    assert.equal(series().buckets.length, 0);
});

test("cost time retains zero events, uses daily bins and bounds All history", () => {
    const h = harness();
    h.run("selected='7d';payload={costTimeResolution:86400,costTimeBounds:[0,86401],costTime:[{timestamp:0,usageAccountId:'a',costByModelUsd:{m:0}},{timestamp:86401,usageAccountId:'a',costByModelUsd:{m:2}}]}");
    assert.equal(h.run("costTimeSeries().seconds"), 86400);
    assert.equal(h.run("costTimeSeries().buckets[0].amount"), 0);
    assert.equal(h.run("costTimeSeries().buckets[1].cumulative"), 2);
    h.run("selected='All';payload.costTimeBounds=[0,86400*10000];");
    assert.ok(h.run("costTimeSeries().buckets.length") <= 200);
    assert.equal(h.run("costTimeSeries().seconds%86400"), 0);
    assert.equal(h.run("costTimeMode"), "spending");
    h.run("setupCostTimeControls()");
    h.elements.get("costTimeCumulative").onclick();
    assert.equal(h.run("costTimeMode"), "cumulative");
    assert.equal(h.context.drawCount, 1);
});

test("cost time canvas renders bars, cumulative mode and interval tooltips", () => {
    const h = harness(), bars = [], lines = [], labels = [];
    const noop = () => {};
    h.context.devicePixelRatio = 1;
    h.context.getComputedStyle = () => ({ getPropertyValue: () => "#f3a43b" });
    h.elements.get("costTime") ?? h.run("document.getElementById('costTime')");
    h.elements.get("costTime").getContext = () => ({ clearRect: noop, setTransform: noop, measureText: () => ({ width: 30 }), beginPath: noop, stroke: noop,
        moveTo: noop, lineTo: (x, y) => lines.push([x, y]), fillRect: (...args) => bars.push(args), fillText: text => labels.push(text) });
    h.context.renderTip = (_tip, rows) => { h.context.tooltipRows = rows; };
    h.context.positionTip = noop;
    h.run("selected='24h';payload={costTimeResolution:3600,costTimeBounds:[0,7200],costTime:[{timestamp:1,usageAccountId:'a',costByModelUsd:{m:2}},{timestamp:3601,usageAccountId:'a',costByModelUsd:{m:3}}]};drawCostTimeChart()");
    assert.equal(bars.length, 2);
    assert.ok(bars[0][2] > 0 && bars[0][3] > 0);
    assert.match(h.elements.get("costTimeTotal").textContent, /5/);
    h.elements.get("costTime").onmousemove({ offsetX: 60, offsetY: 30 });
    assert.ok(h.context.tooltipRows.some(row => String(row).includes("Spending: $2")));
    assert.ok(h.context.tooltipRows.some(row => String(row).includes("M: $2 (Cum.")));
    assert.ok(h.context.tooltipRows.every(row => !String(row).includes("%")));
    h.run("costTimeMode='cumulative';drawCostTimeChart()");
    assert.ok(lines.length > 0);
    h.elements.get("costTime").onmousemove({ offsetX: 60, offsetY: 30 });
    assert.ok(h.context.tooltipRows.every(row => !String(row).includes("%")));
    h.run("payload.costTime=[];drawCostTimeChart()");
    assert.ok(labels.includes("No timestamped cost events for the selected scope"));
});

test("cost intervals follow plot width and allow arbitrary integer minutes, hours and days", () => {
    const h = harness();
    h.run("selected='All';payload={costTimeResolution:60,costTimeBounds:[0,18000],costTime:[{timestamp:0,usageAccountId:'a',costByModelUsd:{m:1}},{timestamp:18000,usageAccountId:'a',costByModelUsd:{m:0}}]}");
    assert.equal(h.run("costTimeSeries(1300).seconds"), 7 * 60);
    assert.equal(h.run("costTimeSeries(1200).seconds"), 8 * 60);
    assert.equal(h.run("costTimeSeries(360).seconds"), 25 * 60);
    assert.equal(h.run("costTimeSeries(520).total"), 1);
    h.run("payload.costTimeBounds=[0,7*86400];payload.costTime[1].timestamp=7*86400;payload.costTimeResolution=3600");
    assert.equal(h.run("costTimeSeries(1200).seconds"), 4 * 3600);
    h.run("payload.costTimeBounds=[0,30*86400];payload.costTime[1].timestamp=30*86400");
    assert.equal(h.run("costTimeSeries(1200).seconds"), 18 * 3600);
    h.run("payload.costTimeBounds=[0,700*86400];payload.costTime[1].timestamp=700*86400;payload.costTimeResolution=86400");
    assert.equal(h.run("costTimeSeries(1200).seconds"), 18 * 86400);
    assert.equal(h.run("costTimeSeries(1200).buckets.length"), 39);
});

test("cost time trims empty edges after filtering and preserves interior gaps and zero records", () => {
    const h = harness();
    h.run(`selected='All';payload={costTimeResolution:60,costTimeBounds:[0,3600],costTime:[
        {timestamp:60,usageAccountId:'b',costByModelUsd:{m:9}},
        {timestamp:610,usageAccountId:'a',costByModelUsd:{m:1}},
        {timestamp:850,usageAccountId:'a',costByModelUsd:{m:0}},
        {timestamp:1800,usageAccountId:'a',costByModelUsd:{n:2}}]};
        selectedAccounts=new Set(['a']);selectedModels=new Set(['m']);`);
    assert.deepEqual(JSON.parse(h.run("JSON.stringify(costTimeSeries().buckets.map(row=>row.amount))")), [1, 0, 0, 0, 0]);
    assert.equal(h.run("costTimeSeries().start"), 600);
    assert.equal(h.run("costTimeSeries().end"), 900);
    assert.equal(h.run("costTimeSeries().total"), 1);
    h.run("payload.costTime=[payload.costTime[1]]");
    assert.equal(h.run("costTimeSeries().buckets.length"), 1);
    assert.equal(h.run("costTimeSeries().end-costTimeSeries().start"), 60);
    h.run("selected='Date';payload.costTimeBounds=[600,610]");
    assert.equal(h.run("costTimeSeries().buckets.length"), 0);
});

test("trimmed cost edges retain complete display intervals across plot widths", () => {
    const h = harness();
    h.run(`selected='All';payload={costTimeResolution:60,costTimeBounds:[0,7200],costTime:[
        {timestamp:610,usageAccountId:'a',costByModelUsd:{m:1}},
        {timestamp:3610,usageAccountId:'a',costByModelUsd:{m:2}}]}`);
    for (const width of [240, 520, 1200]) {
        const series = JSON.parse(h.run(`JSON.stringify(costTimeSeries(${width}))`));
        assert.equal(series.start % series.seconds, 0);
        assert.equal(series.end % series.seconds, 0);
        assert.equal(series.buckets[0].end - series.buckets[0].start, series.seconds);
        assert.equal(series.buckets.at(-1).end - series.buckets.at(-1).start, series.seconds);
        assert.equal(series.buckets[0].amount, 1);
        assert.equal(series.buckets.at(-1).amount, 2);
        assert.equal(series.total, 3);
    }
});

test("partial cost bar widths and hover boundaries follow actual durations", () => {
    const h = harness(), bars = [], noop = () => {};
    h.context.devicePixelRatio = 1;
    h.context.getComputedStyle = () => ({ getPropertyValue: () => "#f3a43b" });
    h.run("document.getElementById('costTime')");
    h.elements.get("costTime").getContext = () => ({ clearRect: noop, setTransform: noop, measureText: () => ({ width: 30 }), beginPath: noop, stroke: noop,
        moveTo: noop, lineTo: noop, fillRect: (...args) => bars.push(args), fillText: noop });
    h.context.renderTip = (_tip, rows) => { h.context.tooltipRows = rows; };
    h.context.positionTip = noop;
    h.run("selected='5h';payload={costTimeResolution:3600,costTimeBounds:[1800,9000],costTime:[{timestamp:1800,usageAccountId:'a',costByModelUsd:{m:1}},{timestamp:3600,usageAccountId:'a',costByModelUsd:{m:2}},{timestamp:9000,usageAccountId:'a',costByModelUsd:{m:3}}]};drawCostTimeChart()");
    assert.equal(bars.length, 3);
    assert.ok(Math.abs(bars[0][2] * 2 - bars[1][2]) < 1e-8);
    assert.ok(Math.abs(bars[0][2] - bars[2][2]) < 1e-8);
    assert.equal(h.run("costTimeSeries().buckets.at(-1).cumulative"), 6);
    h.elements.get("costTime").onmousemove({ offsetX: 260, offsetY: 30 });
    assert.ok(h.context.tooltipRows.includes("Spending: $2"));
});

function combinedCostHarness() {
    const h = harness();
    h.context.getComputedStyle = () => ({ getPropertyValue: name => ({ "--blue": "blue", "--green": "green", "--orange": "orange" }[name] || "gray") });
    h.run(`selected='24h';payload={costTimeBounds:[0,36000],costTimeTotals:[],quotaPoints:[
        {timestamp:0,usageAccountId:'a',fiveHour:{continuous:10,plan:'plus'},sevenDay:{continuous:1,plan:'plus'}},
        {timestamp:3600,usageAccountId:'a',fiveHour:{continuous:20,plan:'plus'},sevenDay:{continuous:2,plan:'plus'}},
        {timestamp:32400,usageAccountId:'a',fiveHour:{continuous:20,plan:'plus'},sevenDay:{continuous:2,plan:'plus'}},
        {timestamp:36000,usageAccountId:'a',fiveHour:{continuous:30,plan:'plus'},sevenDay:{continuous:3,plan:'plus'}}]};
        fixture={start:0,end:36000,buckets:[{start:0,end:3600,amount:1},{start:3600,end:32400,amount:0},{start:32400,end:36000,amount:2}]};updateAccountControls(payload.quotaPoints);`);
    return h;
}

test("cumulative cost chart carries quota usage across resets independently", () => {
    const h = combinedCostHarness();
    h.run(`payload.quotaPoints=[5,0,5,6,0,3].map((value,index)=>({timestamp:index*60,usageAccountId:'a',
        fiveHour:{continuous:value,multiplier:2},sevenDay:{continuous:[2,0,1,0,0,4][index],multiplier:1}}));
        payload.quotaPoints.push(...[10,0,4,5,0,1].map((value,index)=>({timestamp:index*60,usageAccountId:'b',fiveHour:{continuous:value}})));
        updateAccountControls(payload.quotaPoints);costTimeMode='cumulative';`);
    const values = expression => JSON.parse(h.run(`JSON.stringify(${expression})`));
    assert.deepEqual(values("costTimeUsageSeries(0,300)[0].points.map(costTimeUsageSeries(0,300)[0].valueOf)"), [5, 5, 10, 11, 11, 14]);
    assert.deepEqual(values("costTimeUsageSeries(0,300)[1].points.map(costTimeUsageSeries(0,300)[1].valueOf)"), [2, 2, 3, 3, 3, 7]);
    assert.deepEqual(values("costTimeUsageSeries(0,300)[2].points.map(costTimeUsageSeries(0,300)[2].valueOf)"), [10, 10, 14, 15, 15, 16]);
    h.run("normalizedUsage=true");
    assert.deepEqual(values("costTimeUsageSeries(0,300)[0].points.map(costTimeUsageSeries(0,300)[0].valueOf)"), [10, 10, 20, 22, 22, 28]);
    h.run("costTimeMode='spending';normalizedUsage=false");
    assert.deepEqual(values("costTimeUsageSeries(0,300)[0].points.map(costTimeUsageSeries(0,300)[0].valueOf)"), [5, 0, 5, 6, 0, 3]);
});

test("cumulative cost chart preserves missing quota readings and curve breaks", () => {
    const h = combinedCostHarness();
    h.run(`payload.quotaPoints=[5,0,null,0,3].map((value,index)=>({timestamp:index*60,usageAccountId:'a',
        breakBefore:index===1,fiveHour:{continuous:value}}));updateAccountControls(payload.quotaPoints);costTimeMode='cumulative';
        usage=costTimeUsageSeries(0,240)[0];`);
    assert.deepEqual(JSON.parse(h.run("JSON.stringify(usage.points.map(usage.valueOf))")), [5, 5, null, 5, 8]);
    assert.equal(h.run("costTimeUsageAt(usage,30)"), null);
    assert.equal(h.run("costTimeUsageAt(usage,210)"), 6.5);
});

test("combined chart collapses only zero spending with BOTH quota windows unchanged", () => {
    const h = combinedCostHarness();
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,36000)).length"), 1);
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,36000))[0].start"), 3600);
    assert.equal(h.run("costTimeFolds(fixture,costTimeUsageSeries(0,36000),0,1000,6).length"), 0);
    h.run("fixture.buckets[1].amount=1");
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,36000)).length"), 0);
    h.run("fixture.buckets[1].amount=0;payload.quotaPoints[2].sevenDay.continuous=2.1");
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,36000)).length"), 0);
    h.run("payload.quotaPoints[2].sevenDay.continuous=2;payload.quotaPoints[2].fiveHour.continuous=21");
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,36000)).length"), 0);
    h.run("payload.quotaPoints[2].fiveHour.continuous=20;collapseUsageGaps=false");
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,36000)).length"), 0);
    h.run("collapseUsageGaps=true;collapseUsageFlat=false");
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,36000)).length"), 1);
});

test("combined chart requires every account and does not treat missing quota as zero", () => {
    const h = combinedCostHarness();
    h.run("payload.quotaPoints.push(...payload.quotaPoints.map((point,index)=>({...point,usageAccountId:'b',fiveHour:{continuous:index,plan:'plus'}})));updateAccountControls(payload.quotaPoints)");
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,36000)).length"), 0);
    h.run("selectedAccounts=new Set(['a'])");
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,36000)).length"), 1);
    h.run("payload.quotaPoints[2].sevenDay.continuous=null;normalizedUsage=true");
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,36000)).length"), 0);
    assert.equal(h.run("costTimeUsageSeries(0,36000)[1].valueOf(payload.quotaPoints[2])"), null);
});

test("combined flat toggle and folded coordinates preserve active cost and time lookup", () => {
    const h = combinedCostHarness();
    h.run("fixture.end=43200;fixture.buckets=[{start:0,end:7200,amount:1},{start:7200,end:36000,amount:0},{start:36000,end:43200,amount:2}];payload.quotaPoints.forEach((point,index)=>{point.timestamp=[0,7200,36000,43200][index];point.breakBefore=false});");
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,43200))[0].kind"), "unchanged");
    h.run("collapseUsageFlat=false");
    assert.equal(h.run("costTimeFoldCandidates(fixture,costTimeUsageSeries(0,43200)).length"), 0);
    h.run("collapseUsageFlat=true;folds=costTimeFolds(fixture,costTimeUsageSeries(0,43200),0,1000,6);scale=usageTimeScale(0,43200,folds,0,1000)");
    assert.ok(h.run("folds.length") > 0);
    assert.ok(h.run("Math.abs(scale.timestampAt(scale.x(18000))-18000)") < 1e-6);
    assert.ok(h.run("scale.x(7200)-scale.x(0)") > 150);
});

test("combined canvas keeps quota curves and excludes quota from cost tooltips", () => {
    const h = combinedCostHarness(), labels = [], strokes = [], noop = () => {};
    h.context.devicePixelRatio = 1;
    h.run("document.getElementById('costTime');payload.costTimeResolution=60;payload.costTime=[{timestamp:10,usageAccountId:'a',costByModelUsd:{m:1}}];collapseUsageGaps=false;collapseUsageFlat=false;");
    const ctx = { clearRect: noop, setTransform: noop, measureText: () => ({ width: 6 }), beginPath: noop, moveTo: noop, lineTo: noop, fillRect: noop,
        fillText: text => labels.push(text), stroke() { strokes.push({ color: this.strokeStyle, dash: [...(this.dash || [])] }); }, save: noop, restore: noop, rect: noop, clip: noop,
        setLineDash(value) { this.dash = value; } };
    h.elements.get("costTime").getContext = () => ctx;
    h.context.renderTip = (_tip, rows) => { h.context.tooltipRows = rows; };
    h.context.positionTip = noop;
    h.run("drawCostTimeChart()");
    assert.ok(labels.includes("100%"));
    assert.match(h.elements.get("costTimeLegend").textContent, /Spending.*5h.*7d/);
    assert.ok(strokes.some(stroke => stroke.color === "#4f8cff" && stroke.dash.join(",") === "6,4"));
    assert.ok(strokes.some(stroke => stroke.color === "#4f8cff" && stroke.dash.length === 0));
    h.elements.get("costTime").onmousemove({ offsetX: 55, offsetY: 30 });
    assert.ok(h.context.tooltipRows.every(row => typeof row !== "string" || !row.includes("%")));
    h.run("costTimeMode='cumulative';drawCostTimeChart()");
    h.elements.get("costTime").onmousemove({ offsetX: 55, offsetY: 30 });
    assert.ok(h.context.tooltipRows.every(row => typeof row !== "string" || !row.includes("%")));
    labels.length = 0;
    h.run("payload.quotaPoints.forEach((point,index)=>point.fiveHour.continuous=[80,0,80,90][index]);payload.costTime.push({timestamp:35999,usageAccountId:'a',costByModelUsd:{m:1}});drawCostTimeChart()");
    assert.ok(labels.includes("170%"), "the quota axis expands for cumulative values above 100%");
    h.run("payload.costTime=[];drawCostTimeChart()");
    assert.doesNotMatch(h.elements.get("costTimeLegend").textContent, /Spending|Cumulative/);
    assert.match(h.elements.get("costTimeLegend").textContent, /5h.*7d/);
    assert.ok(!labels.includes("No timestamped cost events for the selected scope"));
    h.run("payload.quotaPoints.forEach(point=>point.sevenDay.continuous=null);drawCostTimeChart()");
    assert.match(h.elements.get("costTimeLegend").textContent, /5h/);
    assert.doesNotMatch(h.elements.get("costTimeLegend").textContent, /7d/);
    h.run("payload.quotaPoints=[];updateAccountControls([]);drawCostTimeChart()");
    assert.equal(h.elements.get("costTimeLegend").textContent, "");
});

test("combined legend series reuse scope accounts and respect selected account filters", () => {
    const h = combinedCostHarness();
    h.run("payload.quotaPoints.push(...payload.quotaPoints.map(point=>({...point,usageAccountId:'outside-scope'})))");
    assert.equal(h.run("costTimeUsageSeries(0,36000).some(item=>item.accountId==='outside-scope')"), false);
    h.run("updateAccountControls(payload.quotaPoints);selectedAccounts=new Set(['outside-scope'])");
    assert.equal(h.run("costTimeUsageSeries(0,36000).every(item=>item.accountId==='outside-scope')"), true);
    h.run("selectedAccounts.clear();updateAccountControls(payload.quotaPoints.filter(point=>point.usageAccountId==='a'))");
    assert.equal(h.run("costTimeUsageSeries(0,36000).every(item=>item.accountId==='a')"), true);
});

test("chart accounts sort by current slot names and retain data order for duplicate names", () => {
    const h = combinedCostHarness();
    h.run(`payload.accounts={usageGroups:[{id:'z',label:'Slot 2'},{id:'a',label:'slot 2'},{id:'b',label:'Slot 10'}]};
        payload.accountLabels={z:'Old Z',a:'Old A',b:'Old B'};
        payload.quotaPoints=['b','z','a'].map(usageAccountId=>({timestamp:1,usageAccountId,accountLabel:'Historical',fiveHour:{continuous:1},sevenDay:{continuous:1}}));
        updateAccountControls(payload.quotaPoints)`);
    assert.deepEqual(JSON.parse(h.run("JSON.stringify(costTimeUsageSeries(0,2).filter(item=>item.label==='fiveHour').map(item=>item.accountId))")), ["z", "a", "b"]);
    h.run("payload.accounts.usageGroups[2].label='Slot 1'");
    assert.deepEqual(JSON.parse(h.run("JSON.stringify(costTimeUsageSeries(0,2).filter(item=>item.label==='fiveHour').map(item=>item.accountId))")), ["b", "z", "a"]);
    h.context.chart = (_id, series) => { h.context.scatterNames = series.map(item => item.name); };
    h.run("drawDeltaChart('scatter5h','',null,payload.quotaPoints.map(point=>({...point,deltaPercent:1,deltaCostUsd:1,costPer100PercentUsd:100})))");
    assert.deepEqual(Array.from(h.context.scatterNames), ["Slot 1", "Slot 2", "slot 2"]);
});

test("each account uses the same chart color for dashed 5h and solid 7d usage", () => {
    const h = combinedCostHarness();
    h.run("payload.quotaPoints.push(...payload.quotaPoints.map(point=>({...point,usageAccountId:'b'})));updateAccountControls(payload.quotaPoints);curveColors=new Map([['a','#aabbcc'],['b','#112233']])");
    const series = JSON.parse(h.run("JSON.stringify(costTimeUsageSeries(0,36000).map(({accountId,label,color,dash})=>({accountId,label,color,dash})))"));
    for (const [account, color] of [["a", "#aabbcc"], ["b", "#112233"]]) {
        assert.deepEqual(series.filter(item => item.accountId === account), [
            { accountId: account, label: "fiveHour", color, dash: [6, 4] },
            { accountId: account, label: "sevenDay", color, dash: [] },
        ]);
    }
});

test("combined usage preserves duplicate timestamp order and range edges", () => {
    const h = combinedCostHarness();
    h.run(`payload.quotaPoints=[
        {timestamp:10,usageAccountId:'a',fiveHour:{continuous:10},sevenDay:{continuous:10}},
        {timestamp:5,usageAccountId:'a',fiveHour:{continuous:5},sevenDay:{continuous:5}},
        {timestamp:10,usageAccountId:'a',fiveHour:{continuous:20},sevenDay:{continuous:20}},
        {timestamp:20,usageAccountId:'a',fiveHour:{continuous:30},sevenDay:{continuous:30}}];updateAccountControls(payload.quotaPoints)`);
    assert.deepEqual(JSON.parse(h.run("JSON.stringify(costTimeUsageSeries(10,10)[0].points.map(point=>[point.timestamp,point.fiveHour.continuous]))")), [[5, 5], [10, 10], [10, 20], [20, 30]]);
    assert.equal(h.run("costTimeUsageAt(costTimeUsageSeries(10,10)[0],10)"), 10);
    assert.equal(h.run("costTimeUsageAt(costTimeUsageSeries(10,10)[0],15)"), 25);
    assert.equal(h.run("costTimeUsageAt(costTimeUsageSeries(10,10)[0],4)"), null);
    assert.equal(h.run("costTimeUsageAt(costTimeUsageSeries(10,10)[0],21)"), null);
});

test("combined hover lookup keeps real gaps and honors precomputed compacted ranges", () => {
    const h = combinedCostHarness();
    h.run(`gapPoints=[
        {timestamp:0,fiveHour:{continuous:10}},
        {timestamp:20000,fiveHour:{continuous:30}}];
        gapItem={label:'fiveHour',points:gapPoints,valueOf:point=>point.fiveHour.continuous,compactedRanges:[]}`);
    assert.equal(h.run("costTimeUsageAt(gapItem,10000)"), null);
    h.run("gapPoints[1].compactedFrom=0;gapItem.compactedRanges=compactedUsageRanges(gapPoints)");
    assert.equal(h.run("costTimeUsageAt(gapItem,10000)"), 20);
});


test("account switch renders cached usage and reset times before another status poll", async () => {
    const h = harness();
    h.context.showMessage = () => ({ dismiss() {} });
    h.context.load = () => {};
    h.context.authenticatedAccountAction = async () => ({ accounts: { activeAccountId: "b", items: [] } });
    h.run(`applyCurrentStatus({accounts:{activeAccountId:"a",items:[]},accountStatuses:{
        a:{lastSample:{windows:{"5h":{usedPercent:10,resetAt:1893456000}}}},
        b:{lastSample:{windows:{"5h":{usedPercent:70,resetAt:1893460000},"7d":{usedPercent:80,resetAt:1893888000}}}}
    }})`);
    assert.equal(h.elements.get("usage5hValue").textContent, "10.0%");
    await h.run('performAccountAction("switch",{accountId:"b"})');
    assert.equal(h.elements.get("usage5hValue").textContent, "70.0%");
    assert.equal(h.elements.get("usage7dValue").textContent, "80.0%");
    assert.ok(h.elements.get("time5hReset").textContent.includes(new Date(1893460000000).toLocaleString()));
    assert.equal(h.run("currentStatus.accounts.activeAccountId"), "b");
});



function bulkFixture(){
    const view=()=>({quota:{'5h':30000,'7d':70000},tokens:[['b',100,[[0,'default',10,5,2,1,100000000]]]],legacy:[],
        'usage:5h':[['q',0,100,10,20,1]],'usage:7d':[['w',0,100,20,1,1]],'chart:5h':[],'chart:7d':[]});
    return {epoch:'e',cursors:{local:0,merged:0,state:0},models:['model-x'],state:{accounts:{activeAccountId:'slot',items:[{id:'slot',usageAccountId:'a',ready:true}],usageGroups:[{id:'a',label:'Nomei'}]}},accounts:[{id:'a',local:view(),merged:view()}]};
}
function chartSelectionHarness(){
    const h=animationHarness(), ids=["usageTime5h","usageTime7d","scatter5h","scatter7d","costTime"];
    const canvases=ids.map(id=>h.elements.get(id)), get=h.context.document.getElementById;
    const active=new Map(), preset=get("preset");
    preset.dataset.range="24h";
    for(const control of [preset,get("rangeDate")])control.classList.toggle=(name,value)=>active.set(control,value);
    h.context.document.querySelectorAll=selector=>selector===".chart"?canvases:selector==="[data-range]"?[preset]:[];
    let overlay=null;
    for(const canvas of canvases){
        canvas.getBoundingClientRect=()=>({left:20,top:40,width:800,height:300});
        canvas.addEventListener=(name,callback)=>{canvas[name]=callback};
        canvas.setPointerCapture=()=>{};
        canvas.parentElement={appendChild(node){overlay=node;node.remove=()=>{overlay=null}}};
    }
    const createElement=h.context.document.createElement;
    h.context.document.createElement=tag=>Object.assign(createElement(tag),{remove(){}});
    h.context.localStorage={getItem:()=>null,setItem(){}};
    h.context.sessionStorage={getItem:()=>h.saved??null,setItem:(_key,value)=>{h.saved=value}};
    h.run("setupControls();setupChartRangeSelection()");
    const pointer=(canvas,name,x,y=100)=>canvas[name]({clientX:x+20,clientY:y+40,isPrimary:true,button:0,pointerId:1});
    return {...h,ids,canvases,active,preset,pointer,getOverlay:()=>overlay,getSaved:()=>h.saved};
}

test("each chart selects one absolute range for all charts and summaries",()=>{
    const h=chartSelectionHarness(), start=new Date(2030,0,1).getTime()/1000, end=new Date(2030,0,2).getTime()/1000, span=end-start;
    const now=(end-60)*1000;
    h.context.Date=class extends Date{
        constructor(...args){super(...(args.length?args:[now]))}
        static now(){return now}
    };
    h.context.setTimeout=callback=>callback();
    h.context.drawAll=h.drawAll;
    const fixture=bulkFixture(), view=fixture.accounts[0].merged;
    const timestamps=[1/8,1/4,1/2,3/4,7/8].map(fraction=>start+fraction*span);
    view.tokens=timestamps.map((time,index)=>[index,time,[[0,"default",10,0,0,0,100000000]]]);
    for(const period of ["5h","7d"]){
        view["usage:"+period]=timestamps.map((time,index)=>[index,time,time,10+index,1,0]);
        view["chart:"+period]=timestamps.map((time,index)=>[index,time,time,time,1,1,[[0,100000000,1]]]);
    }
    h.context.fixture=fixture;
    const expected=[timestamps[1],timestamps[3]];
    for(const [index,canvas] of h.canvases.entries()){
        h.run('selected="Date";selectedDate="2030-01-01";fullDayDate=selectedDate;syncControls();acceptBulk(fixture)');
        h.finish();
        assert.equal(h.active.get(h.elements.get("rangeDate")),true);
        const [left,right]=h.run(`(({left,right})=>[left,right])(chartTimeAxes.get(document.getElementById("${h.ids[index]}")))`);
        const x=fraction=>left+(right-left)*fraction;
        h.pointer(canvas,"pointerdown",x(.75));
        h.pointer(canvas,"pointermove",x(.25));
        assert.ok(parseFloat(h.getOverlay().style.width)>0);
        h.pointer(canvas,"pointerup",x(.25));
        h.finish();
        assert.equal(h.getOverlay(),null);
        assert.equal(h.run("selected"),"Custom");
        assert.equal(h.active.get(h.elements.get("rangeDate")),false);
        assert.equal(h.active.get(h.preset),false);
        assert.deepEqual(JSON.parse(h.getSaved()).customTimeRange,expected);
        for(const id of h.ids)assert.deepEqual(Array.from(h.run(`chartTimeAxes.get(document.getElementById("${id}")).domain`)),expected);
        assert.equal(h.run("filteredTokenSessions(payload.tokenSessions).length"),3);
        assert.equal(h.run("filteredEvents(payload.costUsage.fiveHour).length"),3);
        assert.equal(h.run("quotaPointsInRange(payload.quotaPoints,quotaTimeDomain(payload.quotaPoints)).length"),6);
        assert.equal(h.run("costTimeSeries().total"),3);
    }
    h.run('selected="Date";customTimeRange=null;restoreSelections()');
    assert.deepEqual(Array.from(h.run("customTimeDomain()")),expected);
    h.preset.onclick();
    h.finish();
    assert.equal(h.run("customTimeDomain()"),null);
    assert.equal(h.active.get(h.preset),true);
});

test("chart selection uses the folded scale and rejects invalid gestures",()=>{
    const h=chartSelectionHarness(), [canvas,other]=h.canvases;
    h.context.load=()=>{};
    h.run('setChartTimeAxis(document.getElementById("usageTime5h"),800,300,CHART_MARGINS,[0,1000],[{start:200,end:800,duration:600,width:54}])');
    for(const [name,x,y] of [["pointerup",102,100],["pointerup",250,301],["pointercancel",250,100],["lostpointercapture",250,100]]){
        h.pointer(canvas,"pointerdown",100);
        h.pointer(canvas,"pointermove",250);
        h.pointer(canvas,name,x,y);
        assert.equal(h.getOverlay(),null);
        assert.equal(h.run("selected"),"Date");
    }
    h.pointer(canvas,"pointerdown",100,-1);
    h.pointer(canvas,"pointerup",250);
    h.pointer(other,"pointerdown",100);
    h.pointer(other,"pointerup",250);
    assert.equal(h.run("selected"),"Date");
    h.pointer(canvas,"pointerdown",0);
    h.pointer(canvas,"pointerup",415);
    assert.deepEqual(Array.from(h.run("customTimeDomain()")),[0,500]);
});

test('filter choices follow the date, rolling range and Local or Merged scope',()=>{
    const h=harness();h.context.drawAll=h.drawAll;
    const start=new Date(2030,0,1).getTime()/1000,end=new Date(2030,0,2).getTime()/1000;
    const fixture=bulkFixture();fixture.models=['current','old','remote','next-day'];
    const view=(timestamp,model)=>({...bulkFixture().accounts[0].local,
        tokens:[['t',timestamp,[[model,'default',10,0,0,0,100000000]]]],
        'usage:5h':[['q',timestamp,timestamp,10,1,1]],'usage:7d':[]});
    const empty={quota:{},tokens:[],legacy:[],'usage:5h':[],'usage:7d':[],'chart:5h':[],'chart:7d':[]};
    fixture.accounts=[{id:'a',local:view(start+3600,0),merged:view(start+3600,0)},
        {id:'old',local:view(start-86400,1),merged:view(start-86400,1)},
        {id:'remote',local:empty,merged:view(start+7200,2)},
        {id:'next',local:view(end,3),merged:view(end,3)}];
    h.context.fixture=fixture;h.run('dataView="local";acceptBulk(fixture)');
    const choices=id=>h.elements.get(id).children.map(button=>button.dataset.model??button.dataset.accountId).sort();
    assert.deepEqual(choices('models'),['all','current']);
    assert.deepEqual(choices('eventAccounts'),['a','all']);
    h.run('dataView="merged";showBulkView()');
    assert.deepEqual(choices('models'),['all','current','remote']);
    assert.deepEqual(choices('eventAccounts'),['a','all','remote']);
    h.run('dataView="local";selected="All";showBulkView()');
    assert.deepEqual(choices('models'),['all','current','next-day','old']);
    assert.deepEqual(choices('eventAccounts'),['a','all','next','old']);
    h.run('selected="24h";showBulkView()');
    assert.deepEqual(choices('models'),['all','current','next-day']);
    assert.deepEqual(choices('eventAccounts'),['a','all','next']);
});

test('bulk decoding preserves both quota windows and numeric times',()=>{
    const h=harness();h.context.bulkFixture=bulkFixture();h.run('acceptBulk(bulkFixture)');
    assert.equal(h.run('payload.costTime[0].totalCostUsd'),1);
    assert.equal(h.run('payload.tokenSessions[0].byModel["model-x"].usageTokens.freshInputTokens'),10);
    assert.equal(h.run('payload.quotaPoints.filter(p=>p.resetWindow==="fiveHour").length'),2);
    assert.equal(h.run('payload.quotaPoints.filter(p=>p.resetWindow==="sevenDay").length'),2);
    assert.equal(h.run('payload.quotaPoints[0].fiveHour.multiplier'),20);
    assert.equal(h.run('lastUpdateTimestamp'),100);
});
test("quota cards overlay the shorter provider and keep independent reset and update rows", () => {
    const h = harness();
    h.run(`const stamp=Date.now()/1000;
        const status={lastSample:{checkedAt:stamp-30,windows:{"5h":{usedPercent:72,resetAt:stamp+7200},"7d":{usedPercent:24}}},
            antigravity:{activeAccountId:"g",accounts:[{id:"g",checkedAt:stamp-60,windows:{
                "5h":{usedPercent:35,resetAt:new Date((stamp+3600)*1000).toISOString()},
                "7d":{usedPercent:24,resetAt:null}}}]}};
        applyCurrentStatus(status)`);
    const get = id => h.elements.get(id);
    assert.equal(get("usage5hValue").textContent, "72.0%");
    assert.equal(get("usage5hGeminiValue").textContent, "35.0%");
    assert.ok(Number(get("usage5hGeminiFill").style.zIndex) > Number(get("usage5hFill").style.zIndex));
    assert.equal(get("usage5hGeminiFill").dataset.overlap, "true");
    assert.equal(get("usage5hFill").dataset.overlap, "false");
    assert.ok(Number(get("time5hFill").style.zIndex) > Number(get("time5hGeminiFill").style.zIndex));
    assert.equal(get("usage7dFill").style.width, get("usage7dGeminiFill").style.width);
    assert.equal(get("usage7dGeminiFill").dataset.overlap, "true");
    assert.notEqual(get("time5hReset").textContent, get("time5hGeminiReset").textContent);
    assert.equal(get("time7dGeminiReset").textContent, "Reset: N/A");
    assert.match(get("status").textContent, /Last update · OpenAI: .+ · Gemini: .+/);
    h.run(`status.antigravity.accounts[0].windows["5h"].usedPercent=90;
        delete status.antigravity.accounts[0].windows["7d"];applyCurrentStatus(status)`);
    assert.ok(Number(get("usage5hFill").style.zIndex) > Number(get("usage5hGeminiFill").style.zIndex));
    assert.equal(get("usage5hFill").dataset.overlap, "true");
    assert.equal(get("usage7dGeminiRow").hidden, true);
    assert.equal(get("usage7dGeminiFill").style.width, "0%");
    assert.equal(get("usage7dGeminiFill").dataset.overlap, "false");
    assert.equal(get("time7dGeminiResetRow").hidden, true);
    h.run("applyCurrentStatus({...status,lastSample:null});updateLastUpdateAge()");
    assert.match(get("status").textContent, /OpenAI: N\/A · Gemini: .+/);
    assert.equal(get("usage5hValue").textContent, "N/A");
    assert.equal(get("usage5hGeminiValue").textContent, "90.0%");
});
test('switching range and view does not fetch history',async()=>{
    const h=harness({fetch(){throw new Error('unexpected request')}});h.context.bulkFixture=bulkFixture();h.run('acceptBulk(bulkFixture);dataView="local";selected="All"');await h.run('load(true)');
    assert.equal(h.run('payload.tokenSessions.length'),1);
});
test('live token additions are idempotent and independent by view',()=>{
    const h=harness();h.context.bulkFixture=bulkFixture();h.run('acceptBulk(bulkFixture)');
    h.context.packet={epoch:'e',stream:'local',seq:1,channel:'tokens',account:'a',data:[['new',200,[['model-x','default',20,0,0,0,200000000]]]]};
    h.run('applyLive(packet);applyLive(packet)');assert.equal(h.run('payload.costTime.length'),1);
    h.run('dataView="local";showBulkView()');assert.equal(h.run('payload.costTime.length'),2);
    assert.equal(h.run('payload.costTime.reduce((sum,row)=>sum+row.totalCostUsd,0)'),3);
});
test('chart attribution updates never change token totals',()=>{
    const h=harness();h.context.bulkFixture=bulkFixture();h.run('acceptBulk(bulkFixture)');
    h.context.packet={epoch:'e',stream:'merged',seq:1,channel:'chart:5h',account:'a',data:{set:[['i',0,100,50,1,10,[['model-x',100000000,10]]]],remove:[]}};
    h.run('applyLive(packet)');assert.equal(h.run('payload.costTime[0].totalCostUsd'),1);assert.equal(h.run('payload.costUsage.fiveHour[0].totalCostUsd'),1);
});
test('cost popup sums selected accounts and stops cumulative at mouse time',()=>{
    const h=harness();h.run(`payload={costTimeBounds:[0,100],costTime:[{timestamp:10,usageAccountId:'a',costByModelUsd:{m:1}},{timestamp:40,usageAccountId:'b',costByModelUsd:{m:2}},{timestamp:80,usageAccountId:'a',costByModelUsd:{m:3}}]}`);
    assert.deepEqual(JSON.parse(h.run('JSON.stringify(costModelHover(50,100,60))')),[{model:'m',spending:3,cumulative:3}]);
    h.run('selectedAccounts=new Set(["a"])');assert.deepEqual(JSON.parse(h.run('JSON.stringify(costModelHover(50,100,90))')),[{model:'m',spending:3,cumulative:4}]);
});

test('obsolete epoch packets cannot replace active data',()=>{
 const h=harness();h.context.bulkFixture=bulkFixture();h.run('acceptBulk(bulkFixture)');
 h.context.packet={epoch:'old',stream:'state',seq:100,channel:'state',data:{accounts:{activeAccountId:'old'}}};
 h.run('applyLive(packet)');assert.equal(h.run('currentStatus.accounts.activeAccountId'),'slot');
});

function extensionHarness(requestJson,overrides={}){
 const source=fs.readFileSync(`${__dirname}/extension.js`,'utf8');
 const context=vm.createContext({URL,requestJson,stableTooltip:()=>'',setTimeout,clearTimeout,...overrides});
 vm.runInContext(source.slice(source.indexOf('const TOOLTIP_HOVER_DELAY_SECONDS'),source.indexOf('function secondsAgo'))+';monitor=new PythonMonitor({show(){}});',context);
 return context;
}
test('extension shares the initial bulk request',async()=>{
 let finish,calls=0;const context=extensionHarness(()=>{calls++;return new Promise(resolve=>finish=resolve)});
 const first=vm.runInContext('monitor.getDashboard()',context),second=vm.runInContext('monitor.getDashboard()',context);
 assert.equal(calls,1);finish({state:{accounts:{items:[]}}});await Promise.all([first,second]);assert.equal(calls,1);
});
test('a delayed HTTP status cannot overwrite newer streamed state',async()=>{
 let finish;const context=extensionHarness(()=>new Promise(resolve=>finish=resolve));
 const response=vm.runInContext('monitor.getStatusResponse()',context);
 vm.runInContext('monitor.cachedStatus={newest:true};monitor.streamStatusReceived=true;',context);
 finish({payload:{newest:false}});assert.equal((await response).payload.newest,true);
});

test('a new account initializes before its first token packet',()=>{
 const h=harness();h.context.bulkFixture=bulkFixture();h.run('acceptBulk(bulkFixture)');
 h.context.metadata={epoch:'e',stream:'merged',seq:1,channel:'account',account:'new',data:{label:'New account'}};
 h.context.event={epoch:'e',stream:'merged',seq:2,channel:'tokens',account:'new',data:[['event',200,[['model-y','default',1,0,0,0,1]]]]};
 h.run('applyLive(metadata);applyLive(event)');assert.equal(h.run('payload.accountLabels.new'),'New account');assert.equal(h.run('payload.costTime.length'),2);
});

test('extension keeps state-only subscription snapshots out of dashboard replay',()=>{
 const sockets=[];class Socket{constructor(){this.callbacks={};sockets.push(this)}on(name,callback){this.callbacks[name]=callback}}
 const context=extensionHarness(()=>{}, {WebSocket:Socket});context.forwarded=0;
 vm.runInContext('monitor.onDashboardPacket=()=>forwarded++;monitor.connectStream()',context);
 sockets[0].callbacks.message(Buffer.from(JSON.stringify({type:'state',epoch:'e',cursors:{state:1},data:{}})));
 assert.equal(context.forwarded,0);
});

test('Gemini display smoothing shaves <=6% drops within 15m and preserves reset/Codex boundaries',()=>{
 const h=harness();
 const gem='v3:antigravity:test', codex='v3:codex';
 const mk=(account,rows)=>({
  epoch:'e',models:[],cursors:{state:0,local:0,merged:0},state:{accounts:{items:[]}},
  accounts:[{id:account,label:account,
   local:{quota:{},tokens:[],legacy:[],'usage:5h':rows,'usage:7d':[],'chart:5h':[],'chart:7d':[]},
   merged:{quota:{},tokens:[],legacy:[],'usage:5h':rows,'usage:7d':[],'chart:5h':[],'chart:7d':[]}}]
 });
 // 1) Single drop within 15m (40 -> 41 -> 40.2 -> 42) + outside 15m (t=3000: 45 -> t=4200: 43)
 h.context.fx1=mk(gem,[
  ['r0',0,0,40,1,1],['r1',300,300,41,1,0],['r2',600,600,40.2,1,0],['r3',900,900,42,1,0],
  ['r4',3000,3000,45,1,0],['r5',4200,4200,43,1,0]
 ]);
 h.run('acceptBulk(fx1)');
 assert.deepEqual(
  JSON.parse(h.run('JSON.stringify(payload.quotaPoints.map(p=>p.fiveHour.continuous))')),
  [40, 40.2, 40.2, 42, 45, 43]
 );
 assert.equal(h.run('usageTimeAccountTotal(payload.quotaPoints,p=>p.fiveHour.continuous).toFixed(1)'), '5.0');

 // 2) Consecutive drops (50 -> 48 -> 45 -> 42 within 15m) clamp each point to max(futureMin, orig - 6)
 h.context.fx2=mk(gem,[
  ['c0',0,0,50,1,1],['c1',300,300,48,1,0],['c2',600,600,45,1,0],['c3',900,900,42,1,0]
 ]);
 h.run('acceptBulk(fx2)');
 assert.deepEqual(
  JSON.parse(h.run('JSON.stringify(payload.quotaPoints.map(p=>p.fiveHour.continuous))')),
  [44, 42, 42, 42]
 );

 // 3) Boundaries (0% reset, breakBefore, >6% cliff) never shave across windows
 h.context.fx3=mk(gem,[
  ['b0',0,0,50,1,1],['b1',300,300,0,1,0],
  ['b2',600,600,30,1,1],['b3',900,900,28,1,1],
  ['b4',1200,1200,60,1,0],['b5',1500,1500,50,1,0]
 ]);
 h.run('acceptBulk(fx3)');
 assert.deepEqual(
  JSON.parse(h.run('JSON.stringify(payload.quotaPoints.map(p=>p.fiveHour.continuous))')),
  [50, 0, 30, 28, 60, 50]
 );

 // 4) Non-Gemini accounts (e.g. Codex) are never smoothed
 h.context.fx4=mk(codex,[['o0',0,0,40,1,1],['o1',300,300,41,1,0],['o2',600,600,40.2,1,0]]);
 h.run('acceptBulk(fx4)');
 assert.deepEqual(
  JSON.parse(h.run('JSON.stringify(payload.quotaPoints.map(p=>p.fiveHour.continuous))')),
  [40, 41, 40.2]
 );
});

test("full reset markers use the current account, quota window and future expiries", () => {
    const h = harness();
    const now = 1_800_000_000;
    h.context.now = now;
    h.run(`Date.now=()=>now*1000;
        const resetStatus={accounts:{activeAccountId:"slot-a",items:[{id:"slot-a",usageAccountId:"a"},{id:"slot-b",usageAccountId:"b"}]},
            accountStatuses:{
                "slot-a":{lastSample:{checkedAt:now,windows:{"5h":{usedPercent:10,resetAt:now+9000},"7d":{usedPercent:20,resetAt:now+86400}}}},
                "slot-b":{lastSample:{checkedAt:now,windows:{"5h":{usedPercent:15,resetAt:now+9000}}}}
            },fullResetExpiries:{a:[now,now+4500,now+9000],b:[now+9000]}};
        applyCurrentStatus(resetStatus);`);
    const get = id => h.elements.get(id);
    assert.equal(get("time5hFullResetMarker").style["--reset-position"], "75%");
    assert.equal(Number(get("time5hFullResetMarker").dataset.expiry), now + 4500);
    assert.equal(get("time7dFullResetMarker").hidden, false);
    h.run('selectedAccounts=new Set(["b"]);renderQuotaCards(currentStatus)');
    assert.equal(get("time5hFullResetMarker").hidden, true);
    assert.equal(get("time7dFullResetMarker").hidden, true);
    h.run("selectedAccounts=new Set();renderQuotaCards(currentStatus);now+=4500;updateLastUpdateAge()");
    assert.equal(get("time5hFullResetMarker").hidden, true);
    assert.equal(get("time7dFullResetMarker").hidden, false);
    assert.equal(Number(get("time7dFullResetMarker").dataset.expiry), now + 9000);
});

test("holding a full reset marker previews only its OpenAI time bar", () => {
    const h = harness({innerWidth: 400});
    const now = 1_800_000_000;
    h.context.now = now;
    h.run(`Date.now=()=>now*1000;setupFullResetMarkers();
        const sample={checkedAt:now,windows:{"5h":{usedPercent:10,resetAt:now+9000},"7d":{usedPercent:20,resetAt:now+86400}}};
        applyCurrentStatus({accounts:{activeAccountId:"a",items:[{id:"a"},{id:"b"}]},
            accountStatuses:{a:{lastSample:sample},b:{lastSample:sample}},fullResetExpiries:{a:[now+4500],b:[now+4500]},
            antigravity:{activeAccountId:"g",accounts:[{id:"g",checkedAt:now,windows:{"5h":{usedPercent:20,resetAt:now+3600}}}]}});
    `);
    const get = id => h.context.document.getElementById(id);
    const marker = get("time5hFullResetMarker");
    const gemini = get("time5hGeminiReset").textContent, weekly = get("time7dReset").textContent;
    Object.assign(get("fullResetTip"), {offsetWidth: 160, offsetHeight: 60});
    marker.getBoundingClientRect = () => ({left: 380, width: 24, top: 170, bottom: 194});
    marker.setPointerCapture = id => assert.equal(id, 1);
    marker.matches = () => false;
    marker.onpointerenter();
    assert.equal(get("fullResetTip").style.display, "block");
    assert.equal(get("fullResetTip").style.left, "232px");
    assert.equal(get("fullResetTipExpiry").textContent, `Expires ${new Date((now + 4500) * 1000).toLocaleString()}`);
    const down = () => marker.onpointerdown({button: 0, pointerId: 1, preventDefault() {}});
    down();
    assert.equal(get("time5hValue").textContent, "66.7%");
    assert.match(get("time5hReset").textContent, /^Preview reset: /);
    assert.equal(get("usage5hValue").textContent, "10.0%");
    assert.equal(get("time5hGeminiReset").textContent, gemini);
    assert.equal(get("time7dReset").textContent, weekly);
    marker.onpointercancel({pointerId: 1});
    assert.equal(get("time5hValue").textContent, "50.0%");
    assert.match(get("time5hReset").textContent, /^Reset: /);
    marker.onpointerleave();
    assert.equal(get("fullResetTip").style.display, "none");
    marker.onkeydown({key: " ", preventDefault() {}});
    assert.equal(get("time5hValue").textContent, "66.7%");
    marker.onkeyup({key: " "});
    assert.equal(get("time5hValue").textContent, "50.0%");
    down();
    h.run('selectedAccounts=new Set(["b"]);renderQuotaCards(currentStatus)');
    assert.equal(get("time5hValue").textContent, "50.0%");
});

test('single selected OpenAI account updates reset-time cards while keeping active Gemini and header pills',()=>{
 const h=harness();
 h.context.drawAll=h.drawAll;
 const now=Math.floor(Date.now()/1000);
 const start=new Date(2030,0,1).getTime()/1000;
 const mkView=(used5,used7,reset5,reset7,stamp)=>({
  quota:{'5h':reset5,'7d':reset7},tokens:[],legacy:[],
  'usage:5h':[['q5',stamp,stamp,used5,1,1]],
  'usage:7d':[['q7',stamp,stamp,used7,1,1]],
  'chart:5h':[],'chart:7d':[]
 });
 const r5A=now+3600, r7A=now+86400, r5BLocal=now+7200, r7BLocal=now+172800, r5BMerged=now+10800, r7BMerged=now+259200, r5G=now+1800, r7G=now+43200;
 const gem1='v3:antigravity:g1', gem2='v3:antigravity:g2';
 const fixture={
  epoch:'e',cursors:{local:0,merged:0,state:0},models:[],
  state:{
   accounts:{
    activeAccountId:'slot-a',
    items:[
     {id:'slot-a',usageAccountId:'a',label:'Account A',displayLabel:'Account A',ready:true},
     {id:'slot-b',usageAccountId:'b',label:'Account B',displayLabel:'Account B',ready:true}
    ],
    usageGroups:[{id:'a',label:'Account A'},{id:'b',label:'Account B'}]
   },
   antigravity:{
    activeAccountId:gem1,
    accounts:[
     {id:gem1,label:'Gem 1',checkedAt:now-20,windows:{'5h':{usedPercent:33,resetAt:r5G},'7d':{usedPercent:11,resetAt:r7G}}},
     {id:gem2,label:'Gem 2',checkedAt:now-15,windows:{'5h':{usedPercent:44,resetAt:r5G+600},'7d':{usedPercent:22,resetAt:r7G+600}}}
    ]
   }
  },
  accounts:[
   {id:'a',label:'Account A',local:mkView(15,25,r5A,r7A,start+100),merged:mkView(15,25,r5A,r7A,start+100)},
   {id:'b',label:'Account B',local:mkView(61,41,r5BLocal,r7BLocal,start+200),merged:mkView(77,55,r5BMerged,r7BMerged,start+300)},
   {id:gem2,label:'Gem 2',local:mkView(44,22,r5G+600,r7G+600,start+150),merged:mkView(44,22,r5G+600,r7G+600,start+150)}
  ]
 };
 h.context.fixture=fixture;
 h.run('dataView="merged";selected="Date";selectedDate="2030-01-01";acceptBulk(fixture)');
 const get=id=>h.elements.get(id);
 assert.equal(get('usage5hValue').textContent,'15.0%');
 assert.equal(get('usage5hGeminiValue').textContent,'33.0%');
 assert.equal(get('top5h').textContent,'5h: 15%');
 assert.equal(get('top7d').textContent,'7d: 25%');

 // Click account B button to select only B
 const btnB=get('eventAccounts').children.find(button=>button.dataset.accountId==='b');
 assert.ok(btnB);
 btnB.onclick();
 assert.equal(get('usage5hValue').textContent,'77.0%');
 assert.equal(get('usage7dValue').textContent,'55.0%');
 assert.ok(get('time5hReset').textContent.includes(new Date(r5BMerged*1000).toLocaleString()));
 assert.equal(h.run('lastUpdateTimestamp'),start+300);
 assert.equal(get('usage5hGeminiValue').textContent,'33.0%');
 assert.equal(get('usage7dGeminiValue').textContent,'11.0%');
 assert.ok(get('time5hGeminiReset').textContent.includes(new Date(r5G*1000).toLocaleString()));
 assert.equal(get('top5h').textContent,'5h: 15%');
 assert.equal(get('top7d').textContent,'7d: 25%');

 // 1-second timer update keeps account B's reset time
 h.run('updateLastUpdateAge()');
 assert.ok(get('time5hReset').textContent.includes(new Date(r5BMerged*1000).toLocaleString()));

 // Switching dataView reflects B's local vs merged data
 h.run('dataView="local";showBulkView()');
 assert.equal(get('usage5hValue').textContent,'61.0%');
 assert.equal(get('usage7dValue').textContent,'41.0%');
 assert.ok(get('time5hReset').textContent.includes(new Date(r5BLocal*1000).toLocaleString()));
 assert.equal(h.run('lastUpdateTimestamp'),start+200);

 // Selecting 2 accounts reverts to active A + active G1
 h.run('dataView="merged";selectedAccounts=new Set(["a","b"]);drawAll()');
 assert.equal(get('usage5hValue').textContent,'15.0%');
 assert.equal(get('usage5hGeminiValue').textContent,'33.0%');
 assert.ok(get('time5hReset').textContent.includes(new Date(r5A*1000).toLocaleString()));

 h.run('selectedAccounts=new Set(["b","'+gem2+'"]);drawAll()');
 assert.equal(get('usage5hValue').textContent,'15.0%');
 assert.equal(get('usage5hGeminiValue').textContent,'33.0%');

 // Clearing back to All keeps active A + active G1
 const btnAll=get('eventAccounts').children.find(button=>button.dataset.accountId==='all');
 h.run('selectedAccounts=new Set(["b"]);drawAll()');
 assert.equal(get('usage5hValue').textContent,'77.0%');
 btnAll.onclick();
 assert.equal(get('usage5hValue').textContent,'15.0%');
 assert.equal(get('usage5hGeminiValue').textContent,'33.0%');
});

test('single selected Gemini account replaces Gemini side while keeping active OpenAI',()=>{
 const h=harness();
 h.context.drawAll=h.drawAll;
 const now=Math.floor(Date.now()/1000);
 const start=new Date(2030,0,1).getTime()/1000;
 const mkView=(used5,used7,reset5,reset7,stamp)=>({
  quota:{'5h':reset5,'7d':reset7},tokens:[],legacy:[],
  'usage:5h':[['q5',stamp,stamp,used5,1,1]],
  'usage:7d':[['q7',stamp,stamp,used7,1,1]],
  'chart:5h':[],'chart:7d':[]
 });
 const r5A=now+3600, r7A=now+86400, r5G1=now+1200, r7G1=now+40000, r5G2=now+5000, r7G2=now+90000, r5G2Newer=now+6500, r7G2Newer=now+95000, r5GCloud=now+4200, r7GCloud=now+80000;
 const gem1='v3:antigravity:g1', gem2='v3:antigravity:g2', gemCloud='v3:antigravity:cloud';
 const fixture={
  epoch:'e',cursors:{local:0,merged:0,state:0},models:[],
  state:{
   accounts:{
    activeAccountId:'slot-a',
    items:[{id:'slot-a',usageAccountId:'a',label:'Account A',displayLabel:'Account A',ready:true}],
    usageGroups:[{id:'a',label:'Account A'}]
   },
   antigravity:{
    activeAccountId:gem1,
    accounts:[
     {id:gem1,label:'Gem 1',checkedAt:now-20,windows:{'5h':{usedPercent:18,resetAt:r5G1},'7d':{usedPercent:9,resetAt:r7G1}}},
     {id:gem2,label:'Gem 2',checkedAt:start+100,windows:{'5h':{usedPercent:52,resetAt:r5G2},'7d':{usedPercent:31,resetAt:r7G2}}}
    ]
   }
  },
  accounts:[
   {id:'a',label:'Account A',local:mkView(20,30,r5A,r7A,start+100),merged:mkView(20,30,r5A,r7A,start+100)},
   {id:gem2,label:'Gem 2',local:mkView(52,31,r5G2,r7G2,start+50),merged:mkView(68,42,r5G2Newer,r7G2Newer,start+300)},
   {id:gemCloud,label:'Gem Cloud',local:mkView(81,49,r5GCloud,r7GCloud,start+250),merged:mkView(81,49,r5GCloud,r7GCloud,start+250)}
  ]
 };
 h.context.fixture=fixture;
 h.run('dataView="local";selected="Date";selectedDate="2030-01-01";acceptBulk(fixture)');
 const get=id=>h.elements.get(id);

 // Profile in status.antigravity.accounts is newer than local transport (start+100 > start+50)
 h.run('selectedAccounts=new Set(["'+gem2+'"]);drawAll()');
 assert.equal(get('usage5hValue').textContent,'20.0%');
 assert.ok(get('time5hReset').textContent.includes(new Date(r5A*1000).toLocaleString()));
 assert.equal(get('usage5hGeminiValue').textContent,'52.0%');
 assert.ok(get('time5hGeminiReset').textContent.includes(new Date(r5G2*1000).toLocaleString()));
 assert.equal(h.run('lastGeminiUpdateTimestamp'),start+100);
 h.run('updateLastUpdateAge()');
 assert.ok(get('time5hGeminiReset').textContent.includes(new Date(r5G2*1000).toLocaleString()));

 // Merged transport is newer than profile (start+300 > start+100)
 h.run('dataView="merged";showBulkView()');
 assert.equal(get('usage5hValue').textContent,'20.0%');
 assert.equal(get('usage5hGeminiValue').textContent,'68.0%');
 assert.ok(get('time5hGeminiReset').textContent.includes(new Date(r5G2Newer*1000).toLocaleString()));
 assert.equal(h.run('lastGeminiUpdateTimestamp'),start+300);

 // Cloud-synced Gemini account only in transportAccounts
 h.run('selectedAccounts=new Set(["'+gemCloud+'"]);drawAll()');
 assert.equal(get('usage5hValue').textContent,'20.0%');
 assert.equal(get('usage5hGeminiValue').textContent,'81.0%');
 assert.ok(get('time5hGeminiReset').textContent.includes(new Date(r5GCloud*1000).toLocaleString()));
 assert.equal(h.run('lastGeminiUpdateTimestamp'),start+250);
 h.run('updateLastUpdateAge()');
 assert.ok(get('time5hGeminiReset').textContent.includes(new Date(r5GCloud*1000).toLocaleString()));
});

test('single selected OpenAI account handles API account visibility edge cases',()=>{
 const widget5h={hidden:false,dataset:{liveQuota:'5h'}};
 const widget7d={hidden:false,dataset:{liveQuota:'7d'}};
 const chartWidget={hidden:false,dataset:{}};
 const h=harness();
 h.context.drawAll=h.drawAll;
 h.context.document.querySelectorAll=selector=>{
  if(selector==='[data-live-quota]')return [widget5h,widget7d];
  if(selector==='[data-quota-widget]')return [widget5h,widget7d,chartWidget];
  return [];
 };
 const now=Math.floor(Date.now()/1000);
 const start=new Date(2030,0,1).getTime()/1000;
 const mkView=(used5,used7,reset5,reset7,stamp)=>({
  quota:{'5h':reset5,'7d':reset7},tokens:[],legacy:[],
  'usage:5h':[['q5',stamp,stamp,used5,1,1]],
  'usage:7d':[['q7',stamp,stamp,used7,1,1]],
  'chart:5h':[],'chart:7d':[]
 });
 const gem1='v3:antigravity:g1';

 // Case 1: Active account is API, selected single account is subscription OpenAI
 const fixtureApiActive={
  epoch:'e',cursors:{local:0,merged:0,state:0},models:[],
  state:{
   accounts:{
    activeAccountId:'slot-api',
    items:[
     {id:'slot-api',usageAccountId:'api-1',label:'API',displayLabel:'API',ready:true,isApiAccount:true},
     {id:'slot-sub',usageAccountId:'sub-1',label:'Sub',displayLabel:'Sub',ready:true,isApiAccount:false}
    ],
    usageGroups:[{id:'api-1',label:'API'},{id:'sub-1',label:'Sub'}]
   },
   antigravity:{
    activeAccountId:gem1,
    accounts:[{id:gem1,label:'Gem 1',checkedAt:now-20,windows:{'5h':{usedPercent:25,resetAt:now+1800}}}]
   }
  },
  accounts:[
   {id:'api-1',label:'API',local:{quota:{},tokens:[['t',start+100,[[0,'default',1,0,0,0,100000000]]]],legacy:[],'usage:5h':[],'usage:7d':[],'chart:5h':[],'chart:7d':[]},
    merged:{quota:{},tokens:[['t',start+100,[[0,'default',1,0,0,0,100000000]]]],legacy:[],'usage:5h':[],'usage:7d':[],'chart:5h':[],'chart:7d':[]}},
   {id:'sub-1',label:'Sub',local:mkView(48,62,now+3600,now+86400,start+200),merged:mkView(48,62,now+3600,now+86400,start+200)}
  ]
 };
 fixtureApiActive.models=['m'];
 h.context.fxApiActive=fixtureApiActive;
 h.run('dataView="merged";selected="Date";selectedDate="2030-01-01";acceptBulk(fxApiActive)');
 assert.equal(widget5h.hidden,false);
 assert.equal(widget7d.hidden,true);
 assert.equal(chartWidget.hidden,true);
 h.run('selectedAccounts=new Set(["sub-1"]);drawAll()');
 assert.equal(widget5h.hidden,false);
 assert.equal(widget7d.hidden,false);
 assert.equal(h.elements.get('usage5hValue').textContent,'48.0%');
 assert.equal(h.elements.get('usage7dValue').textContent,'62.0%');
 assert.equal(h.elements.get('usage5hGeminiValue').textContent,'25.0%');

 // Case 2: Active account is subscription, selected single account is API
 const fixtureSubActive=JSON.parse(JSON.stringify(fixtureApiActive));
 fixtureSubActive.state.accounts.activeAccountId='slot-sub';
 h.context.fxSubActive=fixtureSubActive;
 h.run('selectedAccounts=new Set(["api-1"]);acceptBulk(fxSubActive)');
 assert.equal(widget5h.hidden,false);
 assert.equal(widget7d.hidden,true);
 assert.equal(chartWidget.hidden,false);
 assert.equal(h.elements.get('usage5hValue').textContent,'N/A');
 assert.equal(h.elements.get('usage7dValue').textContent,'N/A');
 assert.equal(h.elements.get('usage5hGeminiValue').textContent,'25.0%');
});
