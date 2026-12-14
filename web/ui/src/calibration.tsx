import React from "react";
import { api, ConfirmDialog, usePoll } from "./common";
import { cardServes, cardUsesOf, clock, gpuIndex, gpuName, routeName, targetGPUs, tps, when } from "./helpers";
import { plain } from "./power";
import type { Accelerator, AcceleratorModelsDetail, FleetNode, Overview } from "./types";

// Calibration runs as the node agent reports them (GET /admin/api/nodes/{id}/calibrations).
// Older agents and half-written progress files leave fields out, so every field is optional.
export type CalResult = {fits?:boolean;slots?:number|null;tok_s?:number|null;placement?:string;error?:string|null};
/** One load point: N parallel requests and their summed output (tg) and prompt (pp) tok/s. */
export type CalPoint = {concurrency?:number;tg?:number;pp?:number};
export type CalModel = {model?:string;placement?:string[];devices?:string[];phase?:string;progress?:number;result?:CalResult;live?:CalPoint&{device?:string};curve?:CalPoint[]};
export type CalRun = {run_id?:string;started_at?:string;trigger?:string;routes?:{route?:string;devices?:string[]}[];cards?:string[];card_names?:Record<string,string>;models?:CalModel[];finished_at?:string;outcome?:string;error?:string};
/** The fleet payload's active_calibrations: one running run per node id. */
export type ActiveCalibrations = Record<string,CalRun>;

const phases:Record<string,[string,string]>={queued:["Waiting","p-idle"],loading:["Loading","p-wait"],benchmark:["Measuring speed","p-wait"],done:["Done","p-run"],failed:["Failed","p-fail"],skipped:["Skipped","p-idle"],"does not fit":["Does not fit","p-idle"],interrupted:["Interrupted","p-idle"]};
const triggers:Record<string,string>={autocal:"automatic",manual:"started by hand"};
const phaseOf=(m:CalModel)=>phases[m.phase||""]||[m.phase?m.phase.replaceAll("_"," "):"Unknown","p-idle"];
const triggerOf=(run:CalRun)=>triggers[run.trigger||""]||"trigger not reported";
const since=(from?:string,to=Date.now())=>from&&!isNaN(new Date(from).getTime())?Math.max(0,(to-new Date(from).getTime())/1000):undefined;

/** The model being worked on now, else the next one waiting. */
function currentModel(run:CalRun){
  const models=run.models||[];
  return models.find(m=>m.phase==="loading"||m.phase==="benchmark")||models.find(m=>m.phase==="queued");
}
const num=(v:unknown)=>typeof v==="number"&&isFinite(v)?v:undefined;
type Point={n:number;tg:number;pp?:number};
/** The measured points with usable numbers, in the order the agent measured them. */
function pointsOf(m:CalModel):Point[]{
  const out:Point[]=[];
  for(const p of Array.isArray(m.curve)?m.curve:[]){const n=num(p?.concurrency),tg=num(p?.tg);if(n&&n>0&&tg!==undefined&&tg>=0)out.push({n,tg,pp:num(p.pp)})}
  return out;
}
/** Points plus the live point when the curve does not include it yet (the first single request). */
function livePointsOf(m:CalModel):Point[]{
  const pts=pointsOf(m),n=num(m.live?.concurrency),tg=num(m.live?.tg);
  if(n&&n>0&&tg!==undefined&&!pts.some(p=>p.n===n))pts.push({n,tg,pp:num(m.live?.pp)});
  return pts;
}
const liveOf=(m:CalModel):Point|undefined=>{const n=num(m.live?.concurrency),tg=num(m.live?.tg);if(n&&n>0&&tg!==undefined)return {n,tg,pp:num(m.live?.pp)};const pts=pointsOf(m);return pts[pts.length-1]};
const perStream=(p:Point)=>p.n>0?p.tg/p.n:undefined;
const rate=(v?:number)=>v===undefined?"–":v<=0?"0 tok/s":v<0.1?"<0.1 tok/s":`${tps(v)} tok/s`;
const peakIndex=(pts:Point[])=>pts.reduce((best,p,i)=>p.tg>pts[best].tg?i:best,0);
const parallel=(n:number)=>`${n} parallel`;

/** "8 parallel · 412 tok/s out · 1.2K tok/s prompt · 51.5 tok/s per stream" for the model being measured. */
function LiveNumbers({m}:{m:CalModel}){
  const p=liveOf(m);
  if(!p)return m.phase==="loading"?<div className="c-live"><span>Loading the model; speed appears after the first request.</span></div>:null;
  return <div className="c-live"><b>{parallel(p.n)}</b><span className="c-tps">{rate(p.tg)} out</span><span><b>{rate(p.pp)}</b> prompt</span><span><b>{rate(perStream(p))}</b> per stream</span>{m.live?.device&&<span className="c-mono">on {m.live.device}</span>}</div>;
}

/** Output tok/s against parallel requests. Points are evenly spaced because the load steps grow (1, 2, 4, 8…). */
function SpeedChart({pts,hi,mini}:{pts:Point[];hi:number;mini?:boolean}){
  const W=mini?260:480,H=mini?70:170,L=mini?6:40,R=mini?6:16,T=mini?18:22,B=mini?6:24;
  const max=Math.max(1,...pts.map(p=>p.tg))*1.08,w=W-L-R,h=H-T-B;
  const x=(i:number)=>L+(pts.length>1?i*w/(pts.length-1):w/2),y=(v:number)=>T+h-v/max*h;
  const step=Math.ceil(pts.length/(mini?1e9:10)),hp=pts[hi];
  const label=hp?`${tps(hp.tg)} tok/s · ${parallel(hp.n)}`:"";
  const anchor=pts.length<2?"middle":hi===0?"start":hi===pts.length-1?"end":"middle";
  return <svg className={`c-curvechart${mini?" mini":""}`} viewBox={`0 0 ${W} ${H}`} role="img" aria-label={`Output speed by parallel requests${label?`, highlighted ${label}`:""}`}>
    <line className="ax" x1={L} x2={W-R} y1={T+h} y2={T+h}/>
    {!mini&&<><line className="ax" x1={L} x2={W-R} y1={y(max/1.08)} y2={y(max/1.08)} strokeDasharray="3 4"/>
      <text x={L-6} y={y(max/1.08)+3} textAnchor="end">{tps(max/1.08)}</text><text x={L-6} y={T+h+3} textAnchor="end">0</text>
      {pts.map((p,i)=>i%step===0||i===pts.length-1?<text key={i} x={x(i)} y={H-6} textAnchor="middle">{p.n}</text>:null)}</>}
    {pts.length>1&&<polyline className="ln" points={pts.map((p,i)=>`${x(i)},${y(p.tg)}`).join(" ")}/>}
    {pts.map((p,i)=>i===hi?null:<circle key={i} className="pt" cx={x(i)} cy={y(p.tg)} r={mini?2:3}/>)}
    {hp&&<><circle className="hi" cx={x(hi)} cy={y(hp.tg)} r={mini?3.5:5}/><text className="lb" x={x(hi)} y={y(hp.tg)-9} textAnchor={anchor}>{label}</text></>}
  </svg>;
}

/** Chart plus the table of every measured point. hi is "latest" while measuring, "peak" for finished results. */
function SpeedCurve({m,hi,title}:{m:CalModel;hi:"latest"|"peak";title?:string}){
  const pts=hi==="latest"?livePointsOf(m):pointsOf(m);
  if(!pts.length)return <div className="c-empty">No load points measured yet. They appear after the first request finishes.</div>;
  const at=hi==="latest"?pts.length-1:peakIndex(pts);
  return <div className="c-curve"><div><div className="c-lbl">{title?`${title} · `:""}output tok/s by parallel requests · {hi==="latest"?"latest point marked":"peak marked"}{m.live?.device?` · on ${m.live.device}`:""}</div><SpeedChart pts={pts} hi={at}/></div>
    <div className="c-scroll"><table className="c-tbl"><thead><tr><th>Parallel</th><th>Out</th><th>Per stream</th><th>Prompt</th></tr></thead><tbody>
      {pts.map((p,i)=><tr key={i} className={i===at?"on":undefined}><td className="c-mono">{p.n}</td><td className="c-tps">{rate(p.tg)}</td><td className="c-mono">{rate(perStream(p))}</td><td className="c-mono">{rate(p.pp)}</td></tr>)}
    </tbody></table></div></div>;
}

const finishedCount=(run:CalRun)=>(run.models||[]).filter(m=>m.phase&&!["queued","loading","benchmark"].includes(m.phase)).length;
const cardsText=(cards?:string[])=>cards?.length?cards.join(" + "):"cards not reported";

/** One line per active run: what is calibrating, where, the live speed, then how far along. */
export function CalibrationRow({run,node,now,go}:{run:CalRun;node?:FleetNode;now:number;go?:(hash:string)=>void}){
  const m=currentModel(run),done=finishedCount(run),total=run.models?.length||0,elapsed=since(run.started_at,now);
  const pct=Math.max(0,Math.min(100,m?.progress||0)),working=m&&m.phase!=="queued";
  const pts=m&&working?livePointsOf(m):[];
  return <div className="c-attn"><span className="c-pill p-wait">Calibrating</span>
    <span>{node&&<><b>{node.name}</b> · </>}{m?<>Calibrating <b>{m.model||"a model"}</b> on {cardsText(m.devices?.length?m.devices:run.cards)} — {phaseOf(m)[0].toLowerCase()}{working?` ${Math.round(pct)}%`:""}</>:<>Calibrating on {cardsText(run.cards)}</>}
      {m&&working&&<LiveNumbers m={m}/>}
      {pts.length>1&&<SpeedChart pts={pts} hi={pts.length-1} mini/>}
      <div className="c-step">{total?`model ${Math.min(done+1,total)} of ${total} · `:""}{triggerOf(run)} · running {elapsed!==undefined?clock(elapsed):"–"} · GPU load and power here come from the benchmark</div>
      {working&&<div className="c-bar"><i className="a" style={{width:`${pct}%`}}/></div>}</span>
    {go&&node&&<button className="c-btn ghost" onClick={()=>go(`#rig/${node.id}/calibration`)}>Details</button>}</div>;
}

/** A card listing every active calibration; renders nothing when none run. */
export function CalibrationActivity({active,nodes,now,go,only}:{active:ActiveCalibrations;nodes:FleetNode[];now:number;go?:(hash:string)=>void;only?:string}){
  const rows=Object.entries(active||{}).filter(([id,run])=>run&&(!only||id===only));
  if(!rows.length)return null;
  return <section className="c-card"><div className="c-card-h"><h2>Calibrating now</h2><span className="c-sub">new jobs wait for these cards until the run ends</span></div>
    {rows.map(([id,run])=><CalibrationRow run={run} node={nodes.find(n=>n.id===id)} now={now} go={only?undefined:go} key={id}/>)}</section>;
}

type CalResponse={active?:CalRun|null;history?:CalRun[]|null};
type RunCards={card_names?:Record<string,string>;routes?:{route?:string;devices?:string[]}[]};

/** Resolves one device token ("CUDA1") to the real card model, never from the
 * CUDA/Vulkan number itself (llama.cpp's PCI-order index at that run, which is
 * not the agent's stable gpu index and can point at the wrong card):
 *  a) the run's own card_names, recorded by newer runs;
 *  b) else the run's routes: a route named "gpu<n>" whose devices is exactly
 *     this token gives the agent's stable index n, looked up in node.accelerators;
 *  c) else "unknown card (<token>)". */
function resolveDeviceToken(token:string,run:RunCards,node:FleetNode):string{
  const named=run.card_names?.[token];
  if(named)return gpuName(named);
  const route=run.routes?.find(r=>/^gpu\d+$/.test(r.route||"")&&r.devices?.length===1&&r.devices[0]===token);
  if(route){
    const index=Number(route.route!.slice(3));
    const gpu=node.accelerators.find(a=>gpuIndex(a)===index);
    if(gpu)return gpuName(gpu.model);
  }
  return `unknown card (${token})`;
}
/** A device string may list several cards for one placement, joined by commas. */
function deviceCardName(device:string,run:RunCards,node:FleetNode):string{
  return device.split(",").map(t=>resolveDeviceToken(t.trim(),run,node)).filter(Boolean).join(" + ");
}

type CardRow={key:string;devices:string[];m:CalModel;run:RunCards;startedAt?:string;live?:boolean};
type ModelGroup={model:string;cards:CardRow[]};
/** One card row per model × device set, kept only when it has a measured speed;
 * across the active run and history, the newest measurement for that pair wins.
 * A model still queued/loading/measuring in the active run gets a live row too,
 * even with no measurement yet, so the user can watch it from here.
 * Grouped by model for the two-level list. */
function measuredGroups(active:CalRun|null,history:CalRun[]):ModelGroup[]{
  const byKey=new Map<string,CardRow&{model:string}>();
  const consider=(run:CalRun)=>{
    const runCards:RunCards={card_names:run.card_names,routes:run.routes};
    for(const m of run.models||[]){
      const tokS=num(m.result?.tok_s);
      if(!m.model||tokS===undefined||tokS<=0)continue; // skipped, failed, does-not-fit or never measured
      const devices=m.devices?.length?m.devices:(m.placement||[]);
      const key=`${m.model}|${[...devices].sort().join(",")}`;
      const existing=byKey.get(key);
      const started=run.started_at;
      const newer=!existing||(started&&(!existing.startedAt||new Date(started).getTime()>new Date(existing.startedAt).getTime()));
      if(newer)byKey.set(key,{key,model:m.model,devices,m,run:runCards,startedAt:started});
    }
  };
  if(active)consider(active);
  for(const run of history)consider(run);
  const rows:(CardRow&{model:string})[]=[...byKey.values()];
  // The active run's not-yet-measured models (queued/loading/benchmark) join as live rows.
  if(active){
    const runCards:RunCards={card_names:active.card_names,routes:active.routes};
    for(const m of active.models||[]){
      if(!m.model||!["queued","loading","benchmark"].includes(m.phase||""))continue;
      const devices=m.devices?.length?m.devices:(m.placement||[]);
      rows.push({key:`${m.model}|${[...devices].sort().join(",")}|live`,model:m.model,devices,m,run:runCards,live:true});
    }
  }
  const byModel=new Map<string,CardRow[]>();
  for(const row of rows)byModel.set(row.model,[...(byModel.get(row.model)||[]),row]);
  return [...byModel.entries()].map(([model,cards])=>({model,cards:cards.sort((a,b)=>a.key.localeCompare(b.key))})).sort((a,b)=>a.model.localeCompare(b.model));
}

/** The graph is shown by default; a per-card toggle hides it (component state only, not remembered). */
function CardRowView({row,node}:{row:CardRow;node:FleetNode}){
  const [open,setOpen]=React.useState(true);
  const cards=row.devices.length?row.devices.map(d=><span className="c-chip" key={d}>{deviceCardName(d,row.run,node)}</span>):<span className="c-mono">–</span>;
  const toggle=()=>setOpen(o=>!o);
  if(row.live){
    const [label,tone]=phaseOf(row.m),working=row.m.phase!=="queued",pts=working?livePointsOf(row.m):[],showGraph=working&&pts.length>1;
    return <React.Fragment>
      <tr>
        <td>{cards}</td>
        <td colSpan={3}><span className={`c-pill ${tone}`}>{label}</span>{working&&<LiveNumbers m={row.m}/>}</td>
        <td>{showGraph&&<button className="c-btn ghost" aria-expanded={open} onClick={toggle}>{open?"Hide graph":"Show graph"}</button>}</td>
      </tr>
      {showGraph&&open&&<tr className="c-expand"><td colSpan={5}><SpeedCurve m={row.m} hi="latest"/></td></tr>}
    </React.Fragment>;
  }
  const pts=pointsOf(row.m),single=pts.find(p=>p.n===1),aggregate=num(row.m.result?.tok_s);
  return <React.Fragment>
    <tr>
      <td>{cards}</td>
      <td className="c-mono">{single?rate(single.tg):"–"}</td>
      <td className="c-mono">{aggregate!==undefined?<span className="c-tps">{rate(aggregate)}</span>:"–"}</td>
      <td className="c-mono">{row.m.result?.slots??"–"}</td>
      <td><button className="c-btn ghost" aria-expanded={open} onClick={toggle}>{open?"Hide graph":"Show graph"}</button></td>
    </tr>
    {open&&<tr className="c-expand"><td colSpan={5}><SpeedCurve m={row.m} hi="peak"/></td></tr>}
  </React.Fragment>;
}

function ModelRowView({group,node}:{group:ModelGroup;node:FleetNode}){
  const [open,setOpen]=React.useState(false);
  const toggle=()=>setOpen(o=>!o);
  const finished=group.cards.filter(c=>!c.live),liveCount=group.cards.length-finished.length;
  const singles=finished.map(c=>pointsOf(c.m).find(p=>p.n===1)?.tg).filter((v):v is number=>v!==undefined);
  const best=singles.length?Math.max(...singles):undefined;
  const cardCount=group.cards.length;
  return <React.Fragment>
    <tr className="c-click" onClick={toggle}>
      <td><b>{group.model}</b>{liveCount>0&&<span className="c-pill p-wait">Calibrating</span>}</td>
      <td className="c-mono">{best!==undefined?`${rate(best)} single-stream best · `:""}{cardCount} card{cardCount===1?"":"s"}</td>
      <td><button className="c-btn ghost" aria-expanded={open} onClick={e=>{e.stopPropagation();toggle()}}>{open?"Hide":"Cards"}</button></td>
    </tr>
    {open&&<tr className="c-expand"><td colSpan={3}>
      <div className="c-scroll"><table className="c-tbl"><thead><tr><th>Card</th><th>Single-stream</th><th>Aggregate</th><th>Slots</th><th></th></tr></thead><tbody>
        {group.cards.map(row=><CardRowView row={row} node={node} key={row.key}/>)}
      </tbody></table></div>
    </td></tr>}
  </React.Fragment>;
}

/** Rig tab: every model with a measured speed on this rig, one row per model expanding
 * to the cards that measured it, each expanding to its speed graph. */
export function CalibrationTab({node,data:overview,now}:{node:FleetNode;data:Overview;now:number}){
  const path=`/admin/api/nodes/${encodeURIComponent(node.id)}/calibrations`;
  // Every 5 s while a run is active, every 30 s otherwise.
  const [fast,setFast]=React.useState(false);
  const {data,error}=usePoll<CalResponse>(path,{active:null,history:[]},fast?5000:30000);
  React.useEffect(()=>setFast(Boolean(data.active)),[data.active]);
  // Editable runs: every 3 s while one is active, every 15 s otherwise.
  const [runsFast,setRunsFast]=React.useState(false);
  const runs=usePoll<RunsResponse>(`/admin/api/calibration-runs?node_id=${encodeURIComponent(node.id)}`,{active:null,history:[]},runsFast?3000:15000);
  React.useEffect(()=>setRunsFast(Boolean(runs.data.active)),[runs.data.active]);
  const active=data.active||null;
  const history=(data.history||[]).filter(r=>r&&r.run_id!==active?.run_id);
  const groups=measuredGroups(active,history);
  return <>
    {error&&<p className="c-bad banner">{error==="calibration history unavailable"?"Calibration history is not available: the controller has no history store.":error}</p>}
    {runs.error&&<p className="c-bad banner">Calibration runs are not available: {plainRun(runs.error)}</p>}
    <CalibrationRunCard node={node} data={overview} active={runs.data.active||null} refresh={runs.refresh} setFast={setRunsFast} now={now}/>
    <RunHistory history={(runs.data.history||[]).filter(Boolean)} node={node}/>
    <section className="c-card"><div className="c-card-h"><h2>Calibration</h2><span className="c-sub">measured speed per model on this rig</span></div>
      {groups.length?<div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model</th><th>Summary</th><th></th></tr></thead><tbody>
        {groups.map(group=><ModelRowView group={group} node={node} key={group.model}/>)}
      </tbody></table></div>:<div className="c-empty">No measured models yet on {node.name}. Runs start at the next idle window, or when started by hand.</div>}</section>
  </>;
}

// ---- Editable calibration runs (POST/GET/DELETE /admin/api/calibration-runs) ----

type RunsResponse={active?:CalRun|null;history?:CalRun[]|null};
const runOutcomes:Record<string,[string,string]>={running:["Running","p-wait"],succeeded:["Finished","p-run"],failed:["Failed","p-fail"],cancelled:["Cancelled","p-idle"]};
const outcomeOf=(run:CalRun)=>runOutcomes[run.outcome||""]||[run.outcome?run.outcome.replaceAll("_"," "):"Unknown","p-idle"];
const runReasons:[string,string][]=[
  ["already has an active calibration run","This rig already has a calibration run in progress. Wait for it to finish or cancel it first."],
  ["reserved for mining","A chosen card does not take LLM work. Tick LLMs under Card use on Power & control, or leave it out."],
  ["reserved for comfy","A chosen card does not take LLM work. Tick LLMs under Card use on Power & control, or leave it out."],
  ["does not serve llm","A chosen card does not take LLM work. Tick LLMs under Card use on Power & control, or leave it out."],
  ["not reserved for llm","A chosen card does not take LLM work. Tick LLMs under Card use on Power & control, or leave it out."],
  ["node is not connected","The rig is not connected to the controller."],
  ["model is not offered by node","A chosen model is not offered by this rig's language model routes right now."],
  ["does not belong to node","A chosen card is no longer on this rig. Reload the page."],
  ["active calibration run not found","The run already ended."],
  ["reservation status is unavailable","The controller cannot read card reservations right now. Try again shortly."],
  ["advertisements are unavailable","The controller does not know this rig's models yet. Try again shortly."],
  ["command signing is not configured","The controller cannot send commands to rigs: command signing is not set up in the controller config."],
  ["idempotency key","This request was already sent with different settings. Close the dialog and try again."],
];
const plainRun=(text:string)=>runReasons.find(([k])=>text.toLowerCase().includes(k))?.[1]||plain(text);
const cardLabel=(g:Accelerator)=>`gpu${gpuIndex(g)} · ${gpuName(g.model)}`;
const plural=(n:number,noun:string)=>`${n} ${noun}${n===1?"":"s"}`;
const isLLM=(adapter:string)=>["llama","llamacpp","llm"].includes(adapter.toLowerCase());

/** An editable list of whole numbers: each value is a chip (click removes it), plus an add field. */
function NumberList({values,onChange,min,max,limit,label}:{values:number[];onChange:(v:number[])=>void;min:number;max:number;limit:number;label:string}){
  const [draft,setDraft]=React.useState("");
  const n=Number(draft),valid=draft.trim()!==""&&Number.isInteger(n)&&n>=min&&n<=max&&!values.includes(n)&&values.length<limit;
  const add=()=>{if(!valid)return;onChange([...values,n].sort((a,b)=>a-b));setDraft("")};
  return <div className="c-run-opts">
    {values.map(v=><button type="button" className="c-chip c-mchip on" key={v} title="Remove" aria-label={`Remove ${v}`} onClick={()=>onChange(values.filter(x=>x!==v))}>{v} ×</button>)}
    <input className="c-num" type="number" min={min} max={max} step={1} value={draft} disabled={values.length>=limit} aria-label={label} placeholder="add" onChange={e=>setDraft(e.target.value)} onKeyDown={e=>{if(e.key==="Enter"){e.preventDefault();add()}}}/>
    <button type="button" className="c-btn ghost" disabled={!valid} onClick={add}>Add</button>
  </div>;
}

function Toggle({on,onChange,label}:{on:boolean;onChange:(v:boolean)=>void;label:string}){
  return <button type="button" className={`c-toggle ${on?"":"off"}`} aria-pressed={on} aria-label={label} onClick={()=>onChange(!on)}>{on?"On":"Off"}<i/></button>;
}

const RunRow=({title,note,children}:{title:string;note:string;children:React.ReactNode})=><div className="c-run-row"><div><b>{title}</b><p>{note}</p></div>{children}</div>;

/** One row per model of the active run: phase, progress and the live numbers, with the
 * speed curve of the model being measured right now. */
function ActiveRunView({run,node,now}:{run:CalRun;node:FleetNode;now:number}){
  const models=run.models||[],current=currentModel(run);
  return <>
    <CalibrationRow run={run} node={node} now={now}/>
    {models.length>0&&<div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model</th><th>Phase</th><th>Speed now</th></tr></thead><tbody>
      {models.map((m,i)=>{const [label,tone]=phaseOf(m),working=m.phase==="loading"||m.phase==="benchmark";const tokS=num(m.result?.tok_s);
        return <React.Fragment key={`${m.model}-${i}`}>
          <tr><td><b>{m.model||"model not reported"}</b></td>
            <td><span className={`c-pill ${tone}`}>{label}</span>{working&&<div className="c-bar"><i className="a" style={{width:`${Math.max(0,Math.min(100,m.progress||0))}%`}}/></div>}</td>
            <td>{working?<LiveNumbers m={m}/>:tokS!==undefined?<span className="c-tps">{rate(tokS)}</span>:<span className="c-mono">–</span>}</td></tr>
          {m===current&&working&&livePointsOf(m).length>0&&<tr className="c-expand"><td colSpan={3}><SpeedCurve m={m} hi="latest"/></td></tr>}
        </React.Fragment>})}
    </tbody></table></div>}
  </>;
}

const summaryOf=(run:CalRun)=>{
  const counts=new Map<string,number>();
  for(const m of run.models||[]){const label=phaseOf(m)[0].toLowerCase();counts.set(label,(counts.get(label)||0)+1)}
  return [...counts.entries()].map(([label,n])=>`${n} ${label}`).join(" · ")||"no models reported";
};

/** "New calibration run": the form while the rig is free, the live run with a cancel while one runs. */
function CalibrationRunCard({node,data,active,refresh,setFast,now}:{node:FleetNode;data:Overview;active:CalRun|null;refresh:()=>void;setFast:(v:boolean)=>void;now:number}){
  const blocked=(id:string)=>!cardServes(cardUsesOf(data,id),"llm");
  const [offered,setOffered]=React.useState<Record<string,string[]>>({});
  const ids=node.accelerators.map(a=>a.id).join(",");
  React.useEffect(()=>{
    let cancelled=false;
    Promise.all(node.accelerators.map(g=>api<AcceleratorModelsDetail>(`/admin/api/accelerators/${encodeURIComponent(g.id)}/models`).then(d=>[g.id,d.offered||[]] as const).catch(()=>[g.id,[] as string[]] as const)))
      .then(pairs=>{if(!cancelled)setOffered(Object.fromEntries(pairs))});
    return ()=>{cancelled=true};
    // eslint-disable-next-line react-hooks/exhaustive-deps
  },[ids]);

  const [cardSel,setCards]=React.useState<string[]>([]);
  const [modelSel,setModels]=React.useState<string[]>([]);
  const [prompts,setPrompts]=React.useState<number[]>([128,512,2048]);
  const [output,setOutput]=React.useState("256");
  const [slots,setSlots]=React.useState<number[]>([]);
  const [speckv,setSpeckv]=React.useState(false);
  const [kv,setKv]=React.useState<string[]>(["f16"]);
  const [draft,setDraft]=React.useState(false);
  const [budget,setBudget]=React.useState("30");
  const [apply,setApply]=React.useState(false);
  const [pending,setPending]=React.useState<{kind:"start"|"cancel";key:string}|null>(null);
  const [busy,setBusy]=React.useState(false),[error,setError]=React.useState("");
  const [cancelling,setCancelling]=React.useState("");

  // A card reserved after it was ticked drops out; so do models no chosen card offers any more.
  const cards=cardSel.filter(id=>node.accelerators.some(a=>a.id===id)&&!blocked(id));
  const modelChoices=[...new Set(cards.flatMap(id=>offered[id]||[]))].sort();
  const models=modelSel.filter(m=>modelChoices.includes(m));
  const outTokens=Number(output),budgetMin=Number(budget);
  const problem=!cards.length?"Choose at least one card.":!models.length?"Choose at least one model.":models.length>8?"Choose at most 8 models.":!prompts.length?"Add at least one prompt size.":!(Number.isInteger(outTokens)&&outTokens>=1&&outTokens<=32768)?"Output tokens must be a whole number from 1 to 32768.":!kv.length?"Choose at least one KV cache type.":!(Number.isInteger(budgetMin)&&budgetMin>=1&&budgetMin<=240)?"Budget must be 1 to 240 minutes.":"";
  const toggle=(list:string[],set:(v:string[])=>void,v:string)=>set(list.includes(v)?list.filter(x=>x!==v):[...list,v]);

  const label=(id:string)=>{const g=node.accelerators.find(a=>a.id===id);return g?cardLabel(g):id};
  const routes=data.targets.filter(t=>isLLM(t.adapter)&&targetGPUs(t).some(id=>cards.includes(id)));
  const running=data.workloads.filter(w=>w.status==="running"&&routes.some(t=>t.id===w.plan?.target_id));

  async function start(){
    if(!pending)return;setBusy(true);setError("");
    const body={node_id:node.id,accelerator_ids:cards,models,prompt_tokens:prompts,output_tokens:outTokens,slots,speckv,kv_types:kv,draft,budget_seconds:budgetMin*60,apply};
    try{await api(`/admin/api/calibration-runs`,{method:"POST",headers:{"Content-Type":"application/json","Idempotency-Key":pending.key},body:JSON.stringify(body)});setPending(null);setFast(true);refresh()}
    catch(e){setError(plainRun((e as Error).message))}finally{setBusy(false)}
  }
  async function cancel(){
    if(!pending||!active?.run_id)return;setBusy(true);setError("");
    try{await api(`/admin/api/calibration-runs/${encodeURIComponent(active.run_id)}`,{method:"DELETE",headers:{"Idempotency-Key":pending.key}});setCancelling(active.run_id);setPending(null);refresh()}
    catch(e){setError(plainRun((e as Error).message))}finally{setBusy(false)}
  }
  const close=()=>{setPending(null);setError("")};

  if(active){
    const stopping=cancelling===active.run_id;
    return <section className="c-card"><div className="c-card-h"><h2>Calibration run</h2><span className="c-pill p-wait">{stopping?"Cancelling":"Running"}</span></div>
      <ActiveRunView run={active} node={node} now={now}/>
      <div className="c-ctl-row"><div><b>Cancel run</b><p>Stops measuring now. Routes and miners on these cards restart; finished models keep their results.</p></div>
        <button className="c-btn danger" disabled={stopping} onClick={()=>{setError("");setPending({kind:"cancel",key:crypto.randomUUID()})}}>{stopping?"Cancelling…":"Cancel run"}</button></div>
      {pending?.kind==="cancel"&&<ConfirmDialog title={`Cancel the calibration run on ${node.name}?`} confirmLabel="Cancel run" danger busy={busy} error={error} onConfirm={()=>void cancel()} onCancel={close}>
        <p><b>Measuring stops now. Models not finished yet get no result.</b></p>
        <p>The routes on {cardsText((active.cards||[]).map(label))} restart and their miners resume.</p>
      </ConfirmDialog>}
    </section>;
  }

  return <section className="c-card"><div className="c-card-h"><h2>New calibration run</h2><span className="c-sub">choose cards, models and sizes · nothing stops until you start</span></div>
    <RunRow title="Cards" note="The chosen cards' language model routes stop while the run measures them.">
      <div className="c-run-opts">{node.accelerators.map(g=>{const off=blocked(g.id);
        return <label className={`c-pick${off?" off":""}`} key={g.id}><input type="checkbox" checked={!off&&cards.includes(g.id)} disabled={off} onChange={()=>toggle(cardSel,setCards,g.id)}/>{cardLabel(g)}{off&&<span className="c-sub">LLMs not ticked under Card use</span>}</label>})}
        {!node.accelerators.length&&<span className="c-sub">No GPUs reported.</span>}</div>
    </RunRow>
    <RunRow title="Models" note="Models the chosen cards offer. Up to 8 per run.">
      {modelChoices.length?<div className="c-run-opts">{modelChoices.map(m=><button type="button" className={`c-chip c-mchip${models.includes(m)?" on":""}`} key={m} aria-pressed={models.includes(m)} onClick={()=>toggle(modelSel,setModels,m)}>{m}</button>)}</div>
        :<span className="c-sub">{cards.length?"The chosen cards offer no models.":"Choose a card to see its models."}</span>}
    </RunRow>
    <RunRow title="Request sizes" note="Prompt tokens per request, one measurement each (up to 16), and output tokens per request.">
      <NumberList values={prompts} onChange={setPrompts} min={1} max={131072} limit={16} label="Add a prompt size in tokens"/>
      <div className="c-run-opts"><span className="c-lbl">Output tokens</span><input className="c-num" type="number" min={1} max={32768} step={1} value={output} aria-label="Output tokens" onChange={e=>setOutput(e.target.value)}/></div>
    </RunRow>
    <RunRow title="Slots" note={slots.length?"Parallel request counts to measure.":"Empty: calibration decides which parallel request counts to measure."}>
      <NumberList values={slots} onChange={setSlots} min={1} max={128} limit={32} label="Add a slot count"/>
    </RunRow>
    <RunRow title="Speed options" note="Extra probes make the run longer.">
      <div className="c-run-opts">
        <span className="c-run-opts"><span className="c-lbl">Speculative and KV probes</span><Toggle on={speckv} onChange={setSpeckv} label="Speculative and KV probes"/></span>
        <span className="c-run-opts"><span className="c-lbl">Draft model</span><Toggle on={draft} onChange={setDraft} label="Allow a draft model"/></span>
        <span className="c-run-opts"><span className="c-lbl">KV cache</span>{["f16","q8_0"].map(t=><label className="c-pick" key={t}><input type="checkbox" checked={kv.includes(t)} onChange={()=>toggle(kv,setKv,t)}/>{t==="f16"?"F16":"Q8_0"}</label>)}</span>
      </div>
    </RunRow>
    <RunRow title="Budget" note="The run stops at this time limit, finished or not.">
      <div className="c-run-opts"><input className="c-num" type="number" min={1} max={240} step={1} value={budget} aria-label="Budget in minutes" onChange={e=>setBudget(e.target.value)}/><span className="c-sub">min (up to 240)</span></div>
    </RunRow>
    <RunRow title="Results" note={apply?"Measured slots and speeds replace this rig's placement for these models.":"Results are kept for review only; placement does not change."}>
      <div className="c-seg" role="group" aria-label="What to do with results">{([[false,"Measure only"],[true,"Write to placement"]] as const).map(([v,l])=><button type="button" key={l} className={apply===v?"on":""} aria-pressed={apply===v} onClick={()=>setApply(v)}>{l}</button>)}</div>
    </RunRow>
    <div className="c-ctl-row"><div><b>Start run</b><p>{problem||`${plural(models.length,"model")} on ${plural(cards.length,"card")} · up to ${budgetMin} min.`}</p></div>
      <button className="c-btn" disabled={Boolean(problem)} onClick={()=>{setError("");setPending({kind:"start",key:crypto.randomUUID()})}}>Start run</button></div>
    {pending?.kind==="start"&&<ConfirmDialog title={`Start calibration on ${cards.map(label).join(", ")}?`} confirmLabel="Stop run" danger={running.length>0} busy={busy} error={error} onConfirm={()=>void start()} onCancel={close}>
      <p><b>Running jobs finish first. The language model routes on these cards stop for up to {budgetMin} min while {plural(models.length,"model")} {models.length===1?"is":"are"} measured, then restart.</b></p>
      <p>Routes that stop: {routes.map(t=>routeName(t,node)).join(", ")||"none"}. New jobs wait for these cards until the run ends.</p>
      <p><b>{plural(running.length,"running job")}</b> on those routes{running.length?" finish before the routes stop.":"."}</p>
      <p>Miners on these cards pause card by card and resume as soon as that card finishes.</p>
      <p>{apply?"Results replace this rig's placement for these models.":"Results are kept for review only; placement does not change."}</p>
    </ConfirmDialog>}
  </section>;
}

/** Finished runs started from the form, newest first. */
function RunHistory({history,node}:{history:CalRun[];node:FleetNode}){
  if(!history.length)return null;
  const label=(id:string)=>{const g=node.accelerators.find(a=>a.id===id);return g?cardLabel(g):id};
  return <section className="c-card"><div className="c-card-h"><h2>Last runs</h2><span className="c-sub">runs started here · newest first</span></div>
    {[...history].reverse().map((run,i)=>{const [text,tone]=outcomeOf(run),took=run.finished_at?since(run.started_at,new Date(run.finished_at).getTime()):undefined;
      return <div className="c-attn" key={run.run_id||i}><span className={`c-pill ${tone}`}>{text}</span>
        <span>{run.started_at?when(run.started_at):"start not reported"} · {cardsText((run.cards||[]).map(label))}
          <div className="c-step">{summaryOf(run)} · took {took!==undefined?clock(took):"–"}</div>
          {run.error&&<div className="c-step bad">{plain(run.error)}</div>}</span><span/></div>})}
  </section>;
}
