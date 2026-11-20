import React from "react";
import { usePoll } from "./common";
import { clock, gpuIndex, gpuName, tps } from "./helpers";
import type { FleetNode } from "./types";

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
export function CalibrationTab({node,now}:{node:FleetNode;now:number}){
  const path=`/admin/api/nodes/${encodeURIComponent(node.id)}/calibrations`;
  // Every 5 s while a run is active, every 30 s otherwise.
  const [fast,setFast]=React.useState(false);
  const {data,error}=usePoll<CalResponse>(path,{active:null,history:[]},fast?5000:30000);
  React.useEffect(()=>setFast(Boolean(data.active)),[data.active]);
  const active=data.active||null;
  const history=(data.history||[]).filter(r=>r&&r.run_id!==active?.run_id);
  const groups=measuredGroups(active,history);
  return <>
    {error&&<p className="c-bad banner">{error==="calibration history unavailable"?"Calibration history is not available: the controller has no history store.":error}</p>}
    <section className="c-card"><div className="c-card-h"><h2>Calibration</h2><span className="c-sub">measured speed per model on this rig</span></div>
      {groups.length?<div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model</th><th>Summary</th><th></th></tr></thead><tbody>
        {groups.map(group=><ModelRowView group={group} node={node} key={group.model}/>)}
      </tbody></table></div>:<div className="c-empty">No measured models yet on {node.name}. Runs start at the next idle window, or when started by hand.</div>}</section>
  </>;
}
