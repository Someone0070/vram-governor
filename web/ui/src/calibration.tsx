import React from "react";
import { usePoll } from "./common";
import { clock, timeOf, tps, when } from "./helpers";
import type { FleetNode } from "./types";

// Calibration runs as the node agent reports them (GET /admin/api/nodes/{id}/calibrations).
// Older agents and half-written progress files leave fields out, so every field is optional.
export type CalResult = {fits?:boolean;slots?:number|null;tok_s?:number|null;placement?:string;error?:string|null};
/** One load point: N parallel requests and their summed output (tg) and prompt (pp) tok/s. */
export type CalPoint = {concurrency?:number;tg?:number;pp?:number};
export type CalModel = {model?:string;placement?:string[];devices?:string[];phase?:string;progress?:number;result?:CalResult;live?:CalPoint&{device?:string};curve?:CalPoint[]};
export type CalRun = {run_id?:string;started_at?:string;trigger?:string;routes?:{route?:string;devices?:string[]}[];cards?:string[];models?:CalModel[];finished_at?:string;outcome?:string;error?:string};
/** The fleet payload's active_calibrations: one running run per node id. */
export type ActiveCalibrations = Record<string,CalRun>;

const phases:Record<string,[string,string]>={queued:["Waiting","p-idle"],loading:["Loading","p-wait"],benchmark:["Measuring speed","p-wait"],done:["Done","p-run"],failed:["Failed","p-fail"],skipped:["Skipped","p-idle"],"does not fit":["Does not fit","p-idle"],interrupted:["Interrupted","p-idle"]};
const outcomes:Record<string,[string,string]>={running:["Calibrating","p-wait"],completed:["Completed","p-run"],partial:["Partial","p-wait"],interrupted:["Interrupted","p-idle"],failed:["Failed","p-fail"]};
const triggers:Record<string,string>={autocal:"automatic",manual:"started by hand"};
const phaseOf=(m:CalModel)=>phases[m.phase||""]||[m.phase?m.phase.replaceAll("_"," "):"Unknown","p-idle"];
const outcomeOf=(run:CalRun)=>outcomes[run.outcome||""]||[run.outcome?run.outcome.replaceAll("_"," "):"Unknown","p-idle"];
const triggerOf=(run:CalRun)=>triggers[run.trigger||""]||"trigger not reported";
const since=(from?:string,to=Date.now())=>from&&!isNaN(new Date(from).getTime())?Math.max(0,(to-new Date(from).getTime())/1000):undefined;

/** The agent's error text in plain words; unknown text is shown shortened. */
export function plainCalError(text?:string|null){
  if(!text)return "";
  if(/out of memory|cudaMalloc|failed to allocate|ErrorOutOfDeviceMemory/i.test(text))return "ran out of VRAM while loading";
  if(/timed? ?out|deadline exceeded/i.test(text))return "timed out";
  if(/no such file|not found/i.test(text))return "model file not found on the rig";
  if(/interrupt|cancel/i.test(text))return "stopped before it finished";
  return text.length>140?`${text.slice(0,140)}…`:text;
}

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

function ModelTable({run,live}:{run:CalRun;live?:boolean}){
  const models=run.models||[];
  const [open,setOpen]=React.useState<Record<number,boolean>>({});
  if(!models.length)return <div className="c-empty">This run did not report its models.</div>;
  const current=live?currentModel(run):undefined;
  return <div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model</th><th>Cards</th><th className="c-wide">Status</th><th>Speed</th><th>Slots</th><th>Placement</th><th>Note</th><th>Curve</th></tr></thead><tbody>
    {models.map((m,i)=>{const [label,tone]=phaseOf(m),r=m.result,running=m.phase==="loading"||m.phase==="benchmark";
      const note=m.phase==="does not fit"||r?.fits===false?plainCalError(r?.error)||"does not fit on these cards":plainCalError(r?.error);
      // The model being measured shows its curve below the table; finished ones expand in place.
      const canOpen=!running&&pointsOf(m).length>0,isOpen=canOpen&&open[i];
      const toggle=()=>setOpen(o=>({...o,[i]:!o[i]}));
      return <React.Fragment key={`${m.model}-${i}`}><tr className={canOpen?"c-click":undefined} onClick={canOpen?toggle:undefined}><td><b>{m.model||"–"}</b></td>
        <td>{m.devices?.length?m.devices.map(d=><span className="c-chip" key={d}>{d}</span>):<span className="c-mono">–</span>}</td>
        <td><span className={`c-pill ${tone}`}>{label}</span>{running&&<><LiveNumbers m={m}/><div className="c-step">{Math.round(m.progress||0)}% of this model</div><div className="c-bar"><i className="a" style={{width:`${Math.max(0,Math.min(100,m.progress||0))}%`}}/></div></>}</td>
        <td className={r?.tok_s?"c-tps":"c-mono"}>{r?.tok_s?`${tps(r.tok_s)} tok/s`:"–"}</td>
        <td className="c-mono">{r?.slots??"–"}</td>
        <td className="c-mono">{r?.placement||(m.placement?.length?m.placement.join(", "):"–")}</td>
        <td className={note&&m.phase==="failed"?"c-step bad":"c-mono"}>{note||"–"}</td>
        <td>{canOpen?<button className="c-btn ghost" aria-expanded={isOpen} onClick={e=>{e.stopPropagation();toggle()}}>{isOpen?"Hide":"Show"}</button>:running&&m===current?<span className="c-mono">shown below</span>:<span className="c-mono">–</span>}</td></tr>
        {isOpen&&<tr className="c-expand"><td colSpan={8}><SpeedCurve m={m} hi="peak"/></td></tr>}</React.Fragment>})}
  </tbody></table></div>;
}

/** Rig tab: the active run live, then recent runs with per-model results. */
export function CalibrationTab({node,now}:{node:FleetNode;now:number}){
  const path=`/admin/api/nodes/${encodeURIComponent(node.id)}/calibrations`;
  // Every 5 s while a run is active, every 30 s otherwise.
  const [fast,setFast]=React.useState(false);
  const {data,error}=usePoll<CalResponse>(path,{active:null,history:[]},fast?5000:30000);
  React.useEffect(()=>setFast(Boolean(data.active)),[data.active]);
  const active=data.active||null;
  const history=[...(data.history||[])].filter(r=>r&&r.run_id!==active?.run_id).reverse();
  const elapsed=since(active?.started_at,now);
  return <>
    {error&&<p className="c-bad banner">{error==="calibration history unavailable"?"Calibration history is not available: the controller has no history store.":error}</p>}
    <section className="c-card"><div className="c-card-h"><h2>Active run</h2>{active?<span className="c-pill p-wait">Calibrating</span>:<span className="c-sub">checked every 30 s</span>}</div>
      {active?<>
        <div className="c-kv"><span>Started</span><b>{when(active.started_at)}</b><span>Running for</span><b>{elapsed!==undefined?clock(elapsed):"not reported"}</b><span>Trigger</span><b>{triggerOf(active)}</b><span>Cards</span><b>{active.cards?.length?active.cards.join(", "):"not reported"}</b><span>Models</span><b>{finishedCount(active)} of {active.models?.length||0} finished</b></div>
        <ModelTable run={active} live/>
        {(()=>{const m=currentModel(active);return m&&m.phase!=="queued"?<SpeedCurve m={m} hi="latest" title={m.model}/>:null})()}
        <div className="c-card-f"><span>Updated every 5 s. New jobs for these cards wait until the run ends.</span></div></>
      :<div className="c-empty">No calibration running on {node.name}. Runs start at the next idle window, or when started by hand.</div>}</section>
    <section className="c-card"><div className="c-card-h"><h2>Recent runs</h2><span className="c-sub">{history.length} run{history.length===1?"":"s"} · newest first</span></div>
      {history.length?<div className="c-scroll"><table className="c-tbl"><thead><tr><th>Started</th><th>Trigger</th><th>Cards</th><th>Took</th><th>Models</th><th>Outcome</th></tr></thead><tbody>
        {history.map((run,i)=>{const [label,tone]=outcomeOf(run),took=run.finished_at?since(run.started_at,new Date(run.finished_at).getTime()):undefined;const ok=(run.models||[]).filter(m=>m.phase==="done").length;
          return <tr key={run.run_id||i}><td>{when(run.started_at)}</td><td>{triggerOf(run)}</td><td>{run.cards?.length?run.cards.map(c=><span className="c-chip" key={c}>{c}</span>):<span className="c-mono">–</span>}</td>
            <td className="c-mono">{took!==undefined?clock(took):"–"}</td><td className="c-mono">{ok} of {run.models?.length||0} measured</td>
            <td><span className={`c-pill ${tone}`}>{label}</span>{run.error&&<div className="c-step bad">{plainCalError(run.error)}</div>}</td></tr>})}
      </tbody></table></div>:<div className="c-empty">No calibration runs recorded on this rig yet. They appear here after the next run.</div>}</section>
    {history.map((run,i)=><details className="c-card c-details" key={run.run_id||i} open={i===0}><summary><h2>Run of {when(run.started_at)}</h2><span className="c-sub">{outcomeOf(run)[0].toLowerCase()} · {triggerOf(run)}{run.finished_at?` · ended ${timeOf(run.finished_at)}`:""}</span></summary><ModelTable run={run}/></details>)}
  </>;
}
