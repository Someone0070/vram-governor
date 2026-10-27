import React from "react";
import { usePoll } from "./common";
import { clock, timeOf, tps, when } from "./helpers";
import type { FleetNode } from "./types";

// Calibration runs as the node agent reports them (GET /admin/api/nodes/{id}/calibrations).
// Older agents and half-written progress files leave fields out, so every field is optional.
export type CalResult = {fits?:boolean;slots?:number|null;tok_s?:number|null;placement?:string;error?:string|null};
export type CalModel = {model?:string;placement?:string[];devices?:string[];phase?:string;progress?:number;result?:CalResult};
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
const finishedCount=(run:CalRun)=>(run.models||[]).filter(m=>m.phase&&!["queued","loading","benchmark"].includes(m.phase)).length;
const cardsText=(cards?:string[])=>cards?.length?cards.join(" + "):"cards not reported";

/** One line per active run: what is calibrating, where, and how far along. */
export function CalibrationRow({run,node,now,go}:{run:CalRun;node?:FleetNode;now:number;go?:(hash:string)=>void}){
  const m=currentModel(run),done=finishedCount(run),total=run.models?.length||0,elapsed=since(run.started_at,now);
  const pct=Math.max(0,Math.min(100,m?.progress||0));
  return <div className="c-attn"><span className="c-pill p-wait">Calibrating</span>
    <span>{node&&<><b>{node.name}</b> · </>}{m?<>Calibrating <b>{m.model||"a model"}</b> on {cardsText(m.devices?.length?m.devices:run.cards)} — {phaseOf(m)[0].toLowerCase()}{m.phase==="queued"?"":` ${Math.round(pct)}%`}</>:<>Calibrating on {cardsText(run.cards)}</>}
      <div className="c-step">{total?`model ${Math.min(done+1,total)} of ${total} · `:""}{triggerOf(run)} · running {elapsed!==undefined?clock(elapsed):"–"} · GPU load and power here come from the benchmark</div>
      {m&&m.phase!=="queued"&&<div className="c-bar"><i className="a" style={{width:`${pct}%`}}/></div>}</span>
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

function ModelTable({run}:{run:CalRun}){
  const models=run.models||[];
  if(!models.length)return <div className="c-empty">This run did not report its models.</div>;
  return <div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model</th><th>Cards</th><th className="c-wide">Status</th><th>Speed</th><th>Slots</th><th>Placement</th><th>Note</th></tr></thead><tbody>
    {models.map((m,i)=>{const [label,tone]=phaseOf(m),r=m.result,running=m.phase==="loading"||m.phase==="benchmark";
      const note=m.phase==="does not fit"||r?.fits===false?plainCalError(r?.error)||"does not fit on these cards":plainCalError(r?.error);
      return <tr key={`${m.model}-${i}`}><td><b>{m.model||"–"}</b></td>
        <td>{m.devices?.length?m.devices.map(d=><span className="c-chip" key={d}>{d}</span>):<span className="c-mono">–</span>}</td>
        <td><span className={`c-pill ${tone}`}>{label}</span>{running&&<><div className="c-bar"><i className="a" style={{width:`${Math.max(0,Math.min(100,m.progress||0))}%`}}/></div><div className="c-step">{Math.round(m.progress||0)}%</div></>}</td>
        <td className={r?.tok_s?"c-tps":"c-mono"}>{r?.tok_s?`${tps(r.tok_s)} tok/s`:"–"}</td>
        <td className="c-mono">{r?.slots??"–"}</td>
        <td className="c-mono">{r?.placement||(m.placement?.length?m.placement.join(", "):"–")}</td>
        <td className={note&&m.phase==="failed"?"c-step bad":"c-mono"}>{note||"–"}</td></tr>})}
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
        <ModelTable run={active}/>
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
