import React, { useEffect, useState } from "react";
import { usePoll } from "./common";
import { clock, gb, when } from "./helpers";
import { api } from "./common";
import type { Overview } from "./types";

type Card={id:string;name:string;busy_share:number;models:string[];targets:string[];used_vram_mb:number;free_vram_mb:number;switch_median_seconds:number|null;switch_p90_seconds:number|null};
type Fleet={since:string;until:string;cards:Card[];queue:{model:string;queued:number;oldest_wait_seconds:number;running:number}[];switch_gaps:{card_id:string;from_model:string;to_model:string;ended_at:string;first_token_at:string;seconds:number}[];switch_median_seconds:number|null;switch_p90_seconds:number|null;failure_counts:Record<string,number>;failures:{at:string;model:string;class:string;error:string}[];loads:{model:string;count:number;median_seconds:number}[]};
const empty:Fleet={since:"",until:"",cards:[],queue:[],switch_gaps:[],switch_median_seconds:null,switch_p90_seconds:null,failure_counts:{},failures:[],loads:[]};
const seconds=(n:number|null)=>n===null?"Unknown":clock(n);
function Bar({value,max=1,label}:{value:number;max?:number;label:string}){return <svg width="100" height="10" viewBox="0 0 100 10" role="img" aria-label={label}><rect width="100" height="10" rx="2" fill="var(--line, #ddd)"/><rect width={Math.max(0,Math.min(100,100*value/(max||1)))} height="10" rx="2" fill="var(--green, #45957a)"/></svg>}

// Capability is optional and versioned separately from the fleet response.
// Read only its public score fields; older deployments can return 404.
function PredictionScore(){
  const [rows,setRows]=useState<{model:string;score:Record<string,unknown>}[]|null>(null);
  useEffect(()=>{const controller=new AbortController();let stopped=false;async function refresh(){try{const response=await fetch("/v1/admin/capability",{credentials:"same-origin",signal:controller.signal});if(!response.ok){if(!stopped)setRows(null);return}const body:unknown=await response.json();const views=Array.isArray(body)?body:body&&typeof body==="object"&&"models" in body?(body as {models:unknown}).models:[];if(!stopped)setRows(Array.isArray(views)?views.filter((v):v is {model:string;rolling_prediction_score:Record<string,unknown>}=>!!v&&typeof v.model==="string"&&typeof v.rolling_prediction_score==="object"&&v.rolling_prediction_score!==null).map(v=>({model:v.model,score:v.rolling_prediction_score})):[])}catch{if(!stopped)setRows(null)}}void refresh();const id=setInterval(refresh,30000);return()=>{stopped=true;controller.abort();clearInterval(id)}},[]);
  if(rows===null)return null;
  return <section className="c-card"><div className="c-card-h"><h2>Capability prediction score</h2><span className="c-sub">measured predictions · updated every 30 s</span></div>{rows.length?<div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model</th><th>Score</th></tr></thead><tbody>{rows.map((row,i)=><tr key={row.model+i}><td>{row.model}</td><td>{Object.entries(row.score).filter(([,v])=>typeof v==="number"||typeof v==="boolean").map(([key,value])=><span className="c-chip" key={key}>{key.replaceAll("_"," ")}: {typeof value==="number"?Number(value.toFixed(3)):String(value)}</span>)}</td></tr>)}</tbody></table></div>:<div className="c-empty">No scored predictions yet.</div>}</section>;
}

function PlannerObjective(){
 const [objective,setObjective]=useState<string>(""),[pending,setPending]=useState(false),[error,setError]=useState("");
 useEffect(()=>{let active=true;fetch("/v1/admin/planner",{credentials:"same-origin"}).then(async r=>{if(!r.ok)throw new Error("Could not read planner objective");return r.json()}).then(v=>{if(active)setObjective(v.objective)}).catch(e=>{if(active)setError(String(e))});return()=>{active=false}},[]);
 async function change(value:string){setPending(true);setError("");try{const r=await fetch("/v1/admin/planner",{method:"POST",credentials:"same-origin",headers:{"Content-Type":"application/json"},body:JSON.stringify({objective:value})});const v=await r.json();if(!r.ok)throw new Error(v.error||"Could not update planner");setObjective(v.objective)}catch(e){setError(String(e))}finally{setPending(false)}}
 return <section className="c-card"><div className="c-card-h"><div><h2>Planner objective</h2><span className="c-sub">{objective==="latency"?"Fastest response to each query":"Finish the queue as soon as possible"}</span></div><div className="c-seg" role="group" aria-label="Planner objective">{[["throughput","Throughput"],["latency","Latency"]].map(([value,label])=><button key={value} disabled={pending||!objective} className={objective===value?"on":""} aria-pressed={objective===value} onClick={()=>void change(value)}>{label}</button>)}</div></div>{error&&<p role="alert" className="c-bad banner">{error}</p>}</section>;
}

export function FleetPage(){
  const [window,setWindow]=useState("1h");
  const {data,error}=usePoll<Fleet>("/v1/admin/fleet?window="+window,empty,5000);
  const {data:overview,refresh:refreshOverview}=usePoll<Overview>("/admin/api/overview",{nodes:[],targets:[],workloads:[],events:[],model_residencies:[],residency_transitions:[],budget_reservations:[],scheduler_learning_samples:[],interference_profiles:[],performance_profiles:[],transition_plans:[],node_commands:[],incidents:[],notifications:[]},5000);
  const [reservationError,setReservationError]=useState("");
  async function reserve(cardId:string,reservedFor:"comfy"|"llm"|"none"){
    const using=overview.targets.filter(t=>[t.accelerator_id,...(t.companion_accelerator_ids||[])].includes(cardId));
    const workloadClass=(adapter:string)=>["comfy","comfyui"].includes(adapter.toLowerCase())?"comfy":["llama","llamacpp","llm"].includes(adapter.toLowerCase())?"llm":"";
    const affected=reservedFor==="none"?[]:using.filter(t=>workloadClass(t.adapter)!==""&&workloadClass(t.adapter)!==reservedFor);
    const routes=affected.map(t=>`${t.id} (${t.adapter})`);
    const running=overview.workloads.filter(w=>reservedFor!=="none"&&w.status==="running"&&workloadClass(w.request.adapter)!==""&&workloadClass(w.request.adapter)!==reservedFor&&affected.some(t=>t.id===w.plan?.target_id));
    const label=(v:string)=>v==="comfy"?"ComfyUI":v==="llm"?"LLM":"none";
    const impacts=[reservedFor==="none"?`Routes becoming eligible: ${using.map(t=>`${t.id} (${t.adapter})`).join(", ")||"none"}.`:`Routes that stop accepting new work: ${routes.join(", ")||"none"}.`,reservedFor==="none"?"Running jobs continue; unreserving does not interrupt them.":`Running jobs that will drain: ${running.map(w=>w.request.id).join(", ")||"none"}.`,`Effect: ${reservedFor==="none"?"ComfyUI and LLM routes become eligible again.":`idle resident models on affected routes unload after active jobs finish.`}`];
    if(!globalThis.confirm(`Reserve ${cardId} for ${label(reservedFor)}?\n\n${impacts.join("\n")}`))return;
    try{setReservationError("");await api(`/admin/api/accelerators/${encodeURIComponent(cardId)}/reservation`,{method:"PUT",headers:{"Content-Type":"application/json","Idempotency-Key":crypto.randomUUID()},body:JSON.stringify({reserved_for:reservedFor})});refreshOverview()}
    catch(e){setReservationError((e as Error).message)}
  }
  const counts=Object.entries(data.failure_counts),total=counts.reduce((n,[,count])=>n+count,0);
  return <>
    <div className="c-head"><div><h1>Fleet</h1><div className="c-sub">Reservation time, model switches and demand · updated every 5 s{data.until?" · "+when(data.until):""}</div></div><div className="c-seg" role="group" aria-label="Reporting window">{["1h","6h","24h"].map(w=><button key={w} className={w===window?"on":""} onClick={()=>setWindow(w)}>{w}</button>)}</div></div>
    {error&&<p className="c-bad banner">{error}</p>}
    <PlannerObjective/>
    {reservationError&&<p className="c-bad banner" role="alert">{reservationError}</p>}
    <div className="c-strip">{[["Switch median",seconds(data.switch_median_seconds)],["Switch p90",seconds(data.switch_p90_seconds)],["Switches",data.switch_gaps.length],["Failures / cancellations",total]].map(([label,value])=><div key={label}><span className="c-lbl">{label}</span><span className="c-big">{value}</span></div>)}</div>
    <section className="c-card"><div className="c-card-h"><h2>Cards</h2><span className="c-sub">busy = time with at least one running reservation / selected window</span></div><div className="c-scroll"><table className="c-tbl"><thead><tr><th>Accelerator</th><th>Reserved for</th><th>Busy share</th><th>Models and targets now</th><th>VRAM used / free</th><th>Switch median / p90</th></tr></thead><tbody>{data.cards.map(c=>{const reserved=overview.accelerator_reservations?.find(r=>r.accelerator_id===c.id)?.reserved_for||"none";return <tr key={c.id}><td><b>{c.name}</b><div className="c-step">{c.id}</div></td><td><select className="c-select" value={reserved} onChange={e=>void reserve(c.id,e.target.value as "comfy"|"llm"|"none")} aria-label={`Reserve ${c.name} for`}><option value="none">none</option><option value="comfy">ComfyUI</option><option value="llm">LLM</option></select></td><td><Bar value={c.busy_share} label={Math.round(c.busy_share*100)+"% busy"}/> {Math.round(c.busy_share*100)}%</td><td>{c.models.join(", ")||"Idle"}<div className="c-step">{c.targets.join(", ")}</div></td><td className="c-mono">{gb(c.used_vram_mb)} / {gb(c.free_vram_mb)}</td><td>{seconds(c.switch_median_seconds)} / {seconds(c.switch_p90_seconds)}</td></tr>})}</tbody></table>{!data.cards.length&&<div className="c-empty">No accelerators reported.</div>}</div></section>
    <div className="c-two">
      <section className="c-card"><div className="c-card-h"><h2>Queue by model now</h2></div><div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model</th><th>Queued</th><th>Oldest wait</th><th>Running</th></tr></thead><tbody>{data.queue.map(q=><tr key={q.model}><td>{q.model||"Unknown"}</td><td>{q.queued}</td><td>{q.queued?clock(q.oldest_wait_seconds):"–"}</td><td>{q.running}</td></tr>)}</tbody></table>{!data.queue.length&&<div className="c-empty">No queued or running work.</div>}</div></section>
      <section className="c-card"><div className="c-card-h"><h2>Model loads</h2><span className="c-sub">successful loads into VRAM</span></div><div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model</th><th>Count</th><th>Median load</th></tr></thead><tbody>{data.loads.map(l=><tr key={l.model}><td>{l.model}</td><td>{l.count}</td><td>{clock(l.median_seconds)} <Bar value={l.median_seconds} max={Math.max(...data.loads.map(x=>x.median_seconds))} label={clock(l.median_seconds)}/></td></tr>)}</tbody></table>{!data.loads.length&&<div className="c-empty">No completed loads in this window.</div>}</div></section>
    </div>
    <section className="c-card"><div className="c-card-h"><h2>Model switch gaps</h2><span className="c-sub">previous model's last reservation end to next model's measured first token</span></div><div className="c-scroll" style={{maxHeight:360}}><table className="c-tbl"><thead><tr><th>Card</th><th>From → to</th><th>Ended</th><th>First token</th><th>Gap</th></tr></thead><tbody>{data.switch_gaps.map((g,i)=><tr key={g.card_id+i}><td>{g.card_id}</td><td>{g.from_model} → {g.to_model}</td><td>{when(g.ended_at)}</td><td>{when(g.first_token_at)}</td><td>{clock(g.seconds)}</td></tr>)}</tbody></table>{!data.switch_gaps.length&&<div className="c-empty">No measured switches. First-token timing is required; missing timing stays unknown.</div>}</div></section>
    <section className="c-card"><div className="c-card-h"><h2>Failures and cancellations</h2><span className="c-sub">last five examples · errors summarized to protect request content</span></div><div className="c-pad">{counts.map(([name,count])=><span className="c-chip" key={name}>{name}: {count} <Bar value={count} max={total} label={name+": "+count}/></span>)}</div><div className="c-scroll"><table className="c-tbl"><thead><tr><th>Time</th><th>Model</th><th>Class</th><th>Short error</th></tr></thead><tbody>{data.failures.map((f,i)=><tr key={i}><td>{when(f.at)}</td><td>{f.model||"Unknown"}</td><td>{f.class}</td><td>{f.error}</td></tr>)}</tbody></table>{!data.failures.length&&<div className="c-empty">No failures or cancellations in this window.</div>}</div></section>
    <PredictionScore/>
  </>;
}
