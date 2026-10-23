import React, { useEffect, useMemo, useState } from "react";
import { createRoot } from "react-dom/client";
import { api, Login, Status, usePoll } from "./common";
import { IncidentDesk, ResidencyRow, TargetPolicyCard, TransitionRow } from "./controls";
import { clock, emptyOverview, gb, gpuChip, gpuName, kTokens, median, nodeTargets, routeName, sum, targetGPUs, tps, waitingStatuses, when } from "./helpers";
import { describeJob, interrupted, JobTable, typicalByModel } from "./jobs";
import { gpuColors, RigPage, rigLiveTPS, rigState, rigTabs, type RigTab } from "./rig";
import type { FleetNode, Integrations, NodeEnrollment, NodePower, Overview, SmartPlug, Target } from "./types";
import { FleetPage } from "./fleet";
import "./residency.css";
import "./console.css";

type Route = {view:"farm"|"fleet"|"jobs"|"models"|"settings"}|{view:"rig";id:string;tab:RigTab};
function parseRoute(hash:string):Route{
  const [view,id,tab]=hash.replace(/^#\/?/,"").split("/");
  if(view==="rig"&&id)return {view:"rig",id,tab:(rigTabs.some(([k])=>k===tab)?tab:"stats") as RigTab};
  if(view==="fleet"||view==="jobs"||view==="models"||view==="settings")return {view};
  return {view:"farm"};
}
function useRoute():[Route,(hash:string)=>void]{
  const [route,setRoute]=useState(()=>parseRoute(location.hash));
  useEffect(()=>{const on=()=>setRoute(parseRoute(location.hash));addEventListener("hashchange",on);return()=>removeEventListener("hashchange",on)},[]);
  return [route,(hash:string)=>{if(location.hash!==hash){location.hash=hash;scrollTo(0,0)}else setRoute(parseRoute(hash))}];
}
function useNow(interval=1000){const [now,setNow]=useState(Date.now());useEffect(()=>{const id=setInterval(()=>setNow(Date.now()),interval);return()=>clearInterval(id)},[interval]);return now}

function Strip({items}:{items:[string,React.ReactNode,string?][]}){return <div className="c-strip">{items.map(([label,value,tone])=><div key={label}><span className="c-lbl">{label}</span><span className="c-big" style={tone?{color:tone}:undefined}>{value}</span></div>)}</div>}

function RigBox({node,data,plug,live,onOpen}:{node:FleetNode;data:Overview;plug?:SmartPlug;live:number;onOpen:()=>void}){
  const state=rigState(node,data),off=state.tone==="p-fail";
  const used=sum(node.accelerators.map(g=>g.vram_used_mb)),total=sum(node.accelerators.map(g=>g.vram_total_mb));
  const loaded=[...new Set(nodeTargets(node,data.targets).flatMap(t=>t.resident_models||[]))];
  return <button className={`c-rig ${off?"off":""}`} onClick={onOpen}>
    <div className="c-rig-h"><div><b>{node.name}</b><span className="c-sub">{node.observed.system?.cpu_model?.replace(/\(R\)|\(TM\)|CPU|@.*$/g,"").replace(/\s+/g," ").trim()||node.location_class}{node.observed.system?.ram_total_mb?` · ${gb(node.observed.system.ram_total_mb)} RAM`:""}</span></div><span className={`c-pill ${state.tone}`}>{state.label}</span></div>
    <div className="c-rig-gpus">{node.accelerators.map((g,i)=><div className="c-rg" key={g.id}><span><i style={{background:gpuColors[i%gpuColors.length]}}/>{gpuName(g.model)}</span><em>{Math.round(g.utilization_pct)}% · {g.power_draw_w!==undefined?`${Math.round(g.power_draw_w)} W`:"– W"} · {Math.round(g.temperature_c)}°C</em><div className="c-bar"><i style={{width:`${g.utilization_pct}%`}}/></div></div>)}
      {!node.accelerators.length&&<span className="c-sub">No GPUs reported.</span>}
      <span className="c-loaded">{loaded.length?`Loaded: ${loaded.slice(0,3).join(", ")}${loaded.length>3?` +${loaded.length-3}`:""}`:"Nothing loaded"}</span></div>
    <div className="c-rig-f"><div><span className="c-lbl">VRAM GB</span><b>{(used/1024).toFixed(used>=10240?0:1)}/{Math.round(total/1024)}</b></div><div><span className="c-lbl">tok/s</span><b>{live?tps(live):"–"}</b></div><div><span className="c-lbl">Wall</span><b>{plug?.reachable&&plug.active_power_w!==undefined?`${Math.round(plug.active_power_w)} W`:"–"}</b></div><div><span className="c-lbl">GPUs</span><b>{node.accelerators.length}</b></div></div>
  </button>;
}

const emptyPower=(node:FleetNode):NodePower=>({node_id:node.id,node_name:node.name,plug_configured:false,plug_control_enabled:false,poweroff_ssh_configured:false,poweroff_ssh_restart:false,plug_cut_delay_seconds:60,idle_off_seconds:0,burst_mode:"always_on",running_jobs:0,hang_recovery:{enabled:false,phase:"disabled",attempts_in_window:0},state:{phase:"unknown",phase_since:""}});
function PowerPanel({node}:{node:FleetNode}){
  const {data,refresh}=usePoll<NodePower>(`/admin/api/nodes/${encodeURIComponent(node.id)}/power`,emptyPower(node),2000);
  const [action,setAction]=useState("");
  const [typed,setTyped]=useState("");
  const [busy,setBusy]=useState(false);
  const [error,setError]=useState("");
  const plugBlocked=data.plug_configured&&!data.plug_control_enabled;
  const available=!plugBlocked;
  const label=(value:string)=>value==="waiting_down"?"waiting for power-down":value==="cutting"?"cutting power":value.replaceAll("_"," ");
  const cutDelay=data.plug_cut_delay_seconds||60;
  const delayLabel=cutDelay%60===0?`${cutDelay/60} min`:`${cutDelay} sec`;
  const actionText=(a:string)=>a==="mode_burst"?`Enable burst mode for ${node.name}. The controller may power it on when queued demand justifies startup and power it down after idle.`:a==="mode_always_on"?`Set ${node.name} to always on. Automatic startup and idle shutdown will stop.`:a==="power_on"?`Power on ${node.name} using its smart plug.`:a==="shutdown_soft_then_plug"?data.plug_control_enabled?`Stop new jobs on ${node.name}, let its running jobs drain, issue host poweroff through the configured restricted SSH key, wait until SSH and ICMP stop responding, then cut wall power after ${cutDelay} seconds.`:`Issue host poweroff to ${node.name} through the configured restricted SSH key after draining running jobs. No smart plug is configured, so power will remain connected.`:a==="restart"?`Restart ${node.name} through the configured restricted SSH key. Wall power will remain connected.`:`Immediately switch off the smart plug for ${node.name}. Unsaved work and running jobs may be lost.`;
  async function confirmAction(){setBusy(true);setError("");try{if(action.startsWith("mode_")){await api(`/admin/api/nodes/${encodeURIComponent(node.id)}/power-mode`,{method:"PUT",headers:{"Content-Type":"application/json"},body:JSON.stringify({mode:action==="mode_burst"?"burst":"always_on"})})}else{await api(`/admin/api/nodes/${encodeURIComponent(node.id)}/power`,{method:"POST",headers:{"Content-Type":"application/json","Idempotency-Key":crypto.randomUUID()},body:JSON.stringify({action,confirm:true,confirm_node_name:typed})})}setAction("");setTyped("");refresh()}catch(e){setError((e as Error).message)}finally{setBusy(false)}}
  function toggleMode(){setAction(data.burst_mode==="burst"?"mode_always_on":"mode_burst");setTyped("");setError("")}
  const phaseTone=["on","booting"].includes(data.state.phase)?"p-run":["draining","shutting_down","waiting_down","cutting","powering_on"].includes(data.state.phase)?"p-wait":data.state.phase==="off"?"p-idle":"p-fail";
  return <div className="vg-power-panel">
    <div className="vg-power-top"><span className={`c-pill ${phaseTone}`}>{label(data.state.phase||"unknown")}</span><span className="c-sub">since {data.state.phase_since?when(data.state.phase_since):"unknown"}{data.state.last_decision?` · ${data.state.last_decision}`:""}</span></div>
    <div className="vg-power-controls"><label className="vg-burst-toggle"><input type="checkbox" checked={data.burst_mode==="burst"} disabled={busy||!data.plug_control_enabled||(data.burst_mode!=="burst"&&!data.poweroff_ssh_configured)} onChange={()=>void toggleMode()}/> Burst mode</label><span className="c-sub">{data.burst_mode==="burst"&&data.disabled_reason?data.disabled_reason:data.plug_control_enabled?data.burst_mode==="burst"?"Automatic startup for queued demand; powers down after idle.":data.poweroff_ssh_configured?"Always on; automatic startup and idle shutdown are off.":"Burst mode needs valid poweroff_ssh configuration.":data.disabled_reason||"Burst mode needs an enabled smart plug."}</span>
      {available&&(data.plug_control_enabled||data.poweroff_ssh_configured)&&<select className="c-select" aria-label={`Power actions for ${node.name}`} value="" disabled={busy} onChange={e=>{setAction(e.target.value);setError("")}}><option value="" disabled>Power…</option>{data.plug_control_enabled&&<><option value="power_on">Power on</option><option value="plug_off">Cut power at the wall now</option></>}{data.poweroff_ssh_configured&&<option value="shutdown_soft_then_plug">{data.plug_control_enabled?`Shut down: software, cut power ${delayLabel} after SSH / ICMP stop`:"Shut down (software only)"}</option>}{data.poweroff_ssh_restart&&<option value="restart">Restart (software)</option>}</select>}
      {plugBlocked&&<span className="c-bad">Power controls unavailable: smart plug control_enabled is false.</span>}
    </div>
    {error&&<p role="alert" className="c-bad">{error}</p>}
    {action&&<div className="vg-power-backdrop"><section className="vg-power-dialog" role="alertdialog" aria-modal="true" aria-labelledby={`power-title-${node.id}`}><h2 id={`power-title-${node.id}`}>Confirm power action</h2><p><b>{actionText(action)}</b></p><p><b>{data.running_jobs} running {data.running_jobs===1?"job":"jobs"}</b> on {node.name} {action==="shutdown_soft_then_plug"?"will drain first.":action==="plug_off"?"will be interrupted.":action==="restart"?"may be interrupted by the restart.":"will not be interrupted."}</p>{action!=="plug_off"&&<p>{action.startsWith("mode_")?"This power mode change is manual and overrides any current automatic choice.":"This manual action overrides burst automation until you change the power mode again."}</p>}{action==="plug_off"&&<label className="vg-type-confirm">Type <b>{node.name}</b> to confirm<input autoFocus value={typed} onChange={e=>setTyped(e.target.value)} /></label>}{error&&<p role="alert" className="c-bad">{error}</p>}<div className="c-actions"><button className="c-btn ghost" disabled={busy} onClick={()=>{setAction("");setTyped("")}}>Cancel</button><button className={`c-btn ${action==="plug_off"?"danger":"primary"}`} disabled={busy||(action==="plug_off"&&typed!==node.name)} onClick={()=>void confirmAction()}>{busy?"Working…":"Confirm"}</button></div></section></div>}
  </div>;
}

type Attention={tone:string;label:string;text:React.ReactNode;action?:[string,string]};
function attentionItems(data:Overview,now:number):Attention[]{
  const out:Attention[]=[];
  for(const node of data.nodes)if(["lost","offline"].includes(node.observed.connectivity))out.push({tone:"p-fail",label:"Offline",text:<><b>{node.name}</b> stopped answering{node.observed.last_seen_at?` at ${new Date(node.observed.last_seen_at).toLocaleTimeString()}`:""}.</>,action:["Open rig",`#rig/${node.id}/stats`]});
  for(const check of data.readiness?.checks||[])if(check.status==="missing")out.push({tone:"p-fail",label:"Health",text:<><b>{check.label}</b>: {check.detail}</>,action:["Settings","#settings"]});
  const waiting=data.workloads.filter(j=>waitingStatuses.has(j.status));
  if(waiting.length){const blockers=new Map<string,number>();waiting.forEach(j=>{const b=(j.decision?.blocker||"waiting for a slot").replace(/\d[\d,]*/g,"#");blockers.set(b,(blockers.get(b)||0)+1)});const top=[...blockers.entries()].sort((a,b)=>b[1]-a[1])[0];
    const oldest=Math.max(...waiting.map(j=>(now-new Date(j.created_at).getTime())/1000));
    out.push({tone:"p-wait",label:"Backlog",text:<><b>{waiting.length} job{waiting.length>1?"s":""}</b> waiting, oldest {clock(oldest)}. Most common reason: {top[0].replaceAll("#","…")}</>,action:["See jobs","#jobs"]})}
  const failed=data.workloads.filter(j=>j.status==="failed"&&!interrupted(j)&&j.finished_at&&now-new Date(j.finished_at).getTime()<86_400_000);
  if(failed.length)out.push({tone:"p-fail",label:"Failed",text:<><b>{failed.length} job{failed.length>1?"s":""}</b> failed in the last 24 h. Latest: {failed[0].error?.slice(0,140)||"no error recorded"}</>,action:["See jobs","#jobs/failed"]});
  const loadFails=data.residency_transitions.filter(t=>t.status==="failed"&&now-new Date(t.created_at).getTime()<3_600_000);
  if(loadFails.length)out.push({tone:"p-wait",label:"Model load",text:<><b>{loadFails[0].model}</b> failed to load {loadFails.length>1?`(${loadFails.length} failures in the last hour)`:""}: {loadFails[0].error?.slice(0,120)}</>,action:["Models","#models"]});
  const open=data.incident_counts?.unresolved??data.incidents.filter(i=>!["closed","recovered"].includes(i.status)).length;
  if(open)out.push({tone:"p-wait",label:"Incidents",text:<><b>{open}</b> open incident{open>1?"s":""} for review.</>,action:["Review","#settings"]});
  return out;
}

function FarmPage({data,plugs,typical,now,go}:{data:Overview;plugs:SmartPlug[];typical:ReturnType<typeof typicalByModel>;now:number;go:(h:string)=>void}){
  const gpus=data.nodes.flatMap(n=>n.accelerators),online=data.nodes.filter(n=>n.observed.connectivity==="connected").flatMap(n=>n.accelerators).length;
  const live=new Map(data.nodes.map(n=>[n.id,rigLiveTPS(n,data,typical,now)]));
  const active=data.workloads.filter(j=>j.status==="running"||waitingStatuses.has(j.status)).sort((a,b)=>(a.status==="running"?0:1)-(b.status==="running"?0:1)||new Date(a.created_at).getTime()-new Date(b.created_at).getTime());
  const attention=attentionItems(data,now);
  const wall=sum(plugs.filter(p=>p.reachable).map(p=>p.active_power_w||0));
  return <>
    <div className="c-head"><div><h1>Farm</h1><div className="c-sub">{data.nodes.length} rig{data.nodes.length===1?"":"s"} · {gpus.length} GPU{gpus.length===1?"":"s"} · updated every 2 s · click a rig for its full stats</div></div></div>
    <Strip items={[["GPUs online",<>{online} <small>/ {gpus.length}</small></>],["VRAM in use",<>{gb(sum(gpus.map(g=>g.vram_used_mb)))} <small>/ {gb(sum(gpus.map(g=>g.vram_total_mb)))}</small></>],["Generating now",<>{tps(sum([...live.values()]))} <small>tok/s</small></>],["Running",`${data.workloads.filter(j=>j.status==="running").length}`],["Waiting",`${data.workloads.filter(j=>waitingStatuses.has(j.status)).length}`,data.workloads.some(j=>waitingStatuses.has(j.status))?"var(--amber)":undefined],["Wall power",wall?<>{Math.round(wall)} <small>W</small></>:"–"]]}/>
    {attention.length>0&&<section className="c-card"><div className="c-card-h"><h2>Needs attention</h2><span className="c-sub">{attention.length} item{attention.length>1?"s":""}</span></div>
      {attention.map((a,i)=><div className="c-attn" key={i}><span className={`c-pill ${a.tone}`}>{a.label}</span><span>{a.text}</span>{a.action&&<button className="c-btn ghost" onClick={()=>go(a.action![1])}>{a.action[0]}</button>}</div>)}</section>}
    <div className="c-farm">{data.nodes.map(node=><div className="vg-node-card" key={node.id}><RigBox node={node} data={data} plug={plugs.find(p=>p.node_id===node.id)} live={live.get(node.id)||0} onOpen={()=>go(`#rig/${node.id}/stats`)}/><PowerPanel node={node}/></div>)}
      <div className="c-add"><b>Add a rig</b><span className="c-sub">Install the node agent on a machine; it joins with the enrollment token, shows up here, and gets calibrated automatically.</span></div></div>
    <section className="c-card"><div className="c-card-h"><h2>Running now</h2><span className="c-sub">across the whole farm · tok/s measured live</span></div>
      <JobTable views={active.slice(0,40).map(j=>describeJob(j,data,typical,now))} now={now} empty="The farm is idle. New work shows up here as it is placed."/></section>
  </>;
}

const jobFilters=[["active","Active"],["waiting","Waiting"],["running","Running"],["failed","Failed 24 h"],["all","All"]] as const;
function JobsPage({data,typical,now,filter,go}:{data:Overview;typical:ReturnType<typeof typicalByModel>;now:number;filter:string;go:(h:string)=>void}){
  const [kind,setKind]=useState("all");
  const kinds=[...new Set(data.workloads.map(j=>j.request.workload_type))];
  const rows=[...data.workloads].sort((a,b)=>new Date(b.created_at).getTime()-new Date(a.created_at).getTime()).filter(j=>{
    if(kind!=="all"&&j.request.workload_type!==kind)return false;
    if(filter==="active")return j.status==="running"||waitingStatuses.has(j.status);
    if(filter==="waiting")return waitingStatuses.has(j.status);
    if(filter==="running")return j.status==="running";
    if(filter==="failed")return j.status==="failed"&&!interrupted(j)&&Boolean(j.finished_at)&&now-new Date(j.finished_at!).getTime()<86_400_000;
    return true;});
  const count=(f:string)=>data.workloads.filter(j=>f==="active"?j.status==="running"||waitingStatuses.has(j.status):f==="waiting"?waitingStatuses.has(j.status):f==="running"?j.status==="running":f==="failed"?j.status==="failed"&&!interrupted(j)&&Boolean(j.finished_at)&&now-new Date(j.finished_at!).getTime()<86_400_000:true).length;
  return <>
    <div className="c-head"><div><h1>Jobs</h1><div className="c-sub">Everything sent to the LB: chat, API, images, speech and video. The newest {data.workloads.length} are kept here.</div></div>
      <div className="c-actions"><div className="c-seg">{jobFilters.map(([f,label])=><button className={filter===f?"on":""} onClick={()=>go(`#jobs/${f}`)} key={f}>{label} {count(f)}</button>)}</div>
        <select className="c-select" value={kind} onChange={e=>setKind(e.target.value)} aria-label="Kind"><option value="all">All kinds</option>{kinds.map(k=><option value={k} key={k}>{k}</option>)}</select></div></div>
    <section className="c-card"><JobTable views={rows.slice(0,200).map(j=>describeJob(j,data,typical,now))} now={now} empty="No jobs match this filter."/></section>
  </>;
}

type ModelCatalog={data:{id:string;owned_by?:string;workflow?:{title:string;operation:string;endpoint:string;realtime_by_route?:Record<string,number>}}[]};
function ModelsPage({data,go,refresh}:{data:Overview;go:(h:string)=>void;refresh:()=>void}){
  const {data:catalog}=usePoll<ModelCatalog>("/v1/models",{data:[]},30000);
  const llm=data.targets.filter(t=>t.adapter==="llamacpp");
  const names=[...new Set(llm.flatMap(t=>[...(t.models||[]),...Object.keys(t.model_pools||{})]))].sort();
  const reservationByCard=new Map((data.accelerator_reservations||[]).filter(r=>r.reserved_for).map(r=>[r.accelerator_id,r.reserved_for]));
  const loadTimes=(model:string)=>median(data.residency_transitions.filter(t=>t.model===model&&t.to_tier==="hot_vram"&&t.status==="succeeded"&&t.started_at&&t.finished_at).map(t=>(new Date(t.finished_at!).getTime()-new Date(t.started_at!).getTime())/1000));
  const operations=[...data.residency_transitions].sort((a,b)=>new Date(b.created_at).getTime()-new Date(a.created_at).getTime());
  const workflows=catalog.data.filter(m=>m.workflow);
  return <>
    <div className="c-head"><div><h1>Models</h1><div className="c-sub">Every model the farm can run, where it fits, and how fast it is there. Speeds come from calibration, then from live jobs.</div></div></div>
    <section className="c-card"><div className="c-card-h"><h2>Language models</h2><span className="c-sub">{names.length} models on {llm.length} routes</span></div>
      <div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model</th><th>Where it runs</th><th>Best context pool</th><th>Now</th><th>Typical load</th></tr></thead><tbody>
        {names.map(model=>{const routes=llm.filter(t=>t.models?.includes(model)||t.model_pools?.[model]);const loadedOn=routes.filter(t=>t.resident_models?.includes(model));const noAvailableRoute=routes.length>0&&routes.every(t=>targetGPUs(t).some(id=>reservationByCard.get(id)==="comfy"));const best=Math.max(0,...routes.map(t=>t.model_pools?.[model]?.pool_tokens||0));const load=loadTimes(model);
          return <tr key={model}><td><b>{model}</b></td>
            <td>{routes.sort((a,b)=>(b.model_pools?.[model]?.decode_tps||0)-(a.model_pools?.[model]?.decode_tps||0)).map(t=>{const node=data.nodes.find(n=>targetGPUs(t).some(id=>n.accelerators.some(g=>g.id===id)));const gpus=targetGPUs(t).map(id=>{const g=node?.accelerators.find(a=>a.id===id);return g?gpuChip(g.model):id}).join("+");const pool=t.model_pools?.[model];
              return <button className="c-chip link" onClick={()=>node&&go(`#rig/${node.id}/models`)} key={t.id} title={t.id}>{node?.name} {gpus}{pool?.decode_tps?` · ${tps(pool.decode_tps)} tok/s`:""}</button>})}</td>
            <td className="c-mono">{best?kTokens(best):"–"}</td>
            <td>{noAvailableRoute?<span className="c-pill p-wait">No available route (cards reserved for ComfyUI)</span>:loadedOn.length?<span className="c-pill p-run">Loaded · {loadedOn.map(t=>routeName(t,data.nodes.find(n=>targetGPUs(t).some(id=>n.accelerators.some(g=>g.id===id))))).join(", ")}</span>:<span className="c-pill p-idle">On disk</span>}</td>
            <td className="c-mono">{load?`~${clock(load)}`:"–"}</td></tr>})}
      </tbody></table></div>
      <div className="c-card-f"><span>New model in a models folder? It is calibrated at the next idle window (nightly 04:30) and then shows its speeds here.</span></div></section>
    {workflows.length>0&&<section className="c-card"><div className="c-card-h"><h2>Speech, OCR and workflows</h2><span className="c-sub">transcription and OCR run on each rig's speech server; images, video and music are ComfyUI workflows</span></div>
      <div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model or workflow</th><th>Does</th><th>Use with</th><th>Speed</th></tr></thead><tbody>
        {workflows.map(w=><tr key={w.id}><td><b>{w.id}</b><div className="c-step">{w.workflow!.title}</div></td><td className="c-mono">{w.workflow!.operation}</td><td className="c-mono">{w.workflow!.endpoint}</td><td>{w.workflow!.realtime_by_route?Object.entries(w.workflow!.realtime_by_route).map(([route,x])=><span className="c-chip" key={route} title={route}>{routeName({id:route} as Target)} · {x}× real time</span>):<span className="c-mono">{w.owned_by==="vram-governor-speech"?"learns from jobs":"–"}</span>}</td></tr>)}</tbody></table></div></section>}
    <section className="c-card"><div className="c-card-h"><h2>Load and unload history</h2><span className="c-sub">{operations.filter(o=>["planned","running"].includes(o.status)).length} in progress</span></div><div className="vg-operation-list c-pad">{operations.slice(0,10).map(row=><TransitionRow row={row} history={operations} key={row.id}/>)}{!operations.length&&<div className="c-empty">No model loads recorded yet.</div>}</div></section>
    {data.model_residencies.length>0&&<section className="c-card"><div className="c-card-h"><h2>Residency rules</h2><span className="c-sub">pin a model in VRAM or let the scheduler decide</span></div><div className="vg-residency-grid c-pad">{data.model_residencies.map(row=><ResidencyRow row={row} refresh={refresh} key={row.id}/>)}</div></section>}
  </>;
}

function SettingsPage({data,integrations,enrollments,refreshEnrollments,refresh}:{data:Overview;integrations:Integrations;enrollments:NodeEnrollment[];refreshEnrollments:()=>void;refresh:()=>void}){
  const [error,setError]=useState("");
  const base=`${location.origin}/v1`;
  async function revoke(id:string){if(!window.confirm(`Revoke ${id}'s node credential and disconnect it?`))return;try{await api(`/admin/api/node-enrollments/${encodeURIComponent(id)}/revoke`,{method:"POST"});setError("");refreshEnrollments()}catch(e){setError((e as Error).message)}}
  const copy=(text:string)=>navigator.clipboard?.writeText(text).catch(()=>{});
  const endpoints:[string,string][]=[["Chat","POST /v1/chat/completions"],["Responses","POST /v1/responses"],["Completions","POST /v1/completions"],["Embeddings","POST /v1/embeddings"],["Images","POST /v1/images/generations"],["Speech to text","POST /v1/audio/transcriptions"],["Translate speech","POST /v1/audio/translations"],["Text to speech","POST /v1/audio/speech"],["Read text (OCR)","POST /v1/ocr"],["Workflows (video, music)","POST /api/v1/workloads"],["Model list","GET /v1/models"]];
  const r=integrations.residency;
  return <>
    <div className="c-head"><div><h1>Settings</h1><div className="c-sub">How clients connect, how the scheduler behaves, and what is plugged in. Secrets are never shown here.</div></div></div>
    <div className="c-two">
      <section className="c-card"><div className="c-card-h"><h2>Connect a client</h2><span className="c-sub">OpenAI-compatible</span></div><div className="c-kv">
        <span>Base URL</span><b className="c-mono"><button className="c-copy" onClick={()=>copy(base)} title="Copy">{base}</button></b>
        {endpoints.map(([label,path])=><React.Fragment key={label}><span>{label}</span><b className="c-mono">{path}</b></React.Fragment>)}
        <span>API key</span><b>Bearer token (interactive or workflow)</b></div></section>
      <section className="c-card"><div className="c-card-h"><h2>Health</h2><Status value={data.readiness?.release_gate||"unknown"}/></div>
        {(data.readiness?.checks||[]).map(check=><div className="c-attn" key={check.id}><span className={`c-pill ${check.status==="ready"?"p-run":check.status==="partial"?"p-wait":check.status==="off"?"p-idle":"p-fail"}`}>{check.status}</span><span><b>{check.label}</b> · {check.detail}</span></div>)}</section>
      <section className="c-card"><div className="c-card-h"><h2>Scheduler</h2><span className="c-sub">set in controller.yaml</span></div>
        <div className="c-ctl-row"><div><b>Unload idle models after</b><p>Frees VRAM for other jobs when nothing has used a model for this long.</p></div><span className="c-clock">{r.enabled?clock(r.idle_unload_seconds):"off"}</span></div>
        <div className="c-ctl-row"><div><b>Keep a loaded model at least</b><p>Stops a model from being swapped out right after it loaded.</p></div><span className="c-clock">{clock(r.min_residency_seconds)}</span></div>
        <div className="c-ctl-row"><div><b>Quiet hours</b><p>No automatic model loads in this window.</p></div><span className="c-clock">{r.quiet_hours_start&&r.quiet_hours_end?`${r.quiet_hours_start}–${r.quiet_hours_end}`:"none"}</span></div>
        {integrations.restart_required_fields.length>0&&<div className="c-card-f"><span>Changing {integrations.restart_required_fields.join(", ")} needs a controller restart.</span></div>}</section>
      <section className="c-card"><div className="c-card-h"><h2>Integrations</h2></div>
        {integrations.integrations.map(item=><div className="c-attn" key={item.id}><span className={`c-pill ${item.ready?"p-run":item.enabled?"p-wait":"p-idle"}`}>{item.ready?"Ready":item.enabled?"Partial":"Off"}</span><span><b>{item.label}</b> · {item.detail}</span></div>)}</section>
    </div>
    <section className="c-card"><div className="c-card-h"><h2>Rigs with their own credential</h2><button className="c-btn ghost" onClick={refreshEnrollments}>Refresh</button></div>
      {error&&<p className="c-bad c-pad">{error}</p>}
      {enrollments.length?enrollments.map(e=><div className="c-attn" key={e.node_id}><span className={`c-pill ${e.status==="active"?"p-run":"p-idle"}`}>{e.status}</span><span><b>{e.node_name}</b> · {e.node_id} · joined {when(e.created_at)}</span>{e.status==="active"&&<button className="c-btn danger" onClick={()=>revoke(e.node_id)}>Revoke</button>}</div>):<div className="c-empty">No self-enrolled rigs yet. Rigs set up by hand use tokens from controller.yaml.</div>}</section>
    <details className="c-card c-details"><summary><h2>Route policies</h2><span className="c-sub">{data.targets.length} routes · sharing, reserves, quarantine</span></summary><div className="vg-policy-grid c-pad">{data.targets.map(t=><TargetPolicyCard target={t} refresh={refresh} key={t.id}/>)}</div></details>
    <IncidentDesk rows={data.incidents} targets={data.targets} refresh={refresh}/>
  </>;
}

function Admin(){
  const [ready,setReady]=useState(false);
  const [route,go]=useRoute();
  const now=useNow();
  const {data:raw,error,refresh}=usePoll<Overview>(ready?"/admin/api/overview":null,emptyOverview,2000);
  const {data:integrations}=usePoll<Integrations>(ready?"/admin/api/integrations":null,{integrations:[],residency:{enabled:false,idle_unload_seconds:0,min_residency_seconds:0},restart_required_fields:[]},15000);
  const {data:plugData,refresh:refreshPlugs}=usePoll<{smart_plugs:SmartPlug[]}>(ready?"/admin/api/smart-plugs":null,{smart_plugs:[]},5000);
  const {data:enrollmentData,refresh:refreshEnrollments}=usePoll<{nodes:NodeEnrollment[]}>(ready?"/admin/api/node-enrollments":null,{nodes:[]},15000);
  const data=useMemo<Overview>(()=>({...emptyOverview,...raw,nodes:raw.nodes||[],targets:raw.targets||[],workloads:raw.workloads||[],events:raw.events||[],model_residencies:raw.model_residencies||[],residency_transitions:raw.residency_transitions||[],budget_reservations:raw.budget_reservations||[],scheduler_learning_samples:raw.scheduler_learning_samples||[],interference_profiles:raw.interference_profiles||[],performance_profiles:raw.performance_profiles||[],transition_plans:raw.transition_plans||[],node_commands:raw.node_commands||[],incidents:raw.incidents||[],notifications:raw.notifications||[]}),[raw]);
  const typical=useMemo(()=>typicalByModel(data.workloads),[data.workloads]);
  if(!ready)return <Login kind="admin" onReady={()=>setReady(true)}/>;
  const plugs=plugData.smart_plugs||[];
  const both=()=>{refresh();refreshPlugs()};
  const node=route.view==="rig"?data.nodes.find(n=>n.id===route.id):undefined;
  const jobFilter=location.hash.split("/")[1]||"active";
  const nav:[string,string,boolean][]=[["Farm","#farm",route.view==="farm"||route.view==="rig"],["Fleet","#fleet",route.view==="fleet"],["Jobs","#jobs",route.view==="jobs"],["Models","#models",route.view==="models"]];
  return <div className="vg-admin c-root">
    <header className="c-header"><a href="#farm" className="c-logo"><span>VG</span><b>VRAM GOVERNOR</b></a>
      <nav>{nav.map(([label,hash,on])=><a className={on?"on":""} href={hash} key={label}>{label}</a>)}<i className="sep"/><a href="/chat/">Chat</a>{data.targets.some(t=>t.comfy_ui)&&<a href="/comfy/" target="_blank" rel="noreferrer">ComfyUI ↗</a>}<i className="sep"/><a className={route.view==="settings"?"on":""} href="#settings">Settings</a></nav>
      <div className={`c-live ${error?"bad":""}`}><i/>{error?"TELEMETRY DEGRADED":"CONTROL ONLINE"}</div></header>
    <main className="c-main">{error&&<p className="c-bad banner">{error}</p>}
      {route.view==="farm"&&<FarmPage data={data} plugs={plugs} typical={typical} now={now} go={go}/>}
      {route.view==="rig"&&(node?<><PowerPanel node={node}/><RigPage node={node} data={data} plug={plugs.find(p=>p.node_id===node.id)} tab={route.tab} typical={typical} now={now} refresh={both} go={go}/></>:<div className="c-empty">{data.nodes.length?"That rig is not registered.":"Loading…"} <button className="c-btn ghost" onClick={()=>go("#farm")}>Back to the farm</button></div>)}
      {route.view==="fleet"&&<FleetPage/>}
      {route.view==="jobs"&&<JobsPage data={data} typical={typical} now={now} filter={jobFilter} go={go}/>}
      {route.view==="models"&&<ModelsPage data={data} go={go} refresh={refresh}/>}
      {route.view==="settings"&&<SettingsPage data={data} integrations={integrations} enrollments={enrollmentData.nodes||[]} refreshEnrollments={refreshEnrollments} refresh={refresh}/>}
    </main></div>;
}

createRoot(document.getElementById("root")!).render(<Admin/>);
