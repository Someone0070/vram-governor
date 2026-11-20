import React, { useMemo, useState } from "react";
import { api, Status, usePoll } from "./common";
import { RuntimeControlCard } from "./controls";
import { clock, duration, gb, gpuChip, gpuIndex, gpuName, kTokens, median, nodeJobs, nodeTargets, rate, routeName, sum, targetGPUs, timeOf, tps, waitingStatuses, when } from "./helpers";
import { describeJob, JobTable, type Typical } from "./jobs";
import { emptyPower, PowerCard, powerPath, RecoveryCard, ReservationsCard, ServesCard } from "./power";
import { SetupTab } from "./setup";
import { CalibrationActivity, CalibrationTab, type CalRun } from "./calibration";
import type { Accelerator, FleetNode, NodePower, Overview, SmartPlug, TelemetryHistory, TelemetrySnapshot } from "./types";

export const rigTabs=[["stats","Stats"],["models","Models"],["jobs","Jobs"],["logs","Logs"],["hardware","Hardware"],["power","Power & control"],["calibration","Calibration"],["setup","Set up"]] as const;
export type RigTab=typeof rigTabs[number][0];
export const gpuColors=["var(--indigo)","var(--violet)","var(--cyan)","var(--amber)","var(--green)","#f472b6"];

export type RigState={label:string;tone:string};
/** calibrating: the node reports an active calibration run (fleet active_calibrations). */
export function rigState(node:FleetNode,data:Overview,calibrating=false):RigState{
  if(["lost","offline"].includes(node.observed.connectivity))return {label:"Offline",tone:"p-fail"};
  if(node.scheduling_state==="draining")return {label:"Draining",tone:"p-wait"};
  if(node.scheduling_state==="disabled")return {label:"Not taking work",tone:"p-idle"};
  if(calibrating)return {label:"Calibrating",tone:"p-wait"};
  const running=nodeJobs(node,data.workloads).filter(job=>job.status==="running");
  const split=running.some(job=>{const target=data.targets.find(t=>t.id===(job.plan?.target_id||job.decision?.target_id));return target&&targetGPUs(target).length>1});
  if(split)return {label:"Split job · all GPUs",tone:"p-split"};
  if(running.length)return {label:`Busy · ${running.length} job${running.length>1?"s":""}`,tone:"p-run"};
  return {label:node.observed.ready===false?"Online":"Idle",tone:"p-idle"};
}

/** Live tok/s summed over the rig's running LLM jobs. */
export function rigLiveTPS(node:FleetNode,data:Overview,typical:Typical,now:number){return sum(nodeJobs(node,data.workloads).filter(j=>j.status==="running").map(j=>describeJob(j,data,typical,now).liveTPS))}

export function Bar({value,tone=""}:{value:number;tone?:string}){return <div className="c-bar"><i className={tone} style={{width:`${Math.max(0,Math.min(100,value))}%`}}/></div>}
const pctOf=(a?:number,b?:number)=>a!==undefined&&b?a/b*100:0;

export function GPURow({gpu,color}:{gpu:Accelerator;color:string}){
  return <div className="c-gpu-row">
    <div className="c-gname"><b><span className="c-chip" style={{color}}>gpu{gpuIndex(gpu)}</span>{gpuName(gpu.model)}</b><span>{[gpu.vendor==="amd"?"AMD":gpu.vendor==="nvidia"?"NVIDIA":gpu.vendor,gpu.driver&&gpu.driver!=="[N/A]"?gpu.driver:"",gpu.pcie_generation?`PCIe ${gpu.pcie_generation} ×${gpu.pcie_width||"?"}`:""].filter(Boolean).join(" · ")}</span></div>
    <div className="c-m"><span className="c-lbl">Load</span><b>{Math.round(gpu.utilization_pct)}%</b><Bar value={gpu.utilization_pct}/></div>
    <div className="c-m"><span className="c-lbl">VRAM</span><b>{gb(gpu.vram_used_mb)} / {gb(gpu.vram_total_mb)}</b><Bar value={pctOf(gpu.vram_used_mb,gpu.vram_total_mb)} tone="v"/></div>
    <div className="c-m"><span className="c-lbl">Power</span><b>{gpu.power_draw_w!==undefined?`${Math.round(gpu.power_draw_w)}${gpu.power_limit_w?` / ${Math.round(gpu.power_limit_w)}`:""} W`:"–"}</b><Bar value={pctOf(gpu.power_draw_w,gpu.power_limit_w||300)} tone="a"/></div>
    <div className="c-m"><span className="c-lbl">Temp · fan</span><b>{Math.round(gpu.temperature_c)}°C{gpu.fan_speed_pct!==undefined&&gpu.fan_speed_pct!==null?` · ${Math.round(gpu.fan_speed_pct)}%`:""}</b><Bar value={gpu.temperature_c} tone="c"/></div>
    <div className="c-m"><span className="c-lbl">Clocks</span><b>{gpu.graphics_clock_mhz?`${Math.round(gpu.graphics_clock_mhz).toLocaleString()} MHz`:"–"}</b><small>{gpu.memory_clock_mhz?`mem ${Math.round(gpu.memory_clock_mhz).toLocaleString()} MHz`:gpu.performance_state?`state ${gpu.performance_state}`:""}</small></div>
  </div>;
}

export function WattSplit({node,plug}:{node:FleetNode;plug?:SmartPlug}){
  const wall=plug?.reachable?plug.active_power_w:undefined;
  const gpuWatts=node.accelerators.map(g=>g.power_draw_w||0),gpuSum=sum(gpuWatts);
  const total=wall&&wall>=gpuSum?wall:gpuSum;
  if(!total)return null;
  const rest=wall!==undefined?Math.max(0,wall-gpuSum):undefined;
  return <div className="c-watts"><span className="c-lbl">Where the watts go</span>
    <div className="c-watts-bar">{node.accelerators.map((g,i)=><i key={g.id} style={{width:`${(g.power_draw_w||0)/total*100}%`,background:gpuColors[i%gpuColors.length]}} title={`${gpuName(g.model)} ${Math.round(g.power_draw_w||0)} W`}/>)}{rest!==undefined&&<i style={{width:`${rest/total*100}%`,background:"#3f3f46"}} title={`Rest of system ${Math.round(rest)} W`}/>}</div>
    <div className="c-watts-key">{node.accelerators.map((g,i)=><span key={g.id}><i style={{background:gpuColors[i%gpuColors.length]}}/>{gpuChip(g.model)} <b>{Math.round(g.power_draw_w||0)} W</b></span>)}
      {rest!==undefined?<span><i style={{background:"#3f3f46"}}/>Rest of system <b>{Math.round(rest)} W</b></span>:<span className="c-muted">no wall plug: GPU draw only</span>}
      {wall!==undefined&&<span className="c-tot">Wall <b>{Math.round(wall)} W</b></span>}</div>
  </div>;
}

const metrics={Load:{unit:"%",get:(g:Accelerator)=>g.utilization_pct},VRAM:{unit:"%",get:(g:Accelerator)=>pctOf(g.vram_used_mb,g.vram_total_mb)},Power:{unit:"W",get:(g:Accelerator)=>g.power_draw_w||0},Temp:{unit:"°C",get:(g:Accelerator)=>g.temperature_c}} as const;
type MetricKey=keyof typeof metrics;
const ranges=[[5,"5m"],[15,"15m"],[60,"1h"],[360,"6h"],[1440,"24h"]] as const;

function Graph({node,samples,range,metric,gpu}:{node:FleetNode;samples:TelemetrySnapshot[];range:number;metric:MetricKey;gpu:string}){
  const [hover,setHover]=useState<number|null>(null);
  const W=800,H=220,L=44,R=10,T=10,B=24,pw=W-L-R,ph=H-T-B,end=Date.now(),start=end-range*60_000;
  const shown=node.accelerators.map((g,i)=>({g,i})).filter(({g})=>gpu==="all"||g.id===gpu);
  const points=samples.map(s=>({t:new Date(s.timestamp).getTime(),vals:shown.map(({g})=>{const live=s.accelerators.find(a=>a.id===g.id);return live?metrics[metric].get(live):undefined})})).filter(p=>p.t>=start);
  const limits=node.accelerators.map(g=>g.power_limit_w||0);
  const max=metric==="Power"?Math.max(50,...limits,...points.flatMap(p=>p.vals.map(v=>v||0)))*1.05:100;
  const x=(t:number)=>L+(t-start)/(end-start)*pw, y=(v:number)=>T+ph*(1-Math.min(1,v/max));
  const selected=hover!==null?points[hover]:undefined;
  function move(event:React.MouseEvent<SVGSVGElement>){if(!points.length)return;const box=event.currentTarget.getBoundingClientRect();const mx=(event.clientX-box.left)/box.width*W;let best=0,dist=Infinity;points.forEach((p,i)=>{const d=Math.abs(x(p.t)-mx);if(d<dist){dist=d;best=i}});setHover(best)}
  return <div className="c-chart"><svg viewBox={`0 0 ${W} ${H}`} onMouseMove={move} onMouseLeave={()=>setHover(null)} role="img" aria-label={`${metric} history`}>
    {[0,.25,.5,.75,1].map(f=><g key={f}><line x1={L} x2={W-R} y1={y(max*f)} y2={y(max*f)} className="grid"/><text x={L-8} y={y(max*f)+3} textAnchor="end">{Math.round(max*f)}{metrics[metric].unit}</text></g>)}
    <text x={L} y={H-6}>{ranges.find(r=>r[0]===range)?.[1]} ago</text><text x={W-R} y={H-6} textAnchor="end">now</text>
    {shown.map(({g,i},k)=>{const pts=points.filter(p=>p.vals[k]!==undefined).map(p=>`${x(p.t).toFixed(1)},${y(p.vals[k]!).toFixed(1)}`);if(pts.length<2)return null;const color=gpuColors[i%gpuColors.length];
      return <g key={g.id}><polygon fill={color} opacity=".08" points={`${pts[0].split(",")[0]},${T+ph} ${pts.join(" ")} ${pts[pts.length-1].split(",")[0]},${T+ph}`}/><polyline fill="none" stroke={color} strokeWidth="1.8" points={pts.join(" ")}/></g>})}
    {selected&&<line x1={x(selected.t)} x2={x(selected.t)} y1={T} y2={T+ph} className="hover"/>}
  </svg>
  {selected&&<div className="c-tooltip"><b>{new Date(selected.t).toLocaleTimeString()}</b>{shown.map(({g,i},k)=><span key={g.id}><i style={{background:gpuColors[i%gpuColors.length]}}/>{gpuChip(g.model)} {selected.vals[k]!==undefined?`${Math.round(selected.vals[k]!)}${metrics[metric].unit}`:"–"}</span>)}</div>}
  {!points.length&&<div className="c-empty">No samples in this range yet.</div>}
  </div>;
}

function Seg<T extends string|number>({value,options,onChange}:{value:T;options:readonly (readonly [T,string])[];onChange:(v:T)=>void}){return <div className="c-seg">{options.map(([v,label])=><button className={v===value?"on":""} onClick={()=>onChange(v)} key={String(v)}>{label}</button>)}</div>}

function StatsTab({node,data,plug,typical,now}:{node:FleetNode;data:Overview;plug?:SmartPlug;typical:Typical;now:number}){
  const [range,setRange]=useState(15),[metric,setMetric]=useState<MetricKey>("Load"),[gpu,setGPU]=useState("all");
  const {data:telemetry,error}=usePoll<TelemetryHistory>(`/admin/api/nodes/${node.id}/telemetry?range_minutes=${range}`,{node_id:node.id,range_minutes:range,samples:[]},range<=15?2000:10000);
  const recent=nodeJobs(node,data.workloads).filter(j=>j.status==="succeeded"&&j.finished_at&&now-new Date(j.finished_at).getTime()<30*60_000).map(j=>j.execution?.performance).filter(Boolean);
  const system=node.observed.system||{};
  const gpuPower=sum(node.accelerators.map(g=>g.power_draw_w||0)),gpuLimit=sum(node.accelerators.map(g=>g.power_limit_w||0));
  return <>
    <div className="c-strip">
      <div><span className="c-lbl">Generating now</span><span className="c-big">{tps(rigLiveTPS(node,data,typical,now))} <small>tok/s</small></span></div>
      <div><span className="c-lbl">Reading prompts</span><span className="c-big">{tps(median(recent.map(p=>p!.prompt_tps||0)))} <small>tok/s · 30 min</small></span></div>
      <div><span className="c-lbl">First token p50</span><span className="c-big">{median(recent.map(p=>p!.ttft_ms||0))?`${(median(recent.map(p=>p!.ttft_ms||0))/1000).toFixed(1)} s`:"–"}</span></div>
      <div><span className="c-lbl">GPU power</span><span className="c-big">{Math.round(gpuPower)} <small>{gpuLimit?`/ ${Math.round(gpuLimit)} W`:"W"}</small></span></div>
      <div><span className="c-lbl">Host RAM</span><span className="c-big">{system.ram_total_mb?<>{gb(system.ram_used_mb||0)} <small>/ {gb(system.ram_total_mb)}</small></>:"–"}</span></div>
      <div><span className="c-lbl">Energy today</span><span className="c-big">{plug?.energy_today_kwh!==undefined?<>{plug.energy_today_kwh.toFixed(1)} <small>kWh</small></>:"–"}</span></div>
    </div>
    <section className="c-card"><div className="c-card-h"><h2>GPUs</h2><span className="c-sub">{node.accelerators.length} card{node.accelerators.length===1?"":"s"}</span></div>
      {node.accelerators.map((g,i)=><GPURow gpu={g} color={gpuColors[i%gpuColors.length]} key={g.id}/>)}
      <WattSplit node={node} plug={plug}/>
    </section>
    <section className="c-card"><div className="c-card-h"><h2>Graphs</h2><div className="c-ctl">
      <Seg value={gpu} options={[["all","All GPUs"],...node.accelerators.map(g=>[g.id,gpuChip(g.model)] as const)]} onChange={setGPU}/>
      <Seg value={metric} options={(Object.keys(metrics) as MetricKey[]).map(k=>[k,k] as const)} onChange={setMetric}/>
      <Seg value={range} options={ranges} onChange={setRange}/></div></div>
      <Graph node={node} samples={telemetry.samples||[]} range={range} metric={metric} gpu={gpu}/>
      <div className="c-legend">{node.accelerators.filter(g=>gpu==="all"||g.id===gpu).map(g=><span key={g.id}><i style={{background:gpuColors[node.accelerators.indexOf(g)%gpuColors.length]}}/>{gpuName(g.model)}</span>)}{error&&<span className="c-bad">{error}</span>}</div>
    </section>
  </>;
}

function ModelsTab({node,data,refresh}:{node:FleetNode;data:Overview;refresh:()=>void}){
  const targets=nodeTargets(node,data.targets).filter(t=>t.adapter!=="openrouter");
  // ComfyUI's own cache reclaims are internal bookkeeping, not model loads.
  const loads=data.residency_transitions.filter(t=>t.model!=="runtime-cache"&&targets.some(x=>x.id===t.target_id)).slice(0,12);
  const operations=[...data.residency_transitions].sort((a,b)=>new Date(b.created_at).getTime()-new Date(a.created_at).getTime());
  return <>
    <section className="c-card"><div className="c-card-h"><h2>Routes on {node.name}</h2><span className="c-sub">each route is one runtime; speeds are calibrated, then learned from live jobs</span></div>
      <div className="c-scroll"><table className="c-tbl"><thead><tr><th>Route</th><th>GPUs</th><th>Loaded</th><th>Slots</th><th>Context pool</th><th>Generate</th><th>Read prompt</th><th>Models</th></tr></thead><tbody>
        {targets.map(t=>{const resident=t.resident_models||[];const pool=resident.length?t.model_pools?.[resident[0]]:undefined;
          return <tr key={t.id}><td>{routeName(t,node)}</td><td>{targetGPUs(t).map(id=>{const g=node.accelerators.find(a=>a.id===id);return <span className="c-chip" key={id}>{g?gpuChip(g.model):id}</span>})}</td>
            <td>{resident.length?resident.join(", "):<span className="c-mono">{t.adapter==="comfy"?"ComfyUI":"nothing loaded"}</span>}</td>
            <td className="c-mono">{t.active||0} / {t.slots}</td><td className="c-mono">{pool?kTokens(pool.pool_tokens):"–"}</td>
            <td className={pool?.decode_tps?"c-tps":"c-mono"}>{pool?.decode_tps?`${tps(pool.decode_tps)} tok/s`:"–"}</td><td className="c-mono">{pool?.prompt_tps?`${tps(pool.prompt_tps)} tok/s`:"–"}</td>
            <td className="c-mono">{t.models?.length||0}</td></tr>})}
      </tbody></table></div></section>
    <div className="vg-residency-grid">{targets.filter(t=>t.supports_model_lifecycle||t.supports_runtime_profile_switch).map(t=><RuntimeControlCard target={t} node={node} refresh={refresh} residencyTransitions={operations} key={t.id}/>)}</div>
    <section className="c-card"><div className="c-card-h"><h2>Recent loads and unloads</h2><span className="c-sub">load times feed the scheduler's switch cost</span></div>
      {loads.length?<div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model</th><th>Route</th><th>Change</th><th>Took</th><th>When</th><th>Status</th></tr></thead><tbody>
        {loads.map(t=>{const target=targets.find(x=>x.id===t.target_id);return <tr key={t.id}><td>{t.model}</td><td>{target?routeName(target,node):t.target_id}</td><td className="c-mono">{t.from_tier.replace("_"," ")} → {t.to_tier.replace("_"," ")}</td><td className="c-mono">{t.started_at&&t.finished_at?clock((new Date(t.finished_at).getTime()-new Date(t.started_at).getTime())/1000):"–"}</td><td className="c-mono">{timeOf(t.created_at)}</td><td><Status value={t.status}/></td></tr>})}
      </tbody></table></div>:<div className="c-empty">No model loads recorded on this rig.</div>}</section>
  </>;
}

type LogRow={time:string;level:string;source:string;text:string;key:string};
function LogsTab({node,data}:{node:FleetNode;data:Overview}){
  const [filter,setFilter]=useState<"All"|"Problems"|"Agent"|"Scheduler"|"Commands">("All");
  const rows=useMemo(()=>{
    const gpuIDs=node.accelerators.map(g=>g.id),mentions=(text:string)=>text.includes(node.id)||gpuIDs.some(id=>text.includes(id));
    const out:LogRow[]=[];
    (node.observed.agent_logs||[]).forEach((l,i)=>out.push({time:l.timestamp,level:l.level.toUpperCase(),source:"agent",text:l.message+(l.attributes&&Object.keys(l.attributes).length?` ${Object.entries(l.attributes).filter(([k])=>k!=="component").map(([k,v])=>`${k}=${typeof v==="string"?v:JSON.stringify(v)}`).join(" ")}`:""),key:`a${i}`}));
    data.events.forEach(e=>{const text=JSON.stringify(e.payload||{});if(!mentions(text))return;const p=e.payload as Record<string,unknown>|undefined;out.push({time:e.timestamp,level:e.severity==="error"?"ERROR":e.severity==="warning"||e.severity==="warn"?"WARN":"INFO",source:"scheduler",text:`${e.type}${p?.model?` · ${p.model}`:""}${p?.reason?` · ${String(p.reason).split(" ")[0]}`:""}${p?.error&&e.severity!=="info"?` · ${p.error}`:""}`,key:e.id})});
    data.node_commands.filter(c=>c.node_id===node.id).forEach(c=>out.push({time:c.created_at,level:c.status==="failed"?"ERROR":"INFO",source:"command",text:`${c.command} · ${c.status}${c.error?` · ${c.error}`:""} · by ${c.issued_by}`,key:c.id}));
    return out.sort((a,b)=>new Date(b.time).getTime()-new Date(a.time).getTime());
  },[node,data]);
  const shown=rows.filter(r=>filter==="All"||(filter==="Problems"&&r.level!=="INFO"&&r.level!=="DEBUG")||(filter==="Agent"&&r.source==="agent")||(filter==="Scheduler"&&r.source==="scheduler")||(filter==="Commands"&&r.source==="command")).slice(0,400);
  return <section className="c-card"><div className="c-card-h"><h2>Logs</h2><Seg value={filter} options={(["All","Problems","Agent","Scheduler","Commands"] as const).map(v=>[v,v] as const)} onChange={setFilter}/></div>
    <div className="c-logs">{shown.map(r=><div className="c-log" key={r.key}><time>{timeOf(r.time)}</time><span className={`lv ${r.level}`}>{r.level}</span><span className="src">{r.source}</span><span>{r.text}</span></div>)}{!shown.length&&<div className="c-empty">Nothing here.</div>}</div></section>;
}

function HardwareTab({node}:{node:FleetNode}){
  const system=node.observed.system||{};
  const row=(label:string,value?:string|number|null)=><><span>{label}</span><b>{value===undefined||value===null||value===""?"not reported":value}</b></>;
  return <div className="c-two">
    {node.accelerators.map((g,i)=><section className="c-card" key={g.id}><div className="c-card-h"><h2><span className="c-chip" style={{color:gpuColors[i%gpuColors.length]}}>gpu{gpuIndex(g)}</span>{gpuName(g.model)}</h2><span className="c-sub">{g.id}</span></div><div className="c-kv">
      {row("Vendor",g.vendor)}{row("VRAM",`${gb(g.vram_total_mb)}${g.memory_kind==="unified"?" (shared with RAM)":""}`)}{row("Driver",g.driver)}{row("PCIe link",g.pcie_generation?`Gen ${g.pcie_generation} ×${g.pcie_width||"?"}`:undefined)}{row("Power limit",g.power_limit_w?`${Math.round(g.power_limit_w)} W`:undefined)}{row("Performance state",g.performance_state)}{row("Splits with",node.accelerators.filter(x=>x.id!==g.id).map(x=>gpuChip(x.model)).join(", ")||"–")}
    </div>{g.runtime_capabilities&&<div className="c-caps">{Object.entries(g.runtime_capabilities).map(([k,v])=><span className={v?"yes":"no"} key={k}>{k.replaceAll("_"," ")}</span>)}</div>}</section>)}
    <section className="c-card"><div className="c-card-h"><h2>Host</h2><span className="c-sub">{system.hostname||node.id}</span></div><div className="c-kv">
      {row("CPU",system.cpu_model?`${system.cpu_model} · ${system.cpu_logical||"?"} threads`:undefined)}{row("CPU load",system.cpu_utilization_pct!==undefined?`${system.cpu_utilization_pct.toFixed(0)}% · load ${system.load_1?.toFixed(2)}`:undefined)}{row("RAM",system.ram_total_mb?`${gb(system.ram_used_mb||0)} / ${gb(system.ram_total_mb)}`:undefined)}{row("Swap",system.swap_total_mb?`${gb(system.swap_used_mb||0)} / ${gb(system.swap_total_mb)}`:"none")}{row("Disk",system.root_disk_total_mb?`${gb(system.root_disk_used_mb||0)} / ${gb(system.root_disk_total_mb)}`:undefined)}{row("OS",[system.os,system.kernel].filter(Boolean).join(" · "))}{row("Network",`${system.network_addresses?.join(", ")||"–"} · ↓ ${rate(system.network_rx_bytes_per_second)} ↑ ${rate(system.network_tx_bytes_per_second)}`)}{row("Uptime",duration(system.uptime_seconds))}{row("Node agent",node.observed.agent_version)}{row("Registered",when(node.registered_at))}{row("Last heartbeat",when(node.observed.last_heartbeat))}
    </div></section>
  </div>;
}

const aiDurations=[[30,"30 min"],[60,"1 h"],[120,"2 h"],[240,"4 h"]] as const;
/** AI mode countdown, derived fresh each render from `now` so it ticks without its own timer. */
function aiModeState(node:FleetNode,now:number){
  const m=node.observed.ai_mode;
  const on=Boolean(m?.enabled&&m.until&&new Date(m.until).getTime()>now);
  const minsLeft=on?Math.max(0,Math.round((new Date(m!.until).getTime()-now)/60000)):0;
  return {supported:Boolean(m?.supported),on,until:m?.until||"",minsLeft};
}

function PowerTab({node,data,plug,now,refresh}:{node:FleetNode;data:Overview;plug?:SmartPlug;now:number;refresh:()=>void}){
  const {data:power,refresh:refreshPower}=usePoll<NodePower>(powerPath(node.id),emptyPower(node),2000);
  const [busy,setBusy]=useState(""),[message,setMessage]=useState<{ok:boolean;text:string}|null>(null);
  const running=nodeJobs(node,data.workloads).filter(j=>j.status==="running").length;
  const accepts=node.scheduling_state==="enabled";
  const connected=node.observed.connectivity==="connected";
  const ai=aiModeState(node,now);
  async function run(label:string,fn:()=>Promise<string>){setBusy(label);setMessage(null);try{setMessage({ok:true,text:await fn()});refresh()}catch(e){setMessage({ok:false,text:(e as Error).message})}finally{setBusy("")}}
  const post=(path:string,body:unknown)=>api<any>(path,{method:"POST",headers:{"Content-Type":"application/json","Idempotency-Key":crypto.randomUUID()},body:JSON.stringify(body)});
  const setAIMode=(args:{enabled:boolean;minutes?:number})=>post(`/admin/api/nodes/${node.id}/commands`,{command:"set_ai_mode",args,ttl_seconds:120});
  const kv=(label:string,value?:number,unit="")=><><span>{label}</span><b>{value===undefined?"not reported":`${value}${unit}`}</b></>;
  return <div className="c-two">
    <PowerCard node={node} power={power} refresh={()=>{refreshPower();refresh()}}/>
    <section className="c-card"><div className="c-card-h"><h2>Control</h2></div>
      <div className="c-ctl-row"><div><b>Use for work</b><p>Off stops new jobs from landing here. Running jobs finish.</p></div><button className={`c-toggle ${accepts?"":"off"}`} disabled={Boolean(busy)} onClick={()=>run("schedule",async()=>{await post(`/admin/api/nodes/${node.id}/scheduling`,{state:accepts?"disabled":"enabled"});return accepts?"Stopped taking new work":"Taking work again"})}>{accepts?"On":"Off"}<i/></button></div>
      {ai.supported&&<div className="c-ctl-row"><div><b>AI mode</b><p>{ai.on?`Mining paused, models stay loaded · on until ${timeOf(ai.until)} (${ai.minsLeft} min left)`:"Pause mining on the AI card and keep models loaded. Turns itself off."}</p></div>
        <div className="c-actions">{ai.on
          ?<button className="c-btn ghost" disabled={Boolean(busy)||!connected} onClick={()=>run("aioff",async()=>{const r=await setAIMode({enabled:false});return `AI mode off · ${r.status}`})}>{busy==="aioff"?"Turning off…":"Turn off"}</button>
          :aiDurations.map(([m,label])=><button className="c-btn ghost" disabled={Boolean(busy)||!connected} onClick={()=>run(`ai${m}`,async()=>{const r=await setAIMode({enabled:true,minutes:m});return `AI mode on · ${r.status}`})} key={m}>{busy===`ai${m}`?"Setting…":label}</button>)}
        </div></div>}
      <div className="c-ctl-row"><div><b>Unload all models</b><p>Frees VRAM without stopping new work.{running?" Blocked while jobs run.":""}</p></div><button className="c-btn ghost" disabled={Boolean(busy)||running>0} onClick={()=>run("drain",async()=>{const r=await post(`/admin/api/nodes/${node.id}/drain`,{});return `Unloading · ${r.transition_ids?.length||0} transitions`})}>{busy==="drain"?"Unloading…":"Unload all"}</button></div>
      <div className="c-ctl-row"><div><b>Refresh agent</b><p>Re-reads GPUs, models, ComfyUI nodes and runtimes on this rig.</p></div><button className="c-btn ghost" disabled={Boolean(busy)||node.observed.connectivity!=="connected"} onClick={()=>run("refresh",async()=>{const r=await post(`/admin/api/nodes/${node.id}/commands`,{command:"refresh_capabilities",ttl_seconds:120});return `Agent refresh ${r.status}`})}>{busy==="refresh"?"Contacting…":"Refresh"}</button></div>
      {message&&<p className={`${message.ok?"c-good":"c-bad"} c-pad`}>{message.text}</p>}
    </section>
    <ReservationsCard node={node} data={data} refresh={refresh}/>
    <ServesCard node={node} refresh={refresh}/>
    <RecoveryCard power={power}/>
    <section className="c-card"><div className="c-card-h"><h2>Wall plug</h2>{plug?<span className={`c-pill ${plug.reachable?(plug.power==="ON"?"p-run":"p-idle"):"p-fail"}`}>{plug.reachable?plug.power:"Unreachable"}</span>:<span className="c-sub">none mapped</span>}</div>
      {plug?<div className="c-kv">{kv("Power now",plug.active_power_w," W")}{kv("Voltage",plug.voltage_v," V")}{kv("Current",plug.current_a," A")}{kv("Power factor",plug.power_factor)}{kv("Today",plug.energy_today_kwh," kWh")}{kv("Yesterday",plug.energy_yesterday_kwh," kWh")}{kv("Total",plug.energy_total_kwh," kWh")}</div>:<div className="c-empty">Map a Tasmota plug to this rig in the controller config to see wall power and switch it.</div>}
      {plug?.error&&<p className="c-bad c-pad">{plug.error}</p>}</section>
  </div>;
}

export function RigPage({node,data,plug,tab,typical,calibration,now,refresh,go}:{node:FleetNode;data:Overview;plug?:SmartPlug;tab:RigTab;typical:Typical;calibration?:CalRun;now:number;refresh:()=>void;go:(hash:string)=>void}){
  const state=rigState(node,data,Boolean(calibration));
  // Shown on Stats and Jobs so GPU load and power during a run are explained.
  const calibrating=calibration?<CalibrationActivity active={{[node.id]:calibration}} nodes={[node]} now={now} only={node.id}/>:null;
  const jobs=nodeJobs(node,data.workloads).sort((a,b)=>new Date(b.created_at).getTime()-new Date(a.created_at).getTime());
  const waitingHere=data.workloads.filter(j=>waitingStatuses.has(j.status)&&j.decision?.blocker&&(j.decision.blocker.includes(node.id)||node.accelerators.some(g=>j.decision!.blocker!.includes(g.id))||nodeTargets(node,data.targets).some(t=>j.decision!.blocker!.startsWith(t.id))));
  const rigJobs=[...jobs.filter(j=>j.status==="running"),...waitingHere,...jobs.filter(j=>j.status!=="running")].filter((j,i,all)=>all.findIndex(x=>x.request.id===j.request.id)===i).slice(0,60);
  const problems=(node.observed.agent_logs||[]).filter(l=>!["INFO","DEBUG"].includes(l.level.toUpperCase())).length;
  const counts:Partial<Record<RigTab,[number,boolean]>>={jobs:[jobs.filter(j=>j.status==="running").length+waitingHere.length,waitingHere.length>0],logs:[problems,true],calibration:[calibration?1:0,false],setup:[node.setup_status==="needs_setup"?1:0,true]};
  const accepts=node.scheduling_state==="enabled";
  const ai=aiModeState(node,now);
  return <>
    <div className="c-head"><div><button className="c-back" onClick={()=>go("#farm")}>← Farm</button><h1>{node.name}</h1><div className="c-sub">{node.observed.system?.hostname||node.id} · {node.location_class} · up {duration(node.observed.system?.uptime_seconds)}</div></div>
      <div className="c-actions"><span className={`c-pill ${state.tone}`}>{state.label}</span>{ai.on&&<span className="c-pill p-run">AI mode · {ai.minsLeft} min</span>}<span className={`c-toggle static ${accepts?"":"off"}`} title="Change under Power & control">Use for work <i/></span></div></div>
    <div className="c-tabs">{rigTabs.map(([key,label])=><button className={tab===key?"on":""} onClick={()=>go(`#rig/${node.id}/${key}`)} key={key}>{label}{counts[key]&&counts[key]![0]>0&&<span className={`n ${counts[key]![1]?"warn":""}`}>{counts[key]![0]}</span>}</button>)}</div>
    {tab==="stats"&&<>{calibrating}<StatsTab node={node} data={data} plug={plug} typical={typical} now={now}/></>}
    {tab==="models"&&<ModelsTab node={node} data={data} refresh={refresh}/>}
    {tab==="jobs"&&calibrating}
    {tab==="jobs"&&<section className="c-card"><div className="c-card-h"><h2>Jobs on {node.name}</h2><span className="c-sub">running here, waiting for this rig, and recent</span></div><JobTable views={rigJobs.map(j=>describeJob(j,data,typical,now))} now={now} rigCol={false} empty="No work has run on this rig yet."/></section>}
    {tab==="logs"&&<LogsTab node={node} data={data}/>}
    {tab==="hardware"&&<HardwareTab node={node}/>}
    {tab==="power"&&<PowerTab node={node} data={data} plug={plug} now={now} refresh={refresh}/>}
    {tab==="calibration"&&<CalibrationTab node={node} now={now} key={node.id}/>}
    {tab==="setup"&&<SetupTab node={node} data={data} key={node.id}/>}
  </>;
}
