import React, { useState } from "react";
import { api, ConfirmDialog, usePoll } from "./common";
import { cardServes, cardUseLabel, cardUseOrder, cardUsesOf, clock, gpuIndex, gpuName, routeName, shortId, targetGPUs, when } from "./helpers";
import type { AcceleratorModels, AcceleratorModelsDetail, CardUse, FleetNode, NodePower, Overview } from "./types";

// Power, hang recovery and card reservations for one rig. Rendered on the
// rig page's "Power & control" tab; the farm card only shows PowerChip.

export const powerPath=(nodeID:string)=>`/admin/api/nodes/${encodeURIComponent(nodeID)}/power`;
export const emptyPower=(node:FleetNode):NodePower=>({node_id:node.id,node_name:node.name,plug_configured:false,plug_control_enabled:false,poweroff_ssh_configured:false,poweroff_ssh_restart:false,plug_cut_delay_seconds:60,idle_off_seconds:0,burst_mode:"always_on",running_jobs:0,hang_recovery:{enabled:false,phase:"disabled",attempts_in_window:0},state:{phase:"unknown",phase_since:""}});

const powerPhases:Record<string,[string,string]>={on:["On","p-run"],booting:["Starting up","p-run"],powering_on:["Powering on","p-wait"],draining:["Finishing jobs","p-wait"],shutting_down:["Shutting down","p-wait"],waiting_down:["Waiting for shutdown","p-wait"],cutting:["Cutting power","p-wait"],off:["Off","p-idle"]};
const powerPhase=(phase:string)=>powerPhases[phase]||["Unknown","p-fail"];
const recoveryPhases:Record<string,[string,string]>={disabled:["Off","p-idle"],monitoring:["Watching","p-run"],alert:["Paused at cycle limit","p-fail"],off_issued:["Cutting power","p-wait"],off_verified:["Power is off","p-wait"],restore_on:["Restoring power","p-wait"],boot_grace:["Waiting for boot","p-wait"],recovery_failed:["Did not come back","p-fail"]};
const recoveryPhase=(phase:string)=>recoveryPhases[phase]||["Unknown","p-fail"];

// Controller reasons and errors use config keys; the console shows plain words.
// Matched by substring, most specific first. Unknown text falls back to sentence case.
const reasons:[string,string][]=[
  ["no power configuration for this node","This rig has no power settings in the controller config."],
  ["control_enabled is false","The wall plug is read-only: the controller config does not allow switching it."],
  ["hang recovery requires control_enabled","Hang recovery needs a wall plug the controller is allowed to switch."],
  ["hang recovery is forbidden","Hang recovery is off because this plug also powers the controller."],
  ["hang recovery requires a host address","Hang recovery needs this rig's network address to check on it."],
  ["hang recovery host must be","The rig address set for hang recovery is not valid."],
  ["hang recovery probe_ports","The network ports hang recovery checks are not valid."],
  ["hang recovery timing","The hang recovery timings in the controller config are not valid."],
  ["also powers the controller","Refused: this plug also powers the controller."],
  ["automatic burst requires","Burst mode needs a switchable wall plug and a shutdown login for this rig."],
  ["requires an enabled smart plug","Burst mode needs a wall plug the controller is allowed to switch."],
  ["no enabled smart plug mapped","Burst mode needs a wall plug the controller is allowed to switch."],
  ["requires valid poweroff_ssh","Burst mode needs a shutdown login for this rig: a restricted SSH key on a private address."],
  ["invalid poweroff_ssh","Burst mode needs a shutdown login for this rig: a restricted SSH key on a private address."],
  ["software restart is not","Restart is not allowed for this rig's shutdown login."],
  ["poweroff_ssh is not configured","No shutdown login is set up for this rig."],
  ["software poweroff is not configured","No shutdown login is set up for this rig."],
  ["software shutdown requires an online node","Shutdown needs the rig to be online."],
  ["configured plug does not match","The wall plug in the config belongs to a different rig."],
  ["smart plug is not configured","No wall plug is mapped to this rig."],
  ["host reachability check is not configured","The controller cannot check whether this rig is down, so it will not cut power on its own."],
  ["power mode set to burst","Burst mode turned on."],
  ["power mode set to always_on","Set to always on."],
  ["restoring plug power after interrupted cycle","Restoring wall power after an interrupted cycle."],
  ["node recovered","The rig came back."],
  ["did not recover before boot grace","The rig did not come back before the boot wait ran out."],
  ["host reachable or node connected","The rig is answering."],
  ["not above healthy idle floor","Not checking: the plug is off or the rig draws less than its idle power."],
  ["unreachable while plug draws power","The rig stopped answering while still drawing power."],
  ["confirm_node_name must","The typed name does not match the rig name."],
  ["idempotency-key was already used","This request was already sent as a different action. Close the dialog and try again."],
  ["idempotency history is unavailable","The controller cannot check for repeated requests right now. Try again shortly."],
];
export function plain(text?:string){
  const t=(text||"").trim();if(!t)return "";
  const hit=reasons.find(([key])=>t.toLowerCase().includes(key));if(hit)return hit[1];
  const s=t.replaceAll("_"," ");return s.charAt(0).toUpperCase()+s.slice(1)+(/[.?]$/.test(s)?"":".");
}
const jobsText=(n:number)=>`${n} running job${n===1?"":"s"}`;

/** Small farm-card chip. Renders nothing when the rig has no power features set up. */
export function PowerChip({node}:{node:FleetNode}){
  const {data:p}=usePoll<NodePower>(powerPath(node.id),emptyPower(node),5000);
  const r=p.hang_recovery;
  let chip:[string,string]|null=null;
  if(r.enabled&&r.phase!=="monitoring"){const [label,tone]=recoveryPhase(r.phase);chip=[`Recovery · ${label.toLowerCase()}`,tone]}
  else if(p.burst_mode==="burst"){const [label,tone]=powerPhase(p.state.phase);chip=[`Burst · ${label.toLowerCase()}`,tone]}
  else if(r.enabled)chip=["Recovery · watching","p-idle"];
  else if(p.plug_control_enabled&&p.poweroff_ssh_configured)chip=["Burst · off","p-idle"];
  return chip&&<span className={`c-pill ${chip[1]}`}>{chip[0]}</span>;
}

type Action="mode_burst"|"mode_always_on"|"power_on"|"shutdown_soft_then_plug"|"restart"|"plug_off";

export function PowerCard({node,power,refresh}:{node:FleetNode;power:NodePower;refresh:()=>void}){
  const [action,setAction]=useState<Action|"">(""),[key,setKey]=useState(""),[busy,setBusy]=useState(false),[error,setError]=useState("");
  const [phaseLabel,tone]=powerPhase(power.state.phase||"unknown");
  const name=node.name,burst=power.burst_mode==="burst",plugBlocked=power.plug_configured&&!power.plug_control_enabled;
  const canToggle=power.plug_control_enabled&&(burst||power.poweroff_ssh_configured);
  const delay=power.plug_cut_delay_seconds||60,delayText=delay%60===0?`${delay/60} min`:`${delay} s`;
  const idle=power.idle_off_seconds?`after ${clock(power.idle_off_seconds)} idle`:"once it is idle";
  const burstNote=burst&&power.disabled_reason?plain(power.disabled_reason)
    :!power.plug_control_enabled?plain(power.disabled_reason)||"Needs a wall plug the controller is allowed to switch."
    :!burst&&!power.poweroff_ssh_configured?"Needs a shutdown login for this rig: a restricted SSH key on a private address."
    :burst?`Starts this rig when queued work needs it and shuts it down ${idle}.`:"Off: the rig stays on. Turn on to start it only when queued work needs it.";
  function open(a:Action){setAction(a);setKey(crypto.randomUUID());setError("")}
  async function confirm(typed:string){
    setBusy(true);setError("");
    try{
      if(action==="mode_burst"||action==="mode_always_on")await api(`/admin/api/nodes/${encodeURIComponent(node.id)}/power-mode`,{method:"PUT",headers:{"Content-Type":"application/json"},body:JSON.stringify({mode:action==="mode_burst"?"burst":"always_on"})});
      else await api(powerPath(node.id),{method:"POST",headers:{"Content-Type":"application/json","Idempotency-Key":key},body:JSON.stringify({action,confirm:true,confirm_node_name:typed})});
      setAction("");refresh();
    }catch(e){setError(plain((e as Error).message))}finally{setBusy(false)}
  }
  const dialog:Record<Action,{title:string;effect:string;jobs:string;note?:string;label:string}>={
    mode_burst:{title:`Turn on burst mode for ${name}?`,effect:`The controller may switch ${name} on when queued work justifies the start-up, and shut it down ${idle}.`,jobs:"will not be interrupted.",note:"This overrides any automatic choice the controller has made.",label:"Turn on burst mode"},
    mode_always_on:{title:`Keep ${name} always on?`,effect:`${name} stays on. Automatic start-up and idle shutdown stop.`,jobs:"will not be interrupted.",note:"This overrides any automatic choice the controller has made.",label:"Keep always on"},
    power_on:{title:`Power on ${name}?`,effect:`Switches the wall plug for ${name} on. The rig boots and rejoins the farm.`,jobs:"will not be interrupted.",note:"Burst automation stays paused until you change the power mode again.",label:"Power on"},
    shutdown_soft_then_plug:{title:`Shut down ${name}?`,effect:power.plug_control_enabled?`Stops new work on ${name}, lets running jobs finish, shuts the operating system down, waits until the rig stops answering on the network, then switches the wall plug off ${delayText} later.`:`Stops new work on ${name}, lets running jobs finish, then shuts the operating system down. No switchable wall plug is mapped, so the rig stays powered.`,jobs:"will finish first.",note:"Burst automation stays paused until you change the power mode again.",label:"Shut down"},
    restart:{title:`Restart ${name}?`,effect:`Restarts the operating system on ${name}. Wall power stays on.`,jobs:"may be interrupted by the restart.",note:"Burst automation stays paused until you change the power mode again.",label:"Restart"},
    plug_off:{title:`Cut power to ${name} now?`,effect:`Switches the wall plug for ${name} off at once. Unsaved work and running jobs may be lost.`,jobs:"will be interrupted.",label:"Cut power"},
  };
  const rows:[Action,string,string,boolean][]=[];
  if(!plugBlocked){
    if(power.plug_control_enabled)rows.push(["power_on","Power on","Switches the wall plug on so the rig boots and rejoins the farm.",false]);
    if(power.poweroff_ssh_configured)rows.push(["shutdown_soft_then_plug","Shut down",power.plug_control_enabled?`Running jobs finish first, then the rig shuts down and the wall plug switches off ${delayText} after it stops answering.`:"Running jobs finish first, then the rig shuts down. Wall power stays on.",false]);
    if(power.poweroff_ssh_restart)rows.push(["restart","Restart","Restarts the operating system. Wall power stays on.",false]);
    if(power.plug_control_enabled)rows.push(["plug_off","Cut power now","Switches the wall plug off at once. Running jobs are lost. Use it only when the rig is frozen.",true]);
  }
  const d=action?dialog[action]:undefined;
  return <section className="c-card"><div className="c-card-h"><h2>Power</h2><span className={`c-pill ${tone}`}>{phaseLabel}</span></div>
    <div className="c-ctl-row"><div><b>Burst mode</b><p>{burstNote}</p></div><button className={`c-toggle ${burst?"":"off"}`} aria-pressed={burst} disabled={busy||!canToggle} onClick={()=>open(burst?"mode_always_on":"mode_burst")}>{burst?"On":"Off"}<i/></button></div>
    {rows.map(([a,label,text,danger])=><div className="c-ctl-row" key={a}><div><b>{label}</b><p>{text}</p></div><button className={`c-btn ${danger?"danger":"ghost"}`} disabled={busy} onClick={()=>open(a)}>{dialog[a].label}</button></div>)}
    {!rows.length&&<div className="c-ctl-row"><div><b>Power actions</b><p>{plugBlocked?plain("control_enabled is false"):"No switchable wall plug or shutdown login is set up for this rig."}</p></div></div>}
    <div className="c-card-f"><span>In this state since {power.state.phase_since?when(power.state.phase_since):"unknown"}</span>{power.state.last_decision&&<span>Last decision: {plain(power.state.last_decision)}</span>}</div>
    {d&&<ConfirmDialog title={d.title} confirmLabel={d.label} danger={action==="plug_off"} typeToConfirm={action==="plug_off"?name:undefined} busy={busy} error={error} onConfirm={t=>void confirm(t)} onCancel={()=>{setAction("");setError("")}}>
      <p><b>{d.effect}</b></p>
      <p><b>{jobsText(power.running_jobs)}</b> on {name} {d.jobs}</p>
      {d.note&&<p>{d.note}</p>}
    </ConfirmDialog>}
  </section>;
}

export function RecoveryCard({power}:{power:NodePower}){
  const r=power.hang_recovery,[label,tone]=recoveryPhase(r.enabled?r.phase:"disabled");
  return <section className="c-card"><div className="c-card-h"><h2>Hang recovery</h2><span className={`c-pill ${tone}`}>{label}</span></div>
    <p className="c-sub c-pad">If this rig freezes (it stops answering on the network but its plug still draws power), the controller switches the plug off and on again. Set up per plug in the controller config; read-only here.</p>
    <div className="c-kv">
      <span>Status</span><b>{r.enabled?label:"Off"}</b>
      <span>Last cycle</span><b>{r.last_cycle?when(r.last_cycle):"never"}</b>
      <span>Cycles in the current window</span><b>{r.attempts_in_window}</b>
      {(r.reason||!r.enabled)&&<><span>Note</span><b>{r.reason?plain(r.reason):"Not set up for this rig's wall plug."}</b></>}
    </div></section>;
}

const workUses=["llm","comfy","speech"] as const;
type WorkUse=typeof workUses[number];
const jobNames:Record<WorkUse,string>={llm:"LLM",comfy:"ComfyUI",speech:"speech"};
const noNames:Record<WorkUse,string>={llm:"LLMs",comfy:"ComfyUI",speech:"speech"};
const andText=(xs:string[],word:string)=>xs.length<=1?xs.join(""):`${xs.slice(0,-1).join(", ")} ${word} ${xs[xs.length-1]}`;
/** One plain line for a set of card uses (empty = any work). */
function usesSummary(uses:CardUse[]){
  if(!uses.length)return "Any work";
  const mining=uses.includes("mining"),takes=workUses.filter(u=>uses.includes(u)),skips=workUses.filter(u=>!uses.includes(u));
  if(!takes.length)return "Mining only: the LB sends this card no work";
  const taken=`takes ${andText(takes.map(u=>jobNames[u]),"and")} jobs`;
  const parts=mining?["Mines when idle",taken]:[taken.charAt(0).toUpperCase()+taken.slice(1)];
  if(skips.length)parts.push(`no ${andText(skips.map(u=>noNames[u]),"or")}`);
  if(!mining)parts.push("no mining");
  return parts.join("; ");
}
const sameUses=(a:CardUse[],b:CardUse[])=>a.length===b.length&&a.every(u=>b.includes(u));
const workloadClass=(adapter:string):WorkUse|""=>{const a=adapter.toLowerCase();return ["comfy","comfyui"].includes(a)?"comfy":["llama","llamacpp","llm"].includes(a)?"llm":["speech","asr","whisper","parakeet"].includes(a)?"speech":""};
const gpuLabel=(node:FleetNode,card:string)=>{const g=node.accelerators.find(a=>a.id===card);return g?`gpu${gpuIndex(g)} · ${gpuName(g.model)}`:card};

type ReservePending={card:string;to:CardUse[];key:string};
type ModelsPending={card:string;models:string[];key:string};

/** Merged "Card use" card: per-GPU work kinds (none ticked = any work) plus, when the card may run LLMs,
 * which LB models it may load (empty list = any model its routes offer). */
export function CardUseCard({node,data,refresh}:{node:FleetNode;data:Overview;refresh:()=>void}){
  const {data:list,error:listError,refresh:refreshList}=usePoll<AcceleratorModels[]>("/admin/api/accelerator-models",[],15000);
  const [offered,setOffered]=useState<Record<string,string[]>>({});
  const [drafts,setDrafts]=useState<Record<string,CardUse[]>>({});
  const [reservePending,setReservePending]=useState<ReservePending|null>(null);
  const [modelsPending,setModelsPending]=useState<ModelsPending|null>(null);
  const [busy,setBusy]=useState(false),[error,setError]=useState("");
  const current=(card:string)=>cardUsesOf(data,card);
  const draft=(card:string)=>drafts[card]||current(card);
  const servedModels=(card:string)=>list.find(r=>r.accelerator_id===card)?.models||[];
  const ids=node.accelerators.map(a=>a.id).join(",");
  React.useEffect(()=>{
    let cancelled=false;
    Promise.all(node.accelerators.map(g=>api<AcceleratorModelsDetail>(`/admin/api/accelerators/${encodeURIComponent(g.id)}/models`).then(d=>[g.id,d.offered||[]] as const).catch(()=>[g.id,[]] as const)))
      .then(pairs=>{if(!cancelled)setOffered(Object.fromEntries(pairs))});
    return ()=>{cancelled=true};
    // eslint-disable-next-line react-hooks/exhaustive-deps
  },[ids]);

  function toggleUse(card:string,u:CardUse){
    const cur=draft(card),next=cardUseOrder.filter(x=>x===u?!cur.includes(x):cur.includes(x));
    setDrafts(d=>({...d,[card]:next}));
  }
  function resetUses(card:string){setDrafts(d=>{const n={...d};delete n[card];return n})}
  async function saveReservation(){
    if(!reservePending)return;setBusy(true);setError("");
    try{await api(`/admin/api/accelerators/${encodeURIComponent(reservePending.card)}/reservation`,{method:"PUT",headers:{"Content-Type":"application/json","Idempotency-Key":reservePending.key},body:JSON.stringify({uses:reservePending.to})});resetUses(reservePending.card);setReservePending(null);refresh()}
    catch(e){setError((e as Error).message)}finally{setBusy(false)}
  }
  async function saveModels(){
    if(!modelsPending)return;setBusy(true);setError("");
    try{await api(`/admin/api/accelerators/${encodeURIComponent(modelsPending.card)}/models`,{method:"PUT",headers:{"Content-Type":"application/json","Idempotency-Key":modelsPending.key},body:JSON.stringify({models:modelsPending.models})});setModelsPending(null);refreshList();refresh()}
    catch(e){setError((e as Error).message)}finally{setBusy(false)}
  }
  function toggleModel(card:string,m:string){
    const selected=servedModels(card);
    const next=selected.includes(m)?selected.filter(x=>x!==m):[...selected,m];
    setError("");setModelsPending({card,models:next,key:crypto.randomUUID()});
  }
  function pickAll(card:string){setError("");setModelsPending({card,models:[],key:crypto.randomUUID()})}

  let reserveImpact:React.ReactNode=null;
  if(reservePending){
    const {card,to}=reservePending,from=current(card);
    const using=data.targets.filter(t=>targetGPUs(t).includes(card));
    const serves=(uses:CardUse[],t:typeof using[number])=>{const k=workloadClass(t.adapter);return k?cardServes(uses,k):uses.length===0||uses.some(u=>u!=="mining")};
    const affected=using.filter(t=>serves(from,t)&&!serves(to,t));
    const reopened=using.filter(t=>!serves(from,t)&&serves(to,t));
    const running=data.workloads.filter(w=>w.status==="running"&&affected.some(t=>t.id===w.plan?.target_id));
    const names=(ts:typeof using)=>ts.map(t=>routeName(t,node)).join(", ");
    reserveImpact=<>
      <p><b>{usesSummary(to)}.</b>{to.includes("mining")&&to.length>1?" Mining pauses whenever LB work runs on this card.":""}</p>
      {affected.length>0&&<><p><b>Routes that stop taking new work: {names(affected)}.</b></p>
        <p><b>{jobsText(running.length)}</b> on those routes will finish first, not be interrupted{running.length?`: ${running.map(w=>shortId(w.request.id)).join(", ")}`:""}.</p>
        <p>Models left idle on those routes unload once their jobs finish.</p></>}
      {reopened.length>0&&<p>Routes that can take new work again: {names(reopened)}.</p>}
      {!affected.length&&<p>Running jobs continue; this change does not interrupt them.</p>}
    </>;
  }

  return <section className="c-card"><div className="c-card-h"><h2>Card use</h2><span className="c-sub">what each GPU may run · none ticked = any work</span></div>
    {listError&&<p className="c-bad c-pad">{listError}</p>}
    {node.accelerators.map(g=>{
      const value=current(g.id),picked=draft(g.id),changed=!sameUses(value,picked),label=gpuLabel(node,g.id);
      const offeredModels=offered[g.id]||[],selected=servedModels(g.id);
      const showChips=cardServes(value,"llm")&&offeredModels.length>0;
      return <div className="c-use-row" key={g.id}>
        <div className="c-ctl-row"><div><b>{label}</b><p>{usesSummary(picked)}{changed?" (not saved)":""}</p></div>
          <div className="c-use-ctl">
            {cardUseOrder.map(u=><label className="c-pick" key={u}><input type="checkbox" checked={picked.includes(u)} disabled={busy} aria-label={`${label}: ${cardUseLabel[u]}`} onChange={()=>toggleUse(g.id,u)}/>{cardUseLabel[u]}</label>)}
            {changed&&<button type="button" className="c-btn ghost" disabled={busy} onClick={()=>resetUses(g.id)}>Undo</button>}
            <button type="button" className="c-btn" disabled={busy||!changed} onClick={()=>{setError("");setReservePending({card:g.id,to:picked,key:crypto.randomUUID()})}}>Save</button>
          </div></div>
        {showChips&&<div className="c-use-chips">
          <button type="button" className={`c-chip c-mchip${selected.length?"":" on"}`} disabled={busy} onClick={()=>pickAll(g.id)}>All models</button>
          {offeredModels.map(m=><button type="button" className={`c-chip c-mchip${selected.includes(m)?" on":""}`} key={m} disabled={busy} onClick={()=>toggleModel(g.id,m)}>{m}</button>)}
        </div>}
      </div>;
    })}
    {!node.accelerators.length&&<div className="c-empty">No GPUs reported.</div>}
    {reservePending&&<ConfirmDialog title={`Change what ${gpuLabel(node,reservePending.card)} may run?`} confirmLabel="Save" busy={busy} error={error} onConfirm={()=>void saveReservation()} onCancel={()=>{setReservePending(null);setError("")}}>{reserveImpact}</ConfirmDialog>}
    {modelsPending&&<ConfirmDialog title={modelsPending.models.length?`Limit ${gpuLabel(node,modelsPending.card)} to ${modelsPending.models.length} model${modelsPending.models.length===1?"":"s"}?`:`Let ${gpuLabel(node,modelsPending.card)} serve all models?`} confirmLabel="Save" busy={busy} error={error} onConfirm={()=>void saveModels()} onCancel={()=>{setModelsPending(null);setError("")}}>
      <p><b>{modelsPending.models.length?`Only ${modelsPending.models.join(", ")} can load on this card from now on.`:"Any model offered by this card's routes can load on it again."}</b></p>
    </ConfirmDialog>}
  </section>;
}
