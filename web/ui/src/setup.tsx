import React, { useEffect, useRef, useState } from "react";
import { api, ConfirmDialog, usePoll } from "./common";
import { clock, gb, gpuChip, gpuIndex, nodeJobs, shortId, when } from "./helpers";
import { plain } from "./power";
import { Bar } from "./rig";
import type { FleetNode, Overview } from "./types";

// Runtime packs and model sync for one rig (rig page "Set up" tab), and join
// codes for adding a rig (Settings, "Add a rig").

type NodeCommand={id:string;command:string;status:string;error?:string;args?:Record<string,unknown>;result?:Record<string,unknown>;updated_at?:string};
type SetupModel={name:string;size_bytes:number;estimated_vram_bytes:number;fit_method:string;accelerator_ids:string[];present:boolean};
type PackChoice={name:string;models:string[]};
type ModelCopy={model:string;state:string;bytes_done:number;bytes_total:number;percent:number};
type SetupRun={id?:string;status?:string;chosen_packs?:PackChoice[];chosen_models?:string[];started_at?:string;finished_at?:string|null;error?:string};
type NodeSetup={node_id:string;needs_setup:boolean;available_packs:{name:string;models:SetupModel[]}[];history?:SetupRun[];progress:SetupRun&{setup_id?:string;missing_models?:string[];disk_sync?:NodeCommand|null;install_commands?:NodeCommand[];model_copies?:ModelCopy[];pack_installs?:{pack:string;state:string;error?:string}[]}};
type PackView={name:string;available:boolean;reason?:string;installed:boolean;progress?:{action?:string;status?:string;error?:string;phase?:string;percent?:number;last_log_line?:string};updated_at?:string};
type NodePacks={node_id:string;packs:PackView[]};
type JoinCode={code_hash:string;code_prefix?:string;created_at?:string;expires_at:string;revoked:boolean;used:boolean;expired:boolean};
type NewJoinCode={code:string;code_hash:string;expires_at:string;join_command?:string};

const setupPath=(id:string)=>`/admin/api/nodes/${encodeURIComponent(id)}/setup`;
const packsPath=(id:string)=>`/admin/api/nodes/${encodeURIComponent(id)}/packs`;
const packNames:Record<string,[string,string]>={speech:["Speech","Speech to text on this rig's NVIDIA cards."],llm:["Language models","llama.cpp routes for chat, completions and embeddings."],comfy:["ComfyUI","Image, video and music workflows."]};
const packName=(name:string)=>packNames[name]?.[0]||name;
const busyCommand=(status?:string)=>status==="queued"||status==="sent";
const bytes=(n:number)=>gb(n/1048576);
const plural=(n:number,noun:string)=>`${n} ${noun}${n===1?"":"s"}`;
const listText=(items:string[])=>items.length<2?items.join(""):`${items.slice(0,-1).join(", ")} and ${items[items.length-1]}`;
const realTime=(value?:string)=>value&&new Date(value).getFullYear()>2000?value:undefined;

// Controller errors for setup, packs and join codes, in plain words. Matched by
// substring, most specific first; anything else falls through to plain().
const reasons:[RegExp,string|((m:RegExpMatchArray)=>string)][]=[
  [/a setup (run is already running|plan already exists)/i,"A setup is already running on this rig. Wait for it to finish, then try again."],
  [/setup runs may only add models to installed packs/i,"Later runs can only add models to packs already installed on this rig. Install the pack first."],
  [/idempotency key conflicts with a different setup/i,"A different setup was already sent from this dialog. Close it and try again."],
  [/idempotency key conflicts/i,"This request was already sent as a different action. Close the dialog and try again."],
  [/packs are required/i,"Choose at least one pack."],
  [/unknown or gpu-incompatible pack/i,"One of the chosen packs does not run on this rig's cards."],
  [/selected model is unavailable or does not fit/i,"One of the chosen models is no longer available or does not fit this rig's cards."],
  [/model "(.+)" has no reachable configured disk source/i,m=>`${m[1]} is not on any reachable model share, so it cannot be copied.`],
  [/no writable model directory with enough free space/i,"This rig has no model folder with enough free space for the chosen models."],
  [/could not queue model sync|model sync could not be queued/i,"The model copy could not be queued. Try again shortly."],
  [/setup plan (could not be stored|store unavailable)/i,"The controller could not save the setup right now. Try again shortly."],
  [/node command signing is not configured/i,"The controller cannot send signed commands to rigs: command signing is not set up in the controller config."],
  [/node inventory unavailable/i,"The controller cannot read this rig's inventory right now."],
  [/node not found/i,"This rig is not registered."],
  [/requires an nvidia accelerator/i,"Needs an NVIDIA card."],
  [/^not implemented$/i,"Not available yet: this pack cannot be installed from the console."],
  [/pack helper failed or timed out/i,"The pack installer failed or timed out on the rig."],
  [/pack bundle staging failed/i,"The rig could not unpack the pack files from the controller."],
  [/timed out waiting for node routes to become idle/i,"Gave up waiting for running jobs on this rig to finish."],
  [/controller certificate unavailable/i,"Join codes need the controller's TLS certificate, and none is set up in the controller config."],
  [/join code store unavailable/i,"The controller cannot reach its join code store right now."],
  [/join code not found/i,"That join code no longer exists."],
  [/expires_in_seconds must be/i,"Choose a validity between 1 minute and 24 hours."],
];
export function plainSetup(text?:string){
  const t=(text||"").trim();if(!t)return "";
  for(const [re,out] of reasons){const m=t.match(re);if(m)return typeof out==="string"?out:out(m)}
  return plain(t);
}
/** Pack helper progress lines read like "downloading whisper progress 40"; show the words only. */
const phaseText=(phase?:string)=>{const p=(phase||"").replace(/(^|\s)progress\s+\d{1,3}(\s|$)/i," ").trim();return p&&!["complete","failed"].includes(p)?plain(p):""};

/** Polls fast while something is running on the rig and backs off to 30 s when idle. */
function useAdaptivePoll<T>(path:string,initial:T,busy:(data:T)=>boolean){
  const [data,setData]=useState(initial),[error,setError]=useState(""),[loaded,setLoaded]=useState(false);
  const timer=useRef<number|undefined>(undefined),idle=useRef(5000),busyRef=useRef(busy),run=useRef<()=>void>(()=>{});
  busyRef.current=busy;
  useEffect(()=>{
    // seq drops replies from an older fetch, so a manual refresh never starts a second polling chain.
    let live=true,seq=0;setLoaded(false);idle.current=5000;
    const tick=()=>{clearTimeout(timer.current);const mine=++seq;api<T>(path).then(v=>{if(!live||mine!==seq)return;setData(v);setError("");setLoaded(true);schedule(busyRef.current(v))}).catch(e=>{if(!live||mine!==seq)return;setError((e as Error).message);schedule(false)})};
    const schedule=(fast:boolean)=>{const delay=fast?2000:idle.current;idle.current=fast?5000:Math.min(30000,idle.current*2);timer.current=window.setTimeout(tick,delay)};
    run.current=()=>{idle.current=5000;tick()};
    tick();
    return()=>{live=false;clearTimeout(timer.current)};
  },[path]);
  return {data,error,loaded,refresh:()=>run.current()};
}

type PackState={label:string;tone:string;text:string;busy:boolean;failed:boolean};
function packState(p:PackView):PackState{
  const g=p.progress,removing=g?.action==="remove";
  if(g&&busyCommand(g.status))return {label:removing?"Removing":"Installing",tone:"p-wait",text:phaseText(g.phase)||(g.status==="queued"?"Waiting for the rig to pick up the command.":"Running on the rig."),busy:true,failed:false};
  if(g&&(g.status==="failed"||g.status==="expired"))return {label:removing?"Remove failed":"Install failed",tone:"p-fail",text:plainSetup(g.error||g.last_log_line)||(g.status==="expired"?"The rig did not pick up the command in time.":"The rig reported a failure without details."),busy:false,failed:true};
  if(!p.available)return {label:"Not available",tone:"p-idle",text:plainSetup(p.reason)||"This pack does not run on this rig.",busy:false,failed:false};
  if(p.installed){const at=realTime(p.updated_at);return {label:"Installed",tone:"p-run",text:at?`Installed ${when(at)}.`:"Installed on this rig.",busy:false,failed:false}}
  return {label:"Not installed",tone:"p-idle",text:removing&&g?.status==="succeeded"?"Removed from this rig.":"Not installed on this rig.",busy:false,failed:false};
}

const setupStates:Record<string,[string,string]>={needs_setup:["Needs setup","p-wait"],setting_up:["Setting up","p-wait"],syncing_models:["Copying models","p-wait"],installing_packs:["Installing packs","p-wait"],complete:["Complete","p-run"],sync_error:["Copy failed","p-fail"]};
const commandStates:Record<string,string>={queued:"waiting for the rig to pick it up",sent:"running on the rig",succeeded:"finished",failed:"failed",expired:"not picked up in time"};

// The setup body is fixed when the dialog opens so a retry with the same Idempotency-Key sends the same request.
type Pending={kind:"setup";first:boolean;packs:PackChoice[];copy:number;copyBytes:number}|{kind:"install";pack:string;models:string[]}|{kind:"remove";pack:string};
const runActive=(status?:string)=>["syncing_models","installing_packs","setting_up"].includes(status||"");
const copyStates:Record<string,string>={pending:"waiting",copying:"copying",paused:"paused",complete:"on this rig",failed:"failed"};
const packInstallStates:Record<string,string>={...commandStates,pending:"waits for the copy"};
const chosenText=(packs?:PackChoice[])=>(packs||[]).map(p=>`${packName(p.name)}: ${p.models?.length?p.models.join(", "):"no models"}`).join(" · ")||"–";

export function SetupTab({node,data}:{node:FleetNode;data:Overview}){
  const setup=useAdaptivePoll<NodeSetup>(setupPath(node.id),{node_id:node.id,needs_setup:false,available_packs:[],progress:{}},d=>runActive(d.progress?.status));
  const packs=useAdaptivePoll<NodePacks>(packsPath(node.id),{node_id:node.id,packs:[]},d=>(d.packs||[]).some(p=>busyCommand(p.progress?.status)));
  const [include,setInclude]=useState<Record<string,boolean>>({}),[chosen,setChosen]=useState<Record<string,string[]>>({});
  const [pending,setPending]=useState<Pending|null>(null),[key,setKey]=useState(""),[busy,setBusy]=useState(false),[error,setError]=useState(""),[message,setMessage]=useState<{ok:boolean;text:string}|null>(null);
  const seeded=useRef(false);
  const name=node.name,s=setup.data,progress=s.progress||{};
  const planExists=Array.isArray(progress.missing_models);
  const active=runActive(progress.status);
  const views=packs.data.packs||[];
  const modelsFor=(pack:string)=>s.available_packs?.find(p=>p.name===pack)?.models||[];
  const viewOf=(pack:string)=>views.find(p=>p.name===pack);
  // Once a setup has run, a pack that is not installed installs on its own, from models already on the rig.
  const installOnly=(pack:string)=>{const v=viewOf(pack);return planExists&&Boolean(v&&!v.installed)};
  // For a first setup, models already on the rig start ticked in packs being installed: they cost no copy.
  useEffect(()=>{if(seeded.current||!setup.loaded||!packs.loaded)return;seeded.current=true;setChosen(Object.fromEntries((s.available_packs||[]).filter(p=>!viewOf(p.name)?.installed).map(p=>[p.name,p.models.filter(m=>m.present).map(m=>m.name)])))},[setup.loaded,packs.loaded,s,views]);
  const running=nodeJobs(node,data.workloads).filter(j=>j.status==="running").length;
  const picks=(pack:string)=>(chosen[pack]||[]).filter(m=>modelsFor(pack).some(x=>x.name===m&&(!installOnly(pack)||x.present)));
  // A run holds the packs turned on for a first setup, plus installed packs with ticked models.
  const included=views.filter(p=>p.available&&!packState(p).busy&&(p.installed?picks(p.name).length>0:!planExists&&include[p.name])).map(p=>p.name);
  const toCopy=[...new Map(included.flatMap(pack=>modelsFor(pack).filter(m=>picks(pack).includes(m.name)&&!m.present)).map(m=>[m.name,m])).values()];
  const copyBytes=toCopy.reduce((n,m)=>n+m.size_bytes,0);
  const toggleModel=(pack:string,model:string)=>setChosen(c=>{const cur=c[pack]||[];return {...c,[pack]:cur.includes(model)?cur.filter(m=>m!==model):[...cur,model]}});

  function open(p:Pending){setPending(p);setKey(crypto.randomUUID());setError("");setMessage(null)}
  function close(){if(!busy){setPending(null);setError("")}}
  async function confirm(){
    if(!pending)return;setBusy(true);setError("");
    try{
      const headers={"Content-Type":"application/json","Idempotency-Key":key};
      if(pending.kind==="setup"){
        await api(setupPath(node.id),{method:"POST",headers,body:JSON.stringify({packs:pending.packs})});
        const names=listText(pending.packs.map(p=>packName(p.name)));
        setMessage({ok:true,text:pending.copy?`Setup sent. Copying ${plural(pending.copy,"model")}, then ${pending.first?"installing":"updating"} ${names}.`:`Setup sent. ${pending.first?"Installing":"Updating"} ${names}.`});
        setInclude({});setChosen(c=>({...c,...Object.fromEntries(pending.packs.map(p=>[p.name,[]]))}));
      }else{
        await api(`${packsPath(node.id)}/${encodeURIComponent(pending.pack)}`,{method:"POST",headers,body:JSON.stringify({action:pending.kind,models:pending.kind==="install"?pending.models:[]})});
        setMessage({ok:true,text:`${pending.kind==="install"?"Install":"Remove"} sent for ${packName(pending.pack)}.`});
      }
      setPending(null);setup.refresh();packs.refresh();
    }catch(e){setError(plainSetup((e as Error).message))}finally{setBusy(false)}
  }

  const [stateLabel,stateTone]=setupStates[progress.status||""]||(planExists?["Setting up","p-wait"]:["Not started","p-idle"]);
  const copies=progress.model_copies||[],installs=progress.pack_installs||[],history=s.history||[];
  const runModels=included.reduce((n,p)=>n+picks(p).length,0);
  let dialog:React.ReactNode=null;
  if(pending?.kind==="setup"){
    const names=listText(pending.packs.map(p=>packName(p.name))),models=[...new Set(pending.packs.flatMap(p=>p.models))];
    dialog=<ConfirmDialog title={pending.first?`Set up ${name}?`:`Add models to ${name}?`} confirmLabel={pending.first?"Set up":"Add models"} busy={busy} error={error} onConfirm={()=>void confirm()} onCancel={close}>
      <p><b>{pending.first
        ?pending.copy?`Copies ${plural(pending.copy,"model")} (${bytes(pending.copyBytes)}) to ${name}, then installs ${names}.`:`Installs ${names} on ${name}. Every chosen model is already on this rig.`
        :pending.copy?`Copies ${plural(pending.copy,"model")} (${bytes(pending.copyBytes)}) to ${name}, then adds ${listText(models)} to ${names}.`:`Adds ${listText(models)} to ${names} on ${name}. Every chosen model is already on this rig.`}</b></p>
      <p>New work stops landing on {name} while {pending.first?"a pack installs":"the packs update"}. <b>{plural(running,"running job")}</b> on {name} will finish first.</p>
      {!pending.first&&<p>Models the packs already serve stay as they are.</p>}
    </ConfirmDialog>;
  }
  if(pending&&pending.kind!=="setup"){
    const label=packName(pending.pack),models=pending.kind==="install"?pending.models:[];
    dialog=pending.kind==="install"?<ConfirmDialog title={`Install ${label} on ${name}?`} confirmLabel="Install" busy={busy} error={error} onConfirm={()=>void confirm()} onCancel={close}>
      <p><b>Installs the {label} runtime on {name}{models.length?` with ${listText(models)}`:" with no models"}. Its routes appear on the Models tab when the install finishes.</b></p>
      <p>New work stops landing on {name} while the pack installs. <b>{plural(running,"running job")}</b> on {name} will finish first.</p>
    </ConfirmDialog>:<ConfirmDialog title={`Remove ${label} from ${name}?`} confirmLabel="Remove" danger busy={busy} error={error} onConfirm={()=>void confirm()} onCancel={close}>
      <p><b>Stops and removes the {label} runtime on {name}. Its routes stop taking work.{pending.pack==="speech"?" Model files on disk are kept.":""}</b></p>
      <p>New work stops landing on {name} while the pack is removed. <b>{plural(running,"running job")}</b> on {name} will finish first.</p>
      <p>Installing it again later needs its models to be on this rig.</p>
    </ConfirmDialog>;
  }

  const loading=!setup.loaded||!packs.loaded;
  const rowText=loading?"Reading what fits this rig's cards…"
    :active?"A setup is running on this rig. More models can be added when it finishes."
    :included.length?`${listText(included.map(packName))} · ${plural(runModels,"model")}${toCopy.length?` · ${bytes(copyBytes)} to copy`:" · nothing to copy"}`
    :!planExists?(s.needs_setup?"This rig has joined but runs nothing yet. Turn on the packs it should run below, choose their models, then set it up.":"Turn on the packs this rig should run below and choose their models. Models not on the rig are copied from the farm's model shares first.")
    :"Tick models in an installed pack below to copy them to this rig and add them to that pack.";
  const loadError=setup.error||packs.error;
  return <>
    {loadError&&<p className="c-bad banner">{plainSetup(loadError)}</p>}
    <section className="c-card"><div className="c-card-h"><h2>Set up {name}</h2><span className={`c-pill ${stateTone}`}>{stateLabel}</span></div>
      <div className="c-ctl-row"><div><b>{planExists?"Add models":"Packs and models"}</b><p>{rowText}</p></div>
        <button className="c-btn" disabled={busy||loading||active||!included.length} onClick={()=>open({kind:"setup",first:!planExists,packs:included.map(pack=>({name:pack,models:picks(pack)})),copy:toCopy.length,copyBytes})}>{planExists?"Add models":"Set up"}</button></div>
      {planExists&&<>
        <div className="c-kv">
          <span>{active?"Running since":"Last run"}</span><b>{progress.started_at?when(progress.started_at):"not reported"}{!active&&progress.finished_at?` · finished ${when(progress.finished_at)}`:""}</b>
          <span>Chosen</span><b>{chosenText(progress.chosen_packs)}</b>
          <span>Packs</span><b>{installs.length?installs.map(p=>`${packName(p.pack)} ${packInstallStates[p.state]||"unknown"}`).join(" · "):"–"}</b>
        </div>
        {copies.length>0&&<div className="c-prog">{copies.map(c=><React.Fragment key={c.model}>
          <span className={c.state==="failed"?"c-bad":"c-mono"}>{c.model} · {copyStates[c.state]||"unknown"} · {c.bytes_total?`${bytes(c.bytes_done)} / ${bytes(c.bytes_total)}`:"size not reported"} · {Math.round(c.percent)}%</span>
          <Bar value={c.percent}/></React.Fragment>)}</div>}
        {progress.error&&<p className="c-bad c-pad">{plainSetup(progress.error)}</p>}
      </>}
      {message&&<p className={`${message.ok?"c-good":"c-bad"} c-pad`}>{message.text}</p>}
      {history.length>0&&<div className="c-scroll"><table className="c-tbl"><thead><tr><th>Earlier run</th><th>Chosen</th><th>Result</th></tr></thead><tbody>
        {history.map((h,i)=>{const [label,tone]=setupStates[h.status||""]||["Unknown","p-fail"];return <tr key={h.id||i}>
          <td className="c-mono">{h.started_at?when(h.started_at):"not reported"}</td>
          <td>{chosenText(h.chosen_packs)}</td>
          <td><span className={`c-pill ${tone}`}>{label}</span>{h.error&&<div className="c-step bad">{plainSetup(h.error)}</div>}</td></tr>})}
      </tbody></table></div>}
    </section>
    <div className="c-two">{views.map(p=><PackCard key={p.name} pack={p} state={packState(p)} models={modelsFor(p.name)} node={node} planExists={planExists} runActive={active} loaded={!loading}
      include={Boolean(include[p.name])} onInclude={()=>setInclude(v=>({...v,[p.name]:!v[p.name]}))} chosen={chosen[p.name]||[]} onToggle={m=>toggleModel(p.name,m)}
      busy={busy} onInstall={()=>open({kind:"install",pack:p.name,models:picks(p.name)})} onRemove={()=>open({kind:"remove",pack:p.name})}/>)}
      {packs.loaded&&!views.length&&<section className="c-card"><div className="c-empty">The controller reported no runtime packs for this rig.</div></section>}</div>
    {dialog}
  </>;
}

function PackCard({pack,state,models,node,planExists,runActive,loaded,include,onInclude,chosen,onToggle,busy,onInstall,onRemove}:{pack:PackView;state:PackState;models:SetupModel[];node:FleetNode;planExists:boolean;runActive:boolean;loaded:boolean;include:boolean;onInclude:()=>void;chosen:string[];onToggle:(model:string)=>void;busy:boolean;onInstall:()=>void;onRemove:()=>void}){
  const [label,effect]=packNames[pack.name]||[pack.name,""];
  const canAdd=pack.available&&!pack.installed&&!state.busy;
  // First setup: a pack is turned on with its toggle. After that, a missing pack installs on its own from
  // models already on the rig, and an installed pack takes more models through a new run.
  const firstPick=canAdd&&!planExists&&include,installPick=canAdd&&planExists,addPick=pack.installed&&!state.busy&&!runActive;
  const picking=firstPick||installPick||addPick;
  const percent=typeof pack.progress?.percent==="number"?pack.progress.percent:0;
  const gpuLabel=(id:string)=>{const g=node.accelerators.find(a=>a.id===id);return g?`gpu${gpuIndex(g)} ${gpuChip(g.model)}`:id};
  return <section className="c-card"><div className="c-card-h"><h2>{label}</h2><span className={`c-pill ${state.tone}`}>{state.busy&&percent>0?`${state.label} · ${percent}%`:state.label}</span></div>
    {state.busy&&<div className="c-prog"><span className="c-mono">{state.text}</span><Bar value={percent}/></div>}
    <div className="c-ctl-row"><div><b>{effect||label}</b><p>{state.busy?(pack.progress?.action==="remove"?"Removing from this rig.":"Installing on this rig."):state.text}</p></div>
      <div className="c-actions">
        {canAdd&&!planExists&&loaded&&<button className={`c-toggle ${include?"":"off"}`} aria-pressed={include} aria-label={`Include ${label} in setup`} disabled={busy} onClick={onInclude}>{include?"On":"Off"}<i/></button>}
        {installPick&&<button className="c-btn ghost" disabled={busy} onClick={onInstall}>Install</button>}
        {pack.installed&&!state.busy&&<button className="c-btn danger" disabled={busy} onClick={onRemove}>Remove</button>}
      </div></div>
    {pack.available&&loaded&&(models.length?<div className="c-scroll"><table className="c-tbl"><thead><tr><th>Model</th><th>Size</th><th>VRAM</th><th>Fits on</th><th>On this rig</th></tr></thead><tbody>
      {models.map(m=>{const locked=installPick&&!m.present;return <tr key={m.name}>
        <td>{picking?<label className="c-pick" title={locked?"Not on this rig. Install the pack, then add this model with a new run.":undefined}><input type="checkbox" checked={chosen.includes(m.name)&&!locked} disabled={busy||locked} onChange={()=>onToggle(m.name)}/>{m.name}</label>:m.name}</td>
        <td className="c-mono">{bytes(m.size_bytes)}</td>
        <td className="c-mono">{bytes(m.estimated_vram_bytes)} {m.fit_method==="measured_weights"?"measured":"estimated"}</td>
        <td>{m.accelerator_ids.map(id=><span className="c-chip" key={id}>{gpuLabel(id)}</span>)}</td>
        <td>{m.present?<span className="c-pill p-run">On this rig</span>:<span className="c-mono">{installPick?"not here":"copied if chosen"}</span>}</td></tr>})}
    </tbody></table></div>:<div className="c-empty">No models for this pack fit this rig's cards, or none is on a reachable model share.</div>)}
    {firstPick&&<div className="c-card-f"><span>Ticked models are copied to this rig if missing, then served by {label}.</span></div>}
    {addPick&&planExists&&<div className="c-card-f"><span>Ticked models are copied to this rig if missing and added to {label} with Add models above.</span></div>}
    {installPick&&<div className="c-card-f"><span>Install uses models already on this rig. To copy more, install the pack, then add models with a new run.</span></div>}
  </section>;
}

const validity=[[900,"15 min"],[3600,"1 h"],[86400,"24 h"]] as const;

/** Settings card: one-time join codes and the command a new machine runs to join. */
export function AddRigCard(){
  const {data,error:listError,refresh}=usePoll<{codes:JoinCode[]}>("/admin/api/node-join-codes",{codes:[]},15000);
  const [seconds,setSeconds]=useState<number>(900),[created,setCreated]=useState<NewJoinCode|null>(null),[busy,setBusy]=useState(false),[error,setError]=useState("");
  const [copied,setCopied]=useState(""),[revoking,setRevoking]=useState<string|null>(null),[revokeError,setRevokeError]=useState("");
  const now=Date.now();
  const codes=(data.codes||[]).filter(c=>!c.revoked&&!c.used&&!c.expired&&new Date(c.expires_at).getTime()>now).sort((a,b)=>new Date(a.expires_at).getTime()-new Date(b.expires_at).getTime());
  const hidden=(data.codes||[]).length-codes.length;
  // The controller builds the command: its public URL plus a pinned TLS key, so the installer is verified before it runs as root.
  const command=created?.join_command||"";
  async function create(){
    setBusy(true);setError("");setCopied("");
    try{setCreated(await api<NewJoinCode>("/admin/api/node-join-codes",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({expires_in_seconds:seconds})}));refresh()}
    catch(e){setError(plainSetup((e as Error).message))}finally{setBusy(false)}
  }
  async function revoke(){
    if(!revoking)return;setBusy(true);setRevokeError("");
    try{await api(`/admin/api/node-join-codes/${encodeURIComponent(revoking)}/revoke`,{method:"POST"});if(created?.code_hash===revoking)setCreated(null);setRevoking(null);refresh()}
    catch(e){setRevokeError(plainSetup((e as Error).message))}finally{setBusy(false)}
  }
  function copy(label:string,text:string){
    if(!navigator.clipboard){setCopied("Copy is not available on this connection: select the text instead.");return}
    navigator.clipboard.writeText(text).then(()=>setCopied(`${label} copied.`),()=>setCopied("Copy failed: select the text instead."));
  }
  const left=(at:string)=>clock(Math.max(0,(new Date(at).getTime()-now)/1000));
  return <section className="c-card"><div className="c-card-h"><h2>Add a rig</h2><span className="c-sub">one-time join codes · Ubuntu or Debian, run as root</span></div>
    <div className="c-ctl-row"><div><b>Create a join code</b><p>One machine can join with it before it expires. The code is shown once.</p></div>
      <div className="c-actions"><select className="c-select" value={seconds} disabled={busy} aria-label="Code is valid for" onChange={e=>setSeconds(Number(e.target.value))}>{validity.map(([v,label])=><option value={v} key={v}>Valid {label}</option>)}</select>
        <button className="c-btn" disabled={busy} onClick={()=>void create()}>{busy&&!revoking?"Creating…":"Create code"}</button></div></div>
    {error&&<p className="c-bad c-pad">{error}</p>}
    {created&&<div className="c-prog">
      <span className="c-lbl">Run on the new machine</span>
      <code className="c-cmd">{command}</code>
      <div className="c-actions"><button className="c-btn ghost" onClick={()=>copy("Command",command)}>Copy command</button><button className="c-btn ghost" onClick={()=>copy("Code",created.code)}>Copy code</button><button className="c-btn ghost" onClick={()=>{setCreated(null);setCopied("")}}>Hide</button>
        <span className="c-mono">Code {created.code} · expires {when(created.expires_at)}</span></div>
      {copied&&<span className="c-sub">{copied}</span>}
      <span className="c-sub">The machine shows up on the farm when its agent links. Its Set up tab then installs runtimes and models.</span>
    </div>}
    {codes.length?<div className="c-scroll"><table className="c-tbl"><thead><tr><th>Code id</th><th>Expires</th><th>Left</th><th></th></tr></thead><tbody>
      {codes.map(c=><tr key={c.code_hash}><td className="c-mono" title={c.code_hash}>{c.code_prefix?`${c.code_prefix}…`:shortId(c.code_hash)}</td><td className="c-mono">{when(c.expires_at)}</td><td className="c-mono">{left(c.expires_at)}</td>
        <td><button className="c-btn danger" disabled={busy} onClick={()=>{setRevokeError("");setRevoking(c.code_hash)}}>Revoke</button></td></tr>)}
    </tbody></table></div>:<div className="c-empty">No join codes waiting to be used. Create one to add a rig.</div>}
    {listError&&<p className="c-bad c-pad">{plainSetup(listError)}</p>}
    {hidden>0&&<div className="c-card-f"><span>{plural(hidden,"used, expired or revoked code")} not shown.</span></div>}
    {revoking&&<ConfirmDialog title={`Revoke join code ${shortId(revoking)}?`} confirmLabel="Revoke" danger busy={busy} error={revokeError} onConfirm={()=>void revoke()} onCancel={()=>{if(!busy){setRevoking(null);setRevokeError("")}}}>
      <p><b>The code stops working at once. A machine running the join command with it is refused.</b></p>
      <p>Rigs that already joined keep their own credential; revoke those under Rigs with their own credential.</p>
    </ConfirmDialog>}
  </section>;
}
