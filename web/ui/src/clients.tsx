import React, { useState } from "react";
import { api, usePoll } from "./common";

// Every client sending work to the LB: what it is running or waiting on, and
// a pause control. A paused client's running jobs finish; its queued jobs do
// not start until it is resumed or the pause expires. Cross-client, so this
// is a standalone page next to Jobs, not a per-rig control.

export type ClientModelCount = { model:string; queued:number; running:number };
export type Client = {
  principal_id:string; owner_id:string; paused:boolean; paused_until:string|null;
  paused_by?:string; paused_reason?:string; pinned_by_config:boolean;
  queued:number; running:number; by_model:ClientModelCount[];
  oldest_queued_at:string|null; last_seen_at:string|null;
};

const pausePath = (principal:string) => `/admin/api/clients/${encodeURIComponent(principal)}/pause`;

/** "in 42 min" for a future instant, "42 min ago" for a past one. */
function rel(iso:string, now:number){
  const diffMs = new Date(iso).getTime() - now, abs = Math.abs(diffMs), mins = Math.round(abs/60000);
  const text = mins < 1 ? "under a min" : mins < 60 ? `${mins} min` : mins < 1440 ? `${Math.round(mins/60)} h` : `${Math.round(mins/1440)} d`;
  return diffMs >= 0 ? `in ${text}` : `${text} ago`;
}

function statusOf(c:Client, now:number):[string,string,string]{
  if(c.paused && c.pinned_by_config) return ["Pinned paused (controller.yaml)","p-idle",c.paused_reason||""];
  if(c.paused && c.paused_until) return [`Paused until ${new Date(c.paused_until).toLocaleString()}`,"p-wait",rel(c.paused_until,now)];
  if(c.paused) return ["Paused indefinitely","p-idle",c.paused_reason||""];
  return ["Running","p-run",""];
}

const presets:[string,number][] = [["15 min",15],["1 h",60],["4 h",240]];

/** The pause form for one client: presets, a date/time picker and an optional reason.
 *  Opens inline below the row (c-expand), matching the calibration table's expandable rows. */
function PauseEditor({client,onDone,onCancel}:{client:Client;onDone:()=>void;onCancel:()=>void}){
  const [until,setUntil] = useState(""), [reason,setReason] = useState(client.paused_reason||"");
  const [busy,setBusy] = useState(false), [error,setError] = useState("");
  async function send(body:{until?:string|null;minutes?:number}){
    setBusy(true); setError("");
    try{
      await api(pausePath(client.principal_id), {method:"PUT", headers:{"Content-Type":"application/json","Idempotency-Key":crypto.randomUUID()}, body:JSON.stringify({until:body.until??null, minutes:body.minutes??null, reason})});
      onDone();
    }catch(e){ setError((e as Error).message) } finally { setBusy(false) }
  }
  function applyUntil(){
    if(!until) return;
    const iso = new Date(until).toISOString();
    void send({until:iso});
  }
  return <div className="c-pad c-pause-editor">
    <div className="c-use-ctl">
      {presets.map(([label,minutes])=><button className="c-btn ghost" key={label} disabled={busy} onClick={()=>void send({minutes})}>{label}</button>)}
      <input type="datetime-local" value={until} disabled={busy} onChange={e=>setUntil(e.target.value)} aria-label="Pause until"/>
      <button className="c-btn ghost" disabled={busy||!until} onClick={applyUntil}>Until…</button>
      <button className="c-btn ghost" disabled={busy} onClick={()=>void send({})}>Indefinitely</button>
    </div>
    <div className="c-use-ctl">
      <input type="text" className="c-pause-reason" placeholder="Reason (optional)" value={reason} disabled={busy} onChange={e=>setReason(e.target.value)}/>
      <button className="c-btn ghost" disabled={busy} onClick={onCancel}>Cancel</button>
    </div>
    {error&&<p className="c-bad">{error}</p>}
  </div>;
}

function ClientRow({client,now,refresh}:{client:Client;now:number;refresh:()=>void}){
  const [editing,setEditing] = useState(false);
  const [busy,setBusy] = useState(false), [error,setError] = useState("");
  const [label,tone,sub] = statusOf(client,now);
  async function resume(){
    setBusy(true); setError("");
    try{ await api(pausePath(client.principal_id), {method:"DELETE"}); refresh() }
    catch(e){ setError((e as Error).message) } finally { setBusy(false) }
  }
  return <React.Fragment>
    <tr>
      <td><b>{client.principal_id}</b><div className="c-step">{client.owner_id}</div></td>
      <td><span className={`c-pill ${tone}`}>{label}</span>{sub&&<div className="c-step">{sub}</div>}</td>
      <td className="c-mono">{client.queued}</td>
      <td className="c-mono">{client.running}</td>
      <td className="c-mono">{client.oldest_queued_at?rel(client.oldest_queued_at,now):"–"}</td>
      <td className="c-mono">{client.last_seen_at?rel(client.last_seen_at,now):"never"}</td>
      <td>{client.by_model.length?client.by_model.map(m=><span className="c-chip" key={m.model}>{m.model}: {m.queued}q/{m.running}r</span>):<span className="c-mono">–</span>}</td>
      <td>
        <div className="c-actions">
          {client.paused
            ? <button className="c-btn ghost" disabled={busy||client.pinned_by_config} title={client.pinned_by_config?"Set in controller.yaml; resume there to change it.":undefined} onClick={()=>void resume()}>Resume</button>
            : null}
          <button className="c-btn ghost" disabled={busy} aria-expanded={editing} onClick={()=>setEditing(o=>!o)}>{client.paused?"Change pause":"Pause"}</button>
        </div>
        {error&&<p className="c-bad">{error}</p>}
      </td>
    </tr>
    {editing&&<tr className="c-expand"><td colSpan={8}>
      <PauseEditor client={client} onDone={()=>{setEditing(false);refresh()}} onCancel={()=>setEditing(false)}/>
    </td></tr>}
  </React.Fragment>;
}

export function ClientsPage({now}:{now:number}){
  const {data,error,refresh} = usePoll<{clients:Client[]}>("/admin/api/clients",{clients:[]},5000);
  const rows = [...(data.clients||[])].sort((a,b)=>{
    const aWork = a.queued>0||a.running>0?0:1, bWork = b.queued>0||b.running>0?0:1;
    if(aWork!==bWork) return aWork-bWork;
    return b.queued-a.queued;
  });
  return <>
    <div className="c-head"><div><h1>Clients</h1><div className="c-sub">Every client sending work to the LB, what it is requesting now, and pause controls. A paused client's running jobs finish; its queued jobs wait until it is resumed or the pause expires.</div></div></div>
    {error&&<p className="c-bad banner">{error}</p>}
    <section className="c-card">
      <div className="c-scroll"><table className="c-tbl"><thead><tr>
        <th>Client</th><th>Status</th><th>Queued</th><th>Running</th><th>Oldest queued</th><th>Last seen</th><th className="c-wide">By model</th><th>Actions</th>
      </tr></thead><tbody>
        {rows.map(c=><ClientRow client={c} now={now} refresh={refresh} key={c.principal_id}/>)}
      </tbody></table></div>
      {!rows.length&&<div className="c-empty">No clients have sent work recently. Clients show up here once they send a request, and stay for 24 h after their last job.</div>}
    </section>
  </>;
}
