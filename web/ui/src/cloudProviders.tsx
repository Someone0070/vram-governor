import React, { useState } from "react";
import { api, ConfirmDialog, usePoll } from "./common";
import { kTokens, usd } from "./helpers";
import type { CloudProvider, CloudProviderModel, CloudProviderTest } from "./types";

// Settings → Cloud providers: runtime cloud routes that fill in a free eligible
// local route, billed per token. Backend contract in CLOUD-PROVIDERS.md.

const providersPath = (id?: string) => `/api/v1/admin/cloud-providers${id ? `/${encodeURIComponent(id)}` : ""}`;
const priceTitle = (m: CloudProviderModel) =>
  `$${m.input_usd_per_m}/M in · $${m.cached_usd_per_m}/M cached · $${m.output_usd_per_m}/M out${m.context_limit ? ` · ${kTokens(m.context_limit)} context` : ""}`;

type FormState = { id: string; label: string; base_url: string; enabled: boolean; slots: number; daily_cap_usd: number; api_key: string; models: CloudProviderModel[] };
const newModelRow = (): CloudProviderModel => ({ lb_model: "", provider_model: "", input_usd_per_m: 0, cached_usd_per_m: 0, output_usd_per_m: 0, context_limit: 0 });
const emptyForm = (): FormState => ({ id: "coreweave", label: "CoreWeave", base_url: "https://api.inference.wandb.ai/v1", enabled: true, slots: 4, daily_cap_usd: 1, api_key: "", models: [] });
const formFrom = (p: CloudProvider): FormState => ({ id: p.id, label: p.label, base_url: p.base_url, enabled: p.enabled, slots: p.slots, daily_cap_usd: p.daily_cap_usd, api_key: "", models: p.models.map(m => ({ ...m })) });

function ProviderForm({ provider, onClose, onSaved }: { provider: CloudProvider | null; onClose: () => void; onSaved: () => void }) {
  const isNew = !provider;
  const [form, setForm] = useState<FormState>(() => (provider ? formFrom(provider) : emptyForm()));
  const [busy, setBusy] = useState(false), [error, setError] = useState("");
  const [testBusy, setTestBusy] = useState(false), [testResult, setTestResult] = useState<CloudProviderTest | null>(null);
  function set<K extends keyof FormState>(k: K, v: FormState[K]) { setForm(f => ({ ...f, [k]: v })) }
  function updateModel(i: number, patch: Partial<CloudProviderModel>) { setForm(f => ({ ...f, models: f.models.map((m, j) => j === i ? { ...m, ...patch } : m) })) }
  function addModel() { setForm(f => ({ ...f, models: [...f.models, newModelRow()] })) }
  function removeModel(i: number) { setForm(f => ({ ...f, models: f.models.filter((_, j) => j !== i) })) }

  async function test() {
    setTestBusy(true); setTestResult(null);
    try {
      const body = form.api_key ? { api_key: form.api_key, base_url: form.base_url } : {};
      setTestResult(await api<CloudProviderTest>(`${providersPath(form.id)}/test`, { method: "POST", headers: { "Content-Type": "application/json", "Idempotency-Key": crypto.randomUUID() }, body: JSON.stringify(body) }));
    } catch (e) { setTestResult({ models: [], http_status: 0, latency_ms: 0, error: (e as Error).message }) } finally { setTestBusy(false) }
  }
  async function save() {
    setBusy(true); setError("");
    try {
      const body: Record<string, unknown> = { label: form.label, base_url: form.base_url, enabled: form.enabled, slots: form.slots, daily_cap_usd: form.daily_cap_usd, models: form.models };
      if (form.api_key) body.api_key = form.api_key;
      await api(providersPath(form.id), { method: "PUT", headers: { "Content-Type": "application/json", "Idempotency-Key": crypto.randomUUID() }, body: JSON.stringify(body) });
      set("api_key", "");
      onSaved();
    } catch (e) { setError((e as Error).message) } finally { setBusy(false) }
  }

  return <section className="c-card">
    <div className="c-card-h"><h2>{isNew ? "Add provider" : `Edit ${provider!.label}`}</h2><button className="c-btn ghost" onClick={onClose}>Cancel</button></div>
    {isNew && <div className="c-ctl-row"><div><b>Provider ID</b><p>Used in the route id (cloud-&lt;id&gt;). Cannot be changed later.</p></div><input value={form.id} onChange={e => set("id", e.target.value.trim().toLowerCase())} /></div>}
    <div className="c-ctl-row"><div><b>Label</b><p>Shown through the console.</p></div><input value={form.label} onChange={e => set("label", e.target.value)} /></div>
    <div className="c-ctl-row"><div><b>Base URL</b><p>OpenAI-compatible endpoint. HTTPS only, no credentials, query or fragment.</p></div><input value={form.base_url} onChange={e => set("base_url", e.target.value)} /></div>
    <div className="c-ctl-row"><div><b>Enabled</b><p>Off stops new admissions to this provider. Running executions finish.</p></div><button className={`c-toggle ${form.enabled ? "" : "off"}`} aria-pressed={form.enabled} onClick={() => set("enabled", !form.enabled)}>{form.enabled ? "On" : "Off"}<i /></button></div>
    <div className="c-ctl-row"><div><b>Slots</b><p>Concurrent requests allowed on this provider, 1 to 64.</p></div><input type="number" min={1} max={64} value={form.slots} onChange={e => set("slots", Number(e.target.value))} /></div>
    <div className="c-ctl-row"><div><b>Daily cap</b><p>Hard stop for today's spend, in USD. Grants add to it for today only.</p></div><input type="number" min={0} step={0.01} value={form.daily_cap_usd} onChange={e => set("daily_cap_usd", Number(e.target.value))} /></div>
    <div className="c-ctl-row"><div><b>API key</b><p>{provider?.key_last4 ? `Stored key ending ...${provider.key_last4}. ` : ""}Leave empty to keep the stored key. Never shown again after it is saved.</p></div><input type="password" autoComplete="new-password" value={form.api_key} onChange={e => set("api_key", e.target.value)} /></div>

    <div className="c-card-h"><h2>Models</h2><button className="c-btn ghost" onClick={addModel}>+ Model</button></div>
    <div className="c-scroll"><table className="c-tbl"><thead><tr><th>LB model</th><th>Provider model</th><th>Input $/M</th><th>Cached $/M</th><th>Output $/M</th><th>Context</th><th></th></tr></thead><tbody>
      {form.models.map((m, i) => <tr key={i}>
        <td><input value={m.lb_model} placeholder="lb model name" onChange={e => updateModel(i, { lb_model: e.target.value })} /></td>
        <td><input value={m.provider_model} list="cloud-provider-model-ids" placeholder="provider model id" onChange={e => updateModel(i, { provider_model: e.target.value })} /></td>
        <td><input type="number" min={0} step={0.000001} value={m.input_usd_per_m} onChange={e => updateModel(i, { input_usd_per_m: Number(e.target.value) })} /></td>
        <td><input type="number" min={0} step={0.000001} value={m.cached_usd_per_m} onChange={e => updateModel(i, { cached_usd_per_m: Number(e.target.value) })} /></td>
        <td><input type="number" min={0} step={0.000001} value={m.output_usd_per_m} onChange={e => updateModel(i, { output_usd_per_m: Number(e.target.value) })} /></td>
        <td><input type="number" min={0} value={m.context_limit || 0} onChange={e => updateModel(i, { context_limit: Number(e.target.value) })} /></td>
        <td><button className="c-btn danger" onClick={() => removeModel(i)}>Remove</button></td>
      </tr>)}
      {!form.models.length && <tr><td colSpan={7}><div className="c-empty">No models mapped yet. Add one to route an LB model name to a provider model id.</div></td></tr>}
    </tbody></table></div>
    <datalist id="cloud-provider-model-ids">{(testResult?.models || []).map(id => <option value={id} key={id} />)}</datalist>

    <div className="c-card-f"><div className="c-actions">
      <button className="c-btn ghost" disabled={(isNew && !form.api_key) || testBusy} title={isNew && !form.api_key ? "Paste the API key first, then test the connection." : undefined} onClick={() => void test()}>{testBusy ? "Testing…" : "Test connection"}</button>
      {testResult && (testResult.error || testResult.http_status === 0
        ? <span className="c-bad">{testResult.http_status || "no response"} · {testResult.latency_ms} ms · {testResult.error || "request failed"}</span>
        : <span className="c-good">{testResult.http_status} · {testResult.latency_ms} ms · {testResult.models.length} model{testResult.models.length === 1 ? "" : "s"} reported</span>)}
    </div></div>
    {error && <p className="c-bad c-pad">{error}</p>}
    <div className="c-card-f"><div className="c-actions"><button className="c-btn ghost" disabled={busy} onClick={onClose}>Cancel</button><button className="c-btn" disabled={busy} onClick={() => void save()}>{busy ? "Saving…" : "Save"}</button></div></div>
  </section>;
}

function ProviderCard({ p, onEdit, onDisable, onGrant }: { p: CloudProvider; onEdit: () => void; onDisable: () => void; onGrant: (id: string, usdAmount: number) => Promise<void> }) {
  const [grantAmt, setGrantAmt] = useState("1"), [granting, setGranting] = useState(false), [grantError, setGrantError] = useState("");
  const capped = p.remaining_micros <= 0;
  async function doGrant() {
    const amount = Number(grantAmt);
    if (!(amount > 0 && amount <= 100)) { setGrantError("Enter an amount between $0.01 and $100."); return }
    setGranting(true); setGrantError("");
    try { await onGrant(p.id, amount) } catch (e) { setGrantError((e as Error).message) } finally { setGranting(false) }
  }
  return <section className="c-card">
    <div className="c-card-h"><div><h2>{p.label}</h2><span className="c-sub">{p.id} · {p.base_url}</span></div><span className={`c-pill ${p.ready ? "p-run" : p.enabled ? "p-wait" : "p-idle"}`}>{p.ready ? "Ready" : p.enabled ? "Not ready" : "Off"}</span></div>
    <div className="c-kv">
      {!p.ready && p.not_ready_reason && <><span>Not ready because</span><b>{p.not_ready_reason}</b></>}
      <span>Models</span><b>{p.models.length ? p.models.map(m => <span className="c-chip" title={priceTitle(m)} key={m.lb_model}>{m.lb_model} → {m.provider_model}</span>) : "no models mapped"}</b>
      <span>Slots</span><b>{p.slots}</b>
      <span>Spend today</span><b>{usd(p.today.spent_micros)} / {usd(p.cap_micros)}{p.today.granted_micros ? ` (+${usd(p.today.granted_micros)} granted)` : ""}</b>
      <span>Remaining</span><b className={capped ? "c-bad" : undefined}>{usd(p.remaining_micros)}</b>
      <span>Requests today</span><b>{p.today.requests}</b>
      <span>Tokens today</span><b>{p.today.prompt_tokens} prompt · {p.today.cached_tokens} cached · {p.today.completion_tokens} completion</b>
      <span>Key</span><b>{p.key_last4 ? `key ending ...${p.key_last4}` : "no key saved"}</b>
    </div>
    <div className="c-ctl-row"><div><b>Grant extra budget</b><p>{capped ? "Today's cap is used up. Grant more to keep it working until the UTC day rolls over." : "Adds to today's cap only; resets at the next UTC day."}</p></div>
      <div className="c-actions"><input type="number" min={0.01} max={100} step={0.01} value={grantAmt} style={{ width: 70 }} onChange={e => setGrantAmt(e.target.value)} /><button className={capped ? "c-btn" : "c-btn ghost"} disabled={granting} onClick={() => void doGrant()}>{granting ? "…" : "+ $"}</button></div></div>
    {grantError && <p className="c-bad c-pad">{grantError}</p>}
    <div className="c-card-f"><div className="c-actions"><button className="c-btn ghost" onClick={onEdit}>Edit</button><button className="c-btn danger" onClick={onDisable}>Disable</button></div></div>
  </section>;
}

export function CloudProvidersCard() {
  const { data, error, refresh } = usePoll<{ providers: CloudProvider[] }>(providersPath(), { providers: [] }, 15000);
  const [editing, setEditing] = useState<CloudProvider | "new" | null>(null);
  const [disabling, setDisabling] = useState<CloudProvider | null>(null);
  const [disableBusy, setDisableBusy] = useState(false), [disableError, setDisableError] = useState("");
  const [actionError, setActionError] = useState("");
  const providers = data.providers || [];

  async function grant(id: string, usdAmount: number) {
    setActionError("");
    await api(`${providersPath(id)}/grant`, { method: "POST", headers: { "Content-Type": "application/json", "Idempotency-Key": crypto.randomUUID() }, body: JSON.stringify({ usd: usdAmount }) });
    refresh();
  }
  async function disable() {
    if (!disabling) return;
    setDisableBusy(true); setDisableError("");
    try { await api(providersPath(disabling.id), { method: "DELETE", headers: { "Content-Type": "application/json", "Idempotency-Key": crypto.randomUUID() } }); setDisabling(null); refresh() }
    catch (e) { setDisableError((e as Error).message) } finally { setDisableBusy(false) }
  }

  if (editing) return <ProviderForm provider={editing === "new" ? null : editing} onClose={() => setEditing(null)} onSaved={() => { refresh(); setEditing(null) }} />;

  return <>
    <section className="c-card">
      <div className="c-card-h"><div><h2>Cloud providers</h2><span className="c-sub">OpenAI-compatible routes billed per token · fill in when local routes are busy</span></div><button className="c-btn ghost" onClick={() => setEditing("new")}>+ Add provider</button></div>
      {error && <p className="c-bad c-pad">{error}</p>}
      {actionError && <p className="c-bad c-pad">{actionError}</p>}
      {!providers.length && <div className="c-empty">No cloud providers configured. Add one to let the queue spill over when local GPUs are busy.</div>}
    </section>
    {providers.length > 0 && <div className="c-two">{providers.map(p => <ProviderCard p={p} key={p.id} onEdit={() => setEditing(p)} onDisable={() => setDisabling(p)} onGrant={async (id, usdAmount) => { try { await grant(id, usdAmount) } catch (e) { setActionError((e as Error).message); throw e } }} />)}</div>}
    {disabling && <ConfirmDialog title={`Disable ${disabling.label}?`} confirmLabel="Disable" danger busy={disableBusy} error={disableError} onConfirm={() => void disable()} onCancel={() => { if (!disableBusy) { setDisabling(null); setDisableError("") } }}>
      <p><b>Stops new admissions to {disabling.label}. Running executions finish on their current route.</b></p>
      <p>Its configuration, encrypted key and spend history are kept. Edit it and turn Enabled back on to bring it back.</p>
    </ConfirmDialog>}
  </>;
}
