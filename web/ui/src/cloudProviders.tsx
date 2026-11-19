import React, { useState } from "react";
import { api, ConfirmDialog, usePoll } from "./common";
import { clock, kTokens, usd, when } from "./helpers";
import type { CloudProvider, CloudProviderCatalog, CloudProviderCatalogEntry, CloudProviderModel, CloudProviderRecent, CloudProviderTest } from "./types";

// Settings → Cloud providers: runtime cloud routes that fill in a free eligible
// local route, billed per token. Backend contract in CLOUD-PROVIDERS.md.

const providersPath = (id?: string) => `/api/v1/admin/cloud-providers${id ? `/${encodeURIComponent(id)}` : ""}`;
const priceSourceText = (source?: string, at?: string) => source === "openrouter" ? `from OpenRouter, ${when(at)}` : source ? source : "manual";
const priceTitle = (m: CloudProviderModel) =>
  `$${m.input_usd_per_m}/M in · $${m.cached_usd_per_m}/M cached · $${m.output_usd_per_m}/M out${m.context_limit ? ` · ${kTokens(m.context_limit)} context` : ""}${m.quantization ? ` · ${m.quantization}` : ""} · ${priceSourceText(m.price_source, m.price_at)}`;

type FormState = { id: string; label: string; base_url: string; enabled: boolean; slots: number; daily_cap_usd: number; requests_per_minute: number; requests_per_day: number; api_key: string; models: CloudProviderModel[] };
type CatalogRow = { entry: CloudProviderCatalogEntry; checked: boolean; lbModel: string };
const notUsed = "not used";
const newModelRow = (): CloudProviderModel => ({ lb_model: "", provider_model: "", input_usd_per_m: 0, cached_usd_per_m: 0, output_usd_per_m: 0, context_limit: 0 });
const presets: { id: string; label: string; base_url: string; requests_per_minute?: number; requests_per_day?: number }[] = [
  { id: "coreweave", label: "CoreWeave", base_url: "https://api.inference.wandb.ai/v1" },
  { id: "deepinfra", label: "DeepInfra", base_url: "https://api.deepinfra.com/v1/openai" },
  { id: "gemini", label: "Google Gemini (free tier)", base_url: "https://generativelanguage.googleapis.com/v1beta/openai", requests_per_minute: 30, requests_per_day: 14400 },
];
const emptyForm = (): FormState => ({ id: "coreweave", label: "CoreWeave", base_url: "https://api.inference.wandb.ai/v1", enabled: true, slots: 4, daily_cap_usd: 1, requests_per_minute: 0, requests_per_day: 0, api_key: "", models: [] });
const formFrom = (p: CloudProvider): FormState => ({ id: p.id, label: p.label, base_url: p.base_url, enabled: p.enabled, slots: p.slots, daily_cap_usd: p.daily_cap_usd, requests_per_minute: p.requests_per_minute || 0, requests_per_day: p.requests_per_day || 0, api_key: "", models: p.models.map(m => ({ ...m })) });
const modelFromEntry = (entry: CloudProviderCatalogEntry, lbModel: string): CloudProviderModel => ({
  lb_model: lbModel, provider_model: entry.provider_model, input_usd_per_m: entry.input_usd_per_m || 0, cached_usd_per_m: entry.cached_usd_per_m || 0, output_usd_per_m: entry.output_usd_per_m || 0,
  context_limit: entry.context_length || 0, quantization: entry.quantization, price_source: entry.price_source || "manual", price_at: entry.price_at, price_error: entry.price_error,
});

function ProviderForm({ provider, onClose, onSaved }: { provider: CloudProvider | null; onClose: () => void; onSaved: () => void }) {
  const isNew = !provider;
  const [form, setForm] = useState<FormState>(() => (provider ? formFrom(provider) : emptyForm()));
  const [busy, setBusy] = useState(false), [error, setError] = useState("");
  const [testBusy, setTestBusy] = useState(false), [testResult, setTestResult] = useState<CloudProviderTest | null>(null);
  const [catalogBusy, setCatalogBusy] = useState(false), [catalogError, setCatalogError] = useState("");
  const [catalog, setCatalog] = useState<CatalogRow[] | null>(null), [lbModels, setLbModels] = useState<string[]>([]);
  const noKeyYet = isNew && !form.api_key;
  function set<K extends keyof FormState>(k: K, v: FormState[K]) { setForm(f => ({ ...f, [k]: v })) }
  function updateModel(i: number, patch: Partial<CloudProviderModel>) { setForm(f => ({ ...f, models: f.models.map((m, j) => j === i ? { ...m, ...patch } : m) })) }
  function editPrice(i: number, patch: Partial<CloudProviderModel>) { updateModel(i, { ...patch, price_locked: true }) }
  function addModel() { setForm(f => ({ ...f, models: [...f.models, newModelRow()] })) }
  function removeModel(i: number) { setForm(f => ({ ...f, models: f.models.filter((_, j) => j !== i) })) }
  function setCatalogRow(i: number, patch: Partial<CatalogRow>) { setCatalog(rows => rows && rows.map((r, j) => j === i ? { ...r, ...patch } : r)) }

  async function test() {
    setTestBusy(true); setTestResult(null);
    try {
      const body = form.api_key ? { api_key: form.api_key, base_url: form.base_url } : {};
      setTestResult(await api<CloudProviderTest>(`${providersPath(form.id)}/test`, { method: "POST", headers: { "Content-Type": "application/json", "Idempotency-Key": crypto.randomUUID() }, body: JSON.stringify(body) }));
    } catch (e) { setTestResult({ models: [], http_status: 0, latency_ms: 0, error: (e as Error).message }) } finally { setTestBusy(false) }
  }
  async function fetchCatalog() {
    setCatalogBusy(true); setCatalogError(""); setCatalog(null);
    try {
      const body = form.api_key ? { api_key: form.api_key, base_url: form.base_url } : {};
      const result = await api<CloudProviderCatalog>(`${providersPath(form.id)}/catalog`, { method: "POST", headers: { "Content-Type": "application/json", "Idempotency-Key": crypto.randomUUID() }, body: JSON.stringify(body) });
      setLbModels(result.lb_models || []);
      setCatalog((result.models || []).map(entry => ({ entry, checked: (entry.confidence || 0) >= 0.95 && Boolean(entry.suggested_lb_model), lbModel: entry.suggested_lb_model || notUsed })));
    } catch (e) { setCatalogError((e as Error).message) } finally { setCatalogBusy(false) }
  }
  function mergedModels(): CloudProviderModel[] {
    const byLb = new Map(form.models.map(m => [m.lb_model, m] as const));
    for (const row of catalog || []) if (row.checked && row.lbModel && row.lbModel !== notUsed) byLb.set(row.lbModel, modelFromEntry(row.entry, row.lbModel));
    return [...byLb.values()];
  }
  async function save() {
    setBusy(true); setError("");
    try {
      const body: Record<string, unknown> = { label: form.label, base_url: form.base_url, enabled: form.enabled, slots: form.slots, daily_cap_usd: form.daily_cap_usd, requests_per_minute: form.requests_per_minute, requests_per_day: form.requests_per_day, models: mergedModels() };
      if (form.api_key) body.api_key = form.api_key;
      await api(providersPath(form.id), { method: "PUT", headers: { "Content-Type": "application/json", "Idempotency-Key": crypto.randomUUID() }, body: JSON.stringify(body) });
      set("api_key", "");
      onSaved();
    } catch (e) { setError((e as Error).message) } finally { setBusy(false) }
  }

  const checkedCount = (catalog || []).filter(r => r.checked && r.lbModel !== notUsed).length;
  const providerModelIds = [...new Set([...(testResult?.models || []), ...((catalog || []).map(r => r.entry.provider_model))])];

  return <section className="c-card">
    <div className="c-card-h"><h2>{isNew ? "Add provider" : `Edit ${provider!.label}`}</h2><button className="c-btn ghost" onClick={onClose}>Cancel</button></div>
    {isNew && <div className="c-ctl-row"><div><b>Provider</b><p>Fills in the ID, label and base URL. Prices come from OpenRouter for CoreWeave and DeepInfra; Gemini's free tier is $0 (models come in at $0) with its request quotas filled in.</p></div><select className="c-select" value={presets.find(x => x.base_url === form.base_url)?.id ?? "custom"} onChange={e => { const x = presets.find(p => p.id === e.target.value); setForm(f => x ? { ...f, id: x.id, label: x.label, base_url: x.base_url, requests_per_minute: x.requests_per_minute ?? 0, requests_per_day: x.requests_per_day ?? 0 } : { ...f, id: "", label: "", base_url: "https://" }); }}>{presets.map(x => <option key={x.id} value={x.id}>{x.label}</option>)}<option value="custom">Other (OpenAI-compatible)</option></select></div>}
    {isNew && <div className="c-ctl-row"><div><b>Provider ID</b><p>Used in the route id (cloud-&lt;id&gt;). Cannot be changed later.</p></div><input value={form.id} onChange={e => set("id", e.target.value.trim().toLowerCase())} /></div>}
    <div className="c-ctl-row"><div><b>Label</b><p>Shown through the console.</p></div><input value={form.label} onChange={e => set("label", e.target.value)} /></div>
    <div className="c-ctl-row"><div><b>Base URL</b><p>OpenAI-compatible endpoint. HTTPS only, no credentials, query or fragment.</p></div><input value={form.base_url} onChange={e => set("base_url", e.target.value)} /></div>
    <div className="c-ctl-row"><div><b>Enabled</b><p>Off stops new admissions to this provider. Running executions finish.</p></div><button className={`c-toggle ${form.enabled ? "" : "off"}`} aria-pressed={form.enabled} onClick={() => set("enabled", !form.enabled)}>{form.enabled ? "On" : "Off"}<i /></button></div>
    <div className="c-ctl-row"><div><b>Slots</b><p>Concurrent requests allowed on this provider, 1 to 64.</p></div><input type="number" min={1} max={64} value={form.slots} onChange={e => set("slots", Number(e.target.value))} /></div>
    <div className="c-ctl-row"><div><b>Daily cap</b><p>Hard stop for today's spend, in USD. Grants add to it for today only.</p></div><input type="number" min={0} step={0.01} value={form.daily_cap_usd} onChange={e => set("daily_cap_usd", Number(e.target.value))} /></div>
    <div className="c-ctl-row"><div><b>Requests per minute</b><p>Free-tier quota, e.g. 30 for Gemini. At the limit this provider takes no new requests until the minute rolls over. 0 = no limit.</p></div><input type="number" min={0} step={1} value={form.requests_per_minute} onChange={e => set("requests_per_minute", Math.max(0, Math.floor(Number(e.target.value))))} /></div>
    <div className="c-ctl-row"><div><b>Requests per day</b><p>Daily quota (UTC day), e.g. 14400 for Gemini's free tier. 0 = no limit.</p></div><input type="number" min={0} step={1} value={form.requests_per_day} onChange={e => set("requests_per_day", Math.max(0, Math.floor(Number(e.target.value))))} /></div>
    <div className="c-ctl-row"><div><b>API key</b><p>{provider?.key_last4 ? `Stored key ending ...${provider.key_last4}. ` : ""}Leave empty to keep the stored key. Never shown again after it is saved.</p></div><input type="password" autoComplete="new-password" value={form.api_key} onChange={e => set("api_key", e.target.value)} /></div>

    <div className="c-card-f"><div className="c-actions">
      <button className="c-btn ghost" disabled={noKeyYet || testBusy} title={noKeyYet ? "Paste the API key first, then test the connection." : undefined} onClick={() => void test()}>{testBusy ? "Testing…" : "Test connection"}</button>
      <button className="c-btn ghost" disabled={noKeyYet || catalogBusy} title={noKeyYet ? "Paste the API key first, then fetch its models." : undefined} onClick={() => void fetchCatalog()}>{catalogBusy ? "Fetching…" : "Fetch models"}</button>
      {testResult && (testResult.error || testResult.http_status === 0
        ? <span className="c-bad">{testResult.http_status || "no response"} · {testResult.latency_ms} ms · {testResult.error || "request failed"}</span>
        : <span className="c-good">{testResult.http_status} · {testResult.latency_ms} ms · {testResult.models.length} model{testResult.models.length === 1 ? "" : "s"} reported</span>)}
    </div></div>
    {catalogError && <p className="c-bad c-pad">{catalogError}</p>}

    {catalog && <section className="c-card">
      <div className="c-card-h"><h2>Suggestions</h2><span className="c-sub">{checkedCount} of {catalog.length} checked · 0.95+ confidence starts checked</span></div>
      <div className="c-scroll"><table className="c-tbl"><thead><tr><th></th><th>Provider model</th><th>Suggested LB model</th><th>Confidence</th><th>Input $/M</th><th>Cached $/M</th><th>Output $/M</th><th>Quantization</th><th>Context</th><th>Price source</th></tr></thead><tbody>
        {catalog.map((row, i) => <tr key={row.entry.provider_model}>
          <td><input type="checkbox" checked={row.checked} onChange={e => setCatalogRow(i, { checked: e.target.checked })} /></td>
          <td className="c-mono">{row.entry.provider_model}</td>
          <td><select className="c-select" value={row.lbModel} onChange={e => setCatalogRow(i, { lbModel: e.target.value })}>
            <option value={notUsed}>{notUsed}</option>
            {lbModels.map(name => <option value={name} key={name}>{name}</option>)}
          </select></td>
          <td className="c-mono">{Math.round((row.entry.confidence || 0) * 100)}%</td>
          <td className="c-mono">{row.entry.input_usd_per_m ?? "–"}</td>
          <td className="c-mono">{row.entry.cached_usd_per_m ?? "–"}</td>
          <td className="c-mono">{row.entry.output_usd_per_m ?? "–"}</td>
          <td className="c-mono">{row.entry.quantization || "–"}</td>
          <td className="c-mono">{row.entry.context_length ? kTokens(row.entry.context_length) : "–"}</td>
          <td><span className="c-mono">{priceSourceText(row.entry.price_source, row.entry.price_at)}</span>{row.entry.price_error && <div className="c-step bad">{row.entry.price_error}</div>}</td>
        </tr>)}
        {!catalog.length && <tr><td colSpan={10}><div className="c-empty">The provider's catalog had no models to suggest.</div></td></tr>}
      </tbody></table></div>
      <div className="c-card-f"><span>Checked rows with an LB model are added to the models below on Save, with their fetched prices.</span></div>
    </section>}

    <div className="c-card-h"><h2>Models</h2><button className="c-btn ghost" onClick={addModel}>+ Model</button></div>
    <div className="c-scroll"><table className="c-tbl"><thead><tr><th>LB model</th><th>Provider model</th><th>Input $/M</th><th>Cached $/M</th><th>Output $/M</th><th>Context</th><th>Quantization</th><th>Price source</th><th>Lock price</th><th>Enabled</th><th></th></tr></thead><tbody>
      {form.models.map((m, i) => <tr key={i}>
        <td><input value={m.lb_model} placeholder="lb model name" onChange={e => updateModel(i, { lb_model: e.target.value })} /></td>
        <td><input value={m.provider_model} list="cloud-provider-model-ids" placeholder="provider model id" onChange={e => updateModel(i, { provider_model: e.target.value })} /></td>
        <td><input type="number" min={0} step={0.000001} value={m.input_usd_per_m} onChange={e => editPrice(i, { input_usd_per_m: Number(e.target.value) })} /></td>
        <td><input type="number" min={0} step={0.000001} value={m.cached_usd_per_m} onChange={e => editPrice(i, { cached_usd_per_m: Number(e.target.value) })} /></td>
        <td><input type="number" min={0} step={0.000001} value={m.output_usd_per_m} onChange={e => editPrice(i, { output_usd_per_m: Number(e.target.value) })} /></td>
        <td><input type="number" min={0} value={m.context_limit || 0} onChange={e => updateModel(i, { context_limit: Number(e.target.value) })} /></td>
        <td><input value={m.quantization || ""} placeholder="e.g. fp4" onChange={e => updateModel(i, { quantization: e.target.value || undefined })} /></td>
        <td className="c-mono">{priceSourceText(m.price_source, m.price_at)}{m.price_error && <div className="c-step bad">{m.price_error}</div>}</td>
        <td><button className={`c-toggle ${m.price_locked ? "" : "off"}`} aria-pressed={Boolean(m.price_locked)} onClick={() => updateModel(i, { price_locked: !m.price_locked })}>{m.price_locked ? "Locked" : "Unlocked"}<i /></button></td>
        <td><button className={`c-toggle ${m.disabled ? "off" : ""}`} aria-pressed={!m.disabled} onClick={() => updateModel(i, { disabled: !m.disabled })}>{m.disabled ? "Off" : "On"}<i /></button></td>
        <td><button className="c-btn danger" onClick={() => removeModel(i)}>Remove</button></td>
      </tr>)}
      {!form.models.length && <tr><td colSpan={11}><div className="c-empty">No models mapped yet. Add one by hand, or fetch the provider's catalog above and check the ones to use.</div></td></tr>}
    </tbody></table></div>
    <datalist id="cloud-provider-model-ids">{providerModelIds.map(id => <option value={id} key={id} />)}</datalist>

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
      <span>Models</span><b>{p.models.length ? p.models.map(m => <span className="c-chip" style={m.disabled ? { opacity: .5, textDecoration: "line-through" } : undefined} title={`${priceTitle(m)}${m.disabled ? " · disabled: takes no requests" : ""}`} key={m.lb_model}>{m.lb_model} → {m.provider_model}{m.quantization ? ` · ${m.quantization}` : ""}</span>) : "no models mapped"}</b>
      <span>Slots</span><b>{p.slots}</b>
      <span>Catalog</span><b>{p.catalog_at ? when(p.catalog_at) : "not fetched yet"}</b>
      <span>Spend today</span><b>{usd(p.today.spent_micros)} / {usd(p.cap_micros)}{p.today.granted_micros ? ` (+${usd(p.today.granted_micros)} granted)` : ""}</b>
      <span>Remaining</span><b className={capped ? "c-bad" : undefined}>{usd(p.remaining_micros)}</b>
      {(p.requests_per_minute || p.requests_per_day) ? <><span>Request quota</span><b>{p.requests_per_minute ? `${p.requests_last_minute ?? 0}/${p.requests_per_minute} this minute` : ""}{p.requests_per_minute && p.requests_per_day ? " · " : ""}{p.requests_per_day ? `${p.requests_started_today ?? 0}/${p.requests_per_day} today` : ""}</b></> : null}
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

const recentTone: Record<CloudProviderRecent["status"], string> = { ok: "p-run", retried: "p-wait", failed: "p-fail", cancelled: "p-idle" };
const agoText = (at: string, now: number) => { const s = Math.max(0, (now - new Date(at).getTime()) / 1000); return `${clock(s)} ago` };

/** Farm entry for a cloud provider, styled like a rig box with the same components. */
export function CloudProviderBox({ p, now, onOpen }: { p: CloudProvider; now: number; onOpen: () => void }) {
  const recent = (p.recent || []).slice(0, 8);
  const tokensToday = p.today.prompt_tokens + p.today.cached_tokens;
  const cachedShare = tokensToday ? Math.round((p.today.cached_tokens / tokensToday) * 100) : 0;
  const capped = p.remaining_micros <= 0;
  return <button className={`c-rig ${p.enabled ? "" : "off"}`} onClick={onOpen}>
    <div className="c-rig-h"><div><b>{p.label}</b><span className="c-sub">Cloud provider · {p.id}</span></div><div className="c-rig-pills"><span className={`c-pill ${p.ready ? "p-run" : p.enabled ? "p-wait" : "p-idle"}`}>{p.ready ? "Ready" : p.enabled ? "Not ready" : "Off"}</span></div></div>
    <div className="c-rig-gpus">
      {recent.map((r, i) => <div className="c-rg" key={i}>
        <span>{agoText(r.at, now)} · {r.lb_model}</span>
        <em><span className={`c-pill ${recentTone[r.status]}`}>{r.status}</span> {usd(r.cost_micros)} · {r.duration_ms} ms</em>
        {r.error && <span className="c-step bad" style={{ gridColumn: "1 / -1" }}>{r.error}</span>}
      </div>)}
      {!recent.length && <span className="c-sub">No requests yet today.</span>}
      <span className="c-loaded">{p.today.prompt_tokens} prompt · {p.today.cached_tokens} cached ({cachedShare}%) · {p.today.completion_tokens} completion tok today</span>
    </div>
    <div className="c-rig-f">
      <div><span className="c-lbl">In flight</span><b>{p.in_flight}/{p.slots}</b></div>
      <div><span className="c-lbl">Spend today</span><b>{usd(p.today.spent_micros)}/{usd(p.cap_micros)}{p.today.granted_micros ? ` +${usd(p.today.granted_micros)}` : ""}</b></div>
      <div><span className="c-lbl">Remaining</span><b className={capped ? "c-bad" : undefined}>{usd(p.remaining_micros)}</b></div>
      {p.requests_per_day ? <div><span className="c-lbl">Quota today</span><b>{p.requests_started_today ?? 0}/{p.requests_per_day}</b></div> : null}
      <div><span className="c-lbl">Requests</span><b>{p.today.requests}</b></div>
    </div>
  </button>;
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
      <div className="c-card-f"><span>When local cards are busy, each request goes to the cheapest provider with a free slot under its cap.</span></div>
    </section>
    {providers.length > 0 && <div className="c-two">{providers.map(p => <ProviderCard p={p} key={p.id} onEdit={() => setEditing(p)} onDisable={() => setDisabling(p)} onGrant={async (id, usdAmount) => { try { await grant(id, usdAmount) } catch (e) { setActionError((e as Error).message); throw e } }} />)}</div>}
    {disabling && <ConfirmDialog title={`Disable ${disabling.label}?`} confirmLabel="Disable" danger busy={disableBusy} error={disableError} onConfirm={() => void disable()} onCancel={() => { if (!disableBusy) { setDisabling(null); setDisableError("") } }}>
      <p><b>Stops new admissions to {disabling.label}. Running executions finish on their current route.</b></p>
      <p>Its configuration, encrypted key and spend history are kept. Edit it and turn Enabled back on to bring it back.</p>
    </ConfirmDialog>}
  </>;
}
