import type { Accelerator, AcceleratorReservation, CardUse, FleetNode, ModelPool, Overview, Target, Workload } from "./types";

export const emptyOverview:Overview={nodes:[],targets:[],workloads:[],events:[],model_residencies:[],residency_transitions:[],budget_reservations:[],scheduler_learning_samples:[],interference_profiles:[],performance_profiles:[],transition_plans:[],node_commands:[],incidents:[],notifications:[]};
export const activeStatuses=new Set(["queued","waiting","admitted","starting","running","cancel_requested","yielding","checkpointing"]);
export const waitingStatuses=new Set(["queued","waiting","admitted","starting","pending_approval"]);
export const terminalStatuses=new Set(["succeeded","failed","cancelled","rejected"]);

export const gb=(mb:number)=>`${(mb/1024).toFixed(mb>=10240?0:1)} GB`;
export const rate=(bytes?:number)=>bytes===undefined?"not reported":bytes>=1e9?`${(bytes/1e9).toFixed(2)} GB/s`:bytes>=1e6?`${(bytes/1e6).toFixed(1)} MB/s`:bytes>=1e3?`${(bytes/1e3).toFixed(1)} KB/s`:`${Math.round(bytes)} B/s`;
export const duration=(seconds?:number)=>seconds===undefined?"not reported":seconds>=86400?`${Math.floor(seconds/86400)}d ${Math.floor(seconds%86400/3600)}h`:seconds>=3600?`${Math.floor(seconds/3600)}h ${Math.floor(seconds%3600/60)}m`:`${Math.floor(seconds/60)}m`;
export const kTokens=(n:number)=>n>=1024?`${Math.round(n/1024)}K`:`${n}`;
export const poolText=(pool:ModelPool)=>`${kTokens(pool.pool_tokens)} pool · ${pool.slots} slots`;
export const maxRequest=(target:Target)=>{const pools=Object.values(target.model_pools||{});return pools.length?Math.max(...pools.map(pool=>pool.max_request_tokens)):0};
export const shortId=(id:string)=>id.length>20?`${id.slice(0,7)}…${id.slice(-4)}`:id;
export const when=(value?:string)=>value?new Date(value).toLocaleString():"—";
export const timeOf=(value?:string)=>value?new Date(value).toLocaleTimeString([], {hour:"2-digit",minute:"2-digit",second:"2-digit",hourCycle:"h23"}):"—";
export const tps=(value?:number)=>!value?"–":value>=1000?`${(value/1000).toFixed(1)}K`:value>=100?value.toFixed(0):value.toFixed(1);
export const usd=(micros?:number)=>`$${((micros||0)/1_000_000).toFixed(2)}`;

/** m:ss or h:mm:ss, like ComfyUI's queue timer. */
export function clock(seconds:number){const s=Math.max(0,Math.floor(seconds)),h=Math.floor(s/3600),m=Math.floor(s%3600/60),x=s%60;return (h?`${h}:${String(m).padStart(2,"0")}`:`${m}`)+`:${String(x).padStart(2,"0")}`}
export function median(values:number[]){const sorted=values.filter(v=>v>0).sort((a,b)=>a-b);return sorted.length?sorted[Math.floor(sorted.length/2)]:0}
export const sum=(values:number[])=>values.reduce((n,v)=>n+v,0);

/** "NVIDIA GeForce RTX 4070 SUPER" -> "RTX 4070 SUPER"; "AMD Radeon 780M Graphics" -> "Radeon 780M". */
export function gpuName(model:string){return model.replace(/^NVIDIA\s+(GeForce\s+)?/i,"").replace(/^AMD\s+(Radeon\s+(?=RX))?/i,"").replace(/\s+Graphics$/i,"").trim()}
/** Compact chip label: "4070S", "6900XT", "780M". */
export function gpuChip(model:string){const name=gpuName(model).replace(/^(RTX|GTX|RX|Radeon|Arc)\s+/i,"");return name.replace(/\s+SUPER$/i,"S").replace(/\s+Ti$/i,"Ti").replace(/\s+XT$/i,"XT").replace(/\s+/g,"")}
export function gpuIndex(gpu:Accelerator){const match=gpu.id.match(/gpu(\d+)$/);return match?Number(match[1]):0}

// A node that never reported GPUs (e.g. a fresh worker whose only card needs
// a reset) arrives with accelerators null; everything here maps over it.
export const normalizeNodes=(nodes:FleetNode[]|null|undefined)=>(nodes||[]).map(node=>node.accelerators?node:{...node,accelerators:[]});
export const nodeOf=(nodes:FleetNode[],acceleratorID?:string)=>nodes.find(node=>node.accelerators.some(gpu=>gpu.id===acceleratorID));
export const targetGPUs=(target:Target)=>[target.accelerator_id,...(target.companion_accelerator_ids||[])].filter((id):id is string=>Boolean(id));
export const nodeTargets=(node:FleetNode,targets:Target[])=>targets.filter(target=>targetGPUs(target).some(id=>node.accelerators.some(gpu=>gpu.id===id)));
export const jobAccelerator=(job:Workload)=>job.plan?.accelerator_id||job.decision?.accelerator_id;
export const jobTarget=(job:Workload)=>job.plan?.target_id||job.decision?.target_id;
export const nodeJobs=(node:FleetNode,jobs:Workload[])=>jobs.filter(job=>node.accelerators.some(gpu=>gpu.id===jobAccelerator(job)));
/** A route name without its node prefix: cmp170-node-cmp170-llm-split -> llm-split. */
export function routeName(target:Target,node?:FleetNode){let id=target.id;if(node){id=id.replace(new RegExp(`^${node.id}-`),"").replace(new RegExp(`^${node.name}-`),"")}return id||target.id}

export const cardUseOrder:CardUse[]=["llm","comfy","speech","mining"];
/** Normalized uses of a card's reservation; falls back to the legacy single reserved_for. Empty = any work. */
export function cardUses(r?:AcceleratorReservation|null):CardUse[]{
  if(!r)return [];
  const raw:CardUse[]=Array.isArray(r.uses)?r.uses:r.reserved_for&&r.reserved_for!=="none"?[r.reserved_for]:[];
  return cardUseOrder.filter(u=>raw.includes(u));
}
/** Uses of one card from the overview's reservation list. */
export const cardUsesOf=(data:Pick<Overview,"accelerator_reservations">,card:string)=>cardUses(data.accelerator_reservations?.find(r=>r.accelerator_id===card));
/** A card serves a work kind when nothing is ticked or that kind is ticked. */
export const cardServes=(uses:CardUse[],kind:Exclude<CardUse,"mining">)=>uses.length===0||uses.includes(kind);
export const cardUseLabel:Record<CardUse,string>={llm:"LLMs",comfy:"ComfyUI",speech:"Speech",mining:"Mining"};
