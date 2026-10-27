import React from "react";
import type { FleetNode, Overview, Target, Workload } from "./types";
import { activeStatuses, clock, gpuChip, jobTarget, median, nodeOf, routeName, shortId, targetGPUs, timeOf, tps, waitingStatuses } from "./helpers";

const kinds:Record<string,string>={"llm.chat":"Chat","llm.completion":"Completion","llm.responses":"Responses","llm.embeddings":"Embeddings","comfy.workflow":"Workflow","incident_verification":"Verifier"};

/** What recent finished jobs of each model looked like: the basis for "done in". */
/** Answer lengths are spread out, so keep steps: median, 90th percentile, longest. */
export type Typical = Map<string,{tokens:number;p90:number;longest:number;samples:number;durationMs:number;decode:number}>;
export function typicalByModel(jobs:Workload[]):Typical{
  const rows=new Map<string,Workload[]>();
  for(const job of jobs){if(job.status!=="succeeded"||!job.execution?.performance)continue;const key=jobModel(job);rows.set(key,[...(rows.get(key)||[]),job])}
  const out:Typical=new Map();
  rows.forEach((list,key)=>{
    const lengths=list.map(j=>j.execution!.performance!.completion_tokens||0).filter(n=>n>0).sort((a,b)=>a-b);
    const at=(q:number)=>lengths.length?lengths[Math.min(lengths.length-1,Math.floor(q*lengths.length))]:0;
    out.set(key,{tokens:at(.5),p90:at(.9),longest:lengths[lengths.length-1]||0,samples:lengths.length,durationMs:median(list.map(j=>j.execution!.performance!.duration_ms||0)),decode:median(list.map(j=>j.execution!.performance!.decode_tps||0))});
  });
  return out;
}

/** Failed only because the controller restarted mid-run: not the job's fault. */
export const interrupted=(job:Workload)=>/controller restarted/i.test(job.error||"");

export const jobModel=(job:Workload)=>job.plan?.model||(job.request as {requirements?:{model?:string}}).requirements?.model||"–";
export const jobKind=(job:Workload)=>kinds[job.request.workload_type]||job.request.workload_type;
const seconds=(from?:string,now=Date.now())=>from?(now-new Date(from).getTime())/1000:0;

// Each running job's own pace, from the counts the console sees on each poll
// (the last minute of them): the elapsed time also covers reading the prompt,
// so tokens/elapsed would understate how fast it is writing now.
const paceSamples=new Map<string,{t:number;n:number}[]>();
function pace(id:string,count:number,now:number):number{
  const list=paceSamples.get(id)||[];
  if(!list.length||list[list.length-1].n!==count)list.push({t:now,n:count});
  while(list.length>2&&now-list[0].t>60_000)list.shift();
  paceSamples.set(id,list);
  const first=list[0],last=list[list.length-1];
  return last.t-first.t>=4000&&last.n>first.n?(last.n-first.n)/((last.t-first.t)/1000):0;
}

export type JobView = {
  job:Workload; kind:string; model:string; rig?:FleetNode; target?:Target; gpus:string[];
  state:"run"|"wait"|"done"|"fail"|"cancel"; pct:number; line:string; speed:string; liveTPS:number;
  doneIn?:number; doneNote:string; startsIn?:number; elapsedFrom?:string; interrupted?:boolean;
};

/** Scheduler blocker text in plain words. A calibration holds a rig's cards
 *  until it ends, so name the rig rather than its id. */
export function plainBlocker(blocker:string,nodes:FleetNode[]){
  const m=blocker.match(/active calibration on node (\S+)/);
  if(!m)return blocker;
  const node=nodes.find(n=>n.id===m[1]);
  return `${node?.name||m[1]} is calibrating its cards; starts when the run ends`;
}

/** Everything a job row shows, from the overview row alone. */
export function describeJob(job:Workload,data:Overview,typical:Typical,now:number):JobView{
  const target=data.targets.find(t=>t.id===jobTarget(job));
  const rig=nodeOf(data.nodes,job.plan?.accelerator_id||job.decision?.accelerator_id);
  const gpus=(target?targetGPUs(target):[job.plan?.accelerator_id].filter(Boolean) as string[]).map(id=>{const gpu=data.nodes.flatMap(n=>n.accelerators).find(g=>g.id===id);return gpu?gpuChip(gpu.model):id});
  const model=jobModel(job), typ=typical.get(model);
  const startedAt=job.execution?.started_at||job.started_at;
  const view:JobView={job,kind:jobKind(job),model,rig,target,gpus,state:"done",pct:0,line:"",speed:"–",liveTPS:0,doneNote:""};
  const perf=job.execution?.performance;
  if(job.status==="succeeded"){
    view.pct=100;view.line=`finished ${timeOf(job.finished_at)}`;
    if(perf?.decode_tps)view.speed=`${tps(perf.decode_tps)} tok/s`;
    view.doneNote=perf?.duration_ms?`took ${clock(perf.duration_ms/1000)}`:job.finished_at&&startedAt?`took ${clock((new Date(job.finished_at).getTime()-new Date(startedAt).getTime())/1000)}`:"done";
    return view;
  }
  if(job.status==="failed"&&interrupted(job)){view.state="cancel";view.interrupted=true;view.line="interrupted when the controller restarted; the client can resend it";view.doneNote=`interrupted ${timeOf(job.finished_at)}`;return view}
  if(job.status==="failed"||job.status==="rejected"){view.state="fail";view.line=job.error||job.decision?.blocker||"failed";view.doneNote=job.finished_at&&startedAt?`failed after ${clock((new Date(job.finished_at).getTime()-new Date(startedAt).getTime())/1000)}`:"failed";return view}
  if(job.status==="cancelled"){view.state="cancel";view.line=job.error||"cancelled";view.doneNote=`cancelled ${timeOf(job.finished_at)}`;return view}
  if(waitingStatuses.has(job.status)||!activeStatuses.has(job.status)||!startedAt){
    view.state="wait";view.elapsedFrom=job.created_at;
    view.line=job.decision?.blocker?`waiting: ${plainBlocker(job.decision.blocker,data.nodes)}`:"waiting for a slot";
    const start=job.decision?.estimated_start?Math.max(0,(new Date(job.decision.estimated_start).getTime()-now)/1000):undefined;
    view.startsIn=start;
    const run=typ?.durationMs?typ.durationMs/1000:job.decision?.estimated_start&&job.decision.estimated_end?(new Date(job.decision.estimated_end).getTime()-new Date(job.decision.estimated_start).getTime())/1000:undefined;
    if(start!==undefined&&run!==undefined){view.doneIn=start+run;view.doneNote=`starts ~${clock(start)}, then ~${clock(run)}`}
    else if(start!==undefined){view.doneIn=start;view.doneNote="until it starts; run time not known yet"}
    else view.doneNote="no estimate yet";
    return view;
  }
  view.state="run";view.elapsedFrom=startedAt;
  const elapsed=seconds(startedAt,now);
  const current=job.progress_current||0,total=job.progress_total||0;
  if(job.request.adapter==="comfy"){
    view.pct=total?current/total*100:Math.round((job.progress||0)*100);
    view.line=total?`${job.progress_node?`node ${job.progress_node} · `:""}step ${current}/${total}`:(job.progress_stage||"running").replaceAll("_"," ");
    if(total&&current>0){const per=elapsed/current;view.speed=`${per.toFixed(1)} s/step`;view.doneIn=per*(total-current);view.doneNote="from step time"}
    else if(job.decision?.estimated_end){view.doneIn=Math.max(0,(new Date(job.decision.estimated_end).getTime()-now)/1000);view.doneNote="scheduler estimate"}
    return view;
  }
  // Speech: current/total are seconds of audio (the speech server reports
  // Parakeet, Cohere and whisper.cpp as they go; Whisper on CUDA from the
  // route's last measured speed). Speed is how many times realtime.
  if(job.request.adapter==="speech"){
    if(job.progress_stage==="decoding"){view.line="decoding the audio";view.doneNote="starts transcribing next";return view}
    if(!total){view.line=(job.progress_stage||"working").replaceAll("_"," ");view.doneNote="no estimate yet";return view}
    view.pct=Math.min(99,current/total*100);
    view.line=`${clock(current)} of ${clock(total)} audio`;
    const rate=pace(job.request.id+":asr",current,now)||(current>0&&elapsed>1?current/elapsed:0);
    if(rate){
      view.speed=`${rate>=10?rate.toFixed(0):rate.toFixed(1)}× speed`;
      view.doneIn=Math.max(0,(total-current)/rate);
      view.doneNote="from this job's pace";
    }else view.doneNote="measuring its pace";
    return view;
  }
  // LLM. While the prompt is read, current/total are prompt tokens (from
  // llama.cpp's prompt_progress); then current is tokens written against the
  // request's limit. The answer length is unknown until the model stops, so
  // the estimate uses this model's typical answer, capped by the limit.
  const pool=target?.model_pools?.[model];
  const limit=job.request.bounds?.max_output||0;
  // Elapsed time includes reading the prompt, so measured decode speeds are
  // the better guide for how fast the rest will be written.
  const decodeRate=typ?.decode||pool?.decode_tps||0;
  const expectedTokens=(written:number)=>typ?.tokens&&typ.tokens>written?typ.tokens:Math.min(limit||1024,Math.max(written*1.1,1024));
  if(job.progress_stage==="reading prompt"){
    view.pct=total?current/total*100:0;
    view.line=total?`reading prompt ${current.toLocaleString()} / ${total.toLocaleString()} tokens`:"reading prompt";
    const readRate=pace(job.request.id+":read",current,now)||(current>0&&elapsed>2?current/elapsed:pool?.prompt_tps||0);
    if(total&&readRate){
      const readLeft=(total-current)/readRate,writeTime=decodeRate?expectedTokens(0)/decodeRate:0;
      view.speed=`${tps(readRate)} tok/s read`;
      view.doneIn=readLeft+writeTime;
      view.doneNote=`~${clock(readLeft)} to read, then ${decodeRate?`~${clock(writeTime)} to write`:"writing"}`;
    }else view.doneNote="no estimate yet";
    return view;
  }
  const live=pace(job.request.id+":write",current,now)||(current>0&&elapsed>1?current/elapsed:0);
  view.liveTPS=live;
  view.speed=live?`${tps(live)} tok/s`:"–";
  // Expected length: the next step this answer has not passed yet. It holds
  // still while the job writes (so the countdown counts down) and moves only
  // when the answer outgrows a step.
  const steps=[[typ?.tokens||0,"about this model's typical answer"],[typ?.p90||0,"longer than most of this model's answers"],[typ?.longest||0,"near the longest answer seen"],[limit,"up to the token limit"]] as const;
  const next=steps.find(([n])=>n>current*1.02);
  const expected=next?next[0]:Math.max(current+64,Math.round(current*1.1));
  view.pct=expected?Math.min(99,current/expected*100):0;
  view.line=current?`${current.toLocaleString()} of ~${expected.toLocaleString()} tokens`:"starting to write";
  const rateNow=live||decodeRate;
  if(rateNow){
    view.doneIn=Math.max(0,(expected-current)/rateNow);
    view.doneNote=next?`${next[1]}${typ?.samples?"":" (no answers seen yet)"}`:"past the limit estimate";
  }else view.doneNote="no estimate yet";
  return view;
}

const pills:Record<JobView["state"],[string,string]>={run:["Running","p-run"],wait:["Waiting","p-wait"],done:["Done","p-idle"],fail:["Failed","p-fail"],cancel:["Cancelled","p-idle"]};

export function JobTable({views,now,rigCol=true,empty,onPick}:{views:JobView[];now:number;rigCol?:boolean;empty:string;onPick?:(job:Workload)=>void}){
  if(!views.length)return <div className="c-empty">{empty}</div>;
  return <div className="c-scroll"><table className="c-tbl"><thead><tr><th>Job</th><th>Kind</th><th>Model</th>{rigCol&&<th>Rig</th>}<th>GPUs</th><th className="c-wide">Progress</th><th>Speed</th><th>Done in</th><th>Status</th></tr></thead><tbody>
    {views.map(v=>{const running=v.state==="run"||v.state==="wait";const since=v.elapsedFrom?clock((now-new Date(v.elapsedFrom).getTime())/1000):"";
      return <tr key={v.job.request.id} onClick={onPick?()=>onPick(v.job):undefined} className={onPick?"c-click":""}>
        <td className="c-mono" title={v.job.request.id}>{shortId(v.job.request.id)}</td><td>{v.kind}</td><td>{v.model}</td>
        {rigCol&&<td>{v.rig?.name||<span className="c-mono">–</span>}</td>}
        <td>{v.gpus.length?v.gpus.map(g=><span className="c-chip" key={g}>{g}</span>):<span className="c-mono">–</span>}</td>
        <td>{(v.state==="run"||v.state==="done")&&<div className="c-bar"><i className={v.job.request.adapter==="comfy"?"v":""} style={{width:`${v.pct}%`}}/></div>}
          <div className={`c-step ${v.state==="fail"?"bad":""}`}>{v.line}{running&&since?` · ${v.state==="wait"?"queued":"running"} ${since}`:""}</div></td>
        <td className={v.liveTPS||v.state==="done"&&v.speed!=="–"?"c-tps":"c-mono"}>{v.speed}</td>
        <td>{running?<><span className={`c-clock ${v.state==="wait"?"wait":""}`}>{v.doneIn!==undefined?(v.doneIn>1?`~${clock(v.doneIn)}`:"any moment"):"–"}</span><div className="c-step">{v.doneNote}</div></>:<span className="c-mono">{v.doneNote}</span>}</td>
        <td><span className={`c-pill ${pills[v.state][1]}`}>{v.interrupted?"Interrupted":pills[v.state][0]}</span></td>
      </tr>})}
  </tbody></table></div>;
}


