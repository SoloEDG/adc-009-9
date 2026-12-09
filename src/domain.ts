export type Sample = {mode:string; tasks:number; thieves:number; capacity:number; work:number; seconds:number; tasksPerSecond:number; peakRssBytes:number; duplicates:number; missing:number; invalid:number; exactOnce:boolean; atomicsLockFree:boolean; completedByWorker:number[]}
export type TaskResult = {id:number; state:'completed'|'cancelled'|'rejected'; value:string; worker:number; readyToClaimNs:number; retired?:boolean}
export type SchedulerSample = {shape:string; tasks:number; workers:number; capacity:number; producers:number; shortWork:number; longWork:number; cancelMod:number; seed:number; resultBytes:number; retention:'retain'|'release'; wallSeconds:number; cpuSeconds:number; tasksPerSecond:number; p99ReadyToClaimUs:number; peakRssBytes:number; peakLivePayloads:number; peakLivePayloadBytes:number; poolSlots:number; residentPayloadsAtEnd:number; retiredPayloads:number; releasedBytes:number; integrityFailures:number; releaseChecksumSeconds:number; residentVerifySeconds:number; completed:number; cancelled:number; rejected:number; mismatches:number; steals:number; checksum:string; expectedChecksum:string; exactOnce:boolean; completedByWorker:number[]; taskResults?:TaskResult[]}
export type SchedulerBenchmark = {shape:string; tasks:number; workers:number; capacity:number; producers:number; shortWork:number; longWork:number; seed:number; resultBytes:number; retention:'retain'|'release'; samples:SchedulerSample[]; medianTasksPerSecond:number; medianP99ReadyToClaimUs:number; medianCpuSeconds:number; medianPeakRssBytes:number}
export type RetentionMode = {shape:string; tasks:number; workers:number; capacity:number; producers:number; shortWork:number; longWork:number; seed:number; resultBytes:number; retention:'retain'|'release'; samples:SchedulerSample[]; medianTasksPerSecond:number; medianPeakRssBytes:number; medianPeakLivePayloads:number; medianPeakLivePayloadBytes:number; medianRetiredPayloads:number; medianPoolSlots:number; medianResidentVerifySeconds:number; medianReleaseChecksumSeconds:number}
export type RetentionComparison = {shape:string; tasks:number; resultBytes:number; retain:RetentionMode; release:RetentionMode & {tasksPerSecondRatioVsRetain:number; peakLivePayloadRatioVsRetain:number}}
export type Report = {schemaVersion:3; generatedAt:string; environment:{platform:string; machine:string; logicalCpus:number; compiler:string; flags:string[]}; measurement:string; reclamation:string; aba:{fixture:string; staleCasAccepted:boolean; versionedCasAccepted:boolean; hazardPointers:boolean; epochReclamation:boolean}; stress:Sample[]; benchmarks:{mode:string; thieves:number; work:number; samples:Sample[]; medianTasksPerSecond:number}[]; scheduler:{measurement:string; detail:SchedulerSample[]; benchmarks:SchedulerBenchmark[]; retention:RetentionComparison[]}}
const finite=(x:unknown):x is number=>typeof x==='number'&&Number.isFinite(x)
const integer=(x:unknown):x is number=>typeof x==='number'&&Number.isInteger(x)
export function parseReport(raw:unknown):Report {
 const r=raw as Report
 if(!r||r.schemaVersion!==3||!r.environment||!Array.isArray(r.stress)||!Array.isArray(r.benchmarks)||!r.aba||!r.scheduler||!Array.isArray(r.scheduler.detail)||!Array.isArray(r.scheduler.benchmarks)||!Array.isArray(r.scheduler.retention))throw Error('非本项目原生报告')
 if(r.aba.hazardPointers!==false||r.aba.epochReclamation!==false)throw Error('基线不支持 HP/Epoch')
 for(const s of [...r.stress,...r.benchmarks.flatMap(b=>b.samples)]) {
  if(!s||!finite(s.tasksPerSecond)||!finite(s.peakRssBytes)||!integer(s.tasks)||!Array.isArray(s.completedByWorker))throw Error('报告测量字段损坏')
  if(s.exactOnce&&(s.missing!==0||s.duplicates!==0||s.invalid!==0||s.completedByWorker.reduce((a,b)=>a+b,0)!==s.tasks))throw Error('exact-once 声明与计数冲突')
 }
 for(const s of [...r.scheduler.detail,...r.scheduler.benchmarks.flatMap(b=>b.samples)]){
  if(!s||!s.exactOnce||!integer(s.tasks)||!finite(s.p99ReadyToClaimUs)||!finite(s.cpuSeconds)||!finite(s.peakRssBytes)||s.completed+s.cancelled+s.rejected!==s.tasks||s.mismatches!==0||s.checksum!==s.expectedChecksum||!Array.isArray(s.completedByWorker)||s.completedByWorker.reduce((a,b)=>a+b,0)!==s.completed)throw Error('任务图报告与逐任务结果冲突')
  if(!integer(s.resultBytes)||s.resultBytes<0||(s.retention!=='retain'&&s.retention!=='release')||!integer(s.peakLivePayloads)||!integer(s.peakLivePayloadBytes)||!integer(s.poolSlots)||!integer(s.retiredPayloads)||!integer(s.integrityFailures)||!finite(s.residentVerifySeconds)||!finite(s.releaseChecksumSeconds))throw Error('结果生命周期字段损坏')
  if(s.integrityFailures!==0)throw Error('宽结果完整性校验失败')
  if(s.retention==='retain'){
   if(s.retiredPayloads!==0)throw Error('retain 模式不应提前退役结果')
   if(s.resultBytes>0&&s.peakLivePayloads!==s.completed)throw Error('retain 模式宽结果峰值应等于完成任务数')
  }
  if(s.retention==='release'&&s.resultBytes>0&&s.peakLivePayloads>s.tasks)throw Error('活跃结果数不能超过任务总数')
  if(s.taskResults&&(s.taskResults.length!==s.tasks||s.taskResults.some((task,id)=>task.id!==id||!['completed','cancelled','rejected'].includes(task.state))))throw Error('逐任务结果损坏')
 }
 for(const c of r.scheduler.retention){
  if(!c||c.retain.tasks!==c.release.tasks||c.retain.resultBytes!==c.resultBytes||c.release.resultBytes!==c.resultBytes)throw Error('保留对比负载不一致')
  if(c.retain.retention!=='retain'||c.release.retention!=='release')throw Error('保留对比模式标记错误')
  if(![...c.retain.samples,...c.release.samples].every(s=>s.exactOnce&&s.integrityFailures===0))throw Error('保留对比存在失败采样')
  if(c.release.medianPeakLivePayloads>c.retain.medianPeakLivePayloads)throw Error('释放模式峰值不应高于全保留模式')
  if(c.retain.medianRetiredPayloads!==0)throw Error('全保留模式不应有退役结果')
  if(!finite(c.release.tasksPerSecondRatioVsRetain)||!finite(c.release.peakLivePayloadRatioVsRetain))throw Error('保留对比派生指标损坏')
 }
 return r
}
