export type Sample = {mode:string; tasks:number; thieves:number;capacity:number;work:number;seconds:number;tasksPerSecond:number;peakRssBytes:number;duplicates:number;missing:number;invalid:number;exactOnce:boolean;atomicsLockFree:boolean;completedByWorker:number[]}
export type TaskResult = {id:number;state:'completed'|'cancelled'|'rejected';value:string;worker:number;readyToClaimNs:number}
export type SchedulerSample = {shape:string;tasks:number;workers:number;capacity:number;producers:number;shortWork:number;longWork:number;cancelMod:number;seed:number;wallSeconds:number;cpuSeconds:number;tasksPerSecond:number;p99ReadyToClaimUs:number;peakRssBytes:number;completed:number;cancelled:number;rejected:number;mismatches:number;steals:number;checksum:string;expectedChecksum:string;exactOnce:boolean;completedByWorker:number[];taskResults?:TaskResult[]}
export type SchedulerBenchmark = {shape:string;tasks:number;workers:number;capacity:number;producers:number;shortWork:number;longWork:number;seed:number;samples:SchedulerSample[];medianTasksPerSecond:number;medianP99ReadyToClaimUs:number;medianCpuSeconds:number;medianPeakRssBytes:number}
export type Report = {schemaVersion:2;generatedAt:string;environment:{platform:string;machine:string;logicalCpus:number;compiler:string;flags:string[]};measurement:string;reclamation:string;aba:{fixture:string;staleCasAccepted:boolean;versionedCasAccepted:boolean;hazardPointers:boolean;epochReclamation:boolean};stress:Sample[];benchmarks:{mode:string;thieves:number;work:number;samples:Sample[];medianTasksPerSecond:number}[];scheduler:{measurement:string;detail:SchedulerSample[];benchmarks:SchedulerBenchmark[]}}
export function parseReport(raw:unknown):Report {
 const r=raw as Report
 if(!r||r.schemaVersion!==2||!r.environment||!Array.isArray(r.stress)||!Array.isArray(r.benchmarks)||!r.aba||!r.scheduler||!Array.isArray(r.scheduler.detail)||!Array.isArray(r.scheduler.benchmarks))throw Error('非本项目原生报告')
 if(r.aba.hazardPointers!==false||r.aba.epochReclamation!==false)throw Error('基线不支持 HP/Epoch')
 for(const s of [...r.stress,...r.benchmarks.flatMap(b=>b.samples)]) {
  if(!s||!Number.isFinite(s.tasksPerSecond)||!Number.isFinite(s.peakRssBytes)||!Number.isInteger(s.tasks)||!Array.isArray(s.completedByWorker))throw Error('报告测量字段损坏')
  if(s.exactOnce&&(s.missing!==0||s.duplicates!==0||s.invalid!==0||s.completedByWorker.reduce((a,b)=>a+b,0)!==s.tasks))throw Error('exact-once 声明与计数冲突')
 }
 for(const s of [...r.scheduler.detail,...r.scheduler.benchmarks.flatMap(b=>b.samples)]){
  if(!s||!s.exactOnce||!Number.isInteger(s.tasks)||!Number.isFinite(s.p99ReadyToClaimUs)||!Number.isFinite(s.cpuSeconds)||!Number.isFinite(s.peakRssBytes)||s.completed+s.cancelled+s.rejected!==s.tasks||s.mismatches!==0||s.checksum!==s.expectedChecksum||!Array.isArray(s.completedByWorker)||s.completedByWorker.reduce((a,b)=>a+b,0)!==s.completed)throw Error('任务图报告与逐任务结果冲突')
  if(s.taskResults&&(s.taskResults.length!==s.tasks||s.taskResults.some((task,id)=>task.id!==id||!['completed','cancelled','rejected'].includes(task.state))))throw Error('逐任务结果损坏')
 }
 return r
}
