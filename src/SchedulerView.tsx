import type {Report} from './domain'

export default function SchedulerView({scheduler}:{scheduler:Report['scheduler']}){
 return <>
  <h2>真实任务图调度</h2>
  <p>{scheduler.measurement}</p>
  <div className="table-wrap"><table><thead><tr><th>负载</th><th>任务 / worker / 容量</th><th>吞吐中位任务/秒</th><th>p99 就绪到领取</th><th>进程 CPU 中位</th><th>进程 RSS 中位</th><th>重复</th></tr></thead><tbody>
   {scheduler.benchmarks.map(b=><tr key={b.shape}><td>{b.shape}</td><td>{b.tasks.toLocaleString()} / {b.workers} / {b.capacity}</td><td>{Math.round(b.medianTasksPerSecond).toLocaleString()}</td><td>{b.medianP99ReadyToClaimUs.toFixed(2)} µs</td><td>{b.medianCpuSeconds.toFixed(3)} s</td><td>{(b.medianPeakRssBytes/1048576).toFixed(2)} MiB</td><td>{b.samples.length}</td></tr>)}
  </tbody></table></div>
  <h2 className="scheduler-subhead">逐任务状态与串行对照</h2>
  {scheduler.detail.map(d=><section className="scheduler-detail" key={`${d.shape}-${d.cancelMod}`}><p>{d.shape} · {d.tasks} 项 · 完成 {d.completed} / 取消 {d.cancelled} / 拒绝 {d.rejected} · 结果差异 {d.mismatches} · 窃取成功 {d.steals} · {d.exactOnce?'PASS':'FAIL'}</p><div className="table-wrap"><table><thead><tr><th>ID</th><th>最终状态</th><th>结果</th><th>Worker</th><th>就绪到领取</th></tr></thead><tbody>
   {d.taskResults?.map(task=><tr key={task.id}><td>{task.id}</td><td>{task.state}</td><td className="mono">{task.state==='completed'?task.value:'—'}</td><td>{task.worker<0?'—':task.worker}</td><td>{task.state==='completed'?(task.readyToClaimNs/1000).toFixed(2)+' µs':'—'}</td></tr>)}
  </tbody></table></div></section>)}
 </>
}
