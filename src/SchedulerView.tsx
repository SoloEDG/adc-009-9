import type {Report} from './domain'

const mib=(bytes:number)=>`${(bytes/1048576).toFixed(2)} MiB`
export default function SchedulerView({scheduler}:{scheduler:Report['scheduler']}){
 return <>
  <h2>真实任务图调度</h2>
  <p>{scheduler.measurement}</p>
  <div className="table-wrap"><table><thead><tr><th>负载</th><th>任务 / worker / 容量</th><th>吞吐中位任务/秒</th><th>p99 就绪到领取</th><th>进程 CPU 中位</th><th>进程 RSS 中位</th><th>重复</th></tr></thead><tbody>
   {scheduler.benchmarks.map(b=><tr key={b.shape}><td>{b.shape}</td><td>{b.tasks.toLocaleString()} / {b.workers} / {b.capacity}</td><td>{Math.round(b.medianTasksPerSecond).toLocaleString()}</td><td>{b.medianP99ReadyToClaimUs.toFixed(2)} µs</td><td>{b.medianCpuSeconds.toFixed(3)} s</td><td>{mib(b.medianPeakRssBytes)}</td><td>{b.samples.length}</td></tr>)}
  </tbody></table></div>
  <h2 className="scheduler-subhead">结果生命周期：全保留 vs 最后消费者后释放</h2>
  <p>相同任务数与结果体字节数下，retain 把每个宽结果保留到整轮结束；release 在最后一个实际后继消费者终态后回收缓冲，仅保留紧凑摘要。表中同时给出进程 RSS、调度器自测的活跃结果体峰值与结果回查耗时。</p>
  <div className="table-wrap"><table><thead><tr><th>图形状</th><th>模式</th><th>任务 / 结果体</th><th>活跃结果体峰值</th><th>活跃字节峰值</th><th>池槽位</th><th>退役结果</th><th>吞吐中位</th><th>驻留回查耗时</th><th>退役校验耗时</th><th>RSS 中位</th></tr></thead><tbody>
   {scheduler.retention.flatMap(c=>[
    <tr key={`${c.shape}-retain`}><td>{c.shape}</td><td>retain</td><td>{c.tasks.toLocaleString()} / {c.resultBytes} B</td><td>{c.retain.medianPeakLivePayloads.toLocaleString()}</td><td>{mib(c.retain.medianPeakLivePayloadBytes)}</td><td>{c.retain.medianPoolSlots.toLocaleString()}</td><td>{c.retain.medianRetiredPayloads}</td><td>{Math.round(c.retain.medianTasksPerSecond).toLocaleString()}</td><td>{c.retain.medianResidentVerifySeconds.toFixed(4)} s</td><td>{c.retain.medianReleaseChecksumSeconds.toFixed(4)} s</td><td>{mib(c.retain.medianPeakRssBytes)}</td></tr>,
    <tr key={`${c.shape}-release`}><td>{c.shape}</td><td>release</td><td>{c.tasks.toLocaleString()} / {c.resultBytes} B</td><td>{c.release.medianPeakLivePayloads.toLocaleString()} <span className="muted">({c.release.peakLivePayloadRatioVsRetain.toFixed(3)}×)</span></td><td>{mib(c.release.medianPeakLivePayloadBytes)}</td><td>{c.release.medianPoolSlots.toLocaleString()}</td><td>{c.release.medianRetiredPayloads.toLocaleString()}</td><td>{Math.round(c.release.medianTasksPerSecond).toLocaleString()} <span className="muted">({c.release.tasksPerSecondRatioVsRetain.toFixed(2)}×)</span></td><td>{c.release.medianResidentVerifySeconds.toFixed(4)} s</td><td>{c.release.medianReleaseChecksumSeconds.toFixed(4)} s</td><td>{mib(c.release.medianPeakRssBytes)}</td></tr>
   ])}
  </tbody></table></div>
  <h2 className="scheduler-subhead">逐任务状态与串行对照</h2>
  {scheduler.detail.map(d=><section className="scheduler-detail" key={`${d.shape}-${d.cancelMod}`}><p>{d.shape} · {d.tasks} 项 · 结果体 {d.resultBytes} B · {d.retention} · 完成 {d.completed} / 取消 {d.cancelled} / 拒绝 {d.rejected} · 结果差异 {d.mismatches} · 完整性失败 {d.integrityFailures} · 退役 {d.retiredPayloads} · 窃取成功 {d.steals} · {d.exactOnce?'PASS':'FAIL'}</p><div className="table-wrap"><table><thead><tr><th>ID</th><th>最终状态</th><th>结果摘要</th><th>宽结果体</th><th>Worker</th><th>就绪到领取</th></tr></thead><tbody>
   {d.taskResults?.map(task=><tr key={task.id}><td>{task.id}</td><td>{task.state}</td><td className="mono">{task.state==='completed'?task.value:'—'}</td><td>{task.retired?'已退役·摘要保留':'驻留'}</td><td>{task.worker<0?'—':task.worker}</td><td>{task.state==='completed'?(task.readyToClaimNs/1000).toFixed(2)+' µs':'—'}</td></tr>)}
  </tbody></table></div></section>)}
 </>
}
