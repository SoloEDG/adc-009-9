#!/usr/bin/env python3
"""Build, stress, export real native results. Each measurement uses a new process."""
import argparse,json,subprocess,platform,datetime,pathlib,statistics,os
ROOT=pathlib.Path(__file__).resolve().parent.parent
os.chdir(ROOT)
CXX=os.environ.get('CXX','clang++')
p=argparse.ArgumentParser();p.add_argument('--sanitize',choices=['address','thread']);p.add_argument('--export',default='public/native-results.json');p.add_argument('--quick',action='store_true');args=p.parse_args()
flags=['-std=c++20','-O2','-pthread','-Wall','-Wextra','-Werror']
if args.sanitize:flags=['-std=c++20','-O1','-g','-pthread','-fsanitize='+args.sanitize+(',undefined' if args.sanitize=='address' else ''),'-fno-omit-frame-pointer']
for file in ['test','runner','scheduler-test','scheduler-runner']:subprocess.run([CXX,*flags,'native/'+file+'.cpp','-o','native/'+file],check=True)
subprocess.run(['python3','native/test-cli.py','native/runner'],check=True)
subprocess.run(['native/test'],check=True)
subprocess.run(['native/scheduler-test'],check=True)
def call(*argv):
 r=subprocess.run(['native/runner',*map(str,argv)],text=True,capture_output=True,timeout=40)
 if r.returncode:raise RuntimeError(r.stdout+r.stderr)
 return json.loads(r.stdout)
aba=call('aba');stress=[]
for cap in [1,2,64]:
 for thieves in [0,1,4,8]:
  for n in [0,1,10000 if args.quick else 100000]:
   stress.append(call('atomic',n,thieves,cap,0))
rows=[]
for mode,t in [('serial',0),('mutex',1),('atomic',1),('mutex',4),('atomic',4)]:
 for work in [0,64]:
  call(mode,20000,t,1024,work) # discarded warmup process
  samples=[call(mode,100000,t,1024,work) for _ in range(3 if args.quick else 5)]
  rows.append({'mode':mode,'thieves':t,'work':work,'samples':samples,'medianTasksPerSecond':statistics.median(x['tasksPerSecond'] for x in samples)})
def schedule_call(*argv):
 r=subprocess.run(['native/scheduler-runner',*map(str,argv)],text=True,capture_output=True,timeout=40)
 if r.returncode:raise RuntimeError(r.stdout+r.stderr)
 return json.loads(r.stdout)
# Per-task detail with wide result bodies so the retired flag is observable.
scheduler_detail=[schedule_call(shape,64,4,8,2,0,64,cancel,1,256,'release') for shape,cancel in [('layered',0),('tree',17)]]
scheduler_rows=[]
for shape in ['independent','tree','layered','chain','fanout']:
 n=4096 if args.quick else 65536
 workload=(shape,n,4,128,4,0,64,0,1,0,'release')
 schedule_call(*workload)
 samples=[schedule_call(*workload) for _ in range(3 if args.quick else 5)]
 scheduler_rows.append({'shape':shape,'tasks':n,'workers':4,'capacity':128,'producers':4,'shortWork':0,'longWork':64,'seed':1,'resultBytes':0,'retention':'release','samples':samples,
  'medianTasksPerSecond':statistics.median(x['tasksPerSecond'] for x in samples),
  'medianP99ReadyToClaimUs':statistics.median(x['p99ReadyToClaimUs'] for x in samples),
  'medianCpuSeconds':statistics.median(x['cpuSeconds'] for x in samples),
  'medianPeakRssBytes':statistics.median(x['peakRssBytes'] for x in samples)})
# Lifetime comparison: identical graph/task count, wide bodies, retain-all vs
# reference-counted release. Chain exposes the flat-live-set win; fanout shows
# a root body pinned by many parallel consumers. Same-task-count pair controls.
retention_n=2048 if args.quick else 16384
retention_bytes=1024 if args.quick else 4096
retention=[]
for shape in ['chain','fanout','tree','layered','independent']:
 pair={}
 for retention_mode in ['retain','release']:
  workload=(shape,retention_n,4,128,4,0,64,0,1,retention_bytes,retention_mode)
  schedule_call(*workload)
  samples=[schedule_call(*workload) for _ in range(3 if args.quick else 5)]
  pair[retention_mode]={'shape':shape,'tasks':retention_n,'workers':4,'capacity':128,'producers':4,'shortWork':0,'longWork':64,'seed':1,'resultBytes':retention_bytes,'retention':retention_mode,'samples':samples,
   'medianTasksPerSecond':statistics.median(x['tasksPerSecond'] for x in samples),
   'medianPeakRssBytes':statistics.median(x['peakRssBytes'] for x in samples),
   'medianPeakLivePayloads':statistics.median(x['peakLivePayloads'] for x in samples),
   'medianPeakLivePayloadBytes':statistics.median(x['peakLivePayloadBytes'] for x in samples),
   'medianRetiredPayloads':statistics.median(x['retiredPayloads'] for x in samples),
   'medianPoolSlots':statistics.median(x['poolSlots'] for x in samples),
   'medianResidentVerifySeconds':statistics.median(x['residentVerifySeconds'] for x in samples),
   'medianReleaseChecksumSeconds':statistics.median(x['releaseChecksumSeconds'] for x in samples)}
 pair['release']['tasksPerSecondRatioVsRetain']=pair['release']['medianTasksPerSecond']/pair['retain']['medianTasksPerSecond']
 pair['release']['peakLivePayloadRatioVsRetain']=pair['release']['medianPeakLivePayloads']/pair['retain']['medianPeakLivePayloads']
 retention.append({'shape':shape,'tasks':retention_n,'resultBytes':retention_bytes,'retain':pair['retain'],'release':pair['release']})
report={'schemaVersion':3,'generatedAt':datetime.datetime.now(datetime.timezone.utc).isoformat(),'environment':{'platform':platform.platform(),'machine':platform.machine(),'logicalCpus':os.cpu_count(),'compiler':subprocess.check_output([CXX,'--version'],text=True).strip(),'flags':flags},'measurement':'Fresh process per sample; startup excluded; timing includes queue operations, deterministic payload, per-worker completion append and shared completion counter, thread join. RSS is whole process high-water including exact-once verification and reserved result buffers; not queue-only memory. Owner publishes in bursts and helps consume. Warmup process discarded; no CPU pinning.','reclamation':'Bounded reusable wide-result pool with reference-counted consumer lifetimes. A completed result body leaves the active working set after its last live successor reaches a terminal state; compact per-task digests are retained for final verification. Retain mode keeps every body until join and reproduces the pre-change retention baseline. Hazard pointers and epoch reclamation are NOT implemented.','aba':aba,'stress':stress,'benchmarks':rows,'scheduler':{'measurement':'Static DAG, bounded accepted in-flight tasks, four concurrent producers, per-worker owner deque and thieves. Queue latency runs from ready to claim. CPU is process user+system delta; RSS is whole-process high water. Each sample checks every completed digest against serial topological reference and folds every resident wide body against a regenerated reference; startup includes worker creation. No CPU pinning.','detail':scheduler_detail,'benchmarks':scheduler_rows,'retention':retention}}
pathlib.Path(args.export).parent.mkdir(parents=True,exist_ok=True);pathlib.Path(args.export).write_text(json.dumps(report,indent=2)+'\n')
print(f'PASS {len(stress)} queue stress cases; {len(rows)} queue benchmarks; {len(scheduler_detail)} scheduler detail cases; {len(scheduler_rows)} scheduler benchmarks; {len(retention)} retention comparisons; export {args.export}')
