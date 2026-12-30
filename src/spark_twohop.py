"""Two-hop self-join on the fly brain (A->B->C), measured per Spark task."""
import json,glob,os,shutil,statistics as st,sys,time
from pyspark.sql import SparkSession, functions as F
data=sys.argv[1]; reps=int(sys.argv[2]) if len(sys.argv)>2 else 3
LOG='/tmp/flyev'; shutil.rmtree(LOG,ignore_errors=True); os.makedirs(LOG)
def session(name,**conf):
    b=(SparkSession.builder.master('local[4]').appName(name).config('spark.driver.memory','8g').config('spark.ui.enabled','false')
       .config('spark.eventLog.enabled','true').config('spark.eventLog.dir','file://'+LOG).config('spark.eventLog.rolling.enabled','false').config('spark.eventLog.compress','false')
       .config('spark.sql.shuffle.partitions','200').config('spark.sql.autoBroadcastJoinThreshold','-1'))
    for k,v in conf.items(): b=b.config(k.replace('__','.'),v)
    s=b.getOrCreate(); s.sparkContext.setLogLevel('ERROR'); return s
def twohop(s,salt=0,parts=200):
    e=s.read.parquet(data).where('syn_count>=5').selectExpr('pre','post','syn_count syn')
    l=e.selectExpr('post b','pre a','syn s1'); r=e.selectExpr('pre b','post c','syn s2'); on=['b']
    if salt:
        i=l.groupBy('b').agg(F.count('*').alias('i')); o=r.groupBy('b').agg(F.count('*').alias('o'))
        hot=[x.b for x in i.join(o,'b').where(F.col('i')*F.col('o')>1_500_000).collect()]
        l=l.withColumn('salt',F.when(F.col('b').isin(hot),F.pmod(F.xxhash64('a'),F.lit(salt))).otherwise(F.lit(0)).cast('int'))
        r=r.withColumn('salt',F.explode(F.when(F.col('b').isin(hot),F.sequence(F.lit(0),F.lit(salt-1))).otherwise(F.array(F.lit(0)))))
        on=['b','salt']; print('hot keys',len(hot))
    return l.join(r,on).groupBy(F.spark_partition_id().alias('p')).agg(F.count('*').alias('n'),F.sum(F.least('s1','s2')).alias('chk'))
def tasks(path):
    T={}
    for line in open(path):
        ev=json.loads(line)
        if ev['Event']=='SparkListenerTaskEnd':
            m=ev.get('Task Metrics') or {}; sr=m.get('Shuffle Read Metrics',{})
            T.setdefault(ev['Stage ID'],[]).append((sr.get('Total Records Read',0),sr.get('Local Bytes Read',0),m.get('Executor Run Time',0)))
    return T
runs=[('baseline',dict(spark__sql__adaptive__enabled='false'),0),
 ('aqe_default',dict(spark__sql__adaptive__enabled='true'),0),
 ('aqe_eager',dict(spark__sql__adaptive__enabled='true',spark__sql__adaptive__coalescePartitions__enabled='false',spark__sql__adaptive__skewJoin__skewedPartitionThresholdInBytes='100KB',spark__sql__adaptive__advisoryPartitionSizeInBytes='100KB'),0),
 ('aqe_control_factor1_2',dict(spark__sql__adaptive__enabled='true',spark__sql__adaptive__coalescePartitions__enabled='false',spark__sql__adaptive__skewJoin__skewedPartitionThresholdInBytes='100KB',spark__sql__adaptive__skewJoin__skewedPartitionFactor='1.2',spark__sql__adaptive__advisoryPartitionSizeInBytes='100KB'),0),
 ('parts_800',dict(spark__sql__adaptive__enabled='false',spark__sql__shuffle__partitions='800'),0),
 ('salted_32',dict(spark__sql__adaptive__enabled='false'),32)]
out=[]
for name,conf,salt in runs:
  for rep in range(reps):
    s=session(name,**conf); s.range(10).count()
    q=twohop(s,salt); t=time.time(); rows=q.collect(); wall=time.time()-t
    plan=q._jdf.queryExecution().executedPlan().toString(); app=s.sparkContext.applicationId; s.stop()
    T=tasks(glob.glob(f'{LOG}/{app}*')[0]); J=max(T.values(),key=lambda v:sum(x[0] for x in v))
    ns=[r.n for r in rows]; d=[x[2]/1000 for x in J]; rec=[x[0] for x in J]
    res=dict(run=name,rep=rep,wall=round(wall,2),tasks=len(J),in_rows=sum(rec),in_max=max(rec),in_med=st.median(rec),out_rows=sum(ns),chk=sum(r.chk for r in rows),out_max=max(ns),out_med=st.median(ns),t_max=max(d),t_med=st.median(d),t_sum=round(sum(d),1),skew_flag='skew=true' in plan)
    print(res,flush=True); out.append(res)
    if rep==0 and name in('baseline','salted_32'): json.dump(dict(ins=rec,outs=ns,dur=d),open(f'tasks_{name}.json','w'))
json.dump(out,open('spark_results.json','w'),indent=1)
