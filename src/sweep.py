"""Salt sweep behind the page's slider. Usage: python src/sweep.py connections.parquet"""
import json,glob,pathlib
src=(pathlib.Path(__file__).parent/'spark_twohop.py').read_text().split("runs=[")[0]
exec(src)
out={}
for salt in (1,2,4,8,16,32,64,128):
    s=session(f's{salt}',spark__sql__adaptive__enabled='false'); s.range(10).count()
    rows=twohop(s,0 if salt==1 else salt).collect(); app=s.sparkContext.applicationId; s.stop()
    T=tasks(glob.glob(f'{LOG}/{app}*')[0]); J=max(T.values(),key=lambda v:sum(x[0] for x in v))
    n={r.p:r.n for r in rows}; out[salt]=dict(rowsIn=[x[0] for x in J],rowsOut=[n.get(p,0) for p in range(200)],chk=sum(r.chk for r in rows))
    print(salt,sum(out[salt]['rowsIn']),max(out[salt]['rowsIn']),max(n.values()),sum(n.values()),out[salt]['chk'],flush=True)
json.dump(out,open('sweep.json','w'))
