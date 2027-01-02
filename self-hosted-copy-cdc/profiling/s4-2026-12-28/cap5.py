# usage: python3 -I cap5.py RUN_DIR WT_STORE_OUT WT_TARGET_OUT  (outputs of wt_timeline.py RUN_DIR 5 [target])
# capture and target rate per 5 s window aligned to server start, joined with wt_timeline util column
import json,sys,os
R=sys.argv[1].rstrip('/'); L=os.path.basename(R).split('---')[1]
s=json.load(open(f"{R}/{L}/summary.json")); T0=s['startEpochMs']; M=s['matchEpochMs']
tl=[json.loads(l) for l in open(f"{R}/{L}/srs-timeline.jsonl") if l.startswith('{')]
seq=lambda x:sum(x['rings'].values())
util={};tutil={}
for fn,d in ((sys.argv[2],util),(sys.argv[3],tutil)):
    for l in open(fn):
        p=l.split('|')
        if len(p)<4: continue
        try: w=int(p[0].split()[0]); d[w]=(float(p[2].split()[1]),int(p[2].split()[3]))
        except: pass
def at(t):
    v=[x for x in tl if x['t']<=t]; return v[-1] if v else tl[0]
steady=[];out=[]
for w in range(0,int((M-T0)/1000)+1,5):
    a=at(T0+w*1000);b=at(min(T0+(w+5)*1000,M));dt=(b['t']-a['t'])/1e3
    if dt<=0: continue
    c=(seq(b)-seq(a))/dt; g=(b['targetUpdates']-a['targetUpdates'])/dt
    u=util.get(w,(0,0));tu=tutil.get(w,(0,0))
    print('+%3d cap %6.0f tgt %6.0f | store MB/s %5.1f util %3d | target MB/s %5.1f util %3d'%(w,c,g,u[0],u[1],tu[0],tu[1]))
    if u[1]<30 and c>0 and w>=15 and dt>=4.9: steady.append((seq(b)-seq(a),dt))
n=sum(x for x,_ in steady);t=sum(y for _,y in steady)
print('steady (store util<30%%, from +15 s, full windows): %d windows, %.0f events/s'%(len(steady),n/t))
