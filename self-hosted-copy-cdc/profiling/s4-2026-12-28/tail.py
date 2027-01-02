# usage: python3 -I tail.py RUN_DIR
# capture end and tail (capture end -> target match), then capture/target rate per 5 s from the first SRS append
import json,sys,os
R=sys.argv[1].rstrip('/'); L=os.path.basename(R).split('---')[1]
s=json.load(open(f"{R}/{L}/summary.json")); T0=s['startEpochMs']; M=s['matchEpochMs']
tl=[json.loads(l) for l in open(f"{R}/{L}/srs-timeline.jsonl") if l.startswith('{')]
seq=lambda x:sum(x['rings'].values())
base=seq(tl[0]); fin=seq(tl[-1])
first=next(x['t'] for x in tl if seq(x)>base)
cend=next(x['t'] for x in tl if seq(x)>=fin)
print(L,'start->firstAppend %.1f s'%((first-T0)/1e3),'replay %.1f s'%((M-first)/1e3),'capture first->end %.1f s'%((cend-first)/1e3),'tail capEnd->match %.3f s'%((M-cend)/1e3), 'events',fin-base)
step=5
def at(t):
    v=[x for x in tl if x['t']<=t]; return v[-1] if v else tl[0]
t=first
while t<M:
    a=at(t);b=at(min(t+step*1000,M))
    dt=(b['t']-a['t'])/1e3 or 1
    print('+%5.1f cap %6.0f/s tgt %6.0f/s lag %7d'%((t-first)/1e3,(seq(b)-seq(a))/dt,(b['targetUpdates']-a['targetUpdates'])/dt,(seq(b)-base)-b['targetUpdates']))
    t+=step*1000
