# usage: python3 -I offsets.py RUN_DIR
# store `top` deltas over the replay (first SRS append -> match): consumer offset updates, srs_events queries/getmore
import json,sys,os
R=sys.argv[1].rstrip('/'); L=os.path.basename(R).split('---')[1]
s=json.load(open(f"{R}/{L}/summary.json")); M=s['matchEpochMs']
tl=[json.loads(l) for l in open(f"{R}/{L}/srs-timeline.jsonl") if l.startswith('{')]
seq=lambda x:sum(x['rings'].values()); base=seq(tl[0]); F=next(x['t'] for x in tl if seq(x)>base)
p=f"{R}/nodes/store/probe/{L}/ss.jsonl"
if not os.path.exists(p): print(L,'no store probe'); sys.exit()
X=[json.loads(l) for l in open(p) if l.startswith('{')]
a=[x for x in X if x['t']<=F][-1];b=[x for x in X if x['t']<=M][-1]
g=lambda x,c,k:x['top'].get(c,{}).get(k,{}).get('count',0)
print(L,'replay %.1f s'%((M-F)/1e3),'offset updates',g(b,'srs_consumer_offsets','update')-g(a,'srs_consumer_offsets','update'),'srs_events queries',g(b,'srs_events','queries')-g(a,'srs_events','queries'),'getmore',g(b,'srs_events','getmore')-g(a,'srs_events','getmore'),'| top keys',list(b['top'].get('srs_events',{}).keys()))
