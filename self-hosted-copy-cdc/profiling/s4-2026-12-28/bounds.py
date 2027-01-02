# usage: python3 -I bounds.py RUN_DIR
# srs_log_bounds updates during the replay, by target document
import gzip,json,sys,os,datetime,collections
R=sys.argv[1].rstrip('/'); L=os.path.basename(R).split('---')[1]; PR=f"{R}/nodes/store/probe/{L}"
s=json.load(open(f"{R}/{L}/summary.json")); M=s['matchEpochMs']
tl=[json.loads(l) for l in open(f"{R}/{L}/srs-timeline.jsonl") if l.startswith('{')]
seq=lambda x:sum(x['rings'].values()); base=seq(tl[0]); F=next(x['t'] for x in tl if seq(x)>base)
ms=lambda d:datetime.datetime.fromisoformat(d.replace('Z','+00:00')).timestamp()*1000
c=collections.Counter();mod=collections.Counter()
for l in gzip.open(f"{PR}/profile.jsonl.gz",'rt'):
    x=json.loads(l)
    if not x.get('ns','').endswith('.srs_log_bounds') or x.get('op')!='update': continue
    t=ms(x['ts']['$date'])
    if not F-1000<=t<=M+1000: continue
    q=x['command'].get('q',{});i=q.get('_id')
    key=('regex ' if isinstance(i,dict) else '')+(json.dumps(i).replace("265ab7f5b6928963f5d72193c8e5d9d8acaa9410273d18e3e5c65d0673936be8","<ring>"))+(' +fence' if 'localAppend.fence' in q else '')+(' multi' if x['command'].get('multi') else '')
    c[key]+=1;mod[key]+=x.get('nModified',0)
for k,n in c.most_common(): print(L,n,'modified',mod[k],k)
