# usage: python3 -I s5_reads.py RUN_DIR (PROFILE_ALL store profiler)
# S5 store read passes split by query shape: limit 1 = the append's existence check, limit 512 with _id projection = trim (TRIM_BATCH_SIZE), no limit = the replay reader S5
import gzip,json,sys,os,datetime,collections,statistics as st
R=sys.argv[1].rstrip('/'); L=os.path.basename(R).split('---')[1]
s=json.load(open(f"{R}/{L}/summary.json")); M=s['matchEpochMs']
tl=[json.loads(l) for l in open(f"{R}/{L}/srs-timeline.jsonl") if l.startswith('{')]
seq=lambda x:sum(x['rings'].values()); base=seq(tl[0]); F=next(x['t'] for x in tl if seq(x)>base)
P={};cur={};order=[]
for l in gzip.open(f"{R}/nodes/store/probe/{L}/profile.jsonl.gz",'rt'):
    x=json.loads(l)
    if not x.get('ns','').endswith('.srs_events'): continue
    t=datetime.datetime.fromisoformat(x['ts']['$date'].replace('Z','+00:00')).timestamp()*1000
    if not F-1000<=t<=M+1000: continue
    c=x.get('command',{})
    if x['op']=='query' and '$gte' in json.dumps(c.get('filter',{}).get('_id',{})):
        f=c['filter']['_id'];k=x['opid']
        P[k]={'t':t,'lo':f['$gte']['seq'],'hi':f['$lte']['seq'],'n':x.get('nreturned',0),'gm':0,'lim':c.get('limit'),'client':x.get('client'),'rc':(x.get('readConcern') or {}).get('level'),'txn':'txnNumber' in c,'sort':json.dumps(c.get('sort')),'proj':'projection' in c}
        order.append(k)
        if 'cursorid' in x: cur[x['cursorid']]=k
    elif x['op']=='getmore':
        k=cur.get(c.get('getMore'))
        if k is None: continue
        P[k]['n']+=x.get('nreturned',0);P[k]['gm']+=1
g=collections.defaultdict(list)
for k in order: p=P[k]; g[(p['lim'],p['rc'],p['txn'],p['sort'],p['proj'])].append(p)
for key,ps in g.items():
    n=[p['n'] for p in ps];sp=[p['hi']-p['lo']+1 for p in ps]
    print(L,key,'passes',len(ps),'docs',sum(n),'docs/pass mean %.0f median %d max %d'%(st.mean(n),st.median(n),max(n)),'span median %d'%st.median(sp),'nonempty',sum(1 for v in n if v),'buckets',sorted(collections.Counter(min(v//1024,8) for v in n).items()))
