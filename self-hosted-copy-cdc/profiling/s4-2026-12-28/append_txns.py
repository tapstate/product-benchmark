# usage: python3 -I append_txns.py RUN_DIR (PROFILE_ALL store profiler + mongod-slow.log.gz)
# append transactions: overlap in time, the bounds documents they update, write conflicts
import gzip,json,sys,os,datetime,collections,base64,uuid,statistics as st
R=sys.argv[1].rstrip('/'); L=os.path.basename(R).split('---')[1]; PR=f"{R}/nodes/store/probe/{L}"
s=json.load(open(f"{R}/{L}/summary.json")); M=s['matchEpochMs']
tl=[json.loads(l) for l in open(f"{R}/{L}/srs-timeline.jsonl") if l.startswith('{')]
seq=lambda x:sum(x['rings'].values()); base=seq(tl[0]); F=next(x['t'] for x in tl if seq(x)>base)
ms=lambda d:datetime.datetime.fromisoformat(d.replace('Z','+00:00')).timestamp()*1000
tx=collections.defaultdict(lambda:{'start':1e30,'ins':0,'heads':collections.Counter(),'ops':0,'client':None});wc=collections.Counter()
for l in gzip.open(f"{PR}/profile.jsonl.gz",'rt'):
    x=json.loads(l);c=x.get('command',{})
    if x.get('writeConflicts'): wc[(x.get('ns'),x.get('op'))]+=x['writeConflicts']
    if 'lsid' not in c or 'txnNumber' not in c: continue
    t=ms(x['ts']['$date'])
    if not F-2000<=t<=M+1000: continue
    k=(str(uuid.UUID(bytes=base64.b64decode(c['lsid']['id']['$binary']['base64']))),c['txnNumber'])
    T=tx[k];T['start']=min(T['start'],t-x.get('micros',0)/1000);T['ops']+=1;T['client']=x.get('client')
    if x.get('ns','').endswith('.srs_events') and x.get('op')=='insert': T['ins']+=x.get('ninserted',0)
    if x.get('ns','').endswith('.srs_log_bounds') and x.get('op')=='update':
        q=c.get('q',{}).get('_id') if 'q' in c else None
        T['heads'][json.dumps(q if q is not None else c.get('q'),sort_keys=True)[:160]]+=1
end={}
for l in gzip.open(f"{PR}/mongod-slow.log.gz",'rt'):
    if '"Slow query"' not in l or 'commitTransaction' not in l: continue
    x=json.loads(l);c=x['attr'].get('command',{})
    if 'commitTransaction' not in c: continue
    end[(c['lsid']['id']['$uuid'],c['txnNumber'])]=(ms(x['t']['$date']),x['attr'].get('durationMillis',0))
ap=[(T['start'],end[k][0],k,T) for k,T in tx.items() if T['ins']>0 and k in end]
ap.sort()
print(L,'append txns with insert',sum(1 for T in tx.values() if T['ins']>0),'with commit log',len(ap),'events',sum(a[3]['ins'] for a in ap))
ov=sum(1 for a,b in zip(ap,ap[1:]) if b[0]<a[1]); 
gaps=[b[0]-a[1] for a,b in zip(ap,ap[1:])]
print(' next txn starts before previous commit ends:',ov,'of',len(ap)-1,'| gap commit-end -> next start ms median %.1f mean %.1f min %.1f'%(st.median(gaps),st.mean(gaps),min(gaps)))
print(' txn span (first stmt start -> commit end) ms median %.1f mean %.1f'%(st.median([a[1]-a[0] for a in ap]),st.mean([a[1]-a[0] for a in ap])))
print(' clients',collections.Counter(a[3]['client'] for a in ap).most_common(3),'sessions',len({a[2][0] for a in ap}))
hc=collections.Counter()
for a in ap:
    for h,n in a[3]['heads'].items(): hc[h]+=n
print(' srs_log_bounds update targets in append txns:');[print('   ',n,h) for h,n in hc.most_common(4)]
print(' txns updating >1 distinct bounds doc',sum(1 for a in ap if len(a[3]['heads'])>1),'updating 0',sum(1 for a in ap if not a[3]['heads']))
print(' writeConflicts in profiler (whole profile):',dict(wc) or 0)
