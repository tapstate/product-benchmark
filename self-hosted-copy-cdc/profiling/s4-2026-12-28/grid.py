# 20 ms grid of four capture threads' simultaneous states, from `jfr print --stack-depth 64` of the wall profile.
# usage: grid.py JFR_TEXT RUN_DIR S4_THREAD_NAME WINDOWS   (WINDOWS: server-relative 5 s window starts, comma separated)
import sys,os,json,re,collections,datetime
txt,R,S4,W=sys.argv[1],sys.argv[2].rstrip('/'),sys.argv[3],[int(w) for w in sys.argv[4].split(',')]
L=os.path.basename(R).split('---')[1]; s=json.load(open(f"{R}/{L}/summary.json")); T0=s['startEpochMs']
day=datetime.datetime.fromtimestamp(T0/1000,datetime.timezone.utc).date()
want={'tapstate-cdc-mongodb':'S1','MongodbV4StreamReader-Consumer':'S3','tapstate-srs-capture-append':'AP',S4:'S4'}
def cls(k,st,fr):
    j=';'.join(fr)
    if k=='S4':
        if 'MPSCQueue' in j or 'OperationQueueImpl.take' in j: return 'idle'
        if 'ReadManyOperation' in j: return 'readMany'
        if 'commitTransaction' in j or 'CommitTransactionOperation' in j: return 'commit'
        if 'writeEvents' in j and not ('FindOperation' in j or 'MongoIterableImpl.first' in j or 'FindIterableImpl' in j): return 'insert'
        if 'MongoSrsLogStore' in j or 'mongodb' in j: return 'store-other'
        if 'AddAllOperation' in j: return 'ring-addAll'
        return 'other'
    if k=='AP':
        if 'SrsRingbuffer.appendAll' in j or 'appendAll' in j: return 'appendAll'
        if 'getTask' in j or 'LinkedBlockingQueue.take' in j or 'SynchronousQueue' in j: return 'idle'
        return 'cpu' if st=='STATE_RUNNABLE' else 'other-wait'
    if k=='S3':
        if 'awaitHandedOff' in j: return 'awaitHandOff'
        if 'ArrayBlockingQueue.poll' in j and st!='STATE_RUNNABLE': return 'poll'
        return 'cpu'
    if k=='S1':
        if 'ArrayBlockingQueue.put' in j and st!='STATE_RUNNABLE': return 'put'
        if 'SocketStream.read' in j and st!='STATE_RUNNABLE': return 'getMore'
        return 'cpu'
slot=collections.defaultdict(dict)
def flush(e):
    if not e or e.get('k') is None: return
    t=datetime.datetime.combine(day,datetime.time.fromisoformat(e['t']),datetime.timezone.utc).timestamp()*1000-T0
    c=cls(e['k'],e['st'],e['fr'])
    for i in range(e['n']): slot[int((t+i*20)//20)][e['k']]=c
e=None
for l in open(txt):
    l=l.strip()
    if l.startswith('profiler.WallClockSample'): flush(e); e={'k':None,'fr':[],'n':1}
    elif e is None: continue
    elif l.startswith('startTime ='): e['t']=l.split('=')[1].split('(')[0].strip()
    elif l.startswith('sampledThread ='): e['k']=want.get(l.split('"')[1])
    elif l.startswith('state ='): e['st']=l.split('"')[1]
    elif l.startswith('samples ='): e['n']=int(l.split('=')[1])
    elif e['k'] and ' line: ' in l: e['fr'].append(l.split('(')[0])
flush(e)
win=set(W);keep=[k for k,v in slot.items() if (k*20//1000)//5*5 in win and len(v)==4]
print(L,'slots with all four threads in windows',sorted(win),':',len(keep))
S4c=collections.Counter(slot[k]['S4'] for k in keep)
print(' S4',dict(S4c.most_common()))
busy=[k for k in keep if slot[k]['S4']!='idle'];idle=[k for k in keep if slot[k]['S4']=='idle']
print(' S4 busy %d (%.1f%%), idle %d (%.1f%%)'%(len(busy),100*len(busy)/len(keep),len(idle),100*len(idle)/len(keep)))
for nm,ks in (('S4 busy',busy),('S4 idle',idle)):
    for th in ('AP','S3','S1'): print('  %s: %s %s'%(nm,th,dict(collections.Counter(slot[k][th] for k in ks).most_common())))
c=collections.Counter((slot[k]['AP'],slot[k]['S1']) for k in idle)
print('  S4 idle by (append thread, S1):',dict(c.most_common(8)))
