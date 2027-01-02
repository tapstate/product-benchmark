# abc-campaign.sh: on the Bench Host, strictly serial on the lease in ~/s4/env. Builds the four missing step
# images, then fills round 1 (A fd1, main fb1 and O8 fc1 already ran) and runs rounds 2-3 of all nine groups,
# interleaved: A, main, +split, +O1, +O2, +O4, +O4+O5, +O3(+O5), +O8 (= O3 + O5 + source batch 8192). Every B has the
# server heap at 65% (install.sh default, or passed along with the heartbeat).
S=~/s4/shc/profiling/s4-2026-12-27
P=~/copybench/results/s4-progress.log
sh $S/build-full.sh 6ed63bd606b67df7f9d620e8f7fa6125595095a7 a649628a46d0750ab03d99fc198600a17b03c735 f3ed0fb65af6fd37e814282921f5404dc94ef43f 930cafaab39fa6729d35c5b212e24d4e52d979d0 || { echo "$(date "+%m-%d %H:%M:%S %Z") campaign FAIL build" >> $P; exit 1; }
FIRST=1 A_RUNS=0 STEPS="fs:6ed63bd6 f1:a649628a f2:f3ed0fb6 f4:930cafaa f5:930cafaa:hb f3:9a0e9e78:hb" sh $S/final.sh 1
tail -n 5 $P | grep -q "final done" || exit 1
FIRST=2 A_FIRST=1 STEPS="fb:2d9555ec fs:6ed63bd6 f1:a649628a f2:f3ed0fb6 f4:930cafaa f5:930cafaa:hb f3:9a0e9e78:hb fc:9a0e9e78:hb:o8" sh $S/final.sh 3
tail -n 5 $P | grep -q "final done" || exit 1
echo "$(date "+%m-%d %H:%M:%S %Z") campaign done" >> $P
