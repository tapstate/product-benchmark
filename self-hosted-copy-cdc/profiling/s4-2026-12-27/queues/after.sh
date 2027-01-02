#!/bin/sh
# after.sh "COMMANDS": on the Bench Host, wait until no S4 run, queue or chain script is running, then run COMMANDS.
sleep 5
while pgrep -f "s4-2026-12-27/(queue|run).sh" > /dev/null || pgrep -f "s4/(q2|w2).sh" > /dev/null; do sleep 10; done
sh -c "$1"
