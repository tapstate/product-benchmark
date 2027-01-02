#!/bin/sh
# q2.sh LABEL:IMAGE...: on the Bench Host, wait until no queue.sh runs, then run queue.sh with the arguments.
while pgrep -f "s4-2026-12-27/queue.sh" > /dev/null; do sleep 10; done
exec sh ~/s4/shc/profiling/s4-2026-12-27/queue.sh "$@"
