#!/bin/sh
# lib.sh: sourced by the other scripts of this folder on the Bench Host; it turns on errexit for them.
#   . "$(dirname "$0")/lib.sh"
# ENV is the lease id in ~/s4/env; log appends a progress line to ~/copybench/results/s4-progress.log;
# on ROLE runs stdin as a script on that node and prints only its output.
set -e
ENV=$(cat ~/s4/env)
P=$HOME/copybench/results/s4-progress.log
log() { echo "$(date '+%m-%d %H:%M:%S %Z') $*" >> "$P"; }
on() { { echo 'set -e'; echo 'echo @@BEGIN'; cat; } | bench ssh "$1" --env "$ENV" 2>/dev/null | sed '1,/^@@BEGIN$/d'; }
