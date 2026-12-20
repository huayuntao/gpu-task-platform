#!/usr/bin/env bash
# 依次跑完全部压测和回放，结果写到 bench/results/。用法：bash bench/run_all.sh <cluster_job_log>
# 已经有结果的会跳过，中断后可以接着跑；想重跑就删掉对应的结果文件
set -e
cd "$(dirname "$0")/.."
PY=${PY:-python3}; R=bench/results; mkdir -p $R
run() { local out=$R/$1.json; shift; [ -f "$out" ] || "$PY" "$@" --out "$out"; }
for t in 16 32; do
  run throughput-1x$t bench/throughput.py --ports 8170 --threads $t
  run throughput-2x$t bench/throughput.py --ports 8170,8171 --threads $t
done
run throughput-200users bench/throughput.py --ports 8170,8171 --threads 16 --users 200
run bigtable bench/bigtable.py
run assign bench/assign_compare.py
A="--vc 11cb48 --week 8 --machines 4 --speed 2000"     # 一个人交了 65% 的任务：看公平
B="--vc 6c71a0 --week 7 --machines 6 --speed 2000"     # 很多 8 卡任务：看大任务会不会饿死
for s in A B; do
  run replay-$s-fifo bench/replay.py "$1" ${!s} --policy fifo
  run replay-$s-fair bench/replay.py "$1" ${!s} --policy fair
  run replay-$s-fair-limit bench/replay.py "$1" ${!s} --policy fair --limit 16
  run replay-$s-fair-limit-reserve bench/replay.py "$1" ${!s} --policy fair --limit 16 --reserve 1800
  run replay-$s-fair-reserve bench/replay.py "$1" ${!s} --policy fair --reserve 1800
done
