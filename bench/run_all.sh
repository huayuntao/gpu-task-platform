#!/usr/bin/env bash
# 跑完压测和回放，每组 3 次，结果写到 bench/results/。用法：LANES=2 bash bench/run_all.sh <cluster_job_log>
# 压测量的是速度，一个一个跑；回放量的是谁先轮到，机器撑得住时可以同时跑 LANES 个，每个用自己的数据库。
# 已经有结果的会跳过，中断后可以接着跑；想重跑就删掉对应的结果文件。看汇总：python bench/summary.py
set -e
cd "$(dirname "$0")/.."
PY=${PY:-python3}; R=bench/results; LANES=${LANES:-1}; FIRST=${BENCH_ID:-0}; mkdir -p $R
run() { local out=$R/$1.json; shift; [ -f "$out" ] || { echo "== $(date +%H:%M:%S) $out"; "$PY" "$@" --out "$out" < /dev/null; }; }

run bigtable bench/bigtable.py
run assign bench/assign_compare.py
for r in 1 2 3; do
  for t in 16 32; do for p in 1 2; do run throughput-${p}x$t-r$r bench/throughput.py --platforms $p --threads $t; done; done
  for p in 1 2; do run throughput-200users-${p}x16-r$r bench/throughput.py --platforms $p --threads 16 --users 200; done
  for t in 16 32; do run throughput-virtual-1x$t-r$r bench/throughput.py --platforms 1 --threads $t --virtual; done
  BENCH_CPUS=0 run throughput-unpinned-1x16-r$r bench/throughput.py --platforms 1 --threads 16
done

A="--vc 11cb48 --week 8 --machines 4 --speed 2000"     # 一个人交了 65% 的任务：看公平。几乎没有人同时要超过 16 张，所以限额和借卡不在这里比
B="--vc 6c71a0 --week 7 --machines 6 --speed 2000"     # 很多 8 卡任务，两个人常常超过 16 张：看限额和借卡
replays() {
  for r in 1 2 3; do
    echo "replay-A-fifo-r$r $A --policy fifo"
    echo "replay-A-fair-r$r $A --policy fair"
    echo "replay-B-fifo-r$r $B --policy fifo"
    echo "replay-B-fair-r$r $B --policy fair"
    echo "replay-B-fair-limit-r$r $B --policy fair --limit 16"
    echo "replay-B-fair-limit-borrow-r$r $B --policy fair --limit 16 --borrow"
  done
}
lane() {            # 第几路。每路用自己的数据库、端口，同时跑的几路平分 6 个核
  export BENCH_ID=$((FIRST + $1)) BENCH_CPUS=$((LANES > 1 ? 6 / LANES : 5))
  replays | awk "NR % $LANES == $1" | while read -r name args; do run "$name" bench/replay.py "$TRACE" $args; done
}
TRACE=$1
for ((i = 0; i < LANES; i++)); do lane $i & pids+=($!); sleep 8; done        # 错开几秒，后一路才看得出哪些核已经有人用
for p in "${pids[@]}"; do wait "$p"; done
