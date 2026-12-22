#!/bin/bash
# 标注的全部对比，每组 3 次。用法：SAM2=<模型目录> bench/label_all.sh，约 45 分钟，结果在 bench/results/label.jsonl
# 外层按次数循环：机器忽快忽慢时，对各组的影响差不多
cd "$(dirname "$0")/.." || exit 1
export LC_ALL=C.UTF-8 TZ=Asia/Shanghai
PY=${TASK_PYTHON:-python3}
run() { local note=$1; shift; echo "== $(date +%H:%M:%S) $note"; "$PY" bench/label.py "$@" --seed "$seed" --note "$note" || echo "失败：$note"; }
for seed in 1 2 3; do
  # 领取：跳过别人锁住的 / 选中再抢
  run 领取-跳过锁 flow --people 200 --clips 1000 --platforms 2
  run 领取-选中再抢 flow --people 200 --clips 1000 --platforms 2 --set LABEL_CLAIM=update
  BENCH_CPUS=0 run 领取-不固定核 flow --people 200 --clips 1000 --platforms 2
  # 多少人时开始变慢
  for n in 25 50 100 200; do run "$n 人" click --people $n --model "$SAM2"; done
  # 100 人时，去掉一样看看
  for q in 4 16 100000; do run "100 人-排队 $q 张" click --people 100 --model "$SAM2" --set PREDICT_MAX_IMAGES=$q; done
  run "50 人-不留特征" click --people 50 --model "$SAM2" --cache 1 --set PREDICT_AHEAD=0
  run "50 人-不提前算" click --people 50 --model "$SAM2" --set PREDICT_AHEAD=0
  # 开两份推理服务。只有一张真实显卡，这里用假模型（睡同样的时间）
  for n in 1 2; do run "100 人-模拟模型 $n 份" click --people 100 --replicas $n; done
  # 只比画框
  run 画框-合批 draw --people 64 --seconds 15 --model "$SAM2"
  run 画框-一个一个 draw --people 64 --seconds 15 --model "$SAM2" --set PREDICT_BATCH=1
done
echo "== $(date +%H:%M:%S) 全部跑完"
