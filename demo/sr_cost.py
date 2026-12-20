"""估算 net.py 里那个网络的参数量和计算量，不用加载 PyTorch，几十毫秒就有结果。
python demo/sr_cost.py --width 16 --depth 2
"""
import argparse
import json

p = argparse.ArgumentParser()
p.add_argument("--width", type=int, required=True)
p.add_argument("--depth", type=int, required=True)
a = p.parse_args()
w = a.width
layers = [(1, w)] + [(w, w)] * a.depth + [(w, 4)]           # 每层 3×3 卷积的输入、输出通道数，和 net.py 一致
params = sum((i * 9 + 1) * o for i, o in layers)
flops = sum(i * 9 * o for i, o in layers) * 48 * 48         # 卷积都在 48×48 的小图上做
print(json.dumps({"params_k": round(params / 1000, 2), "flops_m": round(flops / 1e6, 2)}))
