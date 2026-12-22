"""演示用：在显卡上训练一个 2 倍超分小网络，图片由程序生成。

- 每轮保存检查点（连同随机数状态）；重新执行时，从上一次留下的检查点接着训练，抽到的训练样本和不中断时一样
- 借来的卡被收回时会收到 SIGTERM：不处理，进程直接结束，最多丢掉正在跑的这一轮
- 每轮把清晰度写进 progress.jsonl，自动搜索时平台用它判断要不要提前停止
- 结束时把指标写进 metrics.json，平台用它来排名
"""
import argparse
import json
import math
import os
import sys
import time
from pathlib import Path

import torch
import torch.nn.functional as F

from net import Net, bicubic

p = argparse.ArgumentParser()
p.add_argument("--width", type=int, default=16)
p.add_argument("--depth", type=int, default=2)
p.add_argument("--lr", type=float, default=0.002)
p.add_argument("--batch", type=int, default=32)
p.add_argument("--epochs", type=int, default=10)
a = p.parse_args()
dev = "cuda" if torch.cuda.is_available() else "cpu"
out = Path(os.environ.get("TASK_OUTPUT_DIR", "."))


def save(path, write):
    """先写临时文件再改名：进程随时可能被杀，留下的检查点必须是完整的。"""
    tmp = path.with_suffix(".tmp")
    write(tmp)
    tmp.replace(path)


def images(n, seed, size=96):
    """平滑的背景，加上条纹和方块，这样既有大片渐变，也有清晰的边缘。"""
    g = torch.Generator().manual_seed(seed)
    r = lambda *shape: torch.rand(*shape, generator=g)
    img = F.interpolate(r(n, 1, 6, 6), size=size, mode="bicubic")
    y, x = torch.meshgrid(torch.arange(size), torch.arange(size), indexing="ij")
    angle, freq = r(n, 1, 1) * math.pi, 0.2 + r(n, 1, 1) * 0.8
    img += 0.2 * torch.sign(torch.sin(freq * (x * torch.cos(angle) + y * torch.sin(angle))))[:, None]
    for i in range(n):
        for _ in range(4):
            top, left, h, w = (int(v) for v in r(4) * size * 0.5)
            img[i, 0, top:top + h + 4, left:left + w + 4] += float(r(1)) - 0.5
    return img.clamp(0, 1)


def small(img):
    return F.interpolate(img, scale_factor=0.5, mode="bicubic", antialias=True).clamp(0, 1)


def psnr(pred, target):
    mse = ((pred.clamp(0, 1) - target) ** 2).mean(dim=(1, 2, 3))
    return float((-10 * torch.log10(mse)).mean())


def evaluate():
    with torch.no_grad():
        return psnr(net(lr_test), test)


torch.manual_seed(0)
train, test = images(400, 1).to(dev), images(64, 2).to(dev)
lr_test = small(test)
net = Net(a.width, a.depth).to(dev)
opt = torch.optim.Adam(net.parameters(), lr=a.lr)
first = 1
prev = os.environ.get("TASK_PREV_OUTPUT_DIR")
if prev and Path(prev, "last.pt").exists():
    state = torch.load(Path(prev, "last.pt"), map_location=dev, weights_only=True)
    net.load_state_dict(state["net"])
    opt.load_state_dict(state["opt"])
    if "rng" in state:                     # 随机数状态必须是 CPU 上的张量，上面 map_location 会把它搬到显卡上
        torch.set_rng_state(state["rng"].cpu())
        if dev == "cuda":
            torch.cuda.set_rng_state(state["cuda_rng"].cpu())
    first = state["epoch"] + 1
    print(f"从检查点接着训练，第 {first} 轮开始", flush=True)
print("设备", dev, torch.cuda.get_device_name(0) if dev == "cuda" else "", flush=True)

for epoch in range(first, a.epochs + 1):
    for _ in range(60):
        pick = torch.randint(0, len(train), (a.batch,), device=dev)
        hr = train[pick]
        loss = F.l1_loss(net(small(hr)), hr)
        opt.zero_grad()
        loss.backward()
        opt.step()
    result = evaluate()
    print(f"epoch {epoch}/{a.epochs} loss {loss.item():.4f} psnr {result:.3f}", flush=True)
    if not math.isfinite(loss.item()):
        sys.exit(1)
    with open(out / "progress.jsonl", "a") as f:
        f.write(json.dumps({"step": epoch, "psnr": round(result, 3), "loss": round(loss.item(), 5)}) + "\n")
    rng = {"rng": torch.get_rng_state(), **({"cuda_rng": torch.cuda.get_rng_state()} if dev == "cuda" else {})}
    save(out / "last.pt", lambda f: torch.save({"net": net.state_dict(), "opt": opt.state_dict(), "epoch": epoch, **rng}, f))

result = evaluate()
with torch.no_grad():
    for _ in range(20):                     # 预热，第一次运行包含初始化时间
        net(lr_test[:1])
    if dev == "cuda":
        torch.cuda.synchronize()
    begin = time.perf_counter()
    for _ in range(200):
        net(lr_test[:1])
    if dev == "cuda":
        torch.cuda.synchronize()
    ms = (time.perf_counter() - begin) / 200 * 1000
metrics = {"psnr": round(result, 3), "bicubic_psnr": round(psnr(bicubic(lr_test), test), 3),
           "params_k": round(sum(x.numel() for x in net.parameters()) / 1000, 2), "ms_per_image": round(ms, 3)}
save(out / "metrics.json", lambda f: f.write_text(json.dumps(metrics)))
print("训练完成", metrics, flush=True)
