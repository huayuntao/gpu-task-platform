"""演示用：用平台发布的数据版本（模拟红外图），训练 2 倍超分小网络，再按距离分组看清晰度。

- 训练前核对文件清单的哈希，数据被改过、少了文件，就不训练
- 评测用另外一份固定的数据。只看训练数据自己分出来的一小部分，会被骗：数据变模糊了，题目也变简单了，分数反而更高
"""
import argparse
import hashlib
import json
import os
from pathlib import Path

import numpy as np
import torch
import torch.nn.functional as F

from net import Net, bicubic

p = argparse.ArgumentParser()
for name in ("data", "data-digest", "eval", "eval-digest"):
    p.add_argument("--" + name, required=True)
p.add_argument("--width", type=int, default=32)
p.add_argument("--depth", type=int, default=3)
p.add_argument("--lr", type=float, default=0.002)
p.add_argument("--epochs", type=int, default=15)
p.add_argument("--seed", type=int, default=0)
a = p.parse_args()
dev = "cuda" if torch.cuda.is_available() else "cpu"
out = Path(os.environ.get("TASK_OUTPUT_DIR", "."))
SCALE, NOISE = 2000, 0.02       # 图里大约 2000 的起伏当作 1；给小图加的噪声


def load(path, digest):
    """返回 {文件名: 图}。清单和平台记录的不一样，或者文件和清单不一样，都直接停下。"""
    folder = Path(os.environ["DATA_DIR"]) / path
    manifest = (folder / "manifest.json").read_bytes()
    if hashlib.sha256(manifest).hexdigest() != digest:
        raise SystemExit(f"ValueError: 数据 {path} 的清单和发布时不一样，不能用来训练")
    images = {}
    for name, expected in json.loads(manifest).items():
        raw = (folder / name).read_bytes()
        if hashlib.sha256(raw).hexdigest() != expected:
            raise SystemExit(f"ValueError: 数据文件 {path}/{name} 和发布时不一样，不能用来训练")
        if not name.endswith(".npy"):
            continue                # 标注过的数据里还有 labels.json，超分用不到
        images[name] = torch.from_numpy(np.load(folder / name, allow_pickle=False).astype(np.float32))[None] / SCALE
    return images


def small(img):
    return F.interpolate(img, scale_factor=0.5, mode="bicubic", antialias=True)


def psnr(pred, target):
    return -10 * torch.log10(((pred - target) ** 2).mean(dim=(1, 2, 3)))


torch.manual_seed(a.seed)
images = load(a.data, a.data_digest)
names = sorted(images)
held = [n for n in names if int(hashlib.md5(n.encode()).hexdigest(), 16) % 10 == 0]         # 按文件名分，哪个版本都分得一样
train = torch.stack([images[n] for n in names if n not in held]).to(dev)
own = torch.stack([images[n] for n in held]).to(dev)
test = load(a.eval, a.eval_digest)
test_names = sorted(test)
target = torch.stack([test[n] for n in test_names]).to(dev)
noise = torch.Generator().manual_seed(0)                                                    # 每次评测用一样的噪声
noisy = lambda img: small(img) + (torch.randn(*small(img).shape, generator=noise) * NOISE).to(dev)
test_in, own_in = noisy(target), noisy(own)
net = Net(a.width, a.depth).to(dev)
opt = torch.optim.Adam(net.parameters(), lr=a.lr)
print(f"训练 {len(train)} 张，评测 {len(target)} 张，设备 {dev}", flush=True)

for epoch in range(1, a.epochs + 1):
    for _ in range(60):
        pick = torch.randint(0, len(train), (16,), device=dev)
        top, left = (int(v) * 2 for v in torch.randint(0, (train.shape[-1] - 64) // 2 + 1, (2,)))
        hr = train[pick, :, top:top + 64, left:left + 64]
        loss = F.l1_loss(net(small(hr) + torch.randn(16, 1, 32, 32, device=dev) * NOISE), hr)
        opt.zero_grad()
        loss.backward()
        opt.step()
    with torch.no_grad():
        result = float(psnr(net(test_in), target).mean())
    print(f"epoch {epoch}/{a.epochs} loss {loss.item():.4f} psnr {result:.3f}", flush=True)
    with open(out / "progress.jsonl", "a") as f:
        f.write(json.dumps({"step": epoch, "psnr": round(result, 3)}) + "\n")

with torch.no_grad():
    scores, plain, mine = psnr(net(test_in), target), psnr(bicubic(test_in), target), psnr(net(own_in), own)
metrics = {"psnr": scores.mean(), "bicubic_psnr": plain.mean(), "own_psnr": mine.mean()}
for d in sorted({n.split("_")[2] for n in test_names}):
    metrics[f"psnr@{d}"] = scores[[n.split("_")[2] == d for n in test_names]].mean()
metrics = {k: round(float(v), 3) for k, v in metrics.items()}
metrics["params_k"] = round(sum(x.numel() for x in net.parameters()) / 1000, 2)
torch.save(net.state_dict(), out / "last.pt")
(out / "metrics.json").write_text(json.dumps(metrics))
print("训练完成", metrics, flush=True)
