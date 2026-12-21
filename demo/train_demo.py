"""演示用的小训练任务：用随机数据在显卡上训练一个小网络。mode 用来故意制造失败。"""
import argparse
import threading
import time

import torch

p = argparse.ArgumentParser()
p.add_argument("--epochs", type=int, default=5)
p.add_argument("--lr", type=float, default=0.01)
p.add_argument("--mode", choices=["normal", "oom", "missing_file", "hang"], default="normal")
a = p.parse_args()

if a.mode == "missing_file":
    open("/data/not_exist/train.csv")

dev = "cuda" if torch.cuda.is_available() else "cpu"
print("设备", dev, torch.cuda.get_device_name(0) if dev == "cuda" else "", flush=True)
if a.mode == "oom":
    keep = [torch.zeros(1024, 1024, 1024, device="cuda") for _ in range(64)]   # 每块 4 GB

torch.manual_seed(0)
x = torch.randn(20000, 64, device=dev)
y = (x[:, :8].sum(1, keepdim=True) > 0).float()
net = torch.nn.Sequential(torch.nn.Linear(64, 256), torch.nn.ReLU(), torch.nn.Linear(256, 1)).to(dev)
opt = torch.optim.Adam(net.parameters(), lr=a.lr)
for epoch in range(1, a.epochs + 1):
    for i in range(0, len(x), 500):
        loss = torch.nn.functional.binary_cross_entropy_with_logits(net(x[i:i + 500]), y[i:i + 500])
        opt.zero_grad()
        loss.backward()
        opt.step()
    print(f"epoch {epoch}/{a.epochs} loss {loss.item():.4f}", flush=True)
    if a.mode == "hang" and epoch == 2:
        threading.Event().wait()        # 模拟数据加载或多卡通信互相等待：进程还在，显卡也占着，就是不往下走
    time.sleep(1)
print("训练完成", flush=True)
