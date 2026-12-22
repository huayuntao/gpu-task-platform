"""第一次部署时运行：建数据库和账号，生成随机令牌，写到 run/（不进仓库）。已经初始化过就直接退出。
python scripts/init.py scripts：按下面的 SCRIPTS 更新 run/seed.json 里的脚本，重启平台后生效；已有脚本的命令不动。

TASK_PYTHON：跑训练用的 Python，它的 PyTorch 要支持这台机器的显卡。默认用当前的 Python。
SAM2：SAM2.1 模型的目录，不填就用 Hugging Face 上的名字。
"""
import json
import os
import secrets
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUN = ROOT / "run"
DATABASES = ("gpu_task", "gpu_task_test")
PYTHON = os.environ.get("TASK_PYTHON", sys.executable)
SCRIPTS = [{
    "name": "演示训练",
    "description": "用随机数据训练一个小网络。mode 选 oom 或 missing_file 可以故意制造失败，选 hang 会跑到一半卡住。",
    "command": [PYTHON, str(ROOT / "demo" / "train_demo.py"), "--epochs", "{epochs}", "--lr", "{lr}", "--mode", "{mode}"],
    "params": {
        "epochs": {"type": "int", "min": 1, "max": 50, "default": 5},
        "lr": {"type": "float", "min": 0.00001, "max": 1, "default": 0.01},
        "mode": {"type": "enum", "values": ["normal", "oom", "missing_file", "hang"], "default": "normal"},
    },
    "idleLimitS": 60,       # 它每秒输出一次，一分钟没动静就是卡住了；别的脚本用默认的半小时
}, {
    "name": "超分小模型",
    "description": "训练一个 2 倍超分小网络（图片是程序生成的），比较清晰度、模型大小和速度。",
    "command": [PYTHON, str(ROOT / "demo" / "sr_demo.py"), "--width", "{width}", "--depth", "{depth}", "--lr", "{lr}",
                "--batch", "{batch}", "--epochs", "{epochs}"],
    "params": {
        "width": {"type": "enum", "values": [8, 16, 32, 64], "default": 16},
        "depth": {"type": "int", "min": 1, "max": 8, "default": 2},
        "lr": {"type": "float", "min": 0.00001, "max": 0.1, "default": 0.002, "log": True},
        "batch": {"type": "int", "min": 1, "max": 65536, "default": 32},
        "epochs": {"type": "int", "min": 1, "max": 100, "default": 10},
    },
    "metrics": {"psnr": "max", "params_k": "min", "ms_per_image": "min"},
    "estimate": [PYTHON, str(ROOT / "demo" / "sr_cost.py"), "--width", "{width}", "--depth", "{depth}"],
    "resumable": True,      # 每轮存检查点，被收回后能接着训练，所以可以借别人空着的卡
}]
SCRIPTS.append({
    "name": "红外超分",
    "description": "用发布的数据版本训练，在另一份固定的评测数据上按距离看清晰度。换训练数据比较时，评测数据要选同一份。",
    "command": [PYTHON, str(ROOT / "demo" / "ir_train.py"), "--data", "{data}", "--data-digest", "{data.digest}",
                "--eval", "{eval}", "--eval-digest", "{eval.digest}", "--width", "{width}", "--depth", "{depth}", "--lr", "{lr}",
                "--epochs", "{epochs}", "--seed", "{seed}"],
    "params": {
        "data": {"type": "dataset"},
        "eval": {"type": "dataset"},
        "width": {"type": "enum", "values": [8, 16, 32, 64], "default": 32},
        "depth": {"type": "int", "min": 1, "max": 8, "default": 3},
        "lr": {"type": "float", "min": 0.00001, "max": 0.1, "default": 0.002, "log": True},
        "epochs": {"type": "int", "min": 1, "max": 100, "default": 15},
        "seed": {"type": "int", "min": 0, "max": 1000, "default": 0},
    },
    "metrics": {"psnr": "max", "params_k": "min"},
    "estimate": [PYTHON, str(ROOT / "demo" / "sr_cost.py"), "--width", "{width}", "--depth", "{depth}"],
})
# 数据处理和标注：每一步一个脚本，都不用显卡
SCRIPTS += [{
    "name": name, "description": description, "gpu": False, "params": params, "metrics": {},
    "command": [PYTHON, str(ROOT / "pipeline" / file), *(x for p in params for x in (f"--{p}", f"{{{p}}}"))],
} for name, file, description, params in (
    ("检查", "check.py", "命名、数值范围、同名文件、各距离数量", {"plan": {"type": "int", "min": 0, "max": 10000, "default": 50}}),
    ("裁剪", "crop.py", "去掉坏文件，从中间裁出一块", {"size": {"type": "int", "min": 32, "max": 1024, "default": 128}}),
    ("判断运动", "motion.py", "比较首尾几帧，挑出会动的", {"threshold": {"type": "float", "min": 1, "max": 100, "default": 8}}),
    ("多帧降噪", "denoise.py", "几帧平均，再轻微平滑", {"frames": {"type": "int", "min": 1, "max": 8, "default": 8},
                                               "strength": {"type": "float", "min": 0, "max": 5, "default": 0.4}}),
    ("抽查", "sample.py", "每个距离抽几个，对比降噪前后", {"samples": {"type": "int", "min": 1, "max": 20, "default": 4}}),
    ("发布", "publish.py", "复制定稿，写文件清单", {}),
    ("预标注", "prelabel.py", "标注之前先由程序画一遍框", {}),
    ("导出标注", "export_labels.py", "全部审核通过后，和图放在一起发布成新版本", {}),
)]
SCRIPTS.append({
    "name": "推理服务",
    "description": "标注时点一下目标，由模型画框。平台按忙闲自己开和关，不能手动提交。",
    "command": [PYTHON, str(ROOT / "predict" / "serve.py"), "--model", os.environ.get("SAM2", "facebook/sam2.1-hiera-tiny"), "--port", "{port}"],
    "params": {"port": {"type": "int", "min": 1024, "max": 65535}},
    "idleLimitS": 180,      # 它每分钟输出一次
    "hidden": True,
})
PIPELINES = [{"name": "红外多帧数据", "steps": [{"script": "检查", "confirm": True}, {"script": "裁剪"}, {"script": "判断运动", "confirm": True},
                                          {"script": "多帧降噪"}, {"script": "抽查", "confirm": True}, {"script": "发布"}]}]


def write_private(path, text):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(text)


RUN.mkdir(mode=0o700, exist_ok=True)
env_file, seed_file = RUN / ".env", RUN / "seed.json"
if sys.argv[1:] == ["scripts"]:
    seed = json.loads(seed_file.read_text(encoding="utf-8"))
    old = {s["name"]: s for s in seed["scripts"]}
    seed["scripts"] = [{**s, "command": old.get(s["name"], s)["command"]} for s in SCRIPTS]
    seed["pipelines"] = PIPELINES
    tmp = RUN / "seed.json.tmp"
    write_private(tmp, json.dumps(seed, ensure_ascii=False, indent=2))
    tmp.replace(seed_file)
    print(f"现在有 {len(SCRIPTS)} 个脚本，新增 {len(SCRIPTS) - len(old)} 个")
    sys.exit()
if env_file.exists() or seed_file.exists():
    sys.exit("run/.env 或 run/seed.json 已存在，不重复初始化")

db_password = secrets.token_hex(16)
account = "'gpu_task'@'127.0.0.1'"
sql = [f"CREATE DATABASE IF NOT EXISTS {db} DEFAULT CHARSET utf8mb4;" for db in DATABASES]
sql += [f"CREATE USER IF NOT EXISTS {account};", f"ALTER USER {account} IDENTIFIED BY '{db_password}';"]
sql += [f"GRANT ALL ON {db}.* TO {account};" for db in DATABASES]
subprocess.run(["mysql", "-uroot"], input="\n".join(sql), text=True, check=True)

worker_token = secrets.token_urlsafe(24)
seed = {
    "users": [{"name": n, "role": r, "token": secrets.token_urlsafe(24), "maxGpu": 1}
              for n, r in (("admin", "ADMIN"), ("member1", "MEMBER"), ("member2", "MEMBER"))],
    "workers": [{"name": "titan-xp", "token": worker_token, "gpuTotal": 1}],
    "scripts": SCRIPTS,
    "pipelines": PIPELINES,
}
write_private(seed_file, json.dumps(seed, ensure_ascii=False, indent=2))
write_private(env_file, f"DB_PASSWORD={db_password}\nWORKER_TOKEN={worker_token}\nGPU_IDS=0\n")
print("初始化完成，登录令牌在 run/seed.json")
