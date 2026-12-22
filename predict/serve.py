"""推理服务：给一张图和一个点，返回目标的框。只监听本机，由平台来调用。

SAM2.1 分两段：先算整张图的特征（慢，约 77 毫秒），再根据点画出目标（快，几毫秒）。同一张图点几次，特征只用算一次，
所以特征留在显存里，平台分两个接口来调：
  POST /encode {"images": ["7/12"]}                  算第 7 次标注第 12 张图的特征，留着
  POST /decode {"items": [["7/12", 55, 40]]}         返回每个点的框 [左, 上, 右, 下]，没有目标是 null；特征不在了是 "miss"
  GET  /health
什么时候算哪张、怎么排队，都由平台决定，这里只管算。

python predict/serve.py --model <SAM2.1 目录> --port 8090 --cache 300
python predict/serve.py --fake 77,5,1 --port 8090     不用显卡：假装算特征 77 毫秒，画框 5 毫秒 + 每个 1 毫秒
"""
import argparse
import json
import os
import threading
import time
from collections import OrderedDict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

DATA = Path(os.environ.get("DATA_DIR", "run/data"))
SIZE = 1024         # 模型要求的输入大小


def image_path(key):
    job, no = map(int, key.split("/"))          # 只接受两个整数，拼不出别的路径
    return DATA / "labels" / str(job) / "preview" / f"{no:06d}.jpg"


class Fake:
    """只睡觉，不算。用来测平台的排队和多份服务，不占显卡。"""
    name = "fake"

    def __init__(self, spec):
        self.encode_ms, self.batch_ms, self.each_ms = map(float, spec.split(","))

    def encode(self, key):
        time.sleep(self.encode_ms / 1000)
        return key

    def decode(self, items):
        time.sleep((self.batch_ms + self.each_ms * len(items)) / 1000)
        return [[max(0, x - 10), max(0, y - 10), x + 10, y + 10] for _, x, y in items]


class Sam2:
    def __init__(self, folder):
        import numpy as np
        import torch
        import torch.nn.functional as F
        from PIL import Image
        from transformers import Sam2Model
        self.np, self.torch, self.F, self.Image = np, torch, F, Image
        self.name = Path(folder).name
        self.model = Sam2Model.from_pretrained(folder, dtype=torch.float32).cuda().eval()      # 这张卡上半精度反而慢 6 倍
        self.mean = torch.tensor([.485, .456, .406]).view(1, 3, 1, 1).cuda()
        self.std = torch.tensor([.229, .224, .225]).view(1, 3, 1, 1).cuda()

    def encode(self, key):
        img = self.np.asarray(self.Image.open(image_path(key)).convert("L"))
        with self.torch.inference_mode():
            x = self.torch.from_numpy(img.copy()).cuda().float()[None, None] / 255
            x = self.F.interpolate(x, (SIZE, SIZE), mode="bilinear", align_corners=False).expand(-1, 3, -1, -1)
            features = self.model.get_image_embeddings((x - self.mean) / self.std)
            return [f.half() for f in features], img.shape          # 存成半精度，省一半显存：一张约 8 MB

    def decode(self, items):
        torch = self.torch
        with torch.inference_mode():
            levels = [torch.cat(level).float() for level in zip(*(f for (f, _), _, _ in items))]
            points = torch.tensor([[[[(x + .5) * SIZE / w, (y + .5) * SIZE / h]]] for (_, (h, w)), x, y in items]).cuda()
            out = self.model(image_embeddings=levels, input_points=points, multimask_output=False,
                             input_labels=torch.ones(len(items), 1, 1, dtype=torch.long).cuda())
            boxes = []
            for mask, ((_, (h, w)), _, _) in zip(out.pred_masks[:, 0].float(), items):
                on = self.F.interpolate(mask[None], (h, w), mode="bilinear", align_corners=False)[0, 0] > 0
                rows, cols = on.any(1).nonzero().flatten().tolist(), on.any(0).nonzero().flatten().tolist()
                box = [cols[0], rows[0], cols[-1] + 1, rows[-1] + 1] if rows else None
                boxes.append(None if box == [0, 0, w, h] else box)      # 点到背景时，模型会框住整张图
            return boxes


class Service:
    def __init__(self, model, cache):
        self.model, self.cache = model, cache
        self.features = OrderedDict()       # 图 → 特征，最久没用的先扔
        self.gpu = threading.Lock()         # 显卡一次只算一件事
        self.encoded = self.decoded = self.batches = 0

    def encode(self, keys):
        for key in keys:
            with self.gpu:
                if key not in self.features:
                    self.features[key] = self.model.encode(key)
                    self.encoded += 1
                self.features.move_to_end(key)
                while len(self.features) > self.cache:
                    self.features.popitem(last=False)
        return {}

    def decode(self, items):
        with self.gpu:
            found = [(i, self.features[k], x, y) for i, (k, x, y) in enumerate(items) if k in self.features]
            for k, _, _ in items:
                if k in self.features:
                    self.features.move_to_end(k)
            boxes = ["miss"] * len(items)
            if found:
                for (i, *_), box in zip(found, self.model.decode([f[1:] for f in found])):
                    boxes[i] = box
                self.decoded += len(found)
                self.batches += 1
        return {"boxes": boxes}

    def health(self):
        return {"model": self.model.name, "cached": len(self.features), "encoded": self.encoded, "decoded": self.decoded, "batches": self.batches}


def beat(service):
    """每分钟写一行日志。要先拿到显卡的锁才写：真卡住时就没有新的输出，执行机会把它停掉，平台再开一份。"""
    while True:
        with service.gpu:
            print(json.dumps(service.health()), flush=True)
        time.sleep(60)


def handler(service):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"       # 保持连接，不用每次重新握手
        disable_nagle_algorithm = True

        def reply(self, code, body):
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            self.reply(200, service.health()) if self.path == "/health" else self.reply(404, {})

        def do_POST(self):
            try:
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if self.path == "/encode":
                    self.reply(200, service.encode(body["images"]))
                elif self.path == "/decode":
                    self.reply(200, service.decode(body["items"]))
                else:
                    self.reply(404, {})
            except (KeyError, ValueError, TypeError, FileNotFoundError) as e:
                self.reply(400, {"message": repr(e)})
            except ConnectionError:         # 平台等不及，已经断开了
                self.close_connection = True
            except Exception as e:          # 比如显存不够。进程继续，让平台决定要不要再试
                self.reply(500, {"message": repr(e)})

        def log_message(self, *_):
            pass
    return Handler


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--model")
    p.add_argument("--fake", help="算特征、画框、每个框各多少毫秒，比如 77,5,1")
    p.add_argument("--port", type=int, default=8090)
    p.add_argument("--cache", type=int, default=300, help="最多留几张图的特征，0 就是不留")
    a = p.parse_args()
    service = Service(Fake(a.fake) if a.fake else Sam2(a.model), max(1, a.cache))
    server = ThreadingHTTPServer(("127.0.0.1", a.port), handler(service))
    server.daemon_threads = True
    print(f"推理服务已启动：{service.model.name}，端口 {a.port}", flush=True)
    threading.Thread(target=beat, args=(service,), daemon=True).start()
    server.serve_forever()


if __name__ == "__main__":
    main()
