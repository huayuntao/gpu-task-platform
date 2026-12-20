"""两个演示训练共用的小网络：2 倍超分，在普通放大的结果上补细节。"""
import torch.nn.functional as F
from torch import nn


def bicubic(img):
    return F.interpolate(img, scale_factor=2, mode="bicubic")


class Net(nn.Module):
    def __init__(self, width, depth):
        super().__init__()
        layers = [nn.Conv2d(1, width, 3, padding=1), nn.ReLU()]
        for _ in range(depth):
            layers += [nn.Conv2d(width, width, 3, padding=1), nn.ReLU()]
        self.body = nn.Sequential(*layers, nn.Conv2d(width, 4, 3, padding=1), nn.PixelShuffle(2))

    def forward(self, x):
        return bicubic(x) + self.body(x)
