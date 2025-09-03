import os
from pathlib import Path
from typing import Tuple

import torch
from torch import nn


MODEL_DIR = Path(os.getenv("MODEL_DIR", "./models"))
MODEL_PATH = Path(os.getenv("MODEL_PATH", str(MODEL_DIR / "gnn_model.pt")))


class TinyMLP(nn.Module):
    def __init__(self) -> None:
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(1, 16),
            nn.ReLU(),
            nn.Linear(16, 1),
        )

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        return self.net(x)


def synthetic_data(n: int = 1000) -> Tuple[torch.Tensor, torch.Tensor]:
    x = torch.rand(n, 1) * 2000.0
    y = (x.squeeze() > 500.0).float().unsqueeze(1)
    return x, y


def main() -> None:
    MODEL_DIR.mkdir(parents=True, exist_ok=True)

    x, y = synthetic_data()
    model = TinyMLP()
    opt = torch.optim.Adam(model.parameters(), lr=1e-3)
    loss_fn = nn.BCEWithLogitsLoss()

    for _ in range(2000):
        opt.zero_grad()
        logits = model(x)
        loss = loss_fn(logits, y)
        loss.backward()
        opt.step()

    scripted = torch.jit.script(model.eval())
    scripted.save(str(MODEL_PATH))
    print(f"Saved model to {MODEL_PATH}")


if __name__ == "__main__":
    main()


