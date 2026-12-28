import time
from dataclasses import dataclass, field

from pydantic import BaseModel, Field, HttpUrl


class Target(BaseModel, extra="forbid"):
    name: str = Field(pattern=r"^[a-zA-Z0-9_-]+$")
    alias: str
    url: HttpUrl
    model: str
    key_env: str
    weight: int = Field(default=1, ge=1)
    input_price: float = Field(default=0, ge=0)
    output_price: float = Field(default=0, ge=0)


@dataclass
class Pool:
    nodes: list[Target]
    scores: dict = field(default_factory=dict)
    until: dict = field(default_factory=dict)

    adaptive: bool = False
    busy: dict = field(default_factory=dict)
    probing: set = field(default_factory=set)

    def state(self, name):
        if name in self.probing:
            return "half-open"
        if name in self.until:
            return "open" if self.until[name] > time.monotonic() else "half-open"
        return "closed"

    def release(self, node, success):
        name = node.name
        self.busy[name] -= 1
        if name in self.probing:
            self.probing.remove(name)
            if success:
                self.until.pop(name, None)
            else:
                self.cool(node)

    def pick(self, tried):
        # No await between reading and updating scores on the event loop.
        now = time.monotonic()
        ready = [n for n in self.nodes if n.name not in tried and n.name not in self.probing
                 and self.until.get(n.name, 0) <= now]
        if not ready:
            return None
        if self.adaptive:
            def load(n):
                return self.busy.get(n.name, 0) / n.weight
            low = min(map(load, ready))
            ready = [n for n in ready if load(n) == low]
        for n in ready:
            self.scores[n.name] = self.scores.get(n.name, 0) + n.weight
        winner = max(ready, key=lambda n: self.scores[n.name])
        self.scores[winner.name] -= sum(n.weight for n in ready)
        self.busy[winner.name] = self.busy.get(winner.name, 0) + 1
        if winner.name in self.until:
            self.probing.add(winner.name)
        return winner

    def cool(self, node):
        self.until[node.name] = time.monotonic() + 10
