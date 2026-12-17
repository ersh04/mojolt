"""Indexed min-heap with one deadline per connection."""
from std.collections import Dict


@fieldwise_init
struct Deadline(ImplicitlyCopyable):
    var id: UInt64
    var time: Int


struct Deadlines(Movable):
    var heap: List[Deadline]
    var positions: Dict[UInt64, Int]

    def __init__(out self):
        self.heap = List[Deadline]()
        self.positions = Dict[UInt64, Int]()

    def _place(mut self, index: Int, entry: Deadline):
        self.heap[index] = entry
        self.positions[entry.id] = index

    def _adjust(mut self, var index: Int, entry: Deadline):
        while index > 0:
            var parent = (index - 1) // 2
            var above = self.heap[parent]
            if above.time <= entry.time:
                break
            self._place(index, above)
            index = parent
        while 2 * index + 1 < len(self.heap):
            var child = 2 * index + 1
            if child + 1 < len(self.heap) and self.heap[child+1].time < self.heap[child].time:
                child += 1
            var below = self.heap[child]
            if below.time >= entry.time:
                break
            self._place(index, below)
            index = child
        self._place(index, entry)

    def schedule(mut self, id: UInt64, time: Int) raises:
        var entry = Deadline(id, time)
        var index = len(self.heap)
        if id in self.positions:
            index = self.positions[id]
            if self.heap[index].time == time:
                return
        else:
            self.heap.append(entry)
        self._adjust(index, entry)

    def remove(mut self, id: UInt64) raises:
        var index = self.positions.pop(id)
        var last = self.heap.pop()
        if index < len(self.heap):
            self._adjust(index, last)
