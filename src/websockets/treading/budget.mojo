"""Share a queue budget across all workers of one server."""
from std.atomic import Atomic
from std.memory import ArcPointer

comptime DEFAULT_QUEUE_BYTES = 64 * 1024 * 1024


struct QueueBudget(Copyable, Movable):
    var limit: Int
    var _used: ArcPointer[Atomic[Int64]]

    def __init__(out self, limit: Int = DEFAULT_QUEUE_BYTES):
        self.limit = limit
        self._used = ArcPointer(Atomic[Int64](0))

    def used(self) -> Int:
        return Int(self._used[].load())

    def reserve(self, size: Int) -> Bool:
        var current = self._used[].load()
        while size >= 0 and size <= self.limit - Int(current):
            var desired = current + Int64(size)
            if self._used[].compare_exchange(current, desired):
                return True
        return False

    def release(self, size: Int):
        if size:
            _ = self._used[].fetch_add(-Int64(size))


struct Reservation(Movable):
    """Keep the reservation until the buffer is released, including across threads."""
    var budget: QueueBudget
    var size: Int

    def __init__(out self, budget: QueueBudget):
        self.budget = budget.copy()
        self.size = 0

    def __deinit__(deinit self):
        self.budget.release(self.size)

    def absorb(mut self, mut other: Reservation) raises:
        """Move an existing charge without releasing it to competing producers."""
        if self.budget._used.ptr() != other.budget._used.ptr():
            raise Error("Cannot transfer a reservation across queue budgets")
        self.size += other.size
        other.size = 0

    def resize(mut self, size: Int) -> Bool:
        var delta = size - self.size
        if delta > 0 and not self.budget.reserve(delta):
            return False
        if delta < 0:
            self.budget.release(-delta)
        self.size = size
        return True
