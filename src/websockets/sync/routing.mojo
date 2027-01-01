"""Match precompiled route templates against raw URI path segments."""

from std.collections import Optional, Set


comptime _WILDCARD = 0
comptime _PARAMETER = 1
comptime _LITERAL = 2


def _path_boundaries(path: String) -> List[Int]:
    var bounds = List[Int]()
    var bytes = path.as_bytes()
    for i in range(len(bytes)):
        if bytes[i] == 47:
            bounds.append(i)
    bounds.append(len(bytes))
    return bounds^


def _parameter_name_is_valid(name: String) -> Bool:
    if not name:
        return False
    var first = True
    for byte in name.as_bytes():
        var letter = 65 <= byte <= 90 or 97 <= byte <= 122
        if not (letter or byte == 95 or (not first and 48 <= byte <= 57)):
            return False
        first = False
    return True


@fieldwise_init
struct _RouteSegment(Copyable, Movable):
    var kind: Int
    var text: String


struct _RouteCaptures(Copyable, Movable):
    var params: List[Tuple[String, String]]
    var tail: Optional[String]

    def __init__(out self):
        self.params = List[Tuple[String, String]]()
        self.tail = None

    def get(self, name: String) -> Optional[String]:
        for param in self.params:
            if param[0] == name:
                return param[1]
        return None


struct _RoutePattern(Copyable, Movable):
    var segments: List[_RouteSegment]
    var dynamic: Bool

    def __init__(out self, path: String) raises:
        var bounds = _path_boundaries(path)
        var segments = List[_RouteSegment](capacity=len(bounds) - 1)
        var names = Set[String]()
        var dynamic = False
        for i in range(len(bounds) - 1):
            var start = bounds[i] + 1
            var end = bounds[i + 1]
            var segment = path[byte=start:end]
            if segment == "*":
                if i != len(bounds) - 2:
                    raise Error("Wildcard must be the final route segment: ", path)
                segments.append(_RouteSegment(_WILDCARD, ""))
                dynamic = True
            elif "{" in segment or "}" in segment:
                if not segment.startswith("{") or not segment.endswith("}"):
                    raise Error("Invalid route parameter: ", path)
                var name = String(path[byte=start + 1:end - 1])
                if not _parameter_name_is_valid(name) or name in names:
                    raise Error("Invalid or repeated route parameter: ", path)
                names.add(name)
                segments.append(_RouteSegment(_PARAMETER, name^))
                dynamic = True
            else:
                segments.append(_RouteSegment(_LITERAL, String(segment)))
        self.segments = segments^
        self.dynamic = dynamic

    def compare(self, other: Self) -> Int:
        """Order overlapping templates by specificity and identify duplicate shapes."""
        for i in range(min(len(self.segments), len(other.segments))):
            ref left = self.segments[i]
            ref right = other.segments[i]
            if left.kind != right.kind:
                return left.kind - right.kind
            if left.kind == _LITERAL and left.text != right.text:
                return 1 if left.text > right.text else -1
        return len(self.segments) - len(other.segments)

    def matches(self, path: String, bounds: List[Int]) -> Bool:
        var count = len(bounds) - 1
        if count < len(self.segments):
            return False
        for i in range(len(self.segments)):
            ref segment = self.segments[i]
            if segment.kind == _WILDCARD:
                return True
            var start = bounds[i] + 1
            var end = bounds[i + 1]
            if segment.kind == _PARAMETER:
                if start == end:
                    return False
            elif path[byte=start:end] != segment.text:
                return False
        return count == len(self.segments)

    def captures(self, path: String) -> Optional[_RouteCaptures]:
        if not path.startswith("/"):
            return None
        var bounds = _path_boundaries(path)
        if not self.matches(path, bounds):
            return None
        var result = _RouteCaptures()
        for i in range(len(self.segments)):
            ref segment = self.segments[i]
            var start = bounds[i] + 1
            if segment.kind == _PARAMETER:
                result.params.append((segment.text, String(path[byte=start:bounds[i + 1]])))
            elif segment.kind == _WILDCARD:
                result.tail = String(path[byte=start:])
        return result^
