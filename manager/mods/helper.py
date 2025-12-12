from typed import typed, Path, Str, Nat, Maybe

@typed
def _normalize_path(path: Path) -> Str:
    """
    Ensure paths are of the form '/foo/bar' (no trailing '/').
    """
    path = path.strip()
    if not path:
        return "/"
    if not path.startswith("/"):
        path = "/" + path
    if len(path) > 1 and path.endswith("/"):
        path = path[:-1]
    return path

@typed
def _parse_memory_limit(limit: Maybe(Str)) -> Maybe(Nat):
    """
    Parse memory limit strings like '500M', '4G', '1024K', or '1234' (bytes).
    Returns the size in bytes, or None if limit is None.

    Allowed suffixes: K, M, G (case-insensitive), optional trailing 'B'.
    """
    if limit is None:
        return None

    text = str(limit).strip().upper()
    if not text:
        return None

    num_part = ""
    unit_part = ""
    for ch in text:
        if ch.isdigit() or ch == '.':
            num_part += ch
        elif ch.isalpha():
            unit_part += ch

    if not num_part:
        raise ValueError(f"Invalid memory limit: {limit!r}")

    value = float(num_part)

    unit_part = unit_part.replace("B", "")
    if unit_part == "":
        multiplier = 1
    elif unit_part == "K":
        multiplier = 1024
    elif unit_part == "M":
        multiplier = 1024 ** 2
    elif unit_part == "G":
        multiplier = 1024 ** 3
    else:
        raise ValueError(f"Invalid memory unit in limit: {limit!r}")

    return int(value * multiplier)
