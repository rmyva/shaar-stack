"""Exact-count source replacement shared by every patch topic."""


def replace(text, old, new, count=1):
    actual = text.count(old)
    if actual != count:
        raise ValueError(f"source mismatch: expected {count}, got {actual}: {old[:80]!r}")
    return text.replace(old, new)
