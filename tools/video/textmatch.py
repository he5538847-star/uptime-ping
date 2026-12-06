"""Shared rule for short ASCII search terms ("3d", "vr", "x"), used by every section.

Sections normalize text by dropping spaces/punctuation, which turns "初音岛3 D.C." into "初音岛3dc" and makes
"3d" match it. A 1-2 char ASCII term must instead appear as its own token in the raw text: 3D, [3D], 3D全彩,
3DCG are matches; 0079, A3, abc3d, 3dmax are not.
"""


from functools import lru_cache

from opencc import OpenCC

_SIMPLIFY = OpenCC("t2s").convert


@lru_cache(maxsize=8192)
def simplify(value):
    return _SIMPLIFY(value or "")


def ascii_short(term):
    return bool(term) and 1 <= len(term) <= 2 and term.isascii() and term.isalnum()


def ascii_word(text, term):
    if not text or not term:
        return False
    low, t = str(text).lower(), term.lower()
    i = low.find(t)
    while i >= 0:
        before = low[i - 1] if i else " "
        after = low[i + len(t): i + len(t) + 2]
        if not (before.isascii() and before.isalnum()):
            if not after or not (after[0].isascii() and after[0].isalnum()) or after.startswith("cg"):
                return True
        i = low.find(t, i + 1)
    return False


def short_terms(q):
    """The short ASCII positive words of a raw query."""
    return [w.lower() for w in (q or "").split() if not w.startswith("-") and ascii_short(w)]


def all_words(texts, terms):
    """Every short term is a whole token in at least one of the raw texts."""
    return all(any(ascii_word(t, term) for t in texts if t) for term in terms)
