"""Catch invented numbers: every number in an answer must come from a tool result.

A number is grounded when some number in the sources (tool results, the question, the data
note) equals it after rounding to the answer's precision, directly or as a 0..1 rate times 100.
Small integers (<= 10) and 90/100 are ignored: "5 minutes", "90th percentile", "100%".
ISO dates must appear verbatim; their year, month and day count as known numbers.
"""

from __future__ import annotations

import re

_DATE = re.compile(r"\b\d{4}-\d{2}-\d{2}\b")
_NUM = re.compile(r"(?<![\w.,])-?\d[\d.,]*\d(?![\w])|(?<![\w.,])-?\d(?![\w.,]*\d)")
_IGNORED = {90.0, 100.0}


def _readings(token: str) -> list[tuple[float, int]]:
    """(value, decimals) readings of a number token: 1.234 / 1,5 / 20.000 / 20,000."""
    token = token.strip(".,")
    out = []
    for cand in {token.replace(",", "."), token.replace(",", ""), token.replace(".", "").replace(",", ".")}:
        if cand.count(".") > 1:
            continue
        try:
            value = float(cand)
        except ValueError:
            continue
        out.append((value, len(cand.split(".")[1]) if "." in cand else 0))
    return out


def _numbers(text: str) -> tuple[list[str], list[str]]:
    dates = _DATE.findall(text)
    return dates, _NUM.findall(_DATE.sub(" ", text))


def ungrounded(answer: str, sources: list[str]) -> list[str]:
    """Number tokens in `answer` that no source supports (empty list = grounded)."""
    src_text = "\n".join(sources)
    src_dates, src_tokens = _numbers(src_text)
    src_values = [v for tok in src_tokens for v, _ in _readings(tok)]
    src_values += [float(part) for d in src_dates for part in d.split("-")]  # "November 2026", "30."
    candidates = src_values + [v * 100 for v in src_values if -1.0 <= v <= 1.0]

    ans_dates, ans_tokens = _numbers(answer)
    bad = [d for d in ans_dates if d not in src_dates]
    for tok in ans_tokens:
        readings = _readings(tok)
        if not readings:
            continue
        if any(abs(v) <= 10 or abs(v) in _IGNORED for v, _ in readings):
            continue
        ok = any(round(c, dec) == round(v, dec) for v, dec in readings for c in candidates)
        if not ok:
            bad.append(tok)
    return bad
