import re
from collections import Counter
from datetime import UTC, datetime, timedelta
from math import isfinite
from statistics import median

MODEL_GROUP = "coding-router"
PAGE_SIZE = 100
MAX_PAGES = 40
_PATHS = {
    "llm-classifier": "judge",
    "dimensions": "dimensions",
    "capable_hold": "hold",
    "fail_open": "fallback",
    "fall_open": "fallback",
}
_MODELS = {
    "chatgpt/gpt-6.2-sol": "Sol",
    "deepinfra/deepseek-ai/DeepSeek-V4.1-Flash-1017": "DeepSeek",
}


def bounds(cutover: str, minutes: int) -> tuple[datetime, datetime, datetime]:
    if not 1 <= minutes <= 120:
        raise ValueError("Window must be 1-120 minutes per side")
    split = datetime.strptime(cutover, "%Y-%m-%dT%H:%MZ").replace(tzinfo=UTC)
    delta = timedelta(minutes=minutes)
    return split - delta, split, split + delta


def query_range(interval):
    start, _, end = interval
    return start.date().isoformat(), ((end - timedelta(microseconds=1)).date() + timedelta(days=1)).isoformat()


def _object(value):
    return value if isinstance(value, dict) else {}


def _numbers(rows, key):
    return [v for row in rows if type(v := row.get(key)) in (int, float) and isfinite(v) and v >= 0]


def _summary(rows):
    n = len(rows)
    models = Counter(_MODELS.get(row.get("model"), "other") for row in rows)
    paths = {name: Counter() for name in (*dict.fromkeys(_PATHS.values()), "other")}
    thresholds = set()
    configs = set()
    for row in rows:
        routing = _object(_object(row.get("metadata")).get("routing_decision"))
        evidence = _object(routing.get("switchyard_evidence"))
        model = _MODELS.get(row.get("model"), "other")
        path = _PATHS.get(evidence.get("source"), "other")
        paths[path][model] += 1
        threshold = evidence.get("threshold")
        if path in ("judge", "dimensions") and type(threshold) in (int, float) and 0 <= threshold <= 1:
            thresholds.add(f"{path}:{threshold:.3g}")
        fingerprint = routing.get("router_config_fingerprint")
        if isinstance(fingerprint, str) and re.fullmatch(r"[a-f0-9]{8,64}", fingerprint):
            configs.add(fingerprint[:8])
    by_path = ", ".join(
        f"{name} {counts['Sol']}/{total}" for name, counts in paths.items() if (total := sum(counts.values()))
    )
    latency = _numbers(rows, "request_duration_ms")
    shown = sorted(thresholds)[:4]
    return (
        f"n={n}, Sol {models['Sol']} ({models['Sol'] / n if n else 0:.1%}), DeepSeek {models['DeepSeek']}, "
        f"other {models['other']}; Sol/total by path: {by_path or 'none'}. "
        f"Thresholds {','.join(shown) + ('+' if len(thresholds) > 4 else '') or 'n/a'}, "
        f"cfg {','.join(sorted(configs)[:3]) or 'n/a'} (first 3). "
        f"Median ms {f'{median(latency):.0f}' if latency else 'n/a'}; "
        f"tokens in/out {sum(_numbers(rows, 'prompt_tokens')):g}/{sum(_numbers(rows, 'completion_tokens')):g}; "
        f"spend ${sum(_numbers(rows, 'spend')):.4f}."
    )


def summarize(rows, interval):
    start, split, end = interval
    windows = ([], [])
    seen = set()
    for row in rows:
        if not isinstance(row, dict) or row.get("model_group") != MODEL_GROUP:
            continue
        ident = row.get("request_id")
        if not isinstance(ident, str) or not ident or ident in seen:
            continue
        try:
            stamp = datetime.fromisoformat(row.get("startTime"))
        except (ValueError, TypeError):
            continue
        if stamp.tzinfo is not None and start <= stamp < end:
            seen.add(ident)
            windows[stamp >= split].append(row)
    minutes = int((split - start).total_seconds() // 60)
    return (
        f"LiteLLM coding-router, {split:%Y-%m-%d %H:%M} UTC +/-{minutes} min.\n"
        f"Before: {_summary(windows[0])}\nAfter: {_summary(windows[1])}"
    )
