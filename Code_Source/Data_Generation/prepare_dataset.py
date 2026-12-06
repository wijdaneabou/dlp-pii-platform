"""ai4privacy (.jsonl) -> logs applicatifs JSON Lines + anomalies controlees + manifest. Seed fixe."""
import argparse, ast, json, random, sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

APPS = ["payment-api", "auth-service", "crm", "mailer", "support-portal", "batch-export"]
BAD_DATES = ["2026-13-45", "hier", "32/01/2026", "not-a-date", "0000-00-00"]
LANG = {"english": "en", "french": "fr", "german": "de", "italian": "it"}

def mask_of(raw):
    if isinstance(raw, str):
        try: return json.loads(raw)
        except Exception:
            try: return ast.literal_eval(raw)
            except Exception: return []
    return raw or []

ap = argparse.ArgumentParser()
ap.add_argument("--raw", default="04_Datasets/Raw_Source")
ap.add_argument("--out", default="04_Datasets/Historical_Data")
ap.add_argument("--limit", type=int, default=25000)
ap.add_argument("--seed", type=int, default=42)
a = ap.parse_args()
rng = random.Random(a.seed)

rows = []
for f in sorted(Path(a.raw).rglob("*.jsonl")):
    lang = LANG.get(f.name.split("_")[0].lower(), "xx")
    for line in open(f, encoding="utf-8"):
        if line.strip():
            r = json.loads(line)
            r["_lang"] = r.get("language") or lang
            rows.append(r)
if not rows: sys.exit("Aucun .jsonl trouve")
rng.shuffle(rows); rows = rows[:a.limit]; n = len(rows)

start = datetime(2026, 9, 1, tzinfo=timezone.utc)
offs = sorted(rng.randrange(40 * 86400) for _ in range(n))
ln = defaultdict(int); recs = []
for i, (r, o) in enumerate(zip(rows, offs)):
    app = rng.choice(APPS); env = rng.choices(["prod", "staging", "dev"], [.6, .25, .15])[0]
    lvl = rng.choices(["DEBUG", "INFO", "WARN", "ERROR", "CRITICAL"], [.15, .55, .15, .12, .03])[0]
    st = rng.choice([400, 500, 502, 503]) if lvl in ("ERROR", "CRITICAL") else rng.choices([200, 201, 204, 301, 404, 401, 403], [55, 10, 5, 3, 12, 8, 7])[0]
    src = f"/var/log/{app}/app.log"; ln[src] += 1
    m = mask_of(r["privacy_mask"])
    labels = sorted({x.get("label") for x in m if isinstance(x, dict) and x.get("label")})
    recs.append({"log_id": f"LOG-{i:07d}", "timestamp": (start + timedelta(seconds=o)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "app_name": app, "environment": env, "server_name": f"srv-{env}-{rng.randint(1, 8):02d}",
        "log_level": lvl, "http_status": st, "response_time_ms": max(1, min(60000, int(rng.lognormvariate(5.0, 0.8)))),
        "source_file": src, "line_number": ln[src], "message": r["source_text"], "language": r["_lang"],
        "contains_pii": len(labels) > 0, "pii_labels": labels, "pii_count": len(m),
        "reference_masked_message": r["target_text"]})
lines = [json.dumps(x, ensure_ascii=False) for x in recs]

k = lambda p: max(1, round(n * p))
plan = [("missing_field", k(.012)), ("invalid_date", k(.012)), ("invalid_number", k(.012)),
        ("unknown_category", k(.012)), ("malformed_json", k(.006))]
n_dup = k(.006)
picks = iter(rng.sample(range(n), sum(c for _, c in plan) + n_dup))
counts = {}
for cat, c in plan:
    counts[cat] = c
    for _ in range(c):
        i = next(picks); r = dict(recs[i])
        if cat == "missing_field": del r[rng.choice(["log_id", "timestamp", "app_name"])]
        elif cat == "invalid_date": r["timestamp"] = rng.choice(BAD_DATES)
        elif cat == "invalid_number":
            if rng.random() < .5: r["response_time_ms"] = rng.choice([-250, -1, "abc", 999999])
            else: r["http_status"] = rng.choice([999, 0, "ok"])
        elif cat == "unknown_category":
            if rng.random() < .5: r["log_level"] = rng.choice(["FATALX", "TRACE2", "verbose?"])
            else: r["app_name"] = rng.choice(["legacy-app", "test-app", "unknown-svc"])
        s = json.dumps(r, ensure_ascii=False)
        lines[i] = s[:-1] if cat == "malformed_json" else s
counts["duplicate"] = n_dup
for _ in range(n_dup): lines.append(lines[next(picks)])

out = Path(a.out); out.mkdir(parents=True, exist_ok=True)

with open(out / "app_logs.jsonl", "w", encoding="utf-8", newline="\n") as fh:
    fh.write("\n".join(lines) + "\n")
rej = sum(counts[c] for c in ("missing_field", "invalid_date", "invalid_number", "malformed_json", "duplicate"))
man = {"seed": a.seed, "base_records": n, "total_lines": len(lines), "anomalies": counts,
       "expected_rejected": rej, "expected_indexed": len(lines) - rej,
       "expected_unknown_category_tagged": counts["unknown_category"],
       "pii_labels": Counter(l for x in recs for l in x["pii_labels"])}
(out / "manifest.json").write_text(json.dumps(man, indent=2), encoding="utf-8")

print(json.dumps({k: v for k, v in man.items() if k != "pii_labels"}, indent=2))