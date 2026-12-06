import json, os, random, sys, time, uuid
from datetime import datetime, timedelta, timezone

OUT = "/data/Streaming_Data/incoming"
TOTAL = int(sys.argv[1]) if len(sys.argv) > 1 else 10500
BATCH, PAUSE = 100, 2.0
rng = random.Random(7)
APPS = ["payment-api", "auth-service", "crm", "mailer", "support-portal", "batch-export"]
os.makedirs(OUT, exist_ok=True)
sent, recent = 0, []
while sent < TOTAL:
    evs = []
    for _ in range(min(BATCH, TOTAL - sent)):
        late = rng.choice([0] * 8 + [30, 120, 600])            
        e = {"event_id": f"EVT-{sent:07d}", "event_type": rng.choice(["pii_detected", "access", "error"]),
             "app_name": rng.choice(APPS), "server_name": f"srv-prod-{rng.randint(1, 8):02d}",
             "pii_count": rng.randint(0, 5), "response_time_ms": rng.randint(5, 3000),
             "event_time": (datetime.now(timezone.utc) - timedelta(seconds=late)).strftime("%Y-%m-%dT%H:%M:%SZ")}
        r = rng.random()
        if r < .02: e["event_time"] = "hier"                    
        elif r < .04: e["response_time_ms"] = "abc"             
        elif r < .05: e["event_type"] = "inconnu"               
        elif r < .07 and recent: e = dict(rng.choice(recent))   
        recent = (recent + [e])[-200:]
        evs.append(e); sent += 1
    name = f"{OUT}/batch-{sent:07d}-{uuid.uuid4().hex[:6]}.json"
    with open(name + ".tmp", "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(json.dumps(x) for x in evs) + "\n")
    os.rename(name + ".tmp", name)                              
    print("ecrit", name, "total", sent, flush=True)
    time.sleep(PAUSE)