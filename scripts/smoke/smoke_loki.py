"""Log lines for loki.sh: `smoke_loki.py URL NOW push|expect|none recent|old`. `recent` is 1,000 lines in five streams
at the Unix time NOW, `old` 200 lines in one stream three days before. `expect`: Loki has exactly these; `none`: no
line."""
import json
import sys
import urllib.parse
import urllib.request

url, now, command, which = sys.argv[1:]
DAY = 86_400
start = int(now) - (3 * DAY if which == "old" else 0)
count, streams = (200, 1) if which == "old" else (1000, 5)
# (stream, nanoseconds, line): one each millisecond
lines = [(str(i % streams), str(start * 10**9 + i * 10**6), f"{which} line {i} é") for i in range(count)]


def push():
    body = {"streams": [{"stream": {"app": which, "part": str(s)},
                         "values": [[t, line] for part, t, line in lines if part == str(s)]} for s in range(streams)]}
    request = urllib.request.Request(f"{url}/loki/api/v1/push", data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=30) as response:
        if response.status != 204:
            sys.exit(f"FAIL loki: push answered {response.status}")


def expect(expected):
    query = urllib.parse.urlencode({"query": f'{{app="{which}"}}', "start": int(now) - 4 * DAY, "end": int(now) + 60,
                                    "limit": 5000})
    with urllib.request.urlopen(f"{url}/loki/api/v1/query_range?{query}", timeout=60) as response:
        result = json.load(response)["data"]["result"]
    found = sorted((s["stream"]["part"], v[0], v[1]) for s in result for v in s["values"])
    if found != sorted(expected):
        sys.exit(f"FAIL loki: {which}: {len(found)} lines, expected {len(expected)}; not in both: "
                 f"{sorted(set(found) ^ set(expected))[:5]}")


{"push": push, "expect": lambda: expect(lines), "none": lambda: expect([])}[command]()
