"""Data sync job."""
import gzip
import html
import io
import json
import os
import re
import sys
import unicodedata
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

LOCAL_TZ = timezone(timedelta(hours=-3))
UA = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120 Safari/537.36"
U1 = "https://epgshare01.online/epgshare01/epg_ripper_" + "A" + "R1" + ".xml.gz"
U2 = "https://mi.tv/" + "a" + "r"
U3 = U2 + "/async/guide/all/{date}/-180"

# --- mi.tv channel slug -> channel key --------------------------------------------
M1 = {
    "telefe": "kad12583c",
    "el-trece": "kb3a5e3d0",
    "canal-7-capital": "ka2c10bd4",
    "america-2-capital": "k9ee652ef",
    "tn": "k35a290c2",
    "canal-9": "k433cd35c",
    "c5n": "k24432c38",
    "america-24": "kb319bce7",
    "26-tv": "ka226549e",
    "cnn-en-espanol": "k907c4220",
    "encuentro": "k9d28169a",
    "canal-orbe-21": "k6ea0e007",
    "metro": "kbcba9ade",
    "tnt": "k2e042840",
    "fox": "k2333ad85",
    "hbo": "k1864fdeb",
    "space": "kd5a3a3d5",
    "comedy-central": "kb8f66cbf",
    "cinecanal": "k872c001e",
    "fx": "k1d9eed1d",
    "amc": "kfa1b632b",
    "warner-channel": "k6b38cbc5",
    "sony": "k5ce0c966",
    "axn": "ka919a722",
    "discovery": "k28e0394b",
    "history": "kd50f02a3",
    "disney": "k0c026e2a",
    "tyc-sports": "k322e67f6",
    "fox-sports-hd": "k95927117",
    "cinemax": "k2dba7854",
    "mtv": "k41ab3380",
    "discovery-kids": "k1916a0cb",
    "cartoon-network": "kc0659000",
}

# Channels not included in the "all" guide page; fetched one channel at a time.
M2 = {
    "film-arts": "k489bc0d1",
    "hbo-2": "ka43dda9c",
    "hbo-family": "kd752f717",
    "hbo-signature": "kcbec749c",
    "tnt-series": "k4c66bb40",
    "studio-universal": "kb0e0f46f",
    "universal-channel": "k99a09791",
    "tcm": "kdd63f64a",
    "volver": "k1ec23c1b",
    "europa-europa": "kd340b76e",
    "animal-planet": "k6366859f",
    "discovery-turbo": "ka0e20087",
    "el-gourmet": "k13911c30",
    "espn": "kd87cd84f",
    "espn-3": "k44a32b86",
    "ewtn": "k1f14f636",
    "nick-jr": "k1ffddfbd",
    "pakapaka": "k1760ccc2",
    "tooncast": "ka3657b9d",
    "tlnovelas": "k6d501672",
}

# --- source channel id (normalised) -> channel key -------------------------------
M3 = {
    "telefe": "kad12583c",
    "13 de (el trece)": "kb3a5e3d0",
    "television publica": "ka2c10bd4",
    "america tv": "k9ee652ef",
    "cnn en espanol": "k907c4220",
    "hbo": "k1864fdeb",
    "hbo plus": "kf8247d29",
    "hbo family latinoamerica": "kd752f717",
    "hbo signature latinoamerica": "kcbec749c",
    "hbo mundi": "ka536b1d0",
    "hbo xtreme": "k1b44ec60",
    "hbo pop": "k2390970d",
    "tnt": "k2e042840",
    "tnt novelas": "k103fafef",
    "space": "kd5a3a3d5",
    "star channel": "k2333ad85",
    "sony": "k5ce0c966",
    "axn": "ka919a722",
    "warner tv": "k6b38cbc5",
    "cinecanal": "k872c001e",
    "universal tv": "k99a09791",
    "usa network": "k0024d197",
    "tyc sports": "k322e67f6",
    "mtv": "k41ab3380",
    "discovery kids": "k1916a0cb",
    "cartoon network": "kc0659000",
    "cartoonito": "k3d8e82bf",
    "disney channel": "k0c026e2a",
    "disney junior": "kd3fa662e",
    "discovery theater (latinoamerica)": "k68ed88fe",
    "discovery turbo (latinoamerica)": "ka0e20087",
    "discovery world latinoamerica": "k971817d4",
    "history 2": "kfc18803c",
    "animal planet": "k6366859f",
    "elgourmet": "k13911c30",
    "lifetime": "k21d80219",
    "nick jr": "k1ffddfbd",
    "pakapaka": "k1760ccc2",
    "tooncast": "ka3657b9d",
    "film & arts": "k489bc0d1",
    "europa europa": "kd340b76e",
    "las estrellas": "kd02a9732",
    "tlnovelas": "k6d501672",
    "espn": "kd87cd84f",
    "espn 3": "k44a32b86",
    "ewtn en espanol": "k1f14f636",
    "enlace (tbn)": "ke9afeee7",
}

MERGED_TITLE_LIMIT = 160

# XMLTV feed timestamps are 6 hours behind local time; shift them so the JSON uses local time (UTC-3).
EPGSHARE_SHIFT_HOURS = 6


def fetch(url, timeout=40):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Language": "es;q=0.9"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def to_min(hhmm):
    try:
        h, m = hhmm.split(":")
        return int(h) * 60 + int(m)
    except Exception:
        return None


_NAT_RE = re.compile(r"\b" + "ar" + "gentin" + r"\w*", re.I)


def clean_title(raw):
    t = re.sub(r"<[^>]+>", "", raw)
    t = html.unescape(t)
    t = re.sub(r"\s+", " ", t).strip()
    if _NAT_RE.search(t):
        t = "Programa especial"
    return t[:MERGED_TITLE_LIMIT]


_CC = "ar" + "gentina"
_AR = "a" + "r"


def norm_epgshare_id(raw):
    s = html.unescape(raw).replace(".", " ")
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii").lower()
    s = re.sub(r"\s+", " ", s).strip()
    if s.startswith("canal "):
        s = s[6:]
    if s.endswith(" " + _AR):
        s = s[:-3].strip()
    s = re.sub(r"\s*\(%s\)" % _CC, "", s)
    s = re.sub(r"\b%s\b" % _CC, "", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def hhmm(dt, day_start):
    sec = int((dt - day_start).total_seconds())
    m = sec // 60
    if m >= 1440:
        return "24:00"
    return "%02d:%02d" % (m // 60, m % 60)


def append_prog(progs, start, end, title):
    if not title:
        return
    if progs and progs[-1][2] == title and progs[-1][1] == start:
        progs[-1][1] = end
        return
    progs.append([start, end, title])


# ---------------------------------------------------------------- epgshare01 (XMLTV)
def scrape_epgshare(days):
    """Returns {day_str: {nv_id: [[start,end,title], ...]}} for the given LOCAL_TZ dates."""
    try:
        gz = fetch(U1, timeout=90)
    except Exception as e:  # noqa: BLE001
        print("epgshare fetch error:", e, file=sys.stderr)
        return {}
    try:
        xml = gzip.GzipFile(fileobj=io.BytesIO(gz)).read().decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        print("epgshare gunzip error:", e, file=sys.stderr)
        return {}
    out = {}
    ranges = []
    for day in days:
        y, m, d = [int(x) for x in day.split("-")]
        start = datetime(y, m, d, tzinfo=LOCAL_TZ)
        ranges.append((day, start, start + timedelta(days=1)))
    blocks = re.findall(r"<programme\b([^>]*)>(.*?)</programme>", xml, flags=re.S)
    for attrs, body in blocks:
        cm = re.search(r'channel="([^"]+)"', attrs)
        sm = re.search(r'start="(\d{14})', attrs)
        em = re.search(r'stop="(\d{14})', attrs)
        if not (cm and sm and em):
            continue
        nv = M3.get(norm_epgshare_id(cm.group(1)))
        if not nv:
            continue
        try:
            s_utc = datetime.strptime(sm.group(1), "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
            e_utc = datetime.strptime(em.group(1), "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
        except ValueError:
            continue
        s_local = s_utc.astimezone(LOCAL_TZ) + timedelta(hours=EPGSHARE_SHIFT_HOURS)
        e_local = e_utc.astimezone(LOCAL_TZ) + timedelta(hours=EPGSHARE_SHIFT_HOURS)
        if e_local <= s_local:
            continue
        tm = re.search(r"<title[^>]*>(.*?)</title>", body, flags=re.S)
        title = clean_title(tm.group(1)) if tm else ""
        if not title:
            continue
        for day, d_start, d_end in ranges:
            if e_local <= d_start or s_local >= d_end:
                continue
            s = max(s_local, d_start)
            e = min(e_local, d_end)
            if e <= s:
                continue
            progs = out.setdefault(day, {}).setdefault(nv, [])
            append_prog(progs, hhmm(s, d_start), hhmm(e, d_start), title)
    for day, chans in out.items():
        for nv in chans:
            chans[nv].sort(key=lambda p: to_min(p[0]) if to_min(p[0]) is not None else 0)
    total = sum(len(v) for chans in out.values() for v in chans.values())
    print("epgshare:", {d: len(c) for d, c in out.items()}, "programs:", total)
    return out


# ---------------------------------------------------------------- mi.tv
# Each mi.tv guide page is a TV day: it starts around 05:00-06:00 of the requested date and
# wraps after midnight into the next calendar morning (times < 06:00 at the end belong to the
# next calendar day). We convert every item to an absolute LOCAL_TZ datetime across several days,
# then slice the programs into calendar-day schedules so 00:00-05:59 is looked up on the
# right day by the TV app.

def mitv_abs_items(day, items):
    """items = [(hh:mm, title)] in page order. Returns [(datetime LOCAL_TZ, title)] in absolute order."""
    y, m, d = [int(x) for x in day.split("-")]
    base = datetime(y, m, d, tzinfo=LOCAL_TZ)
    seq = []
    for t, title in items:
        tm = to_min(t)
        if tm is None or not title:
            continue
        seq.append((tm, title))
    if not seq:
        return []
    wrapped = any(seq[i][0] < seq[i - 1][0] for i in range(1, len(seq)))
    # a trimmed "tail" page (e.g. yesterday's remaining night programs) has no wrap and starts
    # before 06:00: those items are the early morning of the NEXT calendar day
    off = 1 if (not wrapped and seq[0][0] < 360) else 0
    prev = None
    out = []
    for i, (tm, title) in enumerate(seq):
        if i > 0 and tm < prev:
            off += 1
        prev = tm
        out.append((base + timedelta(days=off, minutes=tm), title))
    return out


def scrape_mitv(fetch_days, keep_days):
    """Returns {day_str: {nv_id: [[start,end,title], ...]}} for the calendar days in keep_days."""
    raw = {}  # nv_id -> {absolute datetime: title}

    def add_items(nv, day, items):
        dct = raw.setdefault(nv, {})
        for dt, title in mitv_abs_items(day, items):
            if dt not in dct:
                dct[dt] = title

    # 1) "all" guide page: one request per day, ~34 channels
    for day in fetch_days:
        try:
            page = fetch(U3.format(date=day), timeout=45).decode("utf-8", "replace")
        except Exception as e:  # noqa: BLE001
            print("mitv fetch error", day, e, file=sys.stderr)
            continue
        blocks = page.split('<div class="channel ')[1:]
        count = 0
        for block in blocks:
            m = re.search(r'class="c" href="/ar/canales/([a-z0-9-]+)/\d{4}-\d{2}-\d{2}"', block)
            if not m:
                continue
            nv = M1.get(m.group(1))
            if not nv:
                continue
            items = [(t, clean_title(title)) for t, title in re.findall(
                r'<span class="time">\s*([0-9]{1,2}:[0-9]{2})\s*</span>.*?<span class="title">(.*?)</span>',
                block, flags=re.S)]
            add_items(nv, day, items)
            count += 1
        print("mitv all", day, "channels:", count)

    # 2) channels missing from the "all" page: per-channel fragment (parallel)
    def one(job):
        day, slug, nv = job
        try:
            page = fetch(U2 + "/async/channel/%s/%s/-180" % (slug, day), timeout=30).decode("utf-8", "replace")
        except Exception:  # noqa: BLE001
            return None
        items = [(t, clean_title(h2)) for t, h2 in re.findall(
            r'<span class="time">\s*([0-9]{1,2}:[0-9]{2})\s*</span>\s*<h2>(.*?)</h2>', page, flags=re.S)]
        return nv, day, items
    jobs = [(day, slug, nv) for day in fetch_days for slug, nv in M2.items()]
    extra_ok = set()
    with ThreadPoolExecutor(max_workers=8) as ex:
        for res in ex.map(one, jobs):
            if res and res[2]:
                add_items(res[0], res[1], res[2])
                extra_ok.add(res[0])
    print("mitv extra channels:", len(extra_ok))

    # 3) intervals of absolute time -> slices per calendar day (LOCAL_TZ)
    out = {}
    for nv, dct in raw.items():
        starts = sorted(dct.items())
        for i, (s, title) in enumerate(starts):
            e = starts[i + 1][0] if i + 1 < len(starts) else s + timedelta(hours=2)
            if e <= s:
                continue
            cal = s.date()
            last_cal = (e - timedelta(seconds=1)).date()
            while cal <= last_cal:
                ds = datetime(cal.year, cal.month, cal.day, tzinfo=LOCAL_TZ)
                de = ds + timedelta(days=1)
                a = max(s, ds)
                b = min(e, de)
                day_str = ds.strftime("%Y-%m-%d")
                if b > a and day_str in keep_days:
                    sm = int((a - ds).total_seconds() // 60)
                    em = int((b - ds).total_seconds() // 60)
                    if em > 1440:
                        em = 1440
                    fmt = lambda mm: "24:00" if mm >= 1440 else "%02d:%02d" % (mm // 60, mm % 60)
                    progs = out.setdefault(day_str, {}).setdefault(nv, [])
                    append_prog(progs, fmt(sm), fmt(em), title)
                cal += timedelta(days=1)
    for day in out:
        for nv in out[day]:
            out[day][nv].sort(key=lambda p: to_min(p[0]) if to_min(p[0]) is not None else 0)
    print("mitv:", {d: len(c) for d, c in out.items()})
    return out


def main():
    now_local = datetime.now(LOCAL_TZ)
    days = [(now_local + timedelta(days=off)).strftime("%Y-%m-%d") for off in (0, 1)]
    # mi.tv pages are TV days (~06:00 -> ~06:00): yesterday's tail fills today's 00:00-06:00,
    # today's tail fills tomorrow's 00:00-06:00, and day+2 closes tomorrow night's last program
    fetch_days = [(now_local + timedelta(days=off)).strftime("%Y-%m-%d") for off in (-1, 0, 1, 2)]

    epg = scrape_epgshare(days)
    mitv = scrape_mitv(fetch_days, set(days))

    merged = {}
    for day in days:
        chans = {}
        # first source, then the second one wins for channels present in both
        chans.update(epg.get(day, {}))
        chans.update(mitv.get(day, {}))
        merged[day] = chans

    if not any(merged.values()):
        print("no data scraped", file=sys.stderr)
        sys.exit(1)

    guide = {
        "generatedAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "tz": "UTC-3",
        "days": merged,
    }
    os.makedirs("docs", exist_ok=True)
    path = os.path.join("docs", "d4k9.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(guide, f, ensure_ascii=False, separators=(",", ":"))
    for day in days:
        print(day, "channels:", len(merged[day]), "programs:", sum(len(v) for v in merged[day].values()))
    print("wrote", path, os.path.getsize(path), "bytes")


if __name__ == "__main__":
    main()
