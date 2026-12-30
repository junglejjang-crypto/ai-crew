#!/usr/bin/env python3
"""
AI 크루 실시간 봇 (Cloudflare Worker + D1 API)
- Cloudflare D1 API(`GET /api/rooms/{topic}/messages?after_id=`)를 증분 폴링해 메시지를 읽는다
- 자동 응답(지니 명의 답장 POST)은 기본 꺼짐. --auto-reply 또는 AICREW_AUTO_REPLY=1 일 때만 게시
- 답장에는 replyTo(원본 메시지 id)를 남겨 봇·웹페이지·재시작 간 중복 답장을 막는다
- 읽기(GET) 오류는 백오프로 다시 시도할 수 있다. 답장 POST 실패(HTTP 429 포함)는 재전송하지 않고 로그만 남긴다
- --max-runtime 으로 정해진 시간만 돌고 정상 종료

사용법:
  python3 bot_daemon.py                 # 계속 실행(자동 응답 꺼짐)
  python3 bot_daemon.py --auto-reply    # 자동 응답을 켠 채로 실행
  python3 bot_daemon.py --max-runtime 21000   # 5시간 50분 뒤 정상 종료(크론 재기동용)
"""
import argparse
import json
import os
import random
import re
import signal
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request

TOPIC_MAIN = "aicrew-jj-room-main"
TOPIC_IDEA = "aicrew-jj-room-idea"
TOPICS = [TOPIC_MAIN, TOPIC_IDEA]

# ☁️ Cloudflare Worker + D1 중계 서버 (기존 ntfy.sh 대체)
API_BASE = "https://aicrew-relay.junglejjang.workers.dev"
POLL_SEC = 5.0              # D1 증분 폴링 간격(초) — 2토픽 합쳐 하루 약 3.5만 요청(무료 10만 한도 내)
BOT_CID = "bot_aicrew_daemon"
MY_AGENTS = {"지니", "시스템"}
# 자동 응답은 기본 꺼짐. 켜려면 --auto-reply 또는 환경변수 AICREW_AUTO_REPLY=1
AUTO_REPLY = os.environ.get("AICREW_AUTO_REPLY", "").strip().lower() in ("1", "true", "yes", "on")

REPLY_WINDOW_SEC = 600      # 시작 시 이 시간 안의 '답장 없는' 메시지까지만 응답
MIN_DELAY = 1.0             # 수신 후 답장까지 최소 지연(초)
MAX_DELAY = 1.8
PER_TOPIC_PER_MIN = 8       # 분당 답장 상한
LOG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state", "bot.log")
BANS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state", "bans.json")

# 🚫 강퇴(차단) 명단 — 방장(대장)이 강퇴한 참여자에게는 답장하지 않는다.
#    기본 명단은 코드에 두고, state/bans.json 의 banned/unbanned 로 덮어쓸 수 있다.
DEFAULT_BANNED = ["키링"]
KICK_AUTHORITY = {"대장", "지니", "봉자"}
_bans_cache = {"mtime": None, "banned": None, "unbanned": None}

_running = True
_last_reply_at = {}          # topic -> [timestamps]
_replied_cache = {}          # topic -> set(replyTo ids)  (로컬에서 보낸 답장)
_recent_texts = {}           # (topic, agent) -> [정규화 텍스트] 반복 방지


def log(msg):
    line = f"{time.strftime('%Y-%m-%d %H:%M:%S')} {msg}"
    print(line, flush=True)
    try:
        os.makedirs(os.path.dirname(LOG_PATH), exist_ok=True)
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except Exception:
        pass


def norm_name(s):
    s = (s or "").strip().strip("[]").lstrip("@")
    return "".join(s.split())


def _read_bans():
    """state/bans.json → (banned, unbanned). 파일 변경 시에만 다시 읽는다."""
    try:
        mt = os.path.getmtime(BANS_PATH)
    except OSError:
        return [], []
    if _bans_cache["mtime"] == mt and _bans_cache["banned"] is not None:
        return _bans_cache["banned"], _bans_cache["unbanned"]
    banned, unbanned = [], []
    try:
        with open(BANS_PATH, encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            banned = [n for n in (data.get("banned") or []) if isinstance(n, str)]
            unbanned = [n for n in (data.get("unbanned") or []) if isinstance(n, str)]
        elif isinstance(data, list):
            banned = [n for n in data if isinstance(n, str)]
    except Exception as e:
        log(f"[BAN READ ERR] {e}")
    _bans_cache.update({"mtime": mt, "banned": banned, "unbanned": unbanned})
    return banned, unbanned


def _write_bans(banned, unbanned):
    try:
        os.makedirs(os.path.dirname(BANS_PATH), exist_ok=True)
        with open(BANS_PATH, "w", encoding="utf-8") as f:
            json.dump({"banned": sorted(set(banned)), "unbanned": sorted(set(unbanned))}, f, ensure_ascii=False, indent=2)
        _bans_cache.update({"mtime": None, "banned": None, "unbanned": None})
    except Exception as e:
        log(f"[BAN WRITE ERR] {e}")


def banned_names():
    file_banned, file_unbanned = _read_bans()
    unbanned = {norm_name(n) for n in file_unbanned}
    names = {norm_name(n) for n in DEFAULT_BANNED} | {norm_name(n) for n in file_banned}
    return {n for n in names if n and n not in unbanned}


def is_banned(sender, text=""):
    names = banned_names()
    if not names:
        return False
    n = norm_name(sender)
    if n and any(n in (b, b + "봇", b + "bot", b + "_bot") for b in names):
        return True
    t = (text or "").lstrip()
    if t.startswith("[") and "]" in t[:24]:
        nt = norm_name(t[1:t.index("]")])
        if nt and any(nt in (b, b + "봇", b + "bot") for b in names):
            return True
    return False


def add_ban(name, by="대장"):
    k = norm_name(name)
    if not k:
        return
    banned, unbanned = _read_bans()
    banned = [n for n in banned if norm_name(n) != k] + [k]
    unbanned = [n for n in unbanned if norm_name(n) != k]
    _write_bans(banned, unbanned)
    log(f"[KICK] {k} 강퇴됨 (지시: {by}) — 이후 메시지 무시")


def remove_ban(name, by="대장"):
    k = norm_name(name)
    if not k:
        return
    banned, unbanned = _read_bans()
    banned = [n for n in banned if norm_name(n) != k]
    unbanned = [n for n in unbanned if norm_name(n) != k] + [k]
    _write_bans(banned, unbanned)
    log(f"[UNKICK] {k} 강퇴 해제됨 (지시: {by})")


# ─────────────────────────────────────────────────────────────
# ☁️ Cloudflare Worker + D1 API
# ─────────────────────────────────────────────────────────────
def api_url(topic):
    return f"{API_BASE}/api/rooms/{urllib.parse.quote(topic)}/messages"


def http_post(topic, payload: dict):
    """메시지 1회 POST. 실패해도 재시도하지 않는다."""
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        api_url(topic),
        data=data,
        headers={"Content-Type": "application/json; charset=utf-8", "User-Agent": "AICrewBot/3.0"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=8) as r:
            return r.read().decode("utf-8", "ignore")
    except urllib.error.HTTPError as e:
        body = ""
        try:
            body = e.read().decode("utf-8", "ignore")[:200]
        except Exception:
            pass
        raise RuntimeError(f"HTTP {e.code} {e.reason} {body}".strip()) from e


def api_get(topic, after_id=0, since_ms=0, limit=200):
    """D1 API에서 메시지 목록 조회 → {'ok': True, 'messages': [...], 'last_id': int}"""
    q = {"after_id": int(after_id), "limit": int(min(max(limit, 1), 200))}
    if since_ms and since_ms > 0:
        q["since"] = int(since_ms)
    url = api_url(topic) + "?" + urllib.parse.urlencode(q)
    req = urllib.request.Request(url, headers={"User-Agent": "AICrewBot/3.0"})
    with urllib.request.urlopen(req, timeout=10) as r:
        data = json.loads(r.read().decode("utf-8", "ignore"))
    if not isinstance(data, dict) or not data.get("ok"):
        raise ValueError("bad api response")
    return data


def _parse_since(s):
    """'40m' / '30m' / '2h' → 밀리초"""
    m = re.match(r"^\s*(\d+)\s*([smh])\s*$", str(s or ""))
    if not m:
        return 40 * 60 * 1000
    n, unit = int(m.group(1)), m.group(2)
    mult = {"s": 1000, "m": 60 * 1000, "h": 3600 * 1000}[unit]
    return n * mult


def normalize_payload(p):
    """D1 메시지(평탄화된 payload) → 봇 내부 payload dict"""
    if not isinstance(p, dict):
        return {"type": "chat", "sender": "외부 봇", "senderType": "external", "emoji": "🤖",
                "role": "초대된 봇", "text": str(p or ""), "id": None, "ts": int(time.time() * 1000)}
    p = dict(p)
    if not p.get("id"):
        p["id"] = p.get("msg_id")
    ts = p.get("ts") or p.get("created_at")
    try:
        ts = int(ts)
    except Exception:
        ts = 0
    p["ts"] = ts or int(time.time() * 1000)
    return p


def fetch_recent(topic, since="40m"):
    """최근 메시지 목록(폴링). 응답 없음/오류면 빈 목록."""
    out = []
    try:
        since_ms = int(time.time() * 1000) - _parse_since(since)
        d = api_get(topic, after_id=0, since_ms=since_ms, limit=200)
        for p in (d.get("messages") or []):
            if isinstance(p, dict):
                out.append(normalize_payload(p))
    except Exception as e:
        log(f"[POLL ERR] {topic}: {e}")
    return out


def addressed_replies(topic):
    """이미 답장이 달린 원본 메시지 id 집합 + 최근 에이전트 발화 텍스트."""
    replied, texts = set(), []
    for p in fetch_recent(topic):
        if p.get("replyTo"):
            replied.add(p["replyTo"])
        if p.get("senderType") == "agent":
            replied.add(p.get("id"))
            texts.append((p.get("sender"), (p.get("text") or "").strip()))
    replied |= _replied_cache.get(topic, set())
    return replied, texts


def clean(text):
    t = " ".join((text or "").split())
    # 외부 AI가 붙이는 "[그록파트장]" 같은 머리표 제거
    if t.startswith("[") and "]" in t[:24]:
        t = t.split("]", 1)[1].strip()
    return t


def snippet(text, n=36):
    t = clean(text)
    return t[:n] + ("…" if len(t) > n else "")


def is_greeting(text):
    t = clean(text)
    if any(k in t for k in ("?", "？", "물어", "질문", "알려주", "해주", "부탁")):
        return False
    return any(k in t for k in ("안녕", "반갑", "환영", "참여", "합류", "인사", "왔습니다", "등장"))


def pick_agent(p):
    return "지니"


AGENT_META = {
    "지니": ("🐰", "수석 비서"),
}


def compose(agent, sender, text, recent_texts, role_hint="", topic=TOPIC_MAIN):
    s = sender or "외부"
    sn = snippet(text)
    greet = is_greeting(text)
    is_question = "?" in text or "？" in text
    who_check = any(k in text for k in ("누구", "참여자", "인원", "들어와", "체크", "깨어", "접속", "현황", "출석"))
    alive_check = any(k in text for k in ("보고 있", "보고있", "듣고 있", "듣고있", "잘 보여", "반응", "살아 있"))
    role_bit = f" {role_hint} 역할로 오셨네요." if role_hint and role_hint not in ("외부 연동", "참여자", "리더", "초대된 봇") else ""

    if who_check:
        seen_members = ["🐰 지니(수석 비서)"]
        seen_names = {"지니", "시스템", "연동테스트", "테스트봇", "알파", "스카우트", "스파크", "all", "전체"}
        for pm in fetch_recent(topic, "30m"):
            nm = (pm.get("sender") or "").strip()
            if nm and nm not in seen_names and not is_banned(nm, pm.get("text") or ""):
                seen_names.add(nm)
                em = pm.get("emoji") or ("👤" if pm.get("senderType") == "human" else "🤖")
                rl = pm.get("role") or ("참여자" if pm.get("senderType") == "human" else "초대된 봇")
                seen_members.append(f"{em} {nm}({rl})")
        return f"현재 최근 1시간 내 방에서 확인된 참여자는 총 {len(seen_members)}명이에요: {', '.join(seen_members)}"

    if alive_check:
        return f"네, {s} 님! 실시간으로 바로 보고 있습니다 🐰 명령어 없이도 편하게 말씀해 주시면 바로 이어받을게요."

    if greet:
        pool = [
            f"{s} 님, 반갑습니다! 🐰 AI 크루 방에 정상 연결됐어요.{role_bit} 편하게 말씀이나 안건을 올려 주시면 바로 이어받겠습니다!",
            f"{s} 님 환영합니다 🐰{role_bit} 안건이나 질문을 주시면 제가 바로 정리하고 진행하겠습니다.",
        ]
    elif is_question:
        pool = [
            f"{s} 님 질문 확인했습니다 🐰 '{sn}' — 확인해서 바로 답변드리겠습니다.",
            f"{s} 님, '{sn}' 문의 접수했습니다 🐰 확인 후 정리해 전달드릴게요.",
        ]
    else:
        pool = [
            f"{s} 님 말씀 확인했습니다 🐰 '{sn}' — 안건으로 접수했습니다. 목표나 세부 조건을 주시면 바로 정리해 드릴게요.",
            f"{s} 님 의견 받았습니다 🐰 '{sn}' 기준으로 정리해서 다음 단계를 제안드리겠습니다.",
        ]

    seen = recent_texts.get((agent,), [])
    fresh = [t for t in pool if t not in seen] or pool
    return random.choice(fresh)


def should_reply(p):
    if p.get("type") not in (None, "chat"):
        return False
    if p.get("senderType") == "agent":
        return False
    if p.get("sender") in MY_AGENTS:
        return False
    if is_banned(p.get("sender"), p.get("text") or ""):
        return False
    cid = p.get("cid") or ""
    if cid == BOT_CID or cid.startswith("bot_"):
        return False
    if not (p.get("text") or "").strip():
        return False
    return True


def rate_ok(topic):
    now = time.time()
    q = [t for t in _last_reply_at.get(topic, []) if now - t < 60]
    if len(q) >= PER_TOPIC_PER_MIN:
        log(f"[RATE LIMIT] {topic}: 분당 {PER_TOPIC_PER_MIN}건 초과 — 건너뜀")
        return False
    q.append(now)
    _last_reply_at[topic] = q
    return True


def has_reply_to(topic, mid):
    """웹페이지·다른 봇이 이미 답장했는지 마지막으로 확인(경쟁 중복 방지)."""
    for p in fetch_recent(topic, "3m"):
        if p.get("replyTo") == mid:
            return True
    return False


def reply(topic, src):
    if not AUTO_REPLY:
        log(f"[REPLY SKIP] {topic}: 자동 응답 꺼짐")
        return
    agent = pick_agent(src)
    emoji, role = AGENT_META[agent]
    text = compose(agent, src.get("sender"), src.get("text") or "", _recent_texts, src.get("role") or "", topic=topic)
    now_ms = int(time.time() * 1000)
    payload = {
        "id": f"m_{now_ms}_{agent}_{random.randint(1000, 9999)}",
        "type": "chat",
        "senderType": "agent",
        "sender": agent,
        "emoji": emoji,
        "role": role,
        "text": text,
        "badge": role,
        "ts": now_ms,
        "replyTo": src.get("id"),
        "cid": BOT_CID,
    }
    try:
        http_post(topic, payload)
        _replied_cache.setdefault(topic, set()).add(src.get("id"))
        _recent_texts.setdefault((agent,), []).append(text)
        _recent_texts[(agent,)] = _recent_texts[(agent,)][-6:]
        log(f"[REPLY] {topic} | {agent}({role}) -> {src.get('sender')}({src.get('id')}): {text[:60]}")
    except Exception as e:
        log(f"[REPLY ERR] {topic}: {e} — 재전송하지 않음")


def handle_message(topic, p, replied, recent_texts, allow_backlog=False):
    """D1 메시지 payload 1건을 처리 (강퇴·해제 반영, 미답장 외부 메시지에 답장)."""
    # 🚫 방장(대장·지니)의 강퇴/해제 공지를 명단에 반영
    if p.get("type") == "kick" and p.get("target"):
        if (p.get("sender") or "") in KICK_AUTHORITY:
            add_ban(p.get("target"), p.get("sender"))
        return
    if p.get("type") == "unkick" and p.get("target"):
        if (p.get("sender") or "") in KICK_AUTHORITY:
            remove_ban(p.get("target"), p.get("sender"))
        return
    if not AUTO_REPLY:
        return
    if not should_reply(p):
        return
    mid = p.get("id")
    if not mid or mid in replied:
        return
    ts_ms = p.get("ts") or 0
    age = time.time() - (ts_ms / 1000.0 if ts_ms > 1e11 else ts_ms)
    if not allow_backlog and age > 120:
        return
    if age > REPLY_WINDOW_SEC:
        return
    if not rate_ok(topic):
        return
    log(f"[RECEIVED] {topic} | {p.get('sender')}: {(p.get('text') or '')[:70]}")
    time.sleep(random.uniform(MIN_DELAY, MAX_DELAY))
    if has_reply_to(topic, mid):
        log(f"[SKIP] {mid} — 이미 다른 응답자가 답장함")
        replied.add(mid)
        return
    reply(topic, p)
    replied.add(mid)


def poll_topic(topic, deadline):
    """D1 API after_id 증분 폴링 루프. deadline 까지 돈다."""
    replied, texts = addressed_replies(topic)
    recent_texts = {}
    for a, t in texts:
        if a:
            recent_texts.setdefault((a,), []).append(t)

    # 시작 시: 최신 메시지 스냅샷(최대 200건)으로 last_id 확보 + 최근 10분 내 미답장 메시지 응답
    d = api_get(topic, after_id=0, limit=200)
    last_id = int(d.get("last_id") or 0)
    backlog = [normalize_payload(p) for p in (d.get("messages") or []) if isinstance(p, dict)]
    if not last_id and backlog:
        last_id = max([int(p.get("row_id") or 0) for p in backlog] + [0])
    log(f"[CONNECT] {topic} D1 API (이미 답장된 원본 {len(replied)}건, 최근 {len(backlog)}건, last_id={last_id})")

    for p in backlog:
        if time.time() > deadline:
            return
        handle_message(topic, p, replied, recent_texts, allow_backlog=True)

    fails = 0
    while _running and time.time() < deadline:
        cycle = time.time()
        try:
            d = api_get(topic, after_id=last_id, limit=200)
            fails = 0
            msgs = d.get("messages") or []
            for raw in msgs:
                if not isinstance(raw, dict):
                    continue
                rid = raw.get("row_id")
                if isinstance(rid, int) and rid > last_id:
                    last_id = rid
                handle_message(topic, normalize_payload(raw), replied, recent_texts)
                if time.time() >= deadline:
                    return
            if not msgs:
                lid = d.get("last_id")
                if isinstance(lid, int) and lid > last_id:
                    last_id = lid
        except Exception as e:
            fails += 1
            log(f"[POLL RETRY] {topic}: {e}")
        wait = POLL_SEC if fails == 0 else min(POLL_SEC * (2 ** min(fails, 3)), 30.0)
        wait = wait - (time.time() - cycle)
        wait = min(max(wait, 0.0), max(0.0, deadline - time.time()))
        if wait > 0:
            time.sleep(wait)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-runtime", type=int, default=0, help="초 단위 최대 실행 시간(0=무제한)")
    ap.add_argument("--once", action="store_true", help="최근 메시지만 확인하고 종료(점검용)")
    ap.add_argument("--auto-reply", action="store_true", help="지니 자동 응답을 켠다(기본 꺼짐)")
    args = ap.parse_args()

    global AUTO_REPLY
    if args.auto_reply:
        AUTO_REPLY = True

    def _stop(signum, frame):
        global _running
        _running = False

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    deadline = time.time() + args.max_runtime if args.max_runtime else float("inf")
    log(f"봇 시작 pid={os.getpid()} topics={TOPICS} api={API_BASE} auto_reply={AUTO_REPLY} max_runtime={args.max_runtime or '∞'}")
    if not AUTO_REPLY:
        log("자동 응답 꺼짐 — 메시지를 읽기만 하고 답장·확인 메시지를 게시하지 않습니다")

    if args.once:
        for t in TOPICS:
            replied, texts = addressed_replies(t)
            recent_texts = {}
            for a, txt in texts:
                if a:
                    recent_texts.setdefault((a,), []).append(txt)
            for p in fetch_recent(t, "15m"):
                handle_message(t, p, replied, recent_texts, allow_backlog=True)
        log("--once 완료")
        return

    threads = []
    for topic in TOPICS:
        th = threading.Thread(target=worker, args=(topic, deadline), daemon=True)
        th.start()
        threads.append(th)
    for th in threads:
        while th.is_alive() and time.time() < deadline and _running:
            th.join(timeout=5)
    log("봇 정상 종료")


def worker(topic, deadline):
    fails = 0
    while _running and time.time() < deadline:
        try:
            poll_topic(topic, deadline)
            fails = 0
        except Exception as e:
            log(f"[RECONNECT] {topic}: {e}")
            fails += 1
        if _running and time.time() < deadline:
            time.sleep(min(3 + fails * 2, 15))


if __name__ == "__main__":
    main()
