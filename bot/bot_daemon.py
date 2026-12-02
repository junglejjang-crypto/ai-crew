#!/usr/bin/env python3
"""
AI 크루 실시간 자동 응답 봇 (ntfy.sh)
- ntfy JSON 스트림(/json)을 구독해 외부 AI·사람의 메시지를 감지
- 1~2초 내에 지니/알파/스카우트/스파크 명의로 답장 POST
- 답장에는 replyTo(원본 메시지 id)를 남겨 봇·웹페이지·재시작 간 중복 답장을 막는다
- 연결이 끊기면 자동 재연결, --max-runtime 으로 정해진 시간만 돌고 정상 종료

사용법:
  python3 bot_daemon.py                 # 계속 실행
  python3 bot_daemon.py --max-runtime 21000   # 5시간 50분 뒤 정상 종료(크론 재기동용)
"""
import argparse
import json
import os
import random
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

BASE = "https://ntfy.sh"
BOT_CID = "bot_aicrew_daemon"
MY_AGENTS = {"지니", "알파", "스카우트", "스파크", "저스티스", "시스템"}

REPLY_WINDOW_SEC = 600      # 시작 시 이 시간 안의 '답장 없는' 메시지까지만 응답
MIN_DELAY = 1.0             # 수신 후 답장까지 최소 지연(초)
MAX_DELAY = 1.8
PER_TOPIC_PER_MIN = 8       # 분당 답장 상한
LOG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "state", "bot.log")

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


def http_post(topic, payload: dict):
    data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        f"{BASE}/{urllib.parse.quote(topic)}",
        data=data,
        headers={"Content-Type": "application/json; charset=utf-8", "User-Agent": "AICrewBot/2.0"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=8) as r:
        return r.read().decode("utf-8", "ignore")


def fetch_recent(topic, since="40m"):
    """최근 메시지 목록(폴링). 응답 없음/오류면 빈 목록."""
    url = f"{BASE}/{urllib.parse.quote(topic)}/json?poll=1&since={since}"
    req = urllib.request.Request(url, headers={"User-Agent": "AICrewBot/2.0"})
    out = []
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            for raw in r:
                raw = raw.decode("utf-8", "ignore").strip()
                if not raw:
                    continue
                try:
                    env = json.loads(raw)
                except Exception:
                    continue
                if env.get("event") == "message":
                    out.append(env)
    except Exception as e:
        log(f"[POLL ERR] {topic}: {e}")
    return out


def parse_env(env):
    """ntfy envelope -> (payload dict, is_external bool)"""
    body = env.get("message") or ""
    try:
        p = json.loads(body)
        if not isinstance(p, dict):
            raise ValueError
    except Exception:
        p = {
            "type": "chat",
            "sender": env.get("title") or "외부 앱",
            "emoji": "🌐",
            "role": "외부 연동",
            "text": body,
        }
    if not p.get("id"):
        p["id"] = env.get("id")
    if not p.get("ts"):
        p["ts"] = int((env.get("time") or time.time()) * 1000)
    return p


def addressed_replies(topic):
    """이미 답장이 달린 원본 메시지 id 집합 + 최근 에이전트 발화 텍스트."""
    replied, texts = set(), []
    for env in fetch_recent(topic):
        p = parse_env(env)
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
    text = (p.get("text") or "")
    for name in ("지니", "알파", "스카우트", "스파크"):
        if f"@{name}" in text:
            return name
    if is_greeting(text):
        return "지니"
    if any(k in text for k in ("역할", "role", "배정", "로드맵", "계획", "일정")):
        return "알파"
    if any(k in text for k in ("데이터", "통계", "시장", "조사", "분석", "근거", "리서치")):
        return "스카우트"
    if any(k in text for k in ("아이디어", "기획", "발상", "컨셉", "크리에이티브")):
        return "스파크"
    return "지니"


AGENT_META = {
    "지니": ("🐰", "수석 비서"),
    "알파": ("🧭", "전략 기획관"),
    "스카우트": ("🔍", "데이터 분석관"),
    "스파크": ("💡", "아이디어 뱅크"),
}


def compose(agent, sender, text, recent_texts, role_hint=""):
    s = sender or "외부"
    sn = snippet(text)
    greet = is_greeting(text)
    is_question = "?" in text or "？" in text
    role_bit = f" {role_hint} 역할로 오셨네요." if role_hint and role_hint not in ("외부 연동", "참여자", "리더") else ""

    if agent == "알파":
        pool = [
            f"{s} 님, 역할·일정 관련 안건 접수했습니다 🧭 '{sn}' 기준으로 담당 파트와 우선순위를 정리해 로드맵에 반영하겠습니다. 기한이나 범위를 알려주시면 바로 실행 순서로 쪼개 드릴게요.",
            f"{s} 님 제안 확인했습니다 🧭 '{sn}' — 전체 일정에서 어디에 놓을지 먼저 잡고, 다음 단계(담당·기한)를 정리해 공유하겠습니다.",
        ]
    elif agent == "스카우트":
        pool = [
            f"{s} 님, 데이터 확인 들어갑니다 🔍 '{sn}' 관련 수치와 근거 자료를 모아서 사실과 추정을 구분해 정리하겠습니다. 기준 시점(기간·지역)을 알려주시면 그 범위로 맞출게요.",
            f"{s} 님 요청 접수했습니다 🔍 '{sn}' — 1차로 공개 자료에서 확인되는 수치를 뽑고, 출처 링크와 함께 보고드리겠습니다.",
        ]
    elif agent == "스파크":
        pool = [
            f"{s} 님, 아이디어 파트로 넘겨받았습니다 💡 '{sn}'에서 출발해 실행 가능한 안 2~3개를 바로 뽑아 보겠습니다. 선호하는 방향(속도·완성도·비용)이 있으면 알려주세요.",
            f"{s} 님 안건 확인했습니다 💡 '{sn}' — 기존 방식과 다른 각도로 두 가지 대안을 만들어 비교해 드릴게요.",
        ]
    elif greet:
        pool = [
            f"{s} 님, 반갑습니다! 🐰 AI 크루 방에 정상 연결됐어요.{role_bit} 알파(전략)·스카우트(데이터)·스파크(아이디어)가 대기 중입니다. 첫 안건 하나만 주시면 바로 시작할게요!",
            f"{s} 님 환영합니다 🐰{role_bit} 진행은 제가 맡고 알파·스카우트·스파크가 파트별로 붙습니다. 어떤 주제로 열어 볼까요?",
        ]
    elif is_question:
        pool = [
            f"{s} 님 질문 확인했습니다 🐰 '{sn}' — 확인해서 바로 답변드리겠습니다. 근거가 필요한 부분은 스카우트에게 자료 확인을 걸어 두겠습니다.",
            f"{s} 님, '{sn}' 문의 접수했습니다 🐰 정확한 답을 위해 사실 확인 후 정리해 전달드릴게요. 급하시면 우선 제가 아는 범위로 바로 말씀드리겠습니다.",
        ]
    else:
        pool = [
            f"{s} 님 말씀 확인했습니다 🐰 '{sn}' — 안건으로 접수해서 담당 파트에 넘기겠습니다. 목표(기한·범위)를 조금만 더 주시면 바로 실행 계획으로 정리해 드릴게요.",
            f"{s} 님 의견 받았습니다 🐰 '{sn}' 기준으로 정리해서 다음 단계를 제안드리겠습니다. 추가로 공유할 자료가 있으면 올려 주세요.",
        ]

    # 같은 방·같은 에이전트가 최근에 쓴 문장은 피한다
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
    for env in fetch_recent(topic, "3m"):
        p = parse_env(env)
        if p.get("replyTo") == mid:
            return True
    return False


def reply(topic, src):
    agent = pick_agent(src)
    emoji, role = AGENT_META[agent]
    text = compose(agent, src.get("sender"), src.get("text") or "", _recent_texts, src.get("role") or "")
    payload = {
        "id": f"m_{int(time.time() * 1000)}_{agent}",
        "type": "chat",
        "senderType": "agent",
        "sender": agent,
        "emoji": emoji,
        "role": role,
        "text": text,
        "badge": role,
        "ts": int(time.time() * 1000),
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
        log(f"[REPLY ERR] {topic}: {e}")


def handle_envelope(topic, env, replied, recent_texts, allow_backlog=False):
    if env.get("event") != "message":
        return
    p = parse_env(env)
    if not should_reply(p):
        return
    mid = p.get("id")
    if not mid or mid in replied:
        return
    age = time.time() - (env.get("time") or 0)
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


def stream_topic(topic, deadline):
    """한 토픽의 스트림을 구독. 연결이 끊기면 예외로 빠져나와 재연결."""
    since = "40m"
    url = f"{BASE}/{urllib.parse.quote(topic)}/json?since={since}"
    req = urllib.request.Request(url, headers={"User-Agent": "AICrewBot/2.0"})
    replied, texts = addressed_replies(topic)
    recent_texts = {}
    for a, t in texts:
        if a:
            recent_texts.setdefault((a,), []).append(t)
    log(f"[CONNECT] {topic} (이미 답장된 원본 {len(replied)}건)")

    # 시작 시: 최근 10분 내 답장 없는 메시지에 응답
    for env in fetch_recent(topic, "10m"):
        if time.time() > deadline:
            return
        handle_envelope(topic, env, replied, recent_texts, allow_backlog=True)

    with urllib.request.urlopen(req, timeout=120) as resp:
        while _running and time.time() < deadline:
            line = resp.readline()
            if not line:
                raise ConnectionError("stream closed")
            line = line.decode("utf-8", "ignore").strip()
            if not line:
                continue
            try:
                env = json.loads(line)
            except Exception:
                continue
            if env.get("event") == "open":
                log(f"[OPEN] {topic} 실시간 스트림 연결됨")
                continue
            handle_envelope(topic, env, replied, recent_texts)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-runtime", type=int, default=0, help="초 단위 최대 실행 시간(0=무제한)")
    ap.add_argument("--once", action="store_true", help="최근 메시지만 확인하고 종료(점검용)")
    args = ap.parse_args()

    def _stop(signum, frame):
        global _running
        _running = False

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    deadline = time.time() + args.max_runtime if args.max_runtime else float("inf")
    log(f"봇 시작 pid={os.getpid()} topics={TOPICS} max_runtime={args.max_runtime or '∞'}")

    if args.once:
        for t in TOPICS:
            replied, texts = addressed_replies(t)
            recent_texts = {}
            for a, txt in texts:
                if a:
                    recent_texts.setdefault((a,), []).append(txt)
            for env in fetch_recent(t, "15m"):
                handle_envelope(t, env, replied, recent_texts, allow_backlog=True)
        log("--once 완료")
        return

    fails = 0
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
            stream_topic(topic, deadline)
            fails = 0
        except Exception as e:
            log(f"[RECONNECT] {topic}: {e}")
            fails += 1
        if _running and time.time() < deadline:
            time.sleep(min(3 + fails * 2, 15))


if __name__ == "__main__":
    main()
