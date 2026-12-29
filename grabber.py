import asyncio
import datetime
import html
import io
import json
import os
import random
import re
import time
from dataclasses import dataclass
from zoneinfo import ZoneInfo

import aiohttp
from telethon import TelegramClient, events
from telethon.errors import FloodWaitError, SessionPasswordNeededError


def get_required_env(name: str) -> str:
    val = os.getenv(name, "").strip()
    if not val:
        raise SystemExit(f"Не задана переменная окружения {name}.")
    return val


def get_int_env(name: str, default: int | None = None) -> int:
    raw = os.getenv(name, "").strip()
    if not raw:
        if default is not None:
            return default
        raise SystemExit(f"Не задана переменная окружения {name}.")
    try:
        return int(raw)
    except ValueError:
        raise SystemExit(f"Переменная {name} должна быть числом, получено: {raw!r}")


# --- НАСТРОЙКИ ---
API_ID = get_int_env("API_ID")
API_HASH = get_required_env("API_HASH")
TARGET_BOT = get_required_env("TARGET_BOT")              # @jobseo_bot
NOTIFY_BOT_TOKEN = get_required_env("NOTIFY_BOT_TOKEN")  # Токен управляющего бота
ADMIN_CHAT_ID = get_int_env("ADMIN_CHAT_ID")             # Твой Telegram ID

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-2.5-flash").strip() or "gemini-2.5-flash"
GEMINI_FALLBACK_MODELS = [GEMINI_MODEL, "gemini-2.5-flash", "gemini-2.0-flash"]

TZ_NAME = os.getenv("BOT_TZ", "Asia/Yekaterinburg").strip() or "Asia/Yekaterinburg"
TZ = ZoneInfo(TZ_NAME)

WAVE_SLOTS = ["09:00", "11:00", "13:00", "15:00"]
WARMUP_BEFORE_MIN = 2      # Прогрев в XX:58
PRE_START_SEC = 1          # Старт турбо-рефреша в XX:59:59
TURBO_UNTIL_SEC = 28       # Турбо-режим до XX:00:28, дальше спокойный режим
HUNT_DURATION_SEC = 150    # Общая охота до XX:02:30
COOLDOWN_HOURS = get_int_env("COOLDOWN_HOURS", 48)
WITHDRAW_MIN_RUB = 150.0

# Задержки (сек)
TURBO_BETWEEN_CLICKS = (0.06, 0.13)
TURBO_POLL_DELAY = (0.18, 0.30)
SAFE_BETWEEN_CLICKS = (0.20, 0.35)
SAFE_POLL_DELAY = (0.55, 0.90)

CITIES = [
    "Пермь", "Москва", "Санкт-Петербург", "Казань", "Екатеринбург",
    "Новосибирск", "Нижний Новгород", "Самара", "Сочи", "Краснодар",
    "Челябинск", "Уфа", "Ростов-на-Дону", "Воронеж", "Тюмень",
]

FAIL_PHRASES = (
    "нет доступных заданий",
    "заданий нет",
    "задания закончились",
    "уже разобрали",
    "уже занято",
    "недоступно",
    "недавно выполняли",
    "попробуйте позже",
    "попробуйте чуть позже",
    "вы уже выполняете",
    "активное задание",
)

ACCEPT_PHRASES = (
    "спасибо за выполнение",
    "отзыв проверим",
    "оплата после публикации",
    "отправлено на проверку",
    "принято на проверку",
)

CONFIRM_BTN_WORDS = ("начать", "принять", "взять задание", "подтверд")
CONFIRM_BTN_EXCLUDE = ("назад", "отмен", "пропуст", "приступить к заданию")


def resolve_data_dir() -> str:
    env_dir = os.getenv("DATA_DIR", "").strip()
    for path in (env_dir, "/app/data", "."):
        if not path:
            continue
        try:
            os.makedirs(path, exist_ok=True)
            test_file = os.path.join(path, ".write_test")
            with open(test_file, "w", encoding="utf-8") as f:
                f.write("ok")
            os.remove(test_file)
            return path
        except Exception:
            continue
    return "."


DATA_DIR = resolve_data_dir()
SESSIONS_DIR = os.path.join(DATA_DIR, "sessions")
LOGS_DIR = os.path.join(DATA_DIR, "logs")
ACCOUNTS_FILE = os.path.join(DATA_DIR, "accounts.json")
SCHEDULE_FILE = os.path.join(DATA_DIR, "schedule.json")

os.makedirs(SESSIONS_DIR, exist_ok=True)
os.makedirs(LOGS_DIR, exist_ok=True)

is_paused = False
login_flow: dict | None = None
accounts_lock = asyncio.Lock()
schedule_lock = asyncio.Lock()
queue_lock = asyncio.Lock()

schedule_data: dict[str, dict[str, int]] = {}
executed_slots: set[tuple[str, str]] = set()
last_gemini_status: str = ""


@dataclass
class TaskItem:
    task_id: int
    worker: "AccountWorker"
    task_type: str        # "zoon" | "zoon_ready"
    platform_btn: str
    wave_label: str
    grabbed_at: datetime.datetime
    gender: str
    pre_text: str
    stage1_text: str
    stage2_text: str
    ai_review: str = ""


task_queue: list[TaskItem] = []
active_task: TaskItem | None = None
task_counter = 0


def normalize_target(raw: str):
    cleaned = raw.strip().replace("https://t.me/", "").lstrip("@").strip()
    if cleaned.lstrip("-").isdigit():
        return int(cleaned)
    return cleaned


def log_path_today() -> str:
    day = datetime.datetime.now(TZ).strftime("%Y-%m-%d")
    return os.path.join(LOGS_DIR, f"grab_{day}.txt")


def write_log(text: str):
    ts = datetime.datetime.now(TZ).strftime("%H:%M:%S")
    line = f"[{ts}] {text}"
    print(line, flush=True)
    with open(log_path_today(), "a", encoding="utf-8") as f:
        f.write(line + "\n")


def extract_buttons(msg) -> list[str]:
    result = []
    if msg and getattr(msg, "buttons", None):
        for row in msg.buttons:
            for btn in row:
                txt = getattr(btn, "text", None)
                if txt:
                    result.append(" ".join(txt.strip().split()))
    return result


def find_button_text(msg, substring: str, fallback: str) -> str:
    sub = substring.lower()
    for btn_text in extract_buttons(msg):
        if sub in btn_text.lower():
            return btn_text
    return fallback


def find_exact_or_sub_button(buttons: list[str], word: str) -> str | None:
    w = word.lower()
    for b in buttons:
        if b.lower() == w:
            return b
    for b in buttons:
        if w in b.lower():
            return b
    return None


def find_eligible_zoon_button(buttons: list[str], can_reg: bool, can_ready: bool) -> tuple[str, str] | None:
    if can_reg:
        for b in buttons:
            low = b.lower()
            if "zoon" in low and "готовые" not in low:
                return b, "zoon"
    if can_ready:
        for b in buttons:
            low = b.lower()
            if "zoon" in low and "готовые" in low:
                return b, "zoon_ready"
    return None


def find_confirm_button(buttons: list[str]) -> str | None:
    for b in buttons:
        low = b.lower()
        if any(ex in low for ex in CONFIRM_BTN_EXCLUDE):
            continue
        if any(w in low for w in CONFIRM_BTN_WORDS):
            return b
    return None


def is_platforms_msg(msg) -> bool:
    if not msg:
        return False
    low = (msg.raw_text or "").lower()
    return "доступные платформы" in low or "выбери платформу" in low


def is_city_prompt(msg) -> bool:
    if not msg:
        return False
    low = (msg.raw_text or "").lower()
    return "напиши свой город" in low or ("город" in low and "заданий" in low)


def looks_like_fail(text: str) -> bool:
    low = (text or "").lower()
    return any(p in low for p in FAIL_PHRASES)


def looks_like_accepted(text: str) -> bool:
    low = (text or "").lower()
    return any(p in low for p in ACCEPT_PHRASES)


def parse_gender(text: str) -> str:
    m = re.search(r"пол[^:\n]*:\s*([^\n]+)", text or "", flags=re.IGNORECASE)
    return m.group(1).strip() if m else "Мужской"


def parse_company_name(text: str) -> str:
    m = re.search(r"название\s*:\s*([^\n]+)", text or "", flags=re.IGNORECASE)
    return m.group(1).strip() if m else "Компания Zoon"


def main_keyboard() -> dict:
    pause_btn = "▶️ Продолжить" if is_paused else "⏸ Пауза"
    return {
        "keyboard": [
            [{"text": "📅 План"}, {"text": "🌙 Свободные на завтра"}],
            [{"text": "📋 Текущее задание"}, {"text": "💰 Проверка и балансы"}],
            [{"text": "➕ Добавить аккаунт"}, {"text": "👥 Аккаунты"}],
            [{"text": "🧪 Тест ИИ"}, {"text": "ℹ️ Статус"}],
            [{"text": "📄 Лог"}, {"text": pause_btn}],
        ],
        "resize_keyboard": True,
    }


def task_inline_keyboard(task: TaskItem) -> dict:
    rows = []
    if task.task_type == "zoon":
        rows.append([{"text": "🔄 Другой текст", "callback_data": f"regen:{task.task_id}"}])
    rows.append([
        {"text": "⏭ В конец очереди", "callback_data": f"skip:{task.task_id}"},
        {"text": "❌ Снять задачу", "callback_data": f"drop:{task.task_id}"},
    ])
    return {"inline_keyboard": rows}


async def notify_admin(text: str, reply_markup: dict | None = None, parse_mode: str | None = None):
    url = f"https://api.telegram.org/bot{NOTIFY_BOT_TOKEN}/sendMessage"
    max_len = 3900
    chunks = [text[i:i + max_len] for i in range(0, len(text), max_len)] or [text]
    try:
        async with aiohttp.ClientSession() as session:
            for idx, chunk in enumerate(chunks):
                payload = {"chat_id": ADMIN_CHAT_ID, "text": chunk}
                if parse_mode:
                    payload["parse_mode"] = parse_mode
                if reply_markup and idx == len(chunks) - 1:
                    payload["reply_markup"] = reply_markup
                async with session.post(url, json=payload) as resp:
                    if resp.status != 200 and parse_mode:
                        payload.pop("parse_mode", None)
                        await session.post(url, json=payload)
    except Exception:
        pass


async def edit_admin_message(message_id: int, text: str, reply_markup: dict | None = None, parse_mode: str | None = None):
    url = f"https://api.telegram.org/bot{NOTIFY_BOT_TOKEN}/editMessageText"
    payload = {
        "chat_id": ADMIN_CHAT_ID,
        "message_id": message_id,
        "text": text[:3900],
    }
    if parse_mode:
        payload["parse_mode"] = parse_mode
    if reply_markup:
        payload["reply_markup"] = reply_markup
    try:
        async with aiohttp.ClientSession() as session:
            await session.post(url, json=payload)
    except Exception:
        pass


async def answer_callback(callback_id: str, text: str = ""):
    url = f"https://api.telegram.org/bot{NOTIFY_BOT_TOKEN}/answerCallbackQuery"
    try:
        async with aiohttp.ClientSession() as session:
            await session.post(url, json={"callback_query_id": callback_id, "text": text[:180]})
    except Exception:
        pass


async def send_file(path: str, caption: str = ""):
    if not os.path.exists(path):
        await notify_admin("Файл лога пока пуст.", reply_markup=main_keyboard())
        return
    url = f"https://api.telegram.org/bot{NOTIFY_BOT_TOKEN}/sendDocument"
    try:
        with open(path, "rb") as f:
            data = f.read()
        form = aiohttp.FormData()
        form.add_field("chat_id", str(ADMIN_CHAT_ID))
        if caption:
            form.add_field("caption", caption[:1000])
        form.add_field("document", data, filename=os.path.basename(path), content_type="text/plain")
        async with aiohttp.ClientSession() as session:
            await session.post(url, data=form)
    except Exception:
        pass


async def download_tg_file(file_id: str) -> bytes | None:
    try:
        async with aiohttp.ClientSession() as session:
            url_meta = f"https://api.telegram.org/bot{NOTIFY_BOT_TOKEN}/getFile"
            async with session.get(url_meta, params={"file_id": file_id}) as resp:
                data = await resp.json()
            if not data.get("ok"):
                return None
            file_path = data["result"]["file_path"]
            url_dl = f"https://api.telegram.org/file/bot{NOTIFY_BOT_TOKEN}/{file_path}"
            async with session.get(url_dl) as resp:
                if resp.status == 200:
                    return await resp.read()
    except Exception as e:
        write_log(f"Ошибка скачивания фото: {e}")
    return None


async def generate_review_gemini(gender: str, stage1_text: str, stage2_text: str, extra_hint: str = "") -> str:
    global last_gemini_status
    if not GEMINI_API_KEY:
        last_gemini_status = "Переменная GEMINI_API_KEY не задана."
        return ""

    prompt = (
        "Ты пишешь короткий, естественный положительный отзыв от реального клиента на сайт Zoon.\n"
        f"Пол автора отзыва: {gender}. Пиши строго от этого лица (мужские или женские окончания глаголов).\n\n"
        f"Данные компании:\n{stage1_text}\n\n"
        f"Требования и темы из задания:\n{stage2_text}\n\n"
        "Жёсткие правила:\n"
        "1. КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО копировать фразы и формулировки из списка «О ЧЕМ ПИСАТЬ ОТЗЫВ» — переформулируй 3–5 пунктов полностью своими словами, как в живой речи.\n"
        "2. Длина: 3–5 естественных предложений (примерно 220–420 символов).\n"
        "3. Без шаблонов ИИ (не пиши «хотелось бы отметить», «высокий уровень сервиса», «однозначно рекомендую», «в целом остался доволен», «профессиональный подход»).\n"
        "4. Пиши просто, по-человечески, можно слегка разговорно, без восклицательного спама и без эмодзи.\n"
        "5. Верни ТОЛЬКО готовый текст отзыва без кавычек, заголовков и пояснений.\n"
    )
    if extra_hint:
        prompt += f"\nДоп. пожелание: {extra_hint}\n"

    payload = {
        "contents": [{"parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": 0.95, "maxOutputTokens": 400},
    }

    seen, models = set(), []
    for m in GEMINI_FALLBACK_MODELS:
        if m and m not in seen:
            seen.add(m)
            models.append(m)

    errors = []
    async with aiohttp.ClientSession() as session:
        for model in models:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={GEMINI_API_KEY}"
            try:
                async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=25)) as resp:
                    if resp.status != 200:
                        err_txt = await resp.text()
                        short_err = f"{model}: HTTP {resp.status} — {err_txt[:180]}"
                        errors.append(short_err)
                        write_log(f"Gemini {short_err}")
                        continue
                    data = await resp.json()
                    cands = data.get("candidates") or []
                    if not cands:
                        errors.append(f"{model}: пустой ответ")
                        continue
                    parts = ((cands[0].get("content") or {}).get("parts")) or []
                    text = "".join(p.get("text", "") for p in parts).strip().strip("«»\"'` ")
                    if text:
                        last_gemini_status = f"OK ({model})"
                        return text
            except Exception as e:
                short_err = f"{model}: {e}"
                errors.append(short_err)
                write_log(f"Ошибка Gemini {short_err}")

    last_gemini_status = " | ".join(errors) if errors else "Неизвестная ошибка Gemini"
    return ""


async def load_json_file(path: str, default):
    if not os.path.exists(path):
        return default
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return default


async def save_json_file(path: str, data, lock: asyncio.Lock):
    async with lock:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, path)


def get_day_plan(day_str: str) -> dict[str, int]:
    raw = schedule_data.get(day_str) or {}
    return {slot: max(0, int(raw.get(slot, 0))) for slot in WAVE_SLOTS}


async def set_slot_count(day_str: str, slot: str, count: int):
    if day_str not in schedule_data:
        schedule_data[day_str] = {s: 0 for s in WAVE_SLOTS}
    schedule_data[day_str][slot] = max(0, count)
    cutoff = (datetime.datetime.now(TZ).date() - datetime.timedelta(days=7)).isoformat()
    for d in list(schedule_data.keys()):
        if d < cutoff:
            del schedule_data[d]
    await save_json_file(SCHEDULE_FILE, schedule_data, schedule_lock)


async def clear_day_plan(day_str: str):
    schedule_data[day_str] = {s: 0 for s in WAVE_SLOTS}
    await save_json_file(SCHEDULE_FILE, schedule_data, schedule_lock)


def default_plan_day_str() -> str:
    now = datetime.datetime.now(TZ)
    if now.hour > 15 or (now.hour == 15 and now.minute >= 5):
        return (now.date() + datetime.timedelta(days=1)).isoformat()
    return now.date().isoformat()


def slot_datetime(day_str: str, slot: str) -> datetime.datetime:
    d = datetime.date.fromisoformat(day_str)
    hh, mm = map(int, slot.split(":"))
    return datetime.datetime.combine(d, datetime.time(hh, mm, 0), tzinfo=TZ)


def is_slot_passed(day_str: str, slot: str) -> bool:
    now = datetime.datetime.now(TZ)
    return day_str == now.date().isoformat() and now >= slot_datetime(day_str, slot) + datetime.timedelta(seconds=HUNT_DURATION_SEC)


class AccountWorker:
    def __init__(self, cfg: dict):
        self.id: int = cfg["id"]
        self.label: str = cfg["label"]
        self.session_path: str = cfg["session"]
        self.phone: str = cfg.get("phone", "")
        self.tg_name: str = cfg.get("tg_name", "")
        self.city: str | None = cfg.get("city")
        self.city_set_at: str | None = cfg.get("city_set_at")
        self.cooldown_zoon: str | None = cfg.get("cooldown_zoon")
        self.cooldown_zoon_ready: str | None = cfg.get("cooldown_zoon_ready")
        self.last_grab_date: str | None = cfg.get("last_grab_date")
        self.balance_rub: float = float(cfg.get("balance_rub", 0.0))
        self.balance_sc: int = int(cfg.get("balance_sc", 0))
        self.pending_reviews: list[dict] = list(cfg.get("pending_reviews", []))

        self.client: TelegramClient | None = None
        self.bot_entity_id: int | None = None
        self.authorized = False
        self.inbox: asyncio.Queue = asyncio.Queue()
        self.last_msg = None
        self.back_btn_text: str = "Назад в меню"
        self.start_btn_text: str = "Приступить к заданию"
        self.in_queue: bool = False
        self.flood_until: float = 0.0
        self.attempts_today: int = 0
        self.busy_until: float = 0.0
        self._busy_count: int = 0
        self._handler_registered = False

    def to_dict(self) -> dict:
        return {
            "id": self.id,
            "label": self.label,
            "session": self.session_path,
            "phone": self.phone,
            "tg_name": self.tg_name,
            "city": self.city,
            "city_set_at": self.city_set_at,
            "cooldown_zoon": self.cooldown_zoon,
            "cooldown_zoon_ready": self.cooldown_zoon_ready,
            "last_grab_date": self.last_grab_date,
            "balance_rub": self.balance_rub,
            "balance_sc": self.balance_sc,
            "pending_reviews": self.pending_reviews,
        }

    def _cache_nav_buttons(self, msg):
        for btn_text in extract_buttons(msg):
            low = btn_text.lower()
            if "назад в меню" in low:
                self.back_btn_text = btn_text
            elif "приступить к заданию" in low:
                self.start_btn_text = btn_text

    def begin_busy(self):
        self._busy_count += 1

    def end_busy(self, grace_sec: float = 4.0):
        self._busy_count = max(0, self._busy_count - 1)
        self.busy_until = max(self.busy_until, time.monotonic() + grace_sec)

    def is_busy(self) -> bool:
        return self._busy_count > 0 or time.monotonic() < self.busy_until

    def _cd_ok_at(self, iso_until: str | None, ref_dt: datetime.datetime) -> bool:
        if not iso_until:
            return True
        try:
            return ref_dt >= datetime.datetime.fromisoformat(iso_until)
        except Exception:
            return True

    def can_take_zoon_at(self, ref_dt: datetime.datetime | None = None) -> bool:
        return self._cd_ok_at(self.cooldown_zoon, ref_dt or datetime.datetime.now(TZ))

    def can_take_zoon_ready_at(self, ref_dt: datetime.datetime | None = None) -> bool:
        return self._cd_ok_at(self.cooldown_zoon_ready, ref_dt or datetime.datetime.now(TZ))

    def is_free_for_date(self, day_str: str) -> bool:
        if not self.authorized:
            return False
        today_str = datetime.datetime.now(TZ).date().isoformat()
        if day_str == today_str and (self.in_queue or self.last_grab_date == today_str):
            return False
        if self.last_grab_date == day_str:
            return False
        end_dt = slot_datetime(day_str, WAVE_SLOTS[-1])
        return self.can_take_zoon_at(end_dt) or self.can_take_zoon_ready_at(end_dt)

    def set_cooldown(self, task_type: str):
        now = datetime.datetime.now(TZ)
        until = (now + datetime.timedelta(hours=COOLDOWN_HOURS)).isoformat(timespec="seconds")
        self.last_grab_date = now.date().isoformat()
        if task_type == "zoon_ready":
            self.cooldown_zoon_ready = until
        elif task_type == "both":
            self.cooldown_zoon = until
            self.cooldown_zoon_ready = until
        elif task_type == "day":
            pass
        else:
            self.cooldown_zoon = until

    def clear_manual_busy(self):
        self.cooldown_zoon = None
        self.cooldown_zoon_ready = None
        self.last_grab_date = None
        self.in_queue = False

    def cd_summary(self, ref_dt: datetime.datetime | None = None) -> str:
        ref = ref_dt or datetime.datetime.now(TZ)
        today_str = ref.date().isoformat()
        parts = []
        for name, iso_val in (("Zoon", self.cooldown_zoon), ("Готовые", self.cooldown_zoon_ready)):
            if not iso_val:
                parts.append(f"{name}: ✅")
                continue
            try:
                dt = datetime.datetime.fromisoformat(iso_val)
                parts.append(f"{name}: ✅" if ref >= dt else f"{name}: ⏳ до {dt.strftime('%d.%m %H:%M')}")
            except Exception:
                parts.append(f"{name}: ✅")
        if self.last_grab_date == today_str:
            parts.append("сегодня: 🔒 занят")
        return " | ".join(parts)

    def city_is_fresh(self) -> bool:
        if not self.city_set_at:
            return False
        try:
            dt = datetime.datetime.fromisoformat(self.city_set_at)
            return (datetime.datetime.now(TZ) - dt).total_seconds() < 23 * 3600
        except Exception:
            return False

    async def attach_client(self, client: TelegramClient):
        self.client = client
        peer = normalize_target(TARGET_BOT)
        entity = await self.client.get_entity(peer)
        self.bot_entity_id = entity.id
        me = await self.client.get_me()
        uname = f" (@{me.username})" if me.username else ""
        self.tg_name = f"{me.first_name or 'Без имени'}{uname}".strip()

        if not self._handler_registered:
            @self.client.on(events.NewMessage(from_users=self.bot_entity_id))
            async def on_new(event):
                if self.is_busy():
                    await self.inbox.put(("new", event.message))
                else:
                    txt = (event.message.raw_text or "").strip()
                    if txt:
                        write_log(f"[{self.label}] ФОНОВОЕ от @jobseo_bot: {txt.replace(chr(10), ' | ')[:400]}")
                        asyncio.create_task(notify_admin(
                            f"📩 Уведомление от @jobseo_bot на {self.label} ({self.tg_name}):\n\n{txt[:1500]}"
                        ))

            @self.client.on(events.MessageEdited(from_users=self.bot_entity_id))
            async def on_edit(event):
                if self.is_busy():
                    await self.inbox.put(("edit", event.message))

            self._handler_registered = True

        self.authorized = True
        write_log(f"[{self.label}] Авторизован: {self.tg_name} ({self.phone})")

    def _drain_inbox(self):
        while not self.inbox.empty():
            try:
                self.inbox.get_nowait()
            except asyncio.QueueEmpty:
                break

    async def _send_text(self, text: str) -> bool:
        if not self.client or not self.bot_entity_id:
            return False
        try:
            await self.client.send_message(self.bot_entity_id, text)
            return True
        except FloodWaitError as e:
            wait_sec = int(e.seconds) + 2
            self.flood_until = time.monotonic() + wait_sec
            write_log(f"[{self.label}] FloodWait {wait_sec}s на '{text}'")
            await notify_admin(f"⏳ [{self.label}] FloodWait {wait_sec} сек.")
            return False
        except Exception as e:
            write_log(f"[{self.label}] Ошибка отправки '{text}': {e}")
            return False

    async def send_screenshot(self, photo_bytes: bytes) -> tuple[bool, str]:
        if not self.client or not self.bot_entity_id:
            return False, "Аккаунт не подключён."
        self.begin_busy()
        try:
            self._drain_inbox()
            bio = io.BytesIO(photo_bytes)
            bio.name = "screenshot.jpg"
            try:
                await self.client.send_file(self.bot_entity_id, bio, force_document=False)
            except FloodWaitError as e:
                wait_sec = int(e.seconds) + 2
                self.flood_until = time.monotonic() + wait_sec
                return False, f"FloodWait {wait_sec} сек. при отправке скриншота."
            except Exception as e:
                return False, f"Ошибка отправки скриншота: {e}"

            resp_msgs = await self.collect_responses(first_timeout=8.0, quiet_after=1.2, max_total=10.0)
            texts = [(m.raw_text or "").strip() for _, m in resp_msgs if (m.raw_text or "").strip()]
            joined = "\n\n".join(texts)
            write_log(f"[{self.label}] Ответ после скриншота: {joined.replace(chr(10), ' | ')[:350]}")
            if not joined:
                return False, "Бот не ответил на скриншот в течение 8 сек. Проверь чат вручную или отправь ещё раз."
            return looks_like_accepted(joined), joined
        finally:
            self.end_busy(grace_sec=5.0)

    async def click_or_send(self, msg, btn_text: str) -> bool:
        if msg and getattr(msg, "buttons", None):
            target = btn_text.lower()
            for r_idx, row in enumerate(msg.buttons):
                for c_idx, btn in enumerate(row):
                    txt = " ".join((getattr(btn, "text", "") or "").strip().split())
                    if txt.lower() == target or target in txt.lower():
                        if getattr(btn, "data", None) is not None:
                            try:
                                await msg.click(r_idx, c_idx)
                                return True
                            except FloodWaitError as e:
                                wait_sec = int(e.seconds) + 2
                                self.flood_until = time.monotonic() + wait_sec
                                write_log(f"[{self.label}] FloodWait {wait_sec}s на click '{txt}'")
                                return False
                            except Exception as e:
                                write_log(f"[{self.label}] Ошибка inline-click '{txt}': {e}")
                                return False
                        return await self._send_text(btn.text)
        return await self._send_text(btn_text)

    async def send_and_wait(self, text: str, markers: tuple[str, ...], timeout: float = 4.0):
        self._drain_inbox()
        if not await self._send_text(text):
            return None
        deadline = time.monotonic() + timeout
        while True:
            rem = deadline - time.monotonic()
            if rem <= 0:
                return None
            try:
                _, msg = await asyncio.wait_for(self.inbox.get(), timeout=rem)
            except asyncio.TimeoutError:
                return None
            self.last_msg = msg
            self._cache_nav_buttons(msg)
            low = (msg.raw_text or "").lower()
            if any(m in low for m in markers):
                return msg

    async def collect_responses(
        self,
        first_timeout: float = 5.0,
        quiet_after: float = 0.6,
        max_total: float = 6.0,
        stop_check=None,
    ):
        msgs = []
        end_total = time.monotonic() + max_total
        wait_for = first_timeout
        while True:
            rem = min(wait_for, end_total - time.monotonic())
            if rem <= 0:
                break
            try:
                kind, msg = await asyncio.wait_for(self.inbox.get(), timeout=rem)
                self.last_msg = msg
                self._cache_nav_buttons(msg)
                msgs.append((kind, msg))
                if stop_check and stop_check(msg):
                    break
                wait_for = quiet_after
            except asyncio.TimeoutError:
                break
        return msgs

    async def warm_up(self, manager) -> bool:
        self.begin_busy()
        try:
            if not self.city_is_fresh():
                self.city = random.choice(CITIES)
                msg = await self.send_and_wait("/start", ("добро пожаловать", "приступить", "меню"), timeout=7.0)
                await asyncio.sleep(random.uniform(0.25, 0.5))
                start_btn = find_button_text(msg or self.last_msg, "приступить к заданию", self.start_btn_text)
                msg = await self.send_and_wait(start_btn, ("доступные платформы", "выбери платформу", "город"), timeout=7.0)
                if is_city_prompt(msg) or msg is None:
                    await asyncio.sleep(random.uniform(0.25, 0.5))
                    msg = await self.send_and_wait(self.city, ("доступные платформы", "выбери платформу"), timeout=7.0)
                if is_platforms_msg(msg):
                    self.city_set_at = datetime.datetime.now(TZ).isoformat(timespec="seconds")
                    await manager.persist()
                    write_log(f"[{self.label}] Прогрев ОК, город: {self.city}")
                    return True
                write_log(f"[{self.label}] Прогрев без списка платформ (город: {self.city})")
                return False

            start_btn = find_button_text(self.last_msg, "приступить к заданию", self.start_btn_text)
            msg = await self.send_and_wait(start_btn, ("доступные платформы", "выбери платформу", "город"), timeout=7.0)
            if is_city_prompt(msg):
                self.city = random.choice(CITIES)
                await asyncio.sleep(0.25)
                msg = await self.send_and_wait(self.city, ("доступные платформы", "выбери платформу"), timeout=7.0)
                if is_platforms_msg(msg):
                    self.city_set_at = datetime.datetime.now(TZ).isoformat(timespec="seconds")
                    await manager.persist()
            ok = is_platforms_msg(msg)
            write_log(f"[{self.label}] Быстрый прогрев (свежий город {self.city}): {'ОК' if ok else 'нет списка'}")
            return ok
        finally:
            self.end_busy(grace_sec=3.0)

    async def refresh_platforms(self, manager, turbo: bool = True):
        back_btn = find_button_text(self.last_msg, "назад в меню", self.back_btn_text)
        menu_timeout = 2.5 if turbo else 4.0
        plat_timeout = 3.2 if turbo else 5.0
        gap_min, gap_max = TURBO_BETWEEN_CLICKS if turbo else SAFE_BETWEEN_CLICKS

        menu_msg = await self.send_and_wait(
            back_btn,
            ("возвращаем", "главное меню", "приступить", "используйте кнопки"),
            timeout=menu_timeout,
        )
        await asyncio.sleep(random.uniform(gap_min, gap_max))

        start_btn = find_button_text(menu_msg or self.last_msg, "приступить к заданию", self.start_btn_text)
        msg = await self.send_and_wait(
            start_btn,
            ("доступные платформы", "выбери платформу", "город"),
            timeout=plat_timeout,
        )

        if is_city_prompt(msg):
            self.city = self.city or random.choice(CITIES)
            write_log(f"[{self.label}] Повторный запрос города -> {self.city}")
            await asyncio.sleep(0.15 if turbo else 0.35)
            msg = await self.send_and_wait(self.city, ("доступные платформы", "выбери платформу"), timeout=4.5)
            if is_platforms_msg(msg):
                self.city_set_at = datetime.datetime.now(TZ).isoformat(timespec="seconds")
                await manager.persist()

        return msg if is_platforms_msg(msg) else None

    async def attempt_grab_zoon(self, manager, platforms_msg, btn_text: str, task_type: str, wave_label: str) -> bool:
        t0 = time.monotonic()
        write_log(f"[{self.label}] Нашёл '{btn_text}' ({task_type}) — МОЛНИЕНОСНО забираю!")
        self._drain_inbox()
        if not await self.click_or_send(platforms_msg, btn_text):
            return False

        def stop_step1(m) -> bool:
            txt = m.raw_text or ""
            btns = extract_buttons(m)
            return (
                looks_like_fail(txt)
                or is_platforms_msg(m)
                or bool(find_confirm_button(btns))
                or bool(find_exact_or_sub_button(btns, "далее"))
            )

        step1_msgs = await self.collect_responses(
            first_timeout=4.5, quiet_after=0.35, max_total=5.0, stop_check=stop_step1
        )
        if not step1_msgs:
            return False

        pre_text = "\n\n".join((m.raw_text or "").strip() for _, m in step1_msgs if (m.raw_text or "").strip())
        write_log(f"[{self.label}] Шаг 1 (+{time.monotonic() - t0:.2f}с): {pre_text.replace(chr(10), ' | ')[:260]}")
        if looks_like_fail(pre_text) or is_platforms_msg(step1_msgs[-1][1]):
            return False

        gender = parse_gender(pre_text)

        confirm_msg, confirm_btn = None, None
        for _, m in reversed(step1_msgs):
            cand = find_confirm_button(extract_buttons(m))
            if cand:
                confirm_msg, confirm_btn = m, cand
                break

        def stop_stage1(m) -> bool:
            txt = m.raw_text or ""
            low = txt.lower()
            btns = extract_buttons(m)
            return (
                looks_like_fail(txt)
                or is_platforms_msg(m)
                or "этап 1" in low
                or bool(find_exact_or_sub_button(btns, "далее"))
            )

        stage1_msgs = step1_msgs
        if confirm_btn and confirm_msg:
            write_log(f"[{self.label}] Жму '{confirm_btn}' (+{time.monotonic() - t0:.2f}с)")
            self._drain_inbox()
            if not await self.click_or_send(confirm_msg, confirm_btn):
                return False
            stage1_msgs = await self.collect_responses(
                first_timeout=5.0, quiet_after=0.4, max_total=5.5, stop_check=stop_stage1
            )
            if not stage1_msgs:
                return False

        stage1_text = "\n\n".join((m.raw_text or "").strip() for _, m in stage1_msgs if (m.raw_text or "").strip())
        lock_sec = time.monotonic() - t0
        write_log(f"[{self.label}] Этап 1 ЗАБРАН за {lock_sec:.2f}с: {stage1_text.replace(chr(10), ' | ')[:260]}")
        if looks_like_fail(stage1_text) or is_platforms_msg(stage1_msgs[-1][1]):
            return False

        next_msg, next_btn = None, None
        for _, m in reversed(stage1_msgs):
            cand = find_exact_or_sub_button(extract_buttons(m), "далее")
            if cand:
                next_msg, next_btn = m, cand
                break

        def stop_stage2(m) -> bool:
            low = (m.raw_text or "").lower()
            return "скриншот" in low or "этап 2" in low or "перепиши отзыв" in low

        stage2_text = ""
        if next_btn and next_msg:
            await asyncio.sleep(random.uniform(0.25, 0.50))
            write_log(f"[{self.label}] Жму '{next_btn}'")
            self._drain_inbox()
            if await self.click_or_send(next_msg, next_btn):
                stage2_msgs = await self.collect_responses(
                    first_timeout=5.0, quiet_after=0.5, max_total=6.0, stop_check=stop_stage2
                )
                stage2_text = "\n\n".join((m.raw_text or "").strip() for _, m in stage2_msgs if (m.raw_text or "").strip())
                write_log(f"[{self.label}] Этап 2: {stage2_text.replace(chr(10), ' | ')[:320]}")

        ai_review = ""
        if task_type == "zoon" and stage2_text:
            ai_review = await generate_review_gemini(gender, stage1_text, stage2_text)

        self.in_queue = True
        self.last_grab_date = datetime.datetime.now(TZ).date().isoformat()
        await manager.persist()

        await enqueue_task(
            worker=self,
            task_type=task_type,
            platform_btn=btn_text,
            wave_label=wave_label,
            gender=gender,
            pre_text=pre_text,
            stage1_text=stage1_text,
            stage2_text=stage2_text,
            ai_review=ai_review,
        )
        return True

    async def hunt_in_wave(
        self,
        manager,
        wave_label: str,
        turbo_until_mono: float,
        deadline_mono: float,
        stagger_sec: float = 0.0,
    ) -> bool:
        self.attempts_today += 1
        self.begin_busy()
        polls = 0
        try:
            if stagger_sec > 0:
                await asyncio.sleep(stagger_sec)

            while time.monotonic() < deadline_mono:
                if is_paused or time.monotonic() < self.flood_until:
                    await asyncio.sleep(0.5)
                    continue

                turbo = time.monotonic() < turbo_until_mono
                polls += 1
                msg = await self.refresh_platforms(manager, turbo=turbo)
                if msg:
                    btns = extract_buttons(msg)
                    cand = find_eligible_zoon_button(btns, self.can_take_zoon_at(), self.can_take_zoon_ready_at())
                    if cand:
                        btn_text, task_type = cand
                        ok = await self.attempt_grab_zoon(manager, msg, btn_text, task_type, wave_label)
                        if ok:
                            return True
                        await asyncio.sleep(0.05 if turbo else 0.35)
                        continue

                d_min, d_max = TURBO_POLL_DELAY if turbo else SAFE_POLL_DELAY
                await asyncio.sleep(random.uniform(d_min, d_max))

            write_log(f"[{self.label}] Слот {wave_label}: Zoon не поймал (проверок: {polls})")
            return False
        finally:
            self.end_busy(grace_sec=4.0)


class WorkerManager:
    def __init__(self):
        self.workers: list[AccountWorker] = []

    async def init_from_disk(self):
        global schedule_data
        loaded_sched = await load_json_file(SCHEDULE_FILE, {})
        if isinstance(loaded_sched, dict):
            schedule_data = loaded_sched

        records = await load_json_file(ACCOUNTS_FILE, [])
        if not isinstance(records, list):
            records = []
        for rec in records:
            w = AccountWorker(rec)
            session_file = w.session_path + ".session"
            if os.path.exists(session_file):
                client = TelegramClient(w.session_path, API_ID, API_HASH)
                await client.connect()
                if await client.is_user_authorized():
                    await w.attach_client(client)
                else:
                    await client.disconnect()
            self.workers.append(w)

    async def persist(self):
        await save_json_file(ACCOUNTS_FILE, [w.to_dict() for w in self.workers], accounts_lock)

    def get_by_id(self, acc_id: int) -> AccountWorker | None:
        for w in self.workers:
            if w.id == acc_id:
                return w
        return None

    def next_account_id(self) -> int:
        return max((w.id for w in self.workers), default=0) + 1

    async def register_new_worker(self, phone: str, session_path: str, client: TelegramClient) -> AccountWorker:
        acc_id = self.next_account_id()
        cfg = {
            "id": acc_id,
            "label": f"Акк {acc_id}",
            "session": session_path,
            "phone": phone,
            "tg_name": "",
            "city": None,
            "city_set_at": None,
            "cooldown_zoon": None,
            "cooldown_zoon_ready": None,
            "last_grab_date": None,
            "balance_rub": 0.0,
            "balance_sc": 0,
            "pending_reviews": [],
        }
        w = AccountWorker(cfg)
        await w.attach_client(client)
        self.workers.append(w)
        await self.persist()
        return w

    def free_workers_for_date(self, day_str: str) -> list[AccountWorker]:
        return [w for w in self.workers if w.is_free_for_date(day_str)]

    def select_for_wave(self, count: int) -> list[AccountWorker]:
        if count <= 0:
            return []
        now = datetime.datetime.now(TZ)
        today_str = now.date().isoformat()
        now_mono = time.monotonic()
        eligible = [
            w for w in self.workers
            if w.authorized
            and not w.in_queue
            and w.last_grab_date != today_str
            and now_mono >= w.flood_until
            and (w.can_take_zoon_at(now) or w.can_take_zoon_ready_at(now))
        ]
        eligible.sort(key=lambda w: (w.attempts_today, w.id))
        return eligible[:count]


def build_accounts_view(manager: WorkerManager) -> tuple[str, dict | None]:
    if not manager.workers:
        return "Пока нет подключённых аккаунтов.", None

    lines = [f"👥 <b>Подключённые аккаунты ({len(manager.workers)}):</b>\n"]
    kb_rows = []
    row = []
    for w in manager.workers:
        q_tag = " [в очереди]" if w.in_queue else ""
        auth = "" if w.authorized else " [не авт.]"
        pend = f" | проверка: {len(w.pending_reviews)}" if w.pending_reviews else ""
        lines.append(
            f"• <b>{html.escape(w.label)}</b>: {html.escape(w.tg_name)}{auth}{q_tag}{pend}\n"
            f"   {w.cd_summary()}"
        )
        if len(kb_rows) < 12:
            short_name = (w.tg_name.split(" ")[0] if w.tg_name else "")[:10]
            btn_title = f"⚙️ {w.label}" + (f" ({short_name})" if short_name else "")
            row.append({"text": btn_title, "callback_data": f"acc_menu:{w.id}"})
            if len(row) == 2:
                kb_rows.append(row)
                row = []
    if row:
        kb_rows.append(row)

    lines.append(
        "\n<i>Нажми на аккаунт ниже, чтобы пометить его занятым или освободить.\n"
        "Командами: <code>/used 1</code> (занят на 48ч) или <code>/free 1</code> (свободен).</i>"
    )
    return "\n".join(lines), {"inline_keyboard": kb_rows}


def build_single_account_view(w: AccountWorker) -> tuple[str, dict]:
    today_str = datetime.datetime.now(TZ).date().isoformat()
    tomorrow_str = (datetime.datetime.now(TZ).date() + datetime.timedelta(days=1)).isoformat()
    text = (
        f"⚙️ <b>Управление: {html.escape(w.label)}</b>\n"
        f"Имя: {html.escape(w.tg_name)} ({html.escape(w.phone)})\n"
        f"Статус: {w.cd_summary()}\n"
        f"Доступен сегодня: {'✅ да' if w.is_free_for_date(today_str) else '🔒 нет'}\n"
        f"Доступен завтра: {'✅ да' if w.is_free_for_date(tomorrow_str) else '🔒 нет'}\n\n"
        f"<i>Выбери статус для этого аккаунта:</i>"
    )
    kb = {
        "inline_keyboard": [
            [{"text": "⛔ Занят полностью (48ч)", "callback_data": f"acc_set:{w.id}:both"}],
            [
                {"text": "🔴 Zoon (48ч)", "callback_data": f"acc_set:{w.id}:zoon"},
                {"text": "🟠 Готовые (48ч)", "callback_data": f"acc_set:{w.id}:ready"},
            ],
            [{"text": "📅 Пропустить только сегодня", "callback_data": f"acc_set:{w.id}:day"}],
            [{"text": "✅ Сделать свободным", "callback_data": f"acc_set:{w.id}:free"}],
            [{"text": "⬅️ Назад к списку", "callback_data": "acc_list"}],
        ]
    }
    return text, kb


def build_plan_view(manager: WorkerManager, day_str: str) -> tuple[str, dict]:
    now = datetime.datetime.now(TZ)
    today_str = now.date().isoformat()
    tomorrow_str = (now.date() + datetime.timedelta(days=1)).isoformat()

    d_obj = datetime.date.fromisoformat(day_str)
    day_title = "Сегодня" if day_str == today_str else ("Завтра" if day_str == tomorrow_str else d_obj.strftime("%d.%m"))
    day_fmt = d_obj.strftime("%d.%m.%Y")

    plan = get_day_plan(day_str)
    total_auth = sum(1 for w in manager.workers if w.authorized)
    free_list = manager.free_workers_for_date(day_str)
    free_total = len(free_list)

    end_dt = slot_datetime(day_str, WAVE_SLOTS[-1])
    free_reg = sum(1 for w in free_list if w.can_take_zoon_at(end_dt))
    free_ready = sum(1 for w in free_list if w.can_take_zoon_ready_at(end_dt))

    active_planned = 0
    slot_lines = []
    kb_rows = []

    for slot in WAVE_SLOTS:
        cnt = plan[slot]
        passed = is_slot_passed(day_str, slot)
        if not passed:
            active_planned += cnt

        s_dt = slot_datetime(day_str, slot)
        ready_by_slot = sum(
            1 for w in free_list
            if w.can_take_zoon_at(s_dt) or w.can_take_zoon_ready_at(s_dt)
        )
        status_mark = " (прошло)" if passed else f" (доступно к часу: {ready_by_slot})"
        slot_lines.append(f"• <b>{slot}</b> — <b>{cnt}</b> акк.{status_mark}")

        if not passed:
            kb_rows.append([
                {"text": "➖", "callback_data": f"plan:{day_str}:{slot}:-1"},
                {"text": f"{slot} → {cnt} акк.", "callback_data": f"plan:{day_str}:{slot}:0"},
                {"text": "➕", "callback_data": f"plan:{day_str}:{slot}:+1"},
                {"text": "+2", "callback_data": f"plan:{day_str}:{slot}:+2"},
            ])

    reserve = free_total - active_planned
    reserve_str = f"<b>{reserve}</b>" if reserve >= 0 else f"<b>{reserve}</b> ⚠️ (не хватает акк.!)"

    other_day = tomorrow_str if day_str == today_str else today_str
    other_label = "🌙 Перейти на завтра" if day_str == today_str else "📅 Перейти на сегодня"

    kb_rows.append([
        {"text": other_label, "callback_data": f"plan_day:{other_day}"},
        {"text": "🔄 Сбросить день", "callback_data": f"plan_clear:{day_str}"},
    ])

    text = (
        f"📅 <b>План на {day_title} ({day_fmt})</b>\n\n"
        f"👥 Всего подключено: <b>{total_auth}</b>\n"
        f"✅ Свободно на этот день: <b>{free_total}</b> (Zoon: {free_reg}, Готовые: {free_ready})\n"
        f"🎯 Запланировано: <b>{active_planned}</b> акк.\n"
        f"🟢 Останется свободных: {reserve_str}\n\n"
        f"<b>Распределение по времени (Пермь):</b>\n"
        + "\n".join(slot_lines)
        + "\n\n<i>Жми ➖ / ➕ / +2, чтобы задать нужное число аккаунтов на время. Нажатие на сам слот обнуляет его.</i>"
    )
    return text, {"inline_keyboard": kb_rows}


def format_finance_report(manager: WorkerManager) -> str:
    if not manager.workers:
        return "Пока нет подключённых аккаунтов."

    total_bal = 0.0
    total_pending_cnt = 0
    total_pending_rub = 0.0
    total_pending_sc = 0
    ready_withdraw = []

    lines = ["💰 <b>Проверка и балансы аккаунтов</b>\n"]
    for w in manager.workers:
        p_cnt = len(w.pending_reviews)
        p_rub = sum(float(r.get("rub", 25.0)) for r in w.pending_reviews)
        p_sc = sum(int(r.get("sc", 0)) for r in w.pending_reviews)
        total_bal += w.balance_rub
        total_pending_cnt += p_cnt
        total_pending_rub += p_rub
        total_pending_sc += p_sc

        withdraw_mark = ""
        if w.balance_rub >= WITHDRAW_MIN_RUB:
            ready_withdraw.append(w.label)
            withdraw_mark = " 💸 <b>МОЖНО ВЫВОДИТЬ!</b>"
        elif w.balance_rub + p_rub >= WITHDRAW_MIN_RUB:
            withdraw_mark = " (после проверки хватит на вывод)"

        lines.append(
            f"• <b>{html.escape(w.label)}</b> ({html.escape(w.tg_name)}): "
            f"баланс <b>{w.balance_rub:.0f} ₽</b> | на проверке: <b>{p_cnt}</b> (+{p_rub:.0f} ₽){withdraw_mark}"
        )

    lines.insert(1, (
        f"⏳ На проверке всего: <b>{total_pending_cnt}</b> отз. → ожидается <b>+{total_pending_rub:.0f} ₽</b> (+{total_pending_sc} SC)\n"
        f"💵 Известный баланс: <b>{total_bal:.0f} ₽</b>\n"
        f"💸 Готовы к выводу (≥{WITHDRAW_MIN_RUB:.0f} ₽): <b>{len(ready_withdraw)}</b>"
        + (f" ({', '.join(ready_withdraw)})" if ready_withdraw else "")
        + "\n"
    ))
    lines.append(
        "\n<i>Фоновый перехват уведомлений от @jobseo_bot уже включён: как только придёт сообщение о зачислении/отказе, бот перешлёт его сюда — и мы подключим автоучёт балансов.</i>"
    )
    return "\n".join(lines)


def format_task_card(task: TaskItem) -> str:
    deadline_str = (task.grabbed_at + datetime.timedelta(minutes=58)).strftime("%H:%M")
    remaining = len(task_queue) + 1
    e = html.escape

    lines = [
        f"📋 <b>ЗАДАНИЕ #{task.task_id}</b> (в очереди: {remaining})",
        f"👤 <b>Аккаунт:</b> {e(task.worker.label)} — {e(task.worker.tg_name)} ({e(task.worker.phone)})",
        f"🎯 <b>Платформа:</b> {e(task.platform_btn)} | Время {e(task.wave_label)}",
        f"⏰ <b>Сдать до:</b> ~{deadline_str} | <b>Пол:</b> {e(task.gender)}",
        "",
        "<b>🏢 Компания (Этап 1):</b>",
        e(task.stage1_text or "(пусто)"),
    ]

    if task.stage2_text:
        lines.extend(["", "<b>📌 ТЗ от бота (Этап 2):</b>", e(task.stage2_text)])

    if task.task_type == "zoon":
        lines.append("")
        if task.ai_review:
            lines.append("<b>✍️ Готовый отзыв (нажми, чтобы скопировать):</b>")
            lines.append(f"<code>{e(task.ai_review)}</code>")
        elif not GEMINI_API_KEY:
            lines.append("<i>⚠️ GEMINI_API_KEY не задан — напиши отзыв по пунктам выше.</i>")
        else:
            lines.append(f"<i>⚠️ Gemini не вернул текст ({e(last_gemini_status[:120])}) — нажми «🔄 Другой текст».</i>")

    lines.extend([
        "",
        "📸 <b>Опубликуй отзыв на Zoon и просто отправь сюда скриншот</b> — бот сам сдаст его с этого аккаунта.",
    ])
    return "\n".join(lines)


async def show_active_task():
    if not active_task:
        await notify_admin("Очередь заданий пуста.", reply_markup=main_keyboard())
        return
    await notify_admin(format_task_card(active_task), reply_markup=task_inline_keyboard(active_task), parse_mode="HTML")


async def run_gemini_test():
    if not GEMINI_API_KEY:
        await notify_admin(
            "❌ <b>GEMINI_API_KEY не задан</b> в переменных BotHost.\n"
            "Добавь ключ во вкладке «Переменные» и перезапусти бота.",
            reply_markup=main_keyboard(),
            parse_mode="HTML",
        )
        return

    await notify_admin("🧪 Проверяю Gemini API — генерирую тестовый отзыв...")
    t0 = time.monotonic()
    sample_stage1 = "Название: Автосалон Автоmarket\nАдрес: Екатеринбург\nРейтинг: 4.9"
    sample_stage2 = (
        "О ЧЕМ ПИСАТЬ ОТЗЫВ:\n"
        "Большой выбор новых и б/у автомобилей\n"
        "Выгодный автокредит и подарки к покупке\n"
        "Внимательные менеджеры помогают с выбором"
    )
    text = await generate_review_gemini("Мужской", sample_stage1, sample_stage2)
    elapsed = time.monotonic() - t0

    if text:
        await notify_admin(
            f"✅ <b>Gemini работает!</b> ({html.escape(last_gemini_status)}, ответ за {elapsed:.2f} с)\n\n"
            f"<b>Пример сгенерированного отзыва:</b>\n"
            f"<code>{html.escape(text)}</code>",
            reply_markup=main_keyboard(),
            parse_mode="HTML",
        )
    else:
        await notify_admin(
            f"❌ <b>Gemini не ответил</b> ({elapsed:.2f} с).\n\n"
            f"Причина:\n<code>{html.escape(last_gemini_status[:800])}</code>",
            reply_markup=main_keyboard(),
            parse_mode="HTML",
        )


async def enqueue_task(
    worker: AccountWorker,
    task_type: str,
    platform_btn: str,
    wave_label: str,
    gender: str,
    pre_text: str,
    stage1_text: str,
    stage2_text: str,
    ai_review: str,
):
    global active_task, task_counter
    should_show = False
    async with queue_lock:
        task_counter += 1
        item = TaskItem(
            task_id=task_counter,
            worker=worker,
            task_type=task_type,
            platform_btn=platform_btn,
            wave_label=wave_label,
            grabbed_at=datetime.datetime.now(TZ),
            gender=gender,
            pre_text=pre_text,
            stage1_text=stage1_text,
            stage2_text=stage2_text,
            ai_review=ai_review,
        )
        if active_task is None:
            active_task = item
            should_show = True
        else:
            task_queue.append(item)
            q_len = len(task_queue)

    if should_show:
        await show_active_task()
    else:
        await notify_admin(
            f"📥 Поймано в очередь: {worker.label} ({platform_btn}). Ждёт после текущего (в очереди: {q_len})."
        )


async def advance_queue():
    global active_task
    async with queue_lock:
        if task_queue:
            active_task = task_queue.pop(0)
            has_next = True
        else:
            active_task = None
            has_next = False
    if has_next:
        await show_active_task()
    else:
        await notify_admin("🎉 Все пойманные задания в очереди закрыты!", reply_markup=main_keyboard())


async def run_wave_slot(manager: WorkerManager, day_str: str, slot: str, planned_count: int):
    if is_paused:
        write_log(f"Слот {slot}: пропущен (пауза).")
        return

    selected = manager.select_for_wave(planned_count)
    if not selected:
        write_log(f"Слот {slot}: запланировано {planned_count}, но нет свободных аккаунтов.")
        await notify_admin(f"⚠️ Слот {slot}: запланировано {planned_count} акк., но свободных сейчас нет.")
        return

    names = ", ".join(w.label for w in selected)
    shortage = f" (из запланированных {planned_count})" if len(selected) < planned_count else ""
    write_log(f"Слот {slot}: прогрев {len(selected)} акк.{shortage} -> {names}")
    await notify_admin(f"🔥 Прогрев к {slot} ({len(selected)} акк.{shortage}): {names}")

    await asyncio.gather(*(w.warm_up(manager) for w in selected), return_exceptions=True)

    wave_dt = slot_datetime(day_str, slot)
    hunt_start_dt = wave_dt - datetime.timedelta(seconds=PRE_START_SEC)
    turbo_end_dt = wave_dt + datetime.timedelta(seconds=TURBO_UNTIL_SEC)
    hunt_end_dt = wave_dt + datetime.timedelta(seconds=HUNT_DURATION_SEC)

    while True:
        diff = (hunt_start_dt - datetime.datetime.now(TZ)).total_seconds()
        if diff <= 0:
            break
        await asyncio.sleep(min(diff - 0.04, 1.0) if diff > 0.08 else diff)

    write_log(f"Слот {slot}: СТАРТ ТУРБО-ОХОТЫ ({names})")
    now_mono = time.monotonic()
    now_dt = datetime.datetime.now(TZ)
    turbo_until_mono = now_mono + max(0.0, (turbo_end_dt - now_dt).total_seconds())
    deadline_mono = now_mono + max(5.0, (hunt_end_dt - now_dt).total_seconds())

    tasks = [
        w.hunt_in_wave(manager, slot, turbo_until_mono, deadline_mono, stagger_sec=min(i * 0.05, 0.35))
        for i, w in enumerate(selected)
    ]
    results = await asyncio.gather(*tasks, return_exceptions=True)
    ok_cnt = sum(1 for r in results if r is True)
    write_log(f"Слот {slot} завершён: поймано {ok_cnt} из {len(selected)}")
    if ok_cnt == 0:
        await notify_admin(f"⚪ Слот {slot} завершён — ничего не поймано (0 из {len(selected)}).")


async def scheduler_loop(manager: WorkerManager):
    ai_state = f"подключён ({GEMINI_MODEL})" if GEMINI_API_KEY else "НЕ подключён"
    await notify_admin(
        f"⚡ Конвейер Zoon (ТУРБО) запущен ({TZ.key}).\n"
        f"База хранится в: {DATA_DIR}\n"
        f"ИИ Gemini: {ai_state}\n"
        f"Аккаунтов: {len(manager.workers)}\n\n"
        f"Нажми «🧪 Тест ИИ» для проверки Gemini или «📅 План» для настройки времени.",
        reply_markup=main_keyboard(),
    )

    last_day = datetime.datetime.now(TZ).date().isoformat()
    while True:
        now = datetime.datetime.now(TZ)
        today_str = now.date().isoformat()

        if today_str != last_day:
            last_day = today_str
            for w in manager.workers:
                w.attempts_today = 0
            executed_slots.clear()

        day_plan = get_day_plan(today_str)
        for slot in WAVE_SLOTS:
            key = (today_str, slot)
            if key in executed_slots:
                continue
            wave_dt = slot_datetime(today_str, slot)
            prep_dt = wave_dt - datetime.timedelta(minutes=WARMUP_BEFORE_MIN)
            hunt_end_dt = wave_dt + datetime.timedelta(seconds=HUNT_DURATION_SEC)

            if now >= hunt_end_dt:
                executed_slots.add(key)
                continue

            if prep_dt <= now < hunt_end_dt:
                planned_count = day_plan.get(slot, 0)
                if planned_count > 0:
                    executed_slots.add(key)
                    asyncio.create_task(run_wave_slot(manager, today_str, slot, planned_count))

        await asyncio.sleep(3)


async def handle_admin_photo(manager: WorkerManager, file_id: str):
    if not active_task:
        await notify_admin("Сейчас нет активного задания — скриншот никуда не отправлен.", reply_markup=main_keyboard())
        return

    task = active_task
    await notify_admin(f"📤 Отправляю скриншот в @jobseo_bot от {task.worker.label} ({task.worker.tg_name})...")
    photo_bytes = await download_tg_file(file_id)
    if not photo_bytes:
        await notify_admin("❌ Не удалось скачать фото из Telegram. Попробуй ещё раз.")
        return

    accepted, reply_text = await task.worker.send_screenshot(photo_bytes)
    if accepted:
        task.worker.set_cooldown(task.task_type)
        task.worker.in_queue = False
        sc_val = 20 if task.task_type == "zoon_ready" else 100
        task.worker.pending_reviews.append({
            "submitted_at": datetime.datetime.now(TZ).isoformat(timespec="seconds"),
            "type": task.task_type,
            "rub": 25.0,
            "sc": sc_val,
            "company": parse_company_name(task.stage1_text),
        })
        await manager.persist()
        await notify_admin(
            f"✅ СДАНО! ({task.worker.label} — {task.platform_btn})\n"
            f"Добавлено на проверку (+25 ₽ / +{sc_val} SC), кулдаун {COOLDOWN_HOURS}ч записан.\n\n"
            f"Ответ @jobseo_bot:\n{reply_text[:800]}"
        )
        await advance_queue()
    else:
        await notify_admin(
            f"⚠️ Скриншот отправлен от {task.worker.label}, но явного подтверждения приёмки нет.\n\n"
            f"Ответ @jobseo_bot:\n{reply_text[:1000]}\n\n"
            f"Можешь отправить другой скриншот или нажать «❌ Снять задачу» под карточкой."
        )


async def handle_callback(manager: WorkerManager, cb_id: str, message_id: int | None, data: str):
    global active_task

    if data == "acc_list":
        await answer_callback(cb_id)
        txt, kb = build_accounts_view(manager)
        if message_id:
            await edit_admin_message(message_id, txt, reply_markup=kb, parse_mode="HTML")
        return

    if data.startswith("acc_menu:"):
        acc_id = int(data.split(":", 1)[1])
        w = manager.get_by_id(acc_id)
        if not w:
            await answer_callback(cb_id, "Аккаунт не найден")
            return
        await answer_callback(cb_id)
        txt, kb = build_single_account_view(w)
        if message_id:
            await edit_admin_message(message_id, txt, reply_markup=kb, parse_mode="HTML")
        return

    if data.startswith("acc_set:"):
        parts = data.split(":")
        if len(parts) == 3:
            acc_id = int(parts[1])
            mode = parts[2]
            w = manager.get_by_id(acc_id)
            if not w:
                await answer_callback(cb_id, "Аккаунт не найден")
                return
            if mode == "free":
                w.clear_manual_busy()
                note = f"{w.label} снова свободен ✅"
            elif mode == "both":
                w.set_cooldown("both")
                w.in_queue = False
                note = f"{w.label}: занят полностью на {COOLDOWN_HOURS}ч ⛔"
            elif mode == "zoon":
                w.set_cooldown("zoon")
                w.in_queue = False
                note = f"{w.label}: Zoon занят на {COOLDOWN_HOURS}ч 🔴"
            elif mode == "ready":
                w.set_cooldown("zoon_ready")
                w.in_queue = False
                note = f"{w.label}: Готовые заняты на {COOLDOWN_HOURS}ч 🟠"
            elif mode == "day":
                w.set_cooldown("day")
                w.in_queue = False
                note = f"{w.label}: пропущен на сегодня 📅"
            else:
                note = "Готово"
            await manager.persist()
            write_log(f"[Ручной статус] {note}")
            await answer_callback(cb_id, note)
            txt, kb = build_single_account_view(w)
            if message_id:
                await edit_admin_message(message_id, txt, reply_markup=kb, parse_mode="HTML")
            return

    if data.startswith("plan:"):
        parts = data.split(":")
        if len(parts) == 5:
            _, day_str, hh, mm, delta_str = parts
            slot = f"{hh}:{mm}"
            plan = get_day_plan(day_str)
            cur = plan.get(slot, 0)
            if delta_str == "0":
                new_val = 0
                await answer_callback(cb_id, f"{slot} → 0 акк.")
            else:
                delta = int(delta_str)
                free_total = len(manager.free_workers_for_date(day_str))
                other_sum = sum(
                    v for k, v in plan.items()
                    if k != slot and not is_slot_passed(day_str, k)
                )
                max_for_slot = max(0, free_total - other_sum)
                new_val = max(0, min(cur + delta, max_for_slot)) if delta > 0 else max(0, cur + delta)
                if delta > 0 and cur + delta > max_for_slot:
                    await answer_callback(cb_id, f"Свободных акк. на {day_str} всего {free_total}!")
                else:
                    await answer_callback(cb_id, f"{slot} → {new_val} акк.")
            await set_slot_count(day_str, slot, new_val)
            txt, kb = build_plan_view(manager, day_str)
            if message_id:
                await edit_admin_message(message_id, txt, reply_markup=kb, parse_mode="HTML")
            return

    if data.startswith("plan_day:"):
        day_str = data.split(":", 1)[1]
        await answer_callback(cb_id)
        txt, kb = build_plan_view(manager, day_str)
        if message_id:
            await edit_admin_message(message_id, txt, reply_markup=kb, parse_mode="HTML")
        return

    if data.startswith("plan_clear:"):
        day_str = data.split(":", 1)[1]
        await clear_day_plan(day_str)
        await answer_callback(cb_id, "План на день очищен")
        txt, kb = build_plan_view(manager, day_str)
        if message_id:
            await edit_admin_message(message_id, txt, reply_markup=kb, parse_mode="HTML")
        return

    if ":" not in data:
        await answer_callback(cb_id)
        return
    action, raw_id = data.split(":", 1)
    if not active_task or str(active_task.task_id) != raw_id:
        await answer_callback(cb_id, "Это задание уже не активно.")
        return

    if action == "regen":
        if not GEMINI_API_KEY:
            await answer_callback(cb_id, "Не задан GEMINI_API_KEY!")
            return
        await answer_callback(cb_id, "Пишу другой вариант...")
        new_text = await generate_review_gemini(
            active_task.gender,
            active_task.stage1_text,
            active_task.stage2_text,
            extra_hint="Придумай совершенно другой угол и другие формулировки, не повторяя прошлый вариант.",
        )
        if new_text:
            active_task.ai_review = new_text
            await show_active_task()
        else:
            await notify_admin(f"❌ Не удалось сгенерировать вариант через Gemini ({last_gemini_status[:180]}).")
        return

    if action == "skip":
        await answer_callback(cb_id, "Перенёс в конец очереди")
        async with queue_lock:
            if task_queue:
                task_queue.append(active_task)
                active_task = task_queue.pop(0)
        await show_active_task()
        return

    if action == "drop":
        await answer_callback(cb_id, "Задача снята")
        active_task.worker.in_queue = False
        write_log(f"[{active_task.worker.label}] Задача #{active_task.task_id} снята админом вручную.")
        await advance_queue()
        return


async def handle_admin_message(manager: WorkerManager, text: str):
    global is_paused, login_flow
    text = text.strip()

    if text.lower() in ("/cancel", "отмена") and login_flow:
        if login_flow.get("client"):
            try:
                await login_flow["client"].disconnect()
            except Exception:
                pass
        login_flow = None
        await notify_admin("Добавление аккаунта отменено.", reply_markup=main_keyboard())
        return

    if login_flow:
        step = login_flow["step"]
        if step == "phone":
            digits = "".join(ch for ch in text if ch.isdigit())
            if len(digits) < 7:
                await notify_admin("Пришли номер в формате +79991234567 (или «отмена»):")
                return
            phone = "+" + digits
            acc_id = manager.next_account_id()
            session_path = os.path.join(SESSIONS_DIR, f"acc_{acc_id}_{int(time.time())}")
            client = TelegramClient(session_path, API_ID, API_HASH)
            await client.connect()
            try:
                sent = await client.send_code_request(phone)
            except Exception as e:
                await client.disconnect()
                login_flow = None
                await notify_admin(f"❌ Не удалось отправить код на {phone}: {e}", reply_markup=main_keyboard())
                return
            login_flow.update({
                "step": "code",
                "phone": phone,
                "session_path": session_path,
                "phone_code_hash": sent.phone_code_hash,
                "client": client,
            })
            await notify_admin(f"📩 Код отправлен на {phone}. Пришли код из Telegram (или «отмена»):")
            return

        if step == "code":
            code = "".join(ch for ch in text if ch.isdigit())
            if not (4 <= len(code) <= 7):
                await notify_admin("Пришли числовой код из Telegram (4–7 цифр) или «отмена»:")
                return
            client: TelegramClient = login_flow["client"]
            try:
                await client.sign_in(
                    phone=login_flow["phone"],
                    code=code,
                    phone_code_hash=login_flow["phone_code_hash"],
                )
            except SessionPasswordNeededError:
                login_flow["step"] = "2fa"
                await notify_admin("🔐 Включена 2FA. Пришли облачный пароль (или «отмена»):")
                return
            except Exception as e:
                await client.disconnect()
                login_flow = None
                await notify_admin(f"❌ Ошибка входа: {e}", reply_markup=main_keyboard())
                return

            phone, session_path = login_flow["phone"], login_flow["session_path"]
            login_flow = None
            w = await manager.register_new_worker(phone, session_path, client)
            await notify_admin(
                f"✅ Добавлен {w.label}: {w.tg_name} ({w.phone})\nВсего аккаунтов: {len(manager.workers)}",
                reply_markup=main_keyboard(),
            )
            return

        if step == "2fa":
            client: TelegramClient = login_flow["client"]
            try:
                await client.sign_in(password=text)
            except Exception as e:
                await client.disconnect()
                login_flow = None
                await notify_admin(f"❌ Ошибка 2FA: {e}", reply_markup=main_keyboard())
                return

            phone, session_path = login_flow["phone"], login_flow["session_path"]
            login_flow = None
            w = await manager.register_new_worker(phone, session_path, client)
            await notify_admin(
                f"✅ Добавлен {w.label}: {w.tg_name} ({w.phone})\nВсего аккаунтов: {len(manager.workers)}",
                reply_markup=main_keyboard(),
            )
            return

    if text in ("🧪 Тест ИИ", "/testai"):
        await run_gemini_test()
        return

    if text.startswith("/used"):
        parts = text.split()
        if len(parts) < 2 or not parts[1].isdigit():
            await notify_admin(
                "Использование:\n"
                "• <code>/used 1</code> — Акк 1 занят полностью (48ч)\n"
                "• <code>/used 1 zoon</code> — занят только Zoon (48ч)\n"
                "• <code>/used 1 ready</code> — заняты только Готовые (48ч)\n"
                "• <code>/used 1 day</code> — пропустить только сегодня",
                reply_markup=main_keyboard(),
                parse_mode="HTML",
            )
            return
        acc_id = int(parts[1])
        mode = parts[2].lower() if len(parts) > 2 else "both"
        w = manager.get_by_id(acc_id)
        if not w:
            await notify_admin(f"Акк {acc_id} не найден.", reply_markup=main_keyboard())
            return
        map_mode = {"zoon": "zoon", "ready": "zoon_ready", "day": "day", "both": "both"}
        w.set_cooldown(map_mode.get(mode, "both"))
        w.in_queue = False
        await manager.persist()
        await notify_admin(f"🔒 {w.label} ({w.tg_name}) помечен как занятый.\n{w.cd_summary()}", reply_markup=main_keyboard())
        return

    if text.startswith("/free"):
        parts = text.split()
        if len(parts) < 2 or not parts[1].isdigit():
            await notify_admin("Использование: <code>/free 1</code> — сделать Акк 1 свободным.", reply_markup=main_keyboard(), parse_mode="HTML")
            return
        acc_id = int(parts[1])
        w = manager.get_by_id(acc_id)
        if not w:
            await notify_admin(f"Акк {acc_id} не найден.", reply_markup=main_keyboard())
            return
        w.clear_manual_busy()
        await manager.persist()
        await notify_admin(f"✅ {w.label} ({w.tg_name}) снова свободен.\n{w.cd_summary()}", reply_markup=main_keyboard())
        return

    if text in ("📅 План", "/plan"):
        day_str = default_plan_day_str()
        txt, kb = build_plan_view(manager, day_str)
        await notify_admin(txt, reply_markup=kb, parse_mode="HTML")
        return

    if text in ("🌙 Свободные на завтра", "/tomorrow"):
        tomorrow_str = (datetime.datetime.now(TZ).date() + datetime.timedelta(days=1)).isoformat()
        txt, kb = build_plan_view(manager, tomorrow_str)
        await notify_admin(txt, reply_markup=kb, parse_mode="HTML")
        return

    if text in ("💰 Проверка и балансы", "/finance"):
        await notify_admin(format_finance_report(manager), reply_markup=main_keyboard(), parse_mode="HTML")
        return

    if text in ("➕ Добавить аккаунт", "/add"):
        login_flow = {"step": "phone"}
        await notify_admin("Введи номер аккаунта в формате +79991234567 (или «отмена»):")
        return

    if text in ("📋 Текущее задание", "/current"):
        await show_active_task()
        return

    if text in ("👥 Аккаунты", "/accounts"):
        txt, kb = build_accounts_view(manager)
        await notify_admin(txt, reply_markup=kb or main_keyboard(), parse_mode="HTML")
        return

    if text == "/clearcd":
        for w in manager.workers:
            w.clear_manual_busy()
        await manager.persist()
        await notify_admin("🔄 Все кулдауны и дневные отметки сброшены.", reply_markup=main_keyboard())
        return

    if text in ("📄 Лог", "/log"):
        await send_file(log_path_today(), "Текущий лог конвейера Zoon")
        return

    if text in ("ℹ️ Статус", "/status"):
        now = datetime.datetime.now(TZ)
        today_str = now.date().isoformat()
        tomorrow_str = (now.date() + datetime.timedelta(days=1)).isoformat()
        free_today = len(manager.free_workers_for_date(today_str))
        free_tomorrow = len(manager.free_workers_for_date(tomorrow_str))
        plan_today = get_day_plan(today_str)
        plan_tom = get_day_plan(tomorrow_str)
        q_total = len(task_queue) + (1 if active_task else 0)
        p_total = sum(len(w.pending_reviews) for w in manager.workers)
        await notify_admin(
            f"Сейчас (Пермь): {now.strftime('%d.%m.%Y %H:%M:%S')}\n"
            f"Пауза: {'да' if is_paused else 'нет'} | ИИ: {'вкл' if GEMINI_API_KEY else 'выкл'}\n"
            f"Аккаунтов: {len(manager.workers)} | На проверке: {p_total} отз. (+{p_total * 25} ₽)\n"
            f"Сегодня свободно: {free_today} | План: " + ", ".join(f"{k}:{v}" for k, v in plan_today.items()) + "\n"
            f"Завтра свободно: {free_tomorrow} | План: " + ", ".join(f"{k}:{v}" for k, v in plan_tom.items()) + "\n"
            f"В очереди на скриншот сейчас: {q_total}",
            reply_markup=main_keyboard(),
        )
        return

    if text in ("⏸ Пауза", "▶️ Продолжить"):
        is_paused = not is_paused
        await notify_admin("⏸ Пауза включена." if is_paused else "▶️ Пауза снята.", reply_markup=main_keyboard())
        return

    await notify_admin("Выбери действие на клавиатуре (или отправь скриншот для активного задания):", reply_markup=main_keyboard())


async def poll_admin_bot(manager: WorkerManager):
    offset = 0
    url = f"https://api.telegram.org/bot{NOTIFY_BOT_TOKEN}/getUpdates"
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with session.get(url, params={"offset": offset, "timeout": 25}) as resp:
                    data = await resp.json()
                    if data.get("ok"):
                        for upd in data.get("result", []):
                            offset = upd["update_id"] + 1

                            cb = upd.get("callback_query")
                            if cb:
                                from_id = (cb.get("from") or {}).get("id")
                                if from_id == ADMIN_CHAT_ID:
                                    msg_id = (cb.get("message") or {}).get("message_id")
                                    await handle_callback(manager, cb["id"], msg_id, cb.get("data", ""))
                                continue

                            msg = upd.get("message") or {}
                            chat_id = (msg.get("chat") or {}).get("id")
                            if chat_id != ADMIN_CHAT_ID:
                                continue

                            if msg.get("photo"):
                                best_photo = msg["photo"][-1]
                                await handle_admin_photo(manager, best_photo["file_id"])
                            elif msg.get("document") and str(msg["document"].get("mime_type", "")).startswith("image/"):
                                await handle_admin_photo(manager, msg["document"]["file_id"])
                            elif isinstance(msg.get("text"), str):
                                await handle_admin_message(manager, msg["text"])
            except Exception:
                await asyncio.sleep(3)


async def main():
    manager = WorkerManager()
    await manager.init_from_disk()
    await asyncio.gather(
        poll_admin_bot(manager),
        scheduler_loop(manager),
    )


if __name__ == "__main__":
    asyncio.run(main())
