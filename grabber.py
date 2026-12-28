import asyncio
import datetime
import html
import io
import json
import os
import random
import re
import time
from dataclasses import dataclass, field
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

WAVE_HOURS = [(9, 0), (11, 0), (13, 0), (15, 0)]
WARMUP_BEFORE_MIN = 2      # Прогрев в XX:58
PRE_START_SEC = 3          # Старт быстрого рефреша в XX:59:57
HUNT_DURATION_SEC = 150    # Охота до XX:02:30
COOLDOWN_HOURS = get_int_env("COOLDOWN_HOURS", 48)

BATCH_CHOICES = [1, 2, 4, 10, 20, 0]  # 0 = все свободные сразу
batch_per_wave = get_int_env("PER_WAVE", 4)
if batch_per_wave not in BATCH_CHOICES:
    batch_per_wave = 4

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

SESSIONS_DIR = "sessions"
LOGS_DIR = "logs"
ACCOUNTS_FILE = "accounts.json"

os.makedirs(SESSIONS_DIR, exist_ok=True)
os.makedirs(LOGS_DIR, exist_ok=True)

is_paused = False
login_flow: dict | None = None
accounts_lock = asyncio.Lock()
queue_lock = asyncio.Lock()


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
    awaiting_submit: bool = True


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
    """Возвращает (кнопка, тип 'zoon'|'zoon_ready') с учётом раздельных кулдаунов."""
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
    if m:
        return m.group(1).strip()
    return "Мужской"


def main_keyboard() -> dict:
    batch_label = "Все" if batch_per_wave == 0 else str(batch_per_wave)
    pause_btn = "▶️ Продолжить" if is_paused else "⏸ Пауза"
    return {
        "keyboard": [
            [{"text": "📋 Текущее задание"}, {"text": "👥 Аккаунты"}],
            [{"text": "➕ Добавить аккаунт"}, {"text": f"⚙️ На волну: {batch_label}"}],
            [{"text": "ℹ️ Статус"}, {"text": "📄 Лог"}, {"text": pause_btn}],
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
        write_log(f"Ошибка скачивания фото от админа: {e}")
    return None


async def generate_review_gemini(gender: str, stage1_text: str, stage2_text: str, extra_hint: str = "") -> str:
    if not GEMINI_API_KEY:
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
        "generationConfig": {
            "temperature": 0.95,
            "maxOutputTokens": 400,
        },
    }

    seen = set()
    models = []
    for m in GEMINI_FALLBACK_MODELS:
        if m and m not in seen:
            seen.add(m)
            models.append(m)

    async with aiohttp.ClientSession() as session:
        for model in models:
            url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={GEMINI_API_KEY}"
            try:
                async with session.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=25)) as resp:
                    if resp.status != 200:
                        err_txt = await resp.text()
                        write_log(f"Gemini ({model}) HTTP {resp.status}: {err_txt[:180]}")
                        continue
                    data = await resp.json()
                    cands = data.get("candidates") or []
                    if not cands:
                        continue
                    parts = ((cands[0].get("content") or {}).get("parts")) or []
                    text = "".join(p.get("text", "") for p in parts).strip()
                    text = text.strip("«»\"'` ")
                    if text:
                        return text
            except Exception as e:
                write_log(f"Ошибка запроса Gemini ({model}): {e}")
    return ""


async def wait_until_dt(target_dt: datetime.datetime):
    while True:
        diff = (target_dt - datetime.datetime.now(TZ)).total_seconds()
        if diff <= 0:
            return
        await asyncio.sleep(min(diff - 0.1, 15) if diff > 0.5 else diff)


async def load_accounts_file() -> list[dict]:
    if not os.path.exists(ACCOUNTS_FILE):
        return []
    try:
        with open(ACCOUNTS_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
            return data if isinstance(data, list) else []
    except Exception:
        return []


async def save_accounts_file(records: list[dict]):
    async with accounts_lock:
        tmp = ACCOUNTS_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(records, f, ensure_ascii=False, indent=2)
        os.replace(tmp, ACCOUNTS_FILE)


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

        self.client: TelegramClient | None = None
        self.bot_entity_id: int | None = None
        self.authorized = False
        self.inbox: asyncio.Queue = asyncio.Queue()
        self.last_msg = None
        self.in_queue: bool = False
        self.flood_until: float = 0.0
        self.attempts_today: int = 0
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
        }

    def _cd_ok(self, iso_until: str | None) -> bool:
        if not iso_until:
            return True
        try:
            dt = datetime.datetime.fromisoformat(iso_until)
            return datetime.datetime.now(TZ) >= dt
        except Exception:
            return True

    def can_take_zoon(self) -> bool:
        return self._cd_ok(self.cooldown_zoon)

    def can_take_zoon_ready(self) -> bool:
        return self._cd_ok(self.cooldown_zoon_ready)

    def set_cooldown(self, task_type: str):
        until = (datetime.datetime.now(TZ) + datetime.timedelta(hours=COOLDOWN_HOURS)).isoformat(timespec="seconds")
        if task_type == "zoon_ready":
            self.cooldown_zoon_ready = until
        else:
            self.cooldown_zoon = until

    def cd_summary(self) -> str:
        parts = []
        now = datetime.datetime.now(TZ)
        for name, iso_val in (("Zoon", self.cooldown_zoon), ("Готовые", self.cooldown_zoon_ready)):
            if not iso_val:
                parts.append(f"{name}: ✅")
                continue
            try:
                dt = datetime.datetime.fromisoformat(iso_val)
                if now >= dt:
                    parts.append(f"{name}: ✅")
                else:
                    parts.append(f"{name}: ⏳ до {dt.strftime('%d.%m %H:%M')}")
            except Exception:
                parts.append(f"{name}: ✅")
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
                await self.inbox.put(("new", event.message))

            @self.client.on(events.MessageEdited(from_users=self.bot_entity_id))
            async def on_edit(event):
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
            write_log(f"[{self.label}] FloodWait {wait_sec}s на отправку '{text}'")
            await notify_admin(f"⏳ [{self.label}] FloodWait {wait_sec} сек.")
            return False
        except Exception as e:
            write_log(f"[{self.label}] Ошибка отправки '{text}': {e}")
            return False

    async def send_screenshot(self, photo_bytes: bytes) -> tuple[bool, str]:
        if not self.client or not self.bot_entity_id:
            return False, "Аккаунт не подключён."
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

        resp_msgs = await self.collect_responses(first_timeout=8.0, quiet_after=1.5, max_total=10.0)
        texts = [(m.raw_text or "").strip() for _, m in resp_msgs if (m.raw_text or "").strip()]
        joined = "\n\n".join(texts)
        write_log(f"[{self.label}] Ответ после скриншота: {joined.replace(chr(10), ' | ')[:350]}")
        if not joined:
            return False, "Бот не ответил на скриншот в течение 8 сек. Проверь чат вручную или отправь ещё раз."
        return looks_like_accepted(joined), joined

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

    async def send_and_wait(self, text: str, markers: tuple[str, ...], timeout: float = 5.5):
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
            low = (msg.raw_text or "").lower()
            if any(m in low for m in markers):
                self.last_msg = msg
                return msg

    async def collect_responses(self, first_timeout: float = 6.0, quiet_after: float = 1.4, max_total: float = 7.5):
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
                msgs.append((kind, msg))
                wait_for = quiet_after
            except asyncio.TimeoutError:
                break
        return msgs

    async def warm_up(self, manager) -> bool:
        if not self.city_is_fresh():
            self.city = random.choice(CITIES)
            msg = await self.send_and_wait("/start", ("добро пожаловать", "приступить", "меню"), timeout=8.0)
            await asyncio.sleep(random.uniform(0.4, 0.8))
            start_btn = find_button_text(msg or self.last_msg, "приступить к заданию", "Приступить к заданию")
            msg = await self.send_and_wait(start_btn, ("доступные платформы", "выбери платформу", "город"), timeout=8.0)
            if is_city_prompt(msg) or msg is None:
                await asyncio.sleep(random.uniform(0.4, 0.7))
                msg = await self.send_and_wait(self.city, ("доступные платформы", "выбери платформу"), timeout=8.0)
            if is_platforms_msg(msg):
                self.city_set_at = datetime.datetime.now(TZ).isoformat(timespec="seconds")
                await manager.persist()
                write_log(f"[{self.label}] Прогрев ОК, город: {self.city}")
                return True
            write_log(f"[{self.label}] Прогрев без списка платформ (город: {self.city})")
            return False

        start_btn = find_button_text(self.last_msg, "приступить к заданию", "Приступить к заданию")
        msg = await self.send_and_wait(start_btn, ("доступные платформы", "выбери платформу", "город"), timeout=8.0)
        if is_city_prompt(msg):
            self.city = random.choice(CITIES)
            await asyncio.sleep(0.4)
            msg = await self.send_and_wait(self.city, ("доступные платформы", "выбери платформу"), timeout=8.0)
            if is_platforms_msg(msg):
                self.city_set_at = datetime.datetime.now(TZ).isoformat(timespec="seconds")
                await manager.persist()
        ok = is_platforms_msg(msg)
        write_log(f"[{self.label}] Быстрый прогрев (свежий город {self.city}): {'ОК' if ok else 'нет списка'}")
        return ok

    async def refresh_platforms(self, manager):
        back_btn = find_button_text(self.last_msg, "назад в меню", "Назад в меню")
        menu_msg = await self.send_and_wait(
            back_btn,
            ("возвращаем", "главное меню", "приступить", "используйте кнопки"),
            timeout=4.0,
        )
        await asyncio.sleep(random.uniform(0.25, 0.45))

        start_btn = find_button_text(menu_msg or self.last_msg, "приступить к заданию", "Приступить к заданию")
        msg = await self.send_and_wait(
            start_btn,
            ("доступные платформы", "выбери платформу", "город"),
            timeout=5.0,
        )

        if is_city_prompt(msg):
            self.city = self.city or random.choice(CITIES)
            write_log(f"[{self.label}] Повторный запрос города -> {self.city}")
            await asyncio.sleep(0.35)
            msg = await self.send_and_wait(self.city, ("доступные платформы", "выбери платформу"), timeout=6.0)
            if is_platforms_msg(msg):
                self.city_set_at = datetime.datetime.now(TZ).isoformat(timespec="seconds")
                await manager.persist()

        return msg if is_platforms_msg(msg) else None

    async def attempt_grab_zoon(self, platforms_msg, btn_text: str, task_type: str, wave_label: str) -> bool:
        write_log(f"[{self.label}] Нашёл '{btn_text}' ({task_type}) — забираю!")
        self._drain_inbox()
        if not await self.click_or_send(platforms_msg, btn_text):
            return False

        step1_msgs = await self.collect_responses(first_timeout=6.0, quiet_after=1.2, max_total=7.0)
        if not step1_msgs:
            write_log(f"[{self.label}] Нет ответа после клика по '{btn_text}'")
            return False

        pre_text = "\n\n".join((m.raw_text or "").strip() for _, m in step1_msgs if (m.raw_text or "").strip())
        write_log(f"[{self.label}] Шаг 1: {pre_text.replace(chr(10), ' | ')[:300]}")
        if looks_like_fail(pre_text) or is_platforms_msg(step1_msgs[-1][1]):
            return False

        gender = parse_gender(pre_text)

        # Жмём "Начать это задание"
        confirm_msg, confirm_btn = None, None
        for _, m in reversed(step1_msgs):
            cand = find_confirm_button(extract_buttons(m))
            if cand:
                confirm_msg, confirm_btn = m, cand
                break

        stage1_msgs = step1_msgs
        if confirm_btn and confirm_msg:
            write_log(f"[{self.label}] Жму '{confirm_btn}'")
            self._drain_inbox()
            if not await self.click_or_send(confirm_msg, confirm_btn):
                return False
            stage1_msgs = await self.collect_responses(first_timeout=6.0, quiet_after=1.3, max_total=7.5)
            if not stage1_msgs:
                return False

        stage1_text = "\n\n".join((m.raw_text or "").strip() for _, m in stage1_msgs if (m.raw_text or "").strip())
        write_log(f"[{self.label}] Этап 1: {stage1_text.replace(chr(10), ' | ')[:300]}")
        if looks_like_fail(stage1_text) or is_platforms_msg(stage1_msgs[-1][1]):
            return False

        # Автоматически жмём "Далее", чтобы сразу получить Этап 2 и перейти в режим ожидания скриншота
        next_msg, next_btn = None, None
        for _, m in reversed(stage1_msgs):
            cand = find_exact_or_sub_button(extract_buttons(m), "далее")
            if cand:
                next_msg, next_btn = m, cand
                break

        stage2_text = ""
        if next_btn and next_msg:
            await asyncio.sleep(random.uniform(1.0, 1.7))
            write_log(f"[{self.label}] Автоматически жму '{next_btn}'")
            self._drain_inbox()
            if await self.click_or_send(next_msg, next_btn):
                stage2_msgs = await self.collect_responses(first_timeout=6.0, quiet_after=1.4, max_total=8.0)
                stage2_text = "\n\n".join((m.raw_text or "").strip() for _, m in stage2_msgs if (m.raw_text or "").strip())
                write_log(f"[{self.label}] Этап 2: {stage2_text.replace(chr(10), ' | ')[:350]}")

        # Генерируем отзыв через Gemini для обычного Zoon
        ai_review = ""
        if task_type == "zoon" and stage2_text:
            ai_review = await generate_review_gemini(gender, stage1_text, stage2_text)

        self.in_queue = True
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

    async def hunt_in_wave(self, manager, wave_label: str, deadline_mono: float) -> bool:
        self.attempts_today += 1
        polls = 0
        while time.monotonic() < deadline_mono:
            if is_paused or time.monotonic() < self.flood_until:
                await asyncio.sleep(1.0)
                continue

            polls += 1
            msg = await self.refresh_platforms(manager)
            if msg:
                btns = extract_buttons(msg)
                cand = find_eligible_zoon_button(btns, self.can_take_zoon(), self.can_take_zoon_ready())
                if cand:
                    btn_text, task_type = cand
                    ok = await self.attempt_grab_zoon(msg, btn_text, task_type, wave_label)
                    if ok:
                        return True
                    await asyncio.sleep(0.4)
                    continue

            await asyncio.sleep(random.uniform(0.65, 1.15))

        write_log(f"[{self.label}] Волна {wave_label}: Zoon не поймал (проверок: {polls})")
        return False


class WorkerManager:
    def __init__(self):
        self.workers: list[AccountWorker] = []

    async def init_from_disk(self):
        records = await load_accounts_file()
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
        await save_accounts_file([w.to_dict() for w in self.workers])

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
        }
        w = AccountWorker(cfg)
        await w.attach_client(client)
        self.workers.append(w)
        await self.persist()
        return w

    def select_for_wave(self) -> list[AccountWorker]:
        now_mono = time.monotonic()
        eligible = [
            w for w in self.workers
            if w.authorized
            and not w.in_queue
            and now_mono >= w.flood_until
            and (w.can_take_zoon() or w.can_take_zoon_ready())
        ]
        if not eligible:
            return []
        eligible.sort(key=lambda w: (w.attempts_today, w.id))
        if batch_per_wave == 0:
            return eligible
        return eligible[:batch_per_wave]


def format_task_card(task: TaskItem) -> str:
    deadline_str = (task.grabbed_at + datetime.timedelta(minutes=58)).strftime("%H:%M")
    remaining = len(task_queue) + 1
    e = html.escape

    lines = [
        f"📋 <b>ЗАДАНИЕ #{task.task_id}</b> (в очереди: {remaining})",
        f"👤 <b>Аккаунт:</b> {e(task.worker.label)} — {e(task.worker.tg_name)} ({e(task.worker.phone)})",
        f"🎯 <b>Платформа:</b> {e(task.platform_btn)} | Волна {e(task.wave_label)}",
        f"⏰ <b>Сдать до:</b> ~{deadline_str} | <b>Пол:</b> {e(task.gender)}",
        "",
        "<b>🏢 Компания (Этап 1):</b>",
        e(task.stage1_text or "(пусто)"),
    ]

    if task.stage2_text:
        lines.extend([
            "",
            "<b>📌 ТЗ от бота (Этап 2):</b>",
            e(task.stage2_text),
        ])

    if task.task_type == "zoon":
        lines.append("")
        if task.ai_review:
            lines.append("<b>✍️ Готовый отзыв (нажми, чтобы скопировать):</b>")
            lines.append(f"<code>{e(task.ai_review)}</code>")
        elif not GEMINI_API_KEY:
            lines.append("<i>⚠️ GEMINI_API_KEY не задан в переменных BotHost — напиши отзыв по пунктам выше.</i>")
        else:
            lines.append("<i>⚠️ Gemini не вернул текст — нажми «🔄 Другой текст».</i>")

    lines.extend([
        "",
        "📸 <b>Опубликуй отзыв на Zoon и просто отправь сюда скриншот</b> — бот сам сдаст его в @jobseo_bot с этого аккаунта.",
    ])
    return "\n".join(lines)


async def show_active_task():
    if not active_task:
        await notify_admin("Очередь заданий пуста.", reply_markup=main_keyboard())
        return
    card = format_task_card(active_task)
    await notify_admin(card, reply_markup=task_inline_keyboard(active_task), parse_mode="HTML")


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


async def scheduler_loop(manager: WorkerManager):
    waves_str = ", ".join(f"{h:02d}:{m:02d}" for h, m in WAVE_HOURS)
    ai_state = f"подключён ({GEMINI_MODEL})" if GEMINI_API_KEY else "НЕ подключён (добавь GEMINI_API_KEY)"
    await notify_admin(
        f"🚀 Конвейер Zoon запущен ({TZ.key}).\n"
        f"Волны: {waves_str}\n"
        f"На волну: {'Все свободные' if batch_per_wave == 0 else batch_per_wave} акк. | Кулдаун: {COOLDOWN_HOURS}ч\n"
        f"ИИ Gemini: {ai_state}\n"
        f"Сохранённых аккаунтов: {len(manager.workers)}.",
        reply_markup=main_keyboard(),
    )

    while True:
        now = datetime.datetime.now(TZ)
        target_day = now.date()
        last_h, last_m = WAVE_HOURS[-1]
        last_end = datetime.datetime.combine(target_day, datetime.time(last_h, last_m, 0), tzinfo=TZ) + datetime.timedelta(
            seconds=HUNT_DURATION_SEC
        )
        if now >= last_end:
            target_day += datetime.timedelta(days=1)

        for w in manager.workers:
            w.attempts_today = 0

        write_log(f"Планировщик готов на {target_day.strftime('%d.%m.%Y')} ({TZ.key}). Волны: {waves_str}")

        for h, m in WAVE_HOURS:
            wave_dt = datetime.datetime.combine(target_day, datetime.time(h, m, 0), tzinfo=TZ)
            wave_label = wave_dt.strftime("%H:%M")
            prep_dt = wave_dt - datetime.timedelta(minutes=WARMUP_BEFORE_MIN)
            hunt_start_dt = wave_dt - datetime.timedelta(seconds=PRE_START_SEC)
            hunt_end_dt = wave_dt + datetime.timedelta(seconds=HUNT_DURATION_SEC)

            if datetime.datetime.now(TZ) >= hunt_end_dt:
                continue

            if datetime.datetime.now(TZ) < prep_dt:
                await wait_until_dt(prep_dt)

            if is_paused:
                write_log(f"Волна {wave_label}: пропущена (пауза).")
                continue

            selected = manager.select_for_wave()
            if not selected:
                write_log(f"Волна {wave_label}: нет свободных аккаунтов без кулдауна.")
                await notify_admin(f"⚠️ Волна {wave_label}: нет свободных аккаунтов для запуска.")
                continue

            names = ", ".join(w.label for w in selected)
            write_log(f"Волна {wave_label}: прогрев ({len(selected)} акк.) -> {names}")
            await notify_admin(f"🔥 Прогрев перед волной {wave_label} ({len(selected)} акк.): {names}")

            await asyncio.gather(*(w.warm_up(manager) for w in selected), return_exceptions=True)

            if datetime.datetime.now(TZ) < hunt_start_dt:
                await wait_until_dt(hunt_start_dt)

            write_log(f"Волна {wave_label}: СТАРТ охоты ({names})")
            deadline_mono = time.monotonic() + max(5.0, (hunt_end_dt - datetime.datetime.now(TZ)).total_seconds())
            results = await asyncio.gather(
                *(w.hunt_in_wave(manager, wave_label, deadline_mono) for w in selected),
                return_exceptions=True,
            )
            ok_cnt = sum(1 for r in results if r is True)
            write_log(f"Волна {wave_label} завершена: поймано {ok_cnt} из {len(selected)}")
            if ok_cnt == 0:
                await notify_admin(f"⚪ Волна {wave_label} завершена — ничего не поймано (0 из {len(selected)}).")

        write_log(f"Все волны за {target_day.strftime('%d.%m.%Y')} завершены. Переход к следующему дню.")
        await asyncio.sleep(30)


async def handle_admin_photo(manager: WorkerManager, file_id: str):
    if not active_task:
        await notify_admin("Сейчас нет активного задания — скриншот никуда не отправлен.", reply_markup=main_keyboard())
        return

    task = active_task
    await notify_admin(f"📤 Отправляю скриншот в @jobseo_bot от {task.worker.label} ({task.worker.tg_name})...")
    photo_bytes = await download_tg_file(file_id)
    if not photo_bytes:
        await notify_admin("❌ Не удалось скачать фото из Telegram. Попробуй отправить ещё раз.")
        return

    accepted, reply_text = await task.worker.send_screenshot(photo_bytes)
    if accepted:
        task.worker.set_cooldown(task.task_type)
        task.worker.in_queue = False
        await manager.persist()
        await notify_admin(
            f"✅ СДАНО! ({task.worker.label} — {task.platform_btn})\n"
            f"Кулдаун {COOLDOWN_HOURS}ч записан.\n\n"
            f"Ответ @jobseo_bot:\n{reply_text[:800]}"
        )
        await advance_queue()
    else:
        await notify_admin(
            f"⚠️ Скриншот отправлен от {task.worker.label}, но явного подтверждения приёмки нет.\n\n"
            f"Ответ @jobseo_bot:\n{reply_text[:1000]}\n\n"
            f"Можешь отправить другой скриншот или нажать «❌ Снять задачу» под карточкой."
        )


async def handle_callback(manager: WorkerManager, cb_id: str, data: str):
    global active_task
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
            await notify_admin("❌ Не удалось сгенерировать новый вариант через Gemini.")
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
    global is_paused, batch_per_wave, login_flow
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

    if text in ("➕ Добавить аккаунт", "/add"):
        login_flow = {"step": "phone"}
        await notify_admin("Введи номер аккаунта в формате +79991234567 (или «отмена»):")
        return

    if text in ("📋 Текущее задание", "/current"):
        await show_active_task()
        return

    if text in ("👥 Аккаунты", "/accounts"):
        if not manager.workers:
            await notify_admin("Пока нет подключённых аккаунтов.", reply_markup=main_keyboard())
            return
        lines = [f"Подключённые аккаунты ({len(manager.workers)}):"]
        for w in manager.workers:
            q_tag = " [в очереди]" if w.in_queue else ""
            auth = "" if w.authorized else " [не авт.]"
            lines.append(f"• {w.label}: {w.tg_name}{auth}{q_tag}\n   {w.cd_summary()}")
        await notify_admin("\n".join(lines), reply_markup=main_keyboard())
        return

    if text.startswith("⚙️ На волну:"):
        idx = BATCH_CHOICES.index(batch_per_wave) if batch_per_wave in BATCH_CHOICES else 0
        batch_per_wave = BATCH_CHOICES[(idx + 1) % len(BATCH_CHOICES)]
        label = "Все свободные сразу" if batch_per_wave == 0 else f"{batch_per_wave} акк. на волну"
        await notify_admin(f"⚙️ Установлено: {label}", reply_markup=main_keyboard())
        return

    if text == "/clearcd":
        for w in manager.workers:
            w.cooldown_zoon = None
            w.cooldown_zoon_ready = None
            w.in_queue = False
        await manager.persist()
        await notify_admin("🔄 Все кулдауны сброшены.", reply_markup=main_keyboard())
        return

    if text in ("📄 Лог", "/log"):
        await send_file(log_path_today(), "Текущий лог конвейера Zoon")
        return

    if text in ("ℹ️ Статус", "/status"):
        ready_z = sum(1 for w in manager.workers if w.authorized and not w.in_queue and w.can_take_zoon())
        ready_r = sum(1 for w in manager.workers if w.authorized and not w.in_queue and w.can_take_zoon_ready())
        q_total = len(task_queue) + (1 if active_task else 0)
        now_str = datetime.datetime.now(TZ).strftime("%d.%m.%Y %H:%M:%S")
        await notify_admin(
            f"Сейчас (Пермь): {now_str}\n"
            f"Пауза: {'да' if is_paused else 'нет'}\n"
            f"На волну: {'Все' if batch_per_wave == 0 else batch_per_wave} акк.\n"
            f"ИИ Gemini: {'вкл (' + GEMINI_MODEL + ')' if GEMINI_API_KEY else 'выкл (нет ключа)'}\n"
            f"Аккаунтов: {len(manager.workers)} (готовы на Zoon: {ready_z}, на Готовые: {ready_r})\n"
            f"Заданий в очереди сейчас: {q_total}",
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
                                    await handle_callback(manager, cb["id"], cb.get("data", ""))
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
