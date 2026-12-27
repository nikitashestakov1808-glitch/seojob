import asyncio
import datetime
import json
import os
import random
import time
from zoneinfo import ZoneInfo

import aiohttp
from telethon import TelegramClient, events
from telethon.errors import FloodWaitError, SessionPasswordNeededError


def get_required_env(name: str) -> str:
    val = os.getenv(name, "").strip()
    if not val:
        raise SystemExit(f"Не задана переменная окружения {name}.")
    return val


def get_int_env(name: str) -> int:
    raw = get_required_env(name)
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

TZ_NAME = os.getenv("BOT_TZ", "Asia/Yekaterinburg").strip() or "Asia/Yekaterinburg"
TZ = ZoneInfo(TZ_NAME)

# Волны по пермскому времени (час, минута)
WAVE_HOURS = [(9, 0), (11, 0), (13, 0), (15, 0)]
WARMUP_BEFORE_MIN = 2      # Вход/город в XX:58
PRE_START_SEC = 3          # Старт быстрого рефреша за 3 сек до волны (XX:59:57)
HUNT_DURATION_SEC = 150    # Сколько секунд ловим (до XX:02:30)

CITIES = [
    "Пермь", "Москва", "Санкт-Петербург", "Казань", "Екатеринбург",
    "Новосибирск", "Нижний Новгород", "Самара", "Сочи", "Краснодар",
    "Челябинск", "Уфа", "Ростов-на-Дону", "Воронеж", "Тюмень",
]

# Фразы, означающие что задание взять не удалось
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

# Слова в кнопке подтверждения взятия задания
CONFIRM_BTN_WORDS = ("начать", "принять", "взять задание", "подтверд")
CONFIRM_BTN_EXCLUDE = ("назад", "отмен", "пропуст", "приступить к заданию")

SESSIONS_DIR = "sessions"
LOGS_DIR = "logs"
ACCOUNTS_FILE = "accounts.json"

os.makedirs(SESSIONS_DIR, exist_ok=True)
os.makedirs(LOGS_DIR, exist_ok=True)

is_paused = False
wave_mode = "one_per_wave"  # "one_per_wave" или "all_free"
login_flow: dict | None = None
accounts_lock = asyncio.Lock()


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


def find_zoon_button(buttons: list[str]) -> str | None:
    """Сначала ищет обычный Zoon (100 SeoCoin), затем Zoon Готовые отзывы."""
    for b in buttons:
        low = b.lower()
        if "zoon" in low and "готовые" not in low:
            return b
    for b in buttons:
        low = b.lower()
        if "zoon" in low:
            return b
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


def main_keyboard() -> dict:
    mode_btn = "⚙️ Режим: 1 акк/волна" if wave_mode == "one_per_wave" else "⚙️ Режим: Все сразу"
    pause_btn = "▶️ Продолжить" if is_paused else "⏸ Пауза"
    return {
        "keyboard": [
            [{"text": "➕ Добавить аккаунт"}, {"text": "👥 Аккаунты"}],
            [{"text": mode_btn}, {"text": "ℹ️ Статус"}],
            [{"text": "📄 Лог"}, {"text": "🔄 Сбросить статусы"}, {"text": pause_btn}],
        ],
        "resize_keyboard": True,
    }


async def notify_admin(text: str, reply_markup: dict | None = None):
    url = f"https://api.telegram.org/bot{NOTIFY_BOT_TOKEN}/sendMessage"
    max_len = 3900
    chunks = [text[i:i + max_len] for i in range(0, len(text), max_len)] or [text]
    try:
        async with aiohttp.ClientSession() as session:
            for idx, chunk in enumerate(chunks):
                payload = {"chat_id": ADMIN_CHAT_ID, "text": chunk}
                if reply_markup and idx == len(chunks) - 1:
                    payload["reply_markup"] = reply_markup
                await session.post(url, json=payload)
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

        self.client: TelegramClient | None = None
        self.bot_entity_id: int | None = None
        self.authorized = False
        self.inbox: asyncio.Queue = asyncio.Queue()
        self.last_msg = None
        self.status = "free"  # "free" | "grabbed"
        self.grabbed_info: str = ""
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
        }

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

    async def click_or_send(self, msg, btn_text: str) -> bool:
        """Нажимает inline-кнопку через click() или обычную кнопку через send_message()."""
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

    async def collect_responses(self, first_timeout: float = 6.0, quiet_after: float = 1.6, max_total: float = 7.5):
        """Собирает 1 или несколько подряд идущих сообщений от бота (включая edit)."""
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
        """Вход и установка города за 2 минуты до волны."""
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
            write_log(f"[{self.label}] Прогрев прошёл без списка платформ (город: {self.city})")
            return False

        # Город ещё свежий — просто открываем список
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
        """Назад в меню -> Приступить к заданию -> возвращает сообщение со списком."""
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

    async def attempt_grab_zoon(self, platforms_msg, btn_text: str, wave_label: str) -> bool:
        """Кликает по кнопке Zoon, при наличии кнопки подтверждения жмёт её и шлёт всё админу."""
        write_log(f"[{self.label}] Нашёл кнопку '{btn_text}' — пытаюсь забрать!")
        self._drain_inbox()
        if not await self.click_or_send(platforms_msg, btn_text):
            return False

        step1_msgs = await self.collect_responses(first_timeout=6.0, quiet_after=1.3, max_total=7.0)
        if not step1_msgs:
            write_log(f"[{self.label}] Нет ответа после клика по '{btn_text}'")
            return False

        step1_texts = [(m.raw_text or "").strip() for _, m in step1_msgs if (m.raw_text or "").strip()]
        joined_1 = "\n\n".join(step1_texts)
        write_log(f"[{self.label}] Ответ после '{btn_text}': {joined_1.replace(chr(10), ' | ')[:350]}")

        if looks_like_fail(joined_1) or is_platforms_msg(step1_msgs[-1][1]):
            write_log(f"[{self.label}] Не удалось забрать на шаге 1 (отказ или возврат к списку).")
            return False

        # Ищем кнопку подтверждения («Начать это задание» и т.п.) на полученных сообщениях
        confirm_msg = None
        confirm_btn = None
        for _, m in reversed(step1_msgs):
            btns = extract_buttons(m)
            cand = find_confirm_button(btns)
            if cand:
                confirm_msg = m
                confirm_btn = cand
                break

        all_collected = list(step1_msgs)

        if confirm_btn and confirm_msg:
            write_log(f"[{self.label}] Жму подтверждение '{confirm_btn}'")
            self._drain_inbox()
            if not await self.click_or_send(confirm_msg, confirm_btn):
                return False

            step2_msgs = await self.collect_responses(first_timeout=6.0, quiet_after=1.8, max_total=8.0)
            step2_texts = [(m.raw_text or "").strip() for _, m in step2_msgs if (m.raw_text or "").strip()]
            joined_2 = "\n\n".join(step2_texts)
            write_log(f"[{self.label}] Ответ после '{confirm_btn}': {joined_2.replace(chr(10), ' | ')[:400]}")

            if step2_msgs and (looks_like_fail(joined_2) or is_platforms_msg(step2_msgs[-1][1])):
                write_log(f"[{self.label}] Отказ после подтверждения '{confirm_btn}'.")
                return False

            all_collected.extend(step2_msgs)

        # Собираем финальный отчёт для админа
        grab_ts = datetime.datetime.now(TZ)
        deadline_ts = grab_ts + datetime.timedelta(hours=1)
        self.status = "grabbed"
        self.grabbed_info = f"{btn_text} ({grab_ts.strftime('%H:%M:%S')})"

        seen_texts = []
        for _, m in all_collected:
            t = (m.raw_text or "").strip()
            if t and t not in seen_texts:
                seen_texts.append(t)

        last_btns = extract_buttons(all_collected[-1][1]) if all_collected else []
        btns_str = ", ".join(last_btns) if last_btns else "нет"

        report = (
            f"✅ ЗАДАНИЕ ЗАБРАНО!\n"
            f"Аккаунт: {self.label} — {self.tg_name} ({self.phone})\n"
            f"Волна: {wave_label} | Время: {grab_ts.strftime('%H:%M:%S')} (сдать до ~{deadline_ts.strftime('%H:%M')})\n"
            f"Платформа: {btn_text}\n\n"
            f"--- Сообщения от @jobseo_bot ---\n"
            f"{chr(10).join([''] + seen_texts).strip() or '(пусто)'}\n\n"
            f"--- Кнопки под последним сообщением ---\n"
            f"{btns_str}"
        )
        await notify_admin(report, reply_markup=main_keyboard())
        return True

    async def hunt_in_wave(self, manager, wave_label: str, deadline_mono: float) -> bool:
        self.attempts_today += 1
        polls = 0
        while time.monotonic() < deadline_mono:
            if is_paused:
                await asyncio.sleep(1.0)
                continue
            if time.monotonic() < self.flood_until:
                await asyncio.sleep(1.0)
                continue

            polls += 1
            msg = await self.refresh_platforms(manager)
            if msg:
                btns = extract_buttons(msg)
                zoon_btn = find_zoon_button(btns)
                if zoon_btn:
                    ok = await self.attempt_grab_zoon(msg, zoon_btn, wave_label)
                    if ok:
                        return True
                    # Если не удалось (разобрали), даём короткую паузу и пробуем снова
                    await asyncio.sleep(0.4)
                    continue

            await asyncio.sleep(random.uniform(0.65, 1.15))

        write_log(f"[{self.label}] Волна {wave_label}: Zoon не поймал (обновлений: {polls})")
        await notify_admin(f"⚪ [{self.label}] Волна {wave_label} завершена — Zoon не пойман (проверок: {polls}).")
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
        }
        w = AccountWorker(cfg)
        await w.attach_client(client)
        self.workers.append(w)
        await self.persist()
        return w

    def select_for_wave(self) -> list[AccountWorker]:
        now_mono = time.monotonic()
        free = [
            w for w in self.workers
            if w.authorized and w.status == "free" and now_mono >= w.flood_until
        ]
        if not free:
            return []
        if wave_mode == "all_free":
            return free
        # Режим 1 акк/волна: выбираем свободный аккаунт с наименьшим числом попыток сегодня, затем по id
        free.sort(key=lambda w: (w.attempts_today, w.id))
        return [free[0]]


async def scheduler_loop(manager: WorkerManager):
    now = datetime.datetime.now(TZ)
    target_day = now.date()
    last_h, last_m = WAVE_HOURS[-1]
    last_end = datetime.datetime.combine(target_day, datetime.time(last_h, last_m, 0), tzinfo=TZ) + datetime.timedelta(
        seconds=HUNT_DURATION_SEC
    )
    if now >= last_end:
        target_day += datetime.timedelta(days=1)

    waves_str = ", ".join(f"{h:02d}:{m:02d}" for h, m in WAVE_HOURS)
    write_log(f"Планировщик готов на {target_day.strftime('%d.%m.%Y')} ({TZ.key}). Волны: {waves_str}")
    await notify_admin(
        f"📅 Тест захвата Zoon запланирован на {target_day.strftime('%d.%m.%Y')} ({TZ.key}, Пермь).\n"
        f"Волны: {waves_str}\n"
        f"Режим: {'1 акк на волну (по порядку)' if wave_mode == 'one_per_wave' else 'Все свободные сразу'}.\n"
        f"Подключи 3–4 аккаунта кнопкой «➕ Добавить аккаунт».",
        reply_markup=main_keyboard(),
    )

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
            await notify_admin(f"⏸ Волна {wave_label} пропущена (бот на паузе).")
            continue

        selected = manager.select_for_wave()
        if not selected:
            write_log(f"Волна {wave_label}: нет свободных авторизованных аккаунтов.")
            await notify_admin(f"⚠️ Волна {wave_label}: нет свободных аккаунтов для запуска.")
            continue

        names = ", ".join(f"{w.label} ({w.tg_name})" for w in selected)
        write_log(f"Волна {wave_label}: прогрев -> {names}")
        await notify_admin(f"🔥 Прогрев перед волной {wave_label}: {names}")

        await asyncio.gather(*(w.warm_up(manager) for w in selected), return_exceptions=True)

        if datetime.datetime.now(TZ) < hunt_start_dt:
            await wait_until_dt(hunt_start_dt)

        write_log(f"Волна {wave_label}: СТАРТ охоты на Zoon ({names})")
        await notify_admin(f"🚀 Волна {wave_label}: стартую захват Zoon ({names})")

        deadline_mono = time.monotonic() + max(5.0, (hunt_end_dt - datetime.datetime.now(TZ)).total_seconds())
        await asyncio.gather(
            *(w.hunt_in_wave(manager, wave_label, deadline_mono) for w in selected),
            return_exceptions=True,
        )

    write_log("Все волны на сегодня завершены.")
    await notify_admin("🏁 Все волны (09:00, 11:00, 13:00, 15:00) завершены. Лог прикрепляю ниже:", reply_markup=main_keyboard())
    await send_file(log_path_today(), "Итоговый лог теста захвата Zoon")


async def handle_admin_message(manager: WorkerManager, text: str):
    global is_paused, wave_mode, login_flow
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
                await notify_admin("Похоже, это не номер телефона. Пришли номер в формате +79991234567 (или «отмена»):")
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
                await notify_admin("Пришли числовой код из Telegram (4–7 цифр) или напиши «отмена»:")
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
                await notify_admin(f"❌ Ошибка входа по коду: {e}", reply_markup=main_keyboard())
                return

            phone = login_flow["phone"]
            session_path = login_flow["session_path"]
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

            phone = login_flow["phone"]
            session_path = login_flow["session_path"]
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

    if text in ("👥 Аккаунты", "/accounts"):
        if not manager.workers:
            await notify_admin("Пока нет подключённых аккаунтов.", reply_markup=main_keyboard())
            return
        lines = ["Подключённые аккаунты:"]
        for idx, w in enumerate(manager.workers):
            st = "✅ свободен" if w.status == "free" else f"🎯 взял: {w.grabbed_info}"
            auth = "" if w.authorized else " [не авторизован]"
            wave_hint = f" (волна ~{WAVE_HOURS[idx][0]:02d}:{WAVE_HOURS[idx][1]:02d})" if (wave_mode == "one_per_wave" and idx < len(WAVE_HOURS)) else ""
            lines.append(f"• {w.label}: {w.tg_name} ({w.phone}) — {st}{auth}{wave_hint}")
        await notify_admin("\n".join(lines), reply_markup=main_keyboard())
        return

    if text.startswith("⚙️ Режим:"):
        wave_mode = "all_free" if wave_mode == "one_per_wave" else "one_per_wave"
        desc = "1 аккаунт на волну (9→#1, 11→#2, 13→#3, 15→#4)" if wave_mode == "one_per_wave" else "Все свободные аккаунты сразу в каждой волне"
        await notify_admin(f"Переключено: {desc}", reply_markup=main_keyboard())
        return

    if text in ("🔄 Сбросить статусы", "/reset"):
        for w in manager.workers:
            w.status = "free"
            w.grabbed_info = ""
            w.attempts_today = 0
        await notify_admin("🔄 Статусы всех аккаунтов сброшены в «свободен».", reply_markup=main_keyboard())
        return

    if text in ("📄 Лог", "/log"):
        await send_file(log_path_today(), "Текущий лог теста захвата")
        return

    if text in ("ℹ️ Статус", "/status"):
        free_cnt = sum(1 for w in manager.workers if w.authorized and w.status == "free")
        grabbed_cnt = sum(1 for w in manager.workers if w.status == "grabbed")
        now_str = datetime.datetime.now(TZ).strftime("%d.%m.%Y %H:%M:%S")
        await notify_admin(
            f"Сейчас (Пермь): {now_str}\n"
            f"Пауза: {'да' if is_paused else 'нет'}\n"
            f"Режим: {'1 акк/волна' if wave_mode == 'one_per_wave' else 'все свободные'}\n"
            f"Аккаунтов: {len(manager.workers)} (свободно: {free_cnt}, взяли: {grabbed_cnt})",
            reply_markup=main_keyboard(),
        )
        return

    if text in ("⏸ Пауза", "▶️ Продолжить"):
        is_paused = not is_paused
        await notify_admin("⏸ Пауза включена." if is_paused else "▶️ Пауза снята.", reply_markup=main_keyboard())
        return

    await notify_admin("Выбери действие на клавиатуре:", reply_markup=main_keyboard())


async def poll_admin_bot(manager: WorkerManager):
    offset = 0
    url = f"https://api.telegram.org/bot{NOTIFY_BOT_TOKEN}/getUpdates"
    await notify_admin(
        f"Тестовый перехватчик Zoon запущен (пояс: {TZ.key}).\n"
        f"Подключено сохранённых аккаунтов: {len(manager.workers)}.",
        reply_markup=main_keyboard(),
    )
    async with aiohttp.ClientSession() as session:
        while True:
            try:
                async with session.get(url, params={"offset": offset, "timeout": 25}) as resp:
                    data = await resp.json()
                    if data.get("ok"):
                        for upd in data.get("result", []):
                            offset = upd["update_id"] + 1
                            msg = upd.get("message") or {}
                            chat_id = (msg.get("chat") or {}).get("id")
                            txt = msg.get("text")
                            if chat_id == ADMIN_CHAT_ID and isinstance(txt, str):
                                await handle_admin_message(manager, txt)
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
