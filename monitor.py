import asyncio
import csv
import datetime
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
        raise SystemExit(f"Не задана переменная окружения {name}. Добавь её в настройках BotHost.")
    return val


def get_int_env(name: str) -> int:
    raw = get_required_env(name)
    try:
        return int(raw)
    except ValueError:
        raise SystemExit(f"Переменная окружения {name} должна быть числом, получено: {raw!r}")


# --- НАСТРОЙКИ ИЗ ПЕРЕМЕННЫХ ОКРУЖЕНИЯ ---
API_ID = get_int_env("API_ID")
API_HASH = get_required_env("API_HASH")
TARGET_BOT = get_required_env("TARGET_BOT")              # @username или ID бота SeoJob
NOTIFY_BOT_TOKEN = get_required_env("NOTIFY_BOT_TOKEN")  # Токен тестового бота из @BotFather
ADMIN_CHAT_ID = get_int_env("ADMIN_CHAT_ID")             # Твой Telegram ID

# Пермь (UTC+5). В 09:00 по Перми в Москве 07:00.
TZ_NAME = os.getenv("BOT_TZ", "Asia/Yekaterinburg").strip() or "Asia/Yekaterinburg"
TZ = ZoneInfo(TZ_NAME)

# Окна мониторинга по пермскому времени: (час_старта, мин_старта, час_конца, мин_конца)
WINDOWS = [
    (9, 0, 10, 20),   # Утренний запуск + проверка возвратов в 10:00
    (11, 0, 11, 10),
    (12, 0, 12, 10),
    (13, 0, 13, 10),
    (14, 0, 14, 10),
    (15, 0, 15, 10),
]
WARMUP_BEFORE_MIN = 2  # Прогрев и ввод города в 08:58 по Перми

# Интервал ускоренного опроса внутри первого окна (возвраты около 10:00)
RETURN_PEAK_START = (9, 59, 30)
RETURN_PEAK_END = (10, 5, 0)

CITIES = [
    "Пермь", "Москва", "Санкт-Петербург", "Казань", "Екатеринбург",
    "Новосибирск", "Нижний Новгород", "Самара", "Сочи", "Краснодар",
    "Челябинск", "Уфа", "Ростов-на-Дону", "Воронеж", "Тюмень",
]

IGNORE_SUBSTRINGS = (
    "назад в меню",
    "доп. задания",
    "отправить геолокацию",
    "личный кабинет",
    "помощь",
    "реферальная программа",
    "приступить к заданию",
)

ALERT_KEYWORDS = ("2gis", "2гис")

SESSIONS_DIR = "sessions"
SESSION_PATH = os.path.join(SESSIONS_DIR, "monitor_acc")
LOGS_DIR = "logs"

is_paused = False
login_flow: dict | None = None


def normalize_target(raw: str):
    cleaned = raw.strip().replace("https://t.me/", "").lstrip("@").strip()
    if cleaned.lstrip("-").isdigit():
        return int(cleaned)
    return cleaned


def format_duration(seconds: float) -> str:
    sec = max(0, int(round(seconds)))
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    if h > 0:
        return f"{h}ч {m}м {s}с"
    if m > 0:
        return f"{m}м {s}с"
    return f"{s}с"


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


def filter_platform_buttons(buttons: list[str]) -> list[str]:
    filtered = []
    for b in buttons:
        low = b.lower()
        if any(ig in low for ig in IGNORE_SUBSTRINGS):
            continue
        if b not in filtered:
            filtered.append(b)
    return filtered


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


def main_keyboard() -> dict:
    pause_label = "▶️ Продолжить" if is_paused else "⏸ Пауза"
    return {
        "keyboard": [
            [{"text": "🔑 Подключить аккаунт"}, {"text": "📊 Отчёт сейчас"}],
            [{"text": "ℹ️ Статус"}, {"text": pause_label}],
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
        return
    url = f"https://api.telegram.org/bot{NOTIFY_BOT_TOKEN}/sendDocument"
    content_type = "text/csv" if path.lower().endswith(".csv") else "text/plain"
    try:
        with open(path, "rb") as f:
            data = f.read()
        form = aiohttp.FormData()
        form.add_field("chat_id", str(ADMIN_CHAT_ID))
        if caption:
            form.add_field("caption", caption[:1000])
        form.add_field(
            "document",
            data,
            filename=os.path.basename(path),
            content_type=content_type,
        )
        async with aiohttp.ClientSession() as session:
            await session.post(url, data=form)
    except Exception:
        pass


async def wait_until_dt(target_dt: datetime.datetime):
    while True:
        diff = (target_dt - datetime.datetime.now(TZ)).total_seconds()
        if diff <= 0:
            return
        await asyncio.sleep(min(diff - 0.1, 20) if diff > 0.5 else diff)


class PlatformTracker:
    def __init__(self, day_str: str):
        os.makedirs(LOGS_DIR, exist_ok=True)
        self.day_str = day_str
        self.csv_path = os.path.join(LOGS_DIR, f"events_{day_str}.csv")
        self.txt_path = os.path.join(LOGS_DIR, f"log_{day_str}.txt")

        self.stats: dict[str, dict] = {}
        self.window_polls: dict[str, int] = {}
        self.window_lags: dict[str, int] = {}
        self.flood_count = 0
        self.total_polls = 0
        self.total_lags = 0

        if not os.path.exists(self.csv_path):
            with open(self.csv_path, "w", encoding="utf-8-sig", newline="") as f:
                writer = csv.writer(f, delimiter=";")
                writer.writerow(["timestamp", "window", "event", "platform", "duration_sec", "note"])

    def _append_csv(
        self,
        ts: datetime.datetime,
        window: str,
        event: str,
        platform: str,
        dur: float | None = None,
        note: str = "",
    ):
        with open(self.csv_path, "a", encoding="utf-8-sig", newline="") as f:
            writer = csv.writer(f, delimiter=";")
            writer.writerow([
                ts.strftime("%Y-%m-%d %H:%M:%S"),
                window,
                event,
                platform,
                "" if dur is None else f"{dur:.1f}",
                note,
            ])

    def _append_txt(self, line: str):
        with open(self.txt_path, "a", encoding="utf-8") as f:
            f.write(line + "\n")

    def log_note(self, window: str, text: str):
        ts = datetime.datetime.now(TZ)
        line = f"[{ts.strftime('%H:%M:%S')}] [{window}] {text}"
        print(line, flush=True)
        self._append_txt(line)
        self._append_csv(ts, window, "INFO", "", None, text)

    def record_lag(self, window: str, note: str = "нет валидного ответа"):
        self.total_lags += 1
        self.window_lags[window] = self.window_lags.get(window, 0) + 1
        ts = datetime.datetime.now(TZ)
        line = f"[{ts.strftime('%H:%M:%S')}] [{window}] LAG: {note}"
        print(line, flush=True)
        self._append_txt(line)

    def record_snapshot(self, ts: datetime.datetime, window: str, visible_list: list[str]):
        self.total_polls += 1
        self.window_polls[window] = self.window_polls.get(window, 0) + 1
        visible_set = set(visible_list)

        appeared: list[str] = []
        disappeared: list[tuple[str, float]] = []
        new_ever: list[str] = []

        for name in visible_list:
            entry = self.stats.get(name)
            if entry is None:
                entry = {
                    "first_seen": ts,
                    "last_seen": ts,
                    "appearances": 0,
                    "intervals": [],
                    "current_start": None,
                    "current_window": window,
                }
                self.stats[name] = entry
                new_ever.append(name)

            entry["last_seen"] = ts
            if entry["current_start"] is None:
                entry["current_start"] = ts
                entry["current_window"] = window
                entry["appearances"] += 1
                appeared.append(name)
                ev = "NEW_APPEARED" if name in new_ever else "APPEARED"
                self._append_csv(ts, window, ev, name)
                line = f"[{ts.strftime('%H:%M:%S')}] [{window}] + {ev}: {name}"
                print(line, flush=True)
                self._append_txt(line)

        for name, entry in self.stats.items():
            if entry["current_start"] is not None and name not in visible_set:
                start_dt = entry["current_start"]
                dur = (ts - start_dt).total_seconds()
                entry["intervals"].append((start_dt, ts, False, entry["current_window"]))
                entry["current_start"] = None
                disappeared.append((name, dur))
                self._append_csv(ts, window, "DISAPPEARED", name, dur)
                line = f"[{ts.strftime('%H:%M:%S')}] [{window}] - ПРОПАЛО ({format_duration(dur)}): {name}"
                print(line, flush=True)
                self._append_txt(line)

        return appeared, disappeared, new_ever

    def close_open(self, ts: datetime.datetime, window: str):
        for name, entry in self.stats.items():
            if entry["current_start"] is not None:
                start_dt = entry["current_start"]
                end_dt = ts if (ts - entry["last_seen"]).total_seconds() <= 35 else entry["last_seen"]
                dur = (end_dt - start_dt).total_seconds()
                entry["intervals"].append((start_dt, end_dt, True, entry["current_window"]))
                entry["current_start"] = None
                self._append_csv(end_dt, window, "WINDOW_END_OPEN", name, dur, "висело до конца окна")
                line = f"[{end_dt.strftime('%H:%M:%S')}] [{window}] = ВИСЕЛО ДО КОНЦА ({format_duration(dur)}): {name}"
                print(line, flush=True)
                self._append_txt(line)

    def build_summary(self, title: str) -> str:
        lines = [
            title,
            f"Дата: {self.day_str} | Пояс: {TZ.key} (Пермь = МСК+2)",
            f"Успешных снимков: {self.total_polls} | Сбоев/лагов: {self.total_lags} | FloodWait: {self.flood_count}",
            "",
        ]
        if not self.stats:
            lines.append("Пока ни одной платформы не зафиксировано.")
            return "\n".join(lines)

        now = datetime.datetime.now(TZ)
        items = sorted(self.stats.items(), key=lambda kv: kv[1]["first_seen"])
        for name, entry in items:
            intervals = list(entry["intervals"])
            if entry["current_start"] is not None:
                intervals.append((entry["current_start"], now, True, entry["current_window"]))

            total_sec = sum((end - start).total_seconds() for start, end, _, _ in intervals)
            first_str = entry["first_seen"].strftime("%H:%M:%S")
            last_str = entry["last_seen"].strftime("%H:%M:%S")

            lines.append(f"• {name}")
            lines.append(
                f"  Первое: {first_str} | Последнее: {last_str} | "
                f"Появлений: {entry['appearances']} | Суммарно: ~{format_duration(total_sec)}"
            )
            shown = intervals[:6]
            iv_parts = []
            for start, end, still_open, _ in shown:
                dur_s = format_duration((end - start).total_seconds())
                mark = " (висело на конец)" if still_open else ""
                iv_parts.append(f"{start.strftime('%H:%M:%S')}–{end.strftime('%H:%M:%S')} [{dur_s}{mark}]")
            if len(intervals) > 6:
                iv_parts.append(f"... ещё {len(intervals) - 6} интерв. (см. CSV)")
            lines.append("  Интервалы: " + "; ".join(iv_parts))
            lines.append("")

        if self.window_polls:
            lines.append("По окнам (снимки / лаги):")
            for w_name, cnt in self.window_polls.items():
                lags = self.window_lags.get(w_name, 0)
                lines.append(f"  {w_name}: {cnt} / {lags}")

        return "\n".join(lines).strip()


class MonitorWorker:
    def __init__(self):
        os.makedirs(SESSIONS_DIR, exist_ok=True)
        self.client: TelegramClient | None = None
        self.bot_entity_id: int | None = None
        self.authorized = False
        self.inbox: asyncio.Queue = asyncio.Queue()
        self.last_msg = None
        self.city_used: str | None = None
        self.current_status = "ожидает аккаунт"
        self.flood_until = 0.0
        self.consecutive_fails = 0
        self.tracker = PlatformTracker(datetime.datetime.now(TZ).strftime("%Y-%m-%d"))
        self._handler_registered = False

    async def init_from_existing_session(self):
        session_file = SESSION_PATH + ".session"
        if not os.path.exists(session_file):
            return
        client = TelegramClient(SESSION_PATH, API_ID, API_HASH)
        await client.connect()
        if await client.is_user_authorized():
            await self.attach_client(client)
        else:
            await client.disconnect()

    async def attach_client(self, client: TelegramClient):
        self.client = client
        peer = normalize_target(TARGET_BOT)
        entity = await self.client.get_entity(peer)
        self.bot_entity_id = entity.id
        me = await self.client.get_me()

        if not self._handler_registered:
            @self.client.on(events.NewMessage(from_users=self.bot_entity_id))
            async def on_bot_msg(event):
                await self.inbox.put(event.message)
            self._handler_registered = True

        self.authorized = True
        name = f"{me.first_name or ''} (@{me.username})".strip() if me.username else (me.first_name or "Аккаунт")
        self.current_status = f"готов ({name})"
        await notify_admin(
            f"✅ Аккаунт подключён для мониторинга: {name}\n"
            f"Целевой бот: {TARGET_BOT} (id={self.bot_entity_id})",
            reply_markup=main_keyboard(),
        )

    def _drain_inbox(self):
        while not self.inbox.empty():
            try:
                self.inbox.get_nowait()
            except asyncio.QueueEmpty:
                break

    async def send_and_wait(
        self,
        text: str,
        expected_markers: tuple[str, ...],
        timeout: float = 8.0,
        window_name: str = "init",
    ):
        if not self.client or not self.bot_entity_id:
            return None

        self._drain_inbox()
        try:
            await self.client.send_message(self.bot_entity_id, text)
        except FloodWaitError as e:
            wait_sec = int(e.seconds) + 2
            self.tracker.flood_count += 1
            self.flood_until = time.monotonic() + wait_sec
            msg = f"FloodWait {wait_sec} сек. на '{text}'"
            self.tracker.log_note(window_name, msg)
            await notify_admin(f"⏳ {msg}")
            await asyncio.sleep(wait_sec)
            return None
        except Exception as e:
            self.tracker.record_lag(window_name, f"ошибка отправки '{text}': {e}")
            return None

        deadline = time.monotonic() + timeout
        last_other = None
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if last_other:
                    snippet = (last_other.raw_text or "").replace("\n", " ")[:120]
                    self.tracker.record_lag(window_name, f"нестандартный ответ: {snippet}")
                return None
            try:
                msg = await asyncio.wait_for(self.inbox.get(), timeout=remaining)
            except asyncio.TimeoutError:
                if last_other:
                    snippet = (last_other.raw_text or "").replace("\n", " ")[:120]
                    self.tracker.record_lag(window_name, f"нестандартный ответ: {snippet}")
                return None

            low = (msg.raw_text or "").lower()
            if any(m in low for m in expected_markers):
                self.last_msg = msg
                return msg
            last_other = msg

    async def warm_up(self, window_name: str = "08:58-warmup"):
        self.city_used = random.choice(CITIES)
        self.current_status = f"прогрев ({self.city_used})"

        msg = await self.send_and_wait(
            "/start",
            ("добро пожаловать", "приступить", "меню"),
            timeout=10.0,
            window_name=window_name,
        )
        await asyncio.sleep(random.uniform(0.6, 1.2))

        start_btn = find_button_text(msg or self.last_msg, "приступить к заданию", "Приступить к заданию")
        msg = await self.send_and_wait(
            start_btn,
            ("доступные платформы", "выбери платформу", "город"),
            timeout=10.0,
            window_name=window_name,
        )

        if is_city_prompt(msg) or (msg is None):
            await asyncio.sleep(random.uniform(0.6, 1.1))
            msg = await self.send_and_wait(
                self.city_used,
                ("доступные платформы", "выбери платформу"),
                timeout=10.0,
                window_name=window_name,
            )

        if is_platforms_msg(msg):
            self.consecutive_fails = 0
            btns = filter_platform_buttons(extract_buttons(msg))
            self.tracker.log_note(window_name, f"Прогрев ОК. Город: {self.city_used}. Кнопок сейчас: {len(btns)}")
            await notify_admin(f"🔥 Прогрев выполнен. Город: {self.city_used}. Видимых кнопок сейчас: {len(btns)}")
        else:
            self.tracker.log_note(window_name, f"Прогрев без списка платформ (город: {self.city_used})")
            await notify_admin("⚠️ Прогрев прошёл, но список платформ пока не пришёл (продолжу в окне).")

    async def poll_platforms(self, window_name: str) -> list[str] | None:
        if self.consecutive_fails >= 3:
            await self.send_and_wait(
                "/start",
                ("добро пожаловать", "приступить", "меню"),
                timeout=8.0,
                window_name=window_name,
            )
            await asyncio.sleep(0.7)
            self.consecutive_fails = 0

        back_btn = find_button_text(self.last_msg, "назад в меню", "Назад в меню")
        menu_msg = await self.send_and_wait(
            back_btn,
            ("возвращаем", "главное меню", "приступить", "используйте кнопки"),
            timeout=8.0,
            window_name=window_name,
        )
        await asyncio.sleep(random.uniform(0.4, 0.8))

        start_btn = find_button_text(menu_msg or self.last_msg, "приступить к заданию", "Приступить к заданию")
        msg = await self.send_and_wait(
            start_btn,
            ("доступные платформы", "выбери платформу", "город"),
            timeout=8.0,
            window_name=window_name,
        )

        if is_city_prompt(msg):
            city = self.city_used or random.choice(CITIES)
            self.city_used = city
            self.tracker.log_note(window_name, f"Бот повторно запросил город — отправляю {city}")
            await asyncio.sleep(0.5)
            msg = await self.send_and_wait(
                city,
                ("доступные платформы", "выбери платформу"),
                timeout=8.0,
                window_name=window_name,
            )

        if is_platforms_msg(msg):
            self.consecutive_fails = 0
            return filter_platform_buttons(extract_buttons(msg))

        self.consecutive_fails += 1
        self.tracker.record_lag(window_name, "ответ не похож на список платформ")
        return None

    async def send_report(self, title: str, attach_files: bool = True):
        summary = self.tracker.build_summary(title)
        await notify_admin(summary, reply_markup=main_keyboard())
        if attach_files:
            await send_file(self.tracker.csv_path, "Таблица событий (CSV)")
            await send_file(self.tracker.txt_path, "Подробный лог (TXT)")

    async def run_window(self, start_dt: datetime.datetime, end_dt: datetime.datetime, is_first_window: bool):
        w_name = f"{start_dt.strftime('%H:%M')}-{end_dt.strftime('%H:%M')}"
        self.current_status = f"мониторинг {w_name}"
        self.tracker.log_note(w_name, "Старт окна")
        await notify_admin(f"👀 Старт окна мониторинга {w_name} (Пермь)")

        logged_10_peak = False
        while datetime.datetime.now(TZ) < end_dt:
            if is_paused or time.monotonic() < self.flood_until:
                await asyncio.sleep(1.0)
                continue

            ts = datetime.datetime.now(TZ)
            now_hms = (ts.hour, ts.minute, ts.second)
            is_return_peak = is_first_window and (RETURN_PEAK_START <= now_hms <= RETURN_PEAK_END)

            if is_return_peak and not logged_10_peak:
                logged_10_peak = True
                self.tracker.log_note(w_name, "Ускоренный режим проверки возвратов (09:59:30–10:05:00)")
                await notify_admin("⚡ Ускоряю проверку до 4–6 сек. для ловли возвратов около 10:00 (Пермь).")

            buttons = await self.poll_platforms(w_name)
            if buttons is not None:
                appeared, _, new_ever = self.tracker.record_snapshot(ts, w_name, buttons)
                for p in appeared:
                    low = p.lower()
                    if any(k in low for k in ALERT_KEYWORDS):
                        await notify_admin(f"🚨 [{ts.strftime('%H:%M:%S')}] ПОЯВИЛСЯ ПРИОРИТЕТ: {p}")
                    elif is_return_peak:
                        await notify_admin(f"🔁 [{ts.strftime('%H:%M:%S')}] ВОЗВРАТ В 10:00: {p}")
                    elif p in new_ever:
                        await notify_admin(f"🆕 [{ts.strftime('%H:%M:%S')}] Впервые сегодня: {p}")

            now_after = datetime.datetime.now(TZ)
            elapsed_min = (now_after - start_dt).total_seconds() / 60.0
            hms_after = (now_after.hour, now_after.minute, now_after.second)

            if is_first_window:
                in_10_peak = RETURN_PEAK_START <= hms_after <= RETURN_PEAK_END
                if elapsed_min < 3.0 or in_10_peak:
                    delay = random.uniform(4.0, 6.0)
                else:
                    delay = random.uniform(10.0, 15.0)
            else:
                delay = random.uniform(4.5, 7.0) if elapsed_min < 2.0 else random.uniform(8.0, 12.0)

            await asyncio.sleep(delay)

        self.tracker.close_open(datetime.datetime.now(TZ), w_name)
        self.tracker.log_note(w_name, "Конец окна")

    async def scheduler_loop(self):
        while not self.authorized:
            await asyncio.sleep(2.0)

        now = datetime.datetime.now(TZ)
        today = now.date()

        last_end = datetime.datetime.combine(
            today, datetime.time(WINDOWS[-1][2], WINDOWS[-1][3], 0), tzinfo=TZ
        )
        if now >= last_end:
            today += datetime.timedelta(days=1)
            self.tracker = PlatformTracker(today.strftime("%Y-%m-%d"))

        await notify_admin(
            f"📅 Расписание мониторинга готово на {today.strftime('%d.%m.%Y')} ({TZ.key}, Пермь).\n"
            f"Прогрев в 08:58 (06:58 МСК).\n"
            f"Окна: 09:00–10:20 (ускорение на 09:59:30–10:05:00), 11:00–11:10 ... 15:00–15:10.",
            reply_markup=main_keyboard(),
        )

        warmed_today = False
        for idx, (sh, sm, eh, em) in enumerate(WINDOWS):
            start_dt = datetime.datetime.combine(today, datetime.time(sh, sm, 0), tzinfo=TZ)
            end_dt = datetime.datetime.combine(today, datetime.time(eh, em, 0), tzinfo=TZ)

            if datetime.datetime.now(TZ) >= end_dt:
                continue

            if idx == 0:
                prep_dt = start_dt - datetime.timedelta(minutes=WARMUP_BEFORE_MIN)
                if datetime.datetime.now(TZ) < prep_dt:
                    self.current_status = f"жду прогрев {prep_dt.strftime('%d.%m %H:%M')}"
                    await wait_until_dt(prep_dt)
                if not is_paused:
                    await self.warm_up("08:58-warmup")
                    warmed_today = True

            if datetime.datetime.now(TZ) < start_dt:
                self.current_status = f"жду окно {start_dt.strftime('%d.%m %H:%M')}"
                await wait_until_dt(start_dt)

            if not warmed_today and not is_paused:
                await self.warm_up("late-warmup")
                warmed_today = True

            await self.run_window(start_dt, end_dt, is_first_window=(idx == 0))

            if idx == 0:
                await self.send_report("📊 Промежуточная сводка после 09:00–10:20 (Пермь)", attach_files=True)

        self.current_status = "мониторинг завершён"
        await self.send_report("🏁 Итоговая статистика за весь день (до 15:10 Пермь)", attach_files=True)


async def handle_admin_message(worker: MonitorWorker, text: str):
    global is_paused, login_flow
    text = text.strip()

    if text.lower() in ("/cancel", "отмена") and login_flow:
        if login_flow.get("client"):
            try:
                await login_flow["client"].disconnect()
            except Exception:
                pass
        login_flow = None
        await notify_admin("Вход отменён.", reply_markup=main_keyboard())
        return

    if login_flow:
        step = login_flow["step"]
        if step == "phone":
            phone = "".join(ch for ch in text if ch.isdigit() or ch == "+")
            if not phone.startswith("+"):
                phone = "+" + phone
            client = TelegramClient(SESSION_PATH, API_ID, API_HASH)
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
                "phone_code_hash": sent.phone_code_hash,
                "client": client,
            })
            await notify_admin(f"📩 Код отправлен на {phone}. Пришли код (или напиши «отмена»):")
            return

        if step == "code":
            client: TelegramClient = login_flow["client"]
            try:
                await client.sign_in(
                    phone=login_flow["phone"],
                    code=text.replace(" ", ""),
                    phone_code_hash=login_flow["phone_code_hash"],
                )
            except SessionPasswordNeededError:
                login_flow["step"] = "2fa"
                await notify_admin("🔐 Включена 2FA. Пришли облачный пароль:")
                return
            except Exception as e:
                await client.disconnect()
                login_flow = None
                await notify_admin(f"❌ Ошибка кода: {e}", reply_markup=main_keyboard())
                return

            login_flow = None
            await worker.attach_client(client)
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

            login_flow = None
            await worker.attach_client(client)
            return

    if text in ("🔑 Подключить аккаунт", "/login"):
        if worker.authorized:
            await notify_admin("Аккаунт уже подключён и готов к работе.", reply_markup=main_keyboard())
            return
        login_flow = {"step": "phone"}
        await notify_admin("Введи номер расходного аккаунта в формате +79991234567 (или «отмена»):")
        return

    if text in ("📊 Отчёт сейчас", "/report"):
        await worker.send_report("📊 Текущая сводка по мониторингу", attach_files=True)
        return

    if text in ("ℹ️ Статус", "/status"):
        await notify_admin(
            f"Статус: {worker.current_status}\n"
            f"Пауза: {'да' if is_paused else 'нет'}\n"
            f"Снимков: {worker.tracker.total_polls} | Лагов: {worker.tracker.total_lags} | FloodWait: {worker.tracker.flood_count}\n"
            f"Пояс: {TZ.key} | Сейчас (Пермь): {datetime.datetime.now(TZ).strftime('%d.%m %H:%M:%S')}",
            reply_markup=main_keyboard(),
        )
        return

    if text in ("⏸ Пауза", "▶️ Продолжить"):
        is_paused = not is_paused
        await notify_admin(
            "⏸ Мониторинг на паузе." if is_paused else "▶️ Мониторинг продолжен.",
            reply_markup=main_keyboard(),
        )
        return

    await notify_admin("Выбери действие на клавиатуре:", reply_markup=main_keyboard())


async def poll_admin_bot(worker: MonitorWorker):
    offset = 0
    url = f"https://api.telegram.org/bot{NOTIFY_BOT_TOKEN}/getUpdates"
    await notify_admin(
        "Тестовый монитор SeoJob запущен (пояс: Пермь, UTC+5).\n"
        "Если аккаунт ещё не подключён — нажми «🔑 Подключить аккаунт».",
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
                                await handle_admin_message(worker, txt)
            except Exception:
                await asyncio.sleep(3)


async def main():
    worker = MonitorWorker()
    await worker.init_from_existing_session()
    await asyncio.gather(
        poll_admin_bot(worker),
        worker.scheduler_loop(),
    )


if __name__ == "__main__":
    asyncio.run(main())
