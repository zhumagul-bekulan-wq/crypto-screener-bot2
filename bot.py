import asyncio
import json
import os
import time
import threading
import re
from collections import deque
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Deque, Dict, Tuple, List, Set

import requests
import websockets


# ===================== НАСТРОЙКИ =====================

TELEGRAM_TOKEN = os.getenv("TELEGRAM_TOKEN", "9270936320:AAHajjUZegNyIEBENEfDRdjG6sTHTcQsEB0").strip()
CHAT_ID = os.getenv("CHAT_ID", "457648607").strip()

MIN_24H_VOLUME_USDT = float(os.getenv("MIN_24H_VOLUME_USDT", "10000000"))

PRICE_1M_PERCENT = float(os.getenv("PRICE_1M_PERCENT", "5"))
PRICE_5M_PERCENT = float(os.getenv("PRICE_5M_PERCENT", "10"))

VOLUME_MULTIPLIER = float(os.getenv("VOLUME_MULTIPLIER", "5"))
LOOKBACK_5M_CANDLES = int(os.getenv("LOOKBACK_5M_CANDLES", "12"))

UNIVERSE_REFRESH_SEC = int(os.getenv("UNIVERSE_REFRESH_SEC", "300"))

SYMBOLS_PER_WS = int(os.getenv("SYMBOLS_PER_WS", "50"))

BOOTSTRAP_CONCURRENCY = int(os.getenv("BOOTSTRAP_CONCURRENCY", "8"))

BASE_URL = "https://fapi.binance.com"
WS_BASE = "wss://fstream.binance.com/stream?streams="

BOT = None

# Регулярка: только латиница, цифры и подчёркивание
LATIN_SYMBOL_RE = re.compile(r'^[A-Z0-9_]+USDT$')


# ===================== ВСПОМОГАТЕЛЬНЫЕ ФУНКЦИИ =====================

def fmt_usd(value: float) -> str:
    if value >= 1_000_000_000:
        return f"${value / 1_000_000_000:.2f}B"
    if value >= 1_000_000:
        return f"${value / 1_000_000:.2f}M"
    if value >= 1_000:
        return f"${value / 1_000:.1f}K"
    return f"${value:,.0f}"


def fmt_price(value: float) -> str:
    return f"{value:.12g}"


def chunks(items: List[str], size: int):
    for i in range(0, len(items), size):
        yield items[i:i + size]


class BinanceAPIError(Exception):
    """Кастомная ошибка для Binance API"""
    def __init__(self, status_code: int, message: str):
        self.status_code = status_code
        self.message = message
        super().__init__(f"HTTP {status_code}: {message}")


def http_get_json(path: str, params=None, retries: int = 4):
    url = BASE_URL + path
    last_error = None

    for attempt in range(retries):
        try:
            response = requests.get(url, params=params, timeout=15)

            if response.status_code in (418, 429):
                wait_time = int(response.headers.get("Retry-After", "2"))
                time.sleep(min(wait_time, 30))
                continue

            if response.status_code == 451:
                raise BinanceAPIError(451, f"Geographic restriction: {url}")

            response.raise_for_status()
            return response.json()

        except BinanceAPIError:
            raise
        except Exception as e:
            last_error = e
            time.sleep(1 + attempt * 2)

    if last_error is None:
        raise BinanceAPIError(0, f"Unknown error after {retries} retries: {url}")
    raise last_error


def fetch_universe_sync():
    info = http_get_json("/fapi/v1/exchangeInfo")
    tickers = http_get_json("/fapi/v1/ticker/24hr")

    valid_symbols = set()

    for item in info.get("symbols", []):
        symbol = item.get("symbol", "")
        if (
            item.get("quoteAsset") == "USDT"
            and item.get("status") == "TRADING"
            and item.get("contractType") == "PERPETUAL"
            and LATIN_SYMBOL_RE.match(symbol)
        ):
            valid_symbols.add(symbol)

    volumes = {}

    for ticker in tickers:
        symbol = ticker.get("symbol", "")
        if symbol not in valid_symbols:
            continue

        quote_volume = float(ticker.get("quoteVolume", 0))

        if quote_volume >= MIN_24H_VOLUME_USDT:
            volumes[symbol] = quote_volume

    symbols = sorted(volumes.keys(), key=lambda s: volumes[s], reverse=True)
    return symbols, volumes


def fetch_5m_history_sync(symbol: str):
    limit = LOOKBACK_5M_CANDLES + 2

    try:
        klines = http_get_json(
            "/fapi/v1/klines",
            params={
                "symbol": symbol,
                "interval": "5m",
                "limit": limit
            }
        )
    except BinanceAPIError as e:
        if e.status_code == 451:
            print(f"  [SKIP] {symbol}: гео-блокировка klines, пропускаем")
            return []
        raise

    now_ms = int(time.time() * 1000)
    closed = []

    for k in klines:
        close_time = int(k[6])
        if close_time < now_ms:
            open_time = int(k[0])
            quote_volume = float(k[7])
            closed.append((open_time, quote_volume))

    return closed[-LOOKBACK_5M_CANDLES:]


def send_telegram_sync(text: str):
    if not TELEGRAM_TOKEN or not CHAT_ID:
        print("⚠️ TELEGRAM_TOKEN или CHAT_ID не заданы!")
        return False

    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"

    payload = {
        "chat_id": CHAT_ID,
        "text": text,
        "parse_mode": "HTML",
        "disable_web_page_preview": True
    }

    for attempt in range(3):
        try:
            response = requests.post(url, data=payload, timeout=15)

            if response.status_code == 429:
                data = response.json()
                retry_after = data.get("parameters", {}).get("retry_after", 2)
                time.sleep(retry_after)
                continue

            if 200 <= response.status_code < 300:
                return True

            print("Telegram error:", response.status_code, response.text)

        except Exception as e:
            print("Telegram exception:", e)
            time.sleep(1 + attempt)

    return False


# ===================== СОСТОЯНИЕ МОНЕТ =====================

@dataclass
class SymbolState:
    history_5m: Deque[Tuple[int, float]] = field(
        default_factory=lambda: deque(maxlen=LOOKBACK_5M_CANDLES)
    )

    def avg_5m_volume(self):
        if len(self.history_5m) < LOOKBACK_5M_CANDLES:
            return None

        total = sum(v for _, v in self.history_5m)
        return total / len(self.history_5m)

    def add_closed_5m(self, open_time: int, quote_volume: float):
        data = [(t, v) for t, v in self.history_5m if t != open_time]
        data.append((open_time, quote_volume))
        data.sort(key=lambda x: x[0])

        self.history_5m.clear()
        self.history_5m.extend(data[-LOOKBACK_5M_CANDLES:])


@dataclass
class Stats:
    started_at: float = field(default_factory=time.time)
    active_symbols: int = 0
    ws_messages: int = 0
    alerts_sent: int = 0
    last_ws_msg: float = 0
    last_error: str = ""
    universe_last_refresh: float = 0


# ===================== HTTP SERVER =====================

class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        if BOT is None:
            data = {"status": "starting"}
        else:
            data = BOT.health()

        body = json.dumps(data, ensure_ascii=False, indent=2).encode("utf-8")

        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        return


def run_health_server():
    port = int(os.getenv("PORT", "7860"))
    server = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    print(f"Health server started on port {port}")
    server.serve_forever()


# ===================== ОСНОВНОЙ БОТ =====================

class ScreenerBot:
    def __init__(self):
        self.symbols: List[str] = []
        self.symbols_set: Set[str] = set()
        self.volumes_24h: Dict[str, float] = {}
        self.states: Dict[str, SymbolState] = {}

        self.alert_seen: Dict[str, float] = {}
        self.telegram_queue = asyncio.Queue(maxsize=1000)

        self.stats = Stats()

    def health(self):
        now = time.time()

        return {
            "status": "running",
            "active_symbols": self.stats.active_symbols,
            "ws_messages": self.stats.ws_messages,
            "alerts_sent": self.stats.alerts_sent,
            "last_ws_message_ago_sec": None if not self.stats.last_ws_msg else round(now - self.stats.last_ws_msg, 2),
            "uptime_sec": round(now - self.stats.started_at, 2),
            "universe_last_refresh_ago_sec": None if not self.stats.universe_last_refresh else round(now - self.stats.universe_last_refresh, 2),
            "last_error": self.stats.last_error,
            "settings": {
                "min_24h_volume_usdt": MIN_24H_VOLUME_USDT,
                "price_1m_percent": PRICE_1M_PERCENT,
                "price_5m_percent": PRICE_5M_PERCENT,
                "volume_multiplier": VOLUME_MULTIPLIER,
                "lookback_5m_candles": LOOKBACK_5M_CANDLES
            }
        }

    def get_state(self, symbol: str) -> SymbolState:
        if symbol not in self.states:
            self.states[symbol] = SymbolState()
        return self.states[symbol]

    def mark_alert(self, key: str) -> bool:
        if key in self.alert_seen:
            return False

        self.alert_seen[key] = time.time()
        return True

    async def enqueue_alert(self, text: str):
        try:
            self.telegram_queue.put_nowait(text)
        except asyncio.QueueFull:
            print("Telegram queue is full. Alert dropped.")

    async def telegram_worker(self):
        while True:
            text = await self.telegram_queue.get()

            try:
                ok = await asyncio.to_thread(send_telegram_sync, text)
                if ok:
                    self.stats.alerts_sent += 1
            finally:
                self.telegram_queue.task_done()

            await asyncio.sleep(0.35)

    async def prune_alerts_loop(self):
        while True:
            now = time.time()
            cutoff = now - 7200

            old_keys = [k for k, t in self.alert_seen.items() if t < cutoff]
            for k in old_keys:
                del self.alert_seen[k]

            await asyncio.sleep(60)

    async def refresh_universe(self):
        old_set = set(self.symbols)

        symbols, volumes = await asyncio.to_thread(fetch_universe_sync)

        self.symbols = symbols
        self.symbols_set = set(symbols)
        self.volumes_24h = volumes

        self.stats.active_symbols = len(symbols)
        self.stats.universe_last_refresh = time.time()

        removed = old_set - self.symbols_set
        for symbol in removed:
            self.states.pop(symbol, None)

        changed = old_set != self.symbols_set

        print(f"Universe updated: {len(symbols)} symbols with 24h volume >= {fmt_usd(MIN_24H_VOLUME_USDT)}")

        return changed

    async def bootstrap_symbols(self, symbols: List[str]):
        sem = asyncio.Semaphore(BOOTSTRAP_CONCURRENCY)

        async def load_one(symbol: str):
            async with sem:
                try:
                    history = await asyncio.to_thread(fetch_5m_history_sync, symbol)
                    state = self.get_state(symbol)
                    state.history_5m.clear()
                    state.history_5m.extend(history)
                except Exception as e:
                    print(f"Bootstrap error {symbol}: {e}")

        await asyncio.gather(*(load_one(s) for s in symbols))

    def format_price_alert(
        self,
        symbol: str,
        interval: str,
        open_price: float,
        current_price: float,
        percent: float,
        is_closed: bool,
        close_time_ms: int
    ):
        direction = "РОСТ" if percent > 0 else "ПАДЕНИЕ"
        emoji = "🟢" if percent > 0 else "🔴"

        title = "1M IMPULSE" if interval == "1m" else "5M IMPULSE"
        threshold = PRICE_1M_PERCENT if interval == "1m" else PRICE_5M_PERCENT

        if is_closed:
            status_text = "свеча закрылась"
        else:
            seconds_left = max(0, int(close_time_ms / 1000 - time.time()))
            status_text = f"LIVE, свеча еще не закрылась, до закрытия ~{seconds_left} сек"

        link = f"https://www.binance.com/en/futures/{symbol}"

        return (
            f"{emoji} <b>{title}: {percent:+.2f}%</b>\n\n"
            f"Монета: <code>{symbol}</code>\n"
            f"Рынок: <b>Binance Futures USDT-M</b>\n"
            f"Таймфрейм: <b>{interval}</b>\n"
            f"Порог: <b>{threshold}%+</b>\n"
            f"Направление: <b>{direction}</b>\n"
            f"Статус: <b>{status_text}</b>\n\n"
            f"Open: <code>{fmt_price(open_price)}</code>\n"
            f"Текущая цена: <code>{fmt_price(current_price)}</code>\n"
            f"24h объем: <code>{fmt_usd(self.volumes_24h.get(symbol, 0))}</code>\n\n"
            f'<a href="{link}">Открыть на Binance</a>'
        )

    def format_volume_alert(
        self,
        symbol: str,
        current_volume: float,
        avg_volume: float,
        multiplier: float,
        open_price: float,
        current_price: float,
        percent: float,
        is_closed: bool
    ):
        direction = "РОСТ" if percent > 0 else "ПАДЕНИЕ" if percent < 0 else "БЕЗ ИЗМЕНЕНИЙ"
        emoji = "🟢" if percent > 0 else "🔴" if percent < 0 else "⚪"

        if multiplier >= 20:
            level = "ЭКСТРЕМАЛЬНАЯ"
        elif multiplier >= 10:
            level = "СИЛЬНАЯ"
        else:
            level = "x5+"

        status_text = "свеча закрылась" if is_closed else "LIVE, свеча еще не закрылась"
        link = f"https://www.binance.com/en/futures/{symbol}"

        return (
            f"🐋 <b>АНОМАЛИЯ ОБЪЕМА x{multiplier:.1f}</b>\n\n"
            f"Монета: <code>{symbol}</code>\n"
            f"Рынок: <b>Binance Futures USDT-M</b>\n"
            f"Уровень: <b>{level}</b>\n"
            f"Статус: <b>{status_text}</b>\n\n"
            f"Текущий 5m объем: <b>{fmt_usd(current_volume)}</b>\n"
            f"Средний 5m объем за 1 час: <b>{fmt_usd(avg_volume)}</b>\n"
            f"Множитель: <b>x{multiplier:.1f}</b>\n\n"
            f"{emoji} Движение цены: <b>{percent:+.2f}%</b> — {direction}\n"
            f"Open 5m: <code>{fmt_price(open_price)}</code>\n"
            f"Текущая цена: <code>{fmt_price(current_price)}</code>\n"
            f"24h объем: <code>{fmt_usd(self.volumes_24h.get(symbol, 0))}</code>\n\n"
            f'<a href="{link}">Открыть на Binance</a>'
        )

    async def handle_kline(self, k: dict):
        symbol = k.get("s")
        interval = k.get("i")

        if symbol not in self.symbols_set:
            return

        if interval not in ("1m", "5m"):
            return

        self.stats.ws_messages += 1
        self.stats.last_ws_msg = time.time()

        open_time = int(k["t"])
        close_time = int(k["T"])
        is_closed = bool(k["x"])

        open_price = float(k["o"])
        current_price = float(k["c"])
        quote_volume = float(k["q"])

        if open_price <= 0:
            return

        percent = ((current_price - open_price) / open_price) * 100

        if interval == "1m" and abs(percent) >= PRICE_1M_PERCENT:
            side = "up" if percent > 0 else "down"
            alert_key = f"price:{symbol}:{interval}:{open_time}:{side}"

            if self.mark_alert(alert_key):
                text = self.format_price_alert(
                    symbol=symbol,
                    interval=interval,
                    open_price=open_price,
                    current_price=current_price,
                    percent=percent,
                    is_closed=is_closed,
                    close_time_ms=close_time
                )
                await self.enqueue_alert(text)

        if interval == "5m" and abs(percent) >= PRICE_5M_PERCENT:
            side = "up" if percent > 0 else "down"
            alert_key = f"price:{symbol}:{interval}:{open_time}:{side}"

            if self.mark_alert(alert_key):
                text = self.format_price_alert(
                    symbol=symbol,
                    interval=interval,
                    open_price=open_price,
                    current_price=current_price,
                    percent=percent,
                    is_closed=is_closed,
                    close_time_ms=close_time
                )
                await self.enqueue_alert(text)

        if interval == "5m":
            state = self.get_state(symbol)
            avg_volume = state.avg_5m_volume()

            if avg_volume and avg_volume > 0:
                multiplier = quote_volume / avg_volume

                if multiplier >= VOLUME_MULTIPLIER:
                    alert_key = f"volume:{symbol}:{open_time}"

                    if self.mark_alert(alert_key):
                        text = self.format_volume_alert(
                            symbol=symbol,
                            current_volume=quote_volume,
                            avg_volume=avg_volume,
                            multiplier=multiplier,
                            open_price=open_price,
                            current_price=current_price,
                            percent=percent,
                            is_closed=is_closed
                        )
                        await self.enqueue_alert(text)

            if is_closed:
                state.add_closed_5m(open_time, quote_volume)

    async def ws_batch_loop(self, batch_id: int, symbols: List[str]):
        streams = []

        for symbol in symbols:
            s = symbol.lower()
            streams.append(f"{s}@kline_1m")
            streams.append(f"{s}@kline_5m")

        url = WS_BASE + "/".join(streams)

        backoff = 5

        while True:
            try:
                await self.bootstrap_symbols(symbols)

                print(f"[WS {batch_id}] Connecting {len(symbols)} symbols / {len(streams)} streams")

                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=10,
                    close_timeout=5,
                    max_queue=1000
                ) as ws:
                    print(f"[WS {batch_id}] Connected")
                    backoff = 5

                    async for raw in ws:
                        try:
                            message = json.loads(raw)
                            data = message.get("data", {})
                            k = data.get("k")

                            if k:
                                await self.handle_kline(k)

                        except Exception as e:
                            self.stats.last_error = str(e)
                            print(f"[WS {batch_id}] Message error:", e)

            except asyncio.CancelledError:
                raise

            except Exception as e:
                self.stats.last_error = str(e)
                print(f"[WS {batch_id}] Connection error:", e)
                print(f"[WS {batch_id}] Reconnect in {backoff} sec")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    def start_ws_tasks(self):
        tasks = []

        for batch_id, batch in enumerate(chunks(self.symbols, SYMBOLS_PER_WS), start=1):
            task = asyncio.create_task(self.ws_batch_loop(batch_id, batch))
            tasks.append(task)

        print(f"Started {len(tasks)} WebSocket connections")
        return tasks

    async def run(self):
        if not TELEGRAM_TOKEN:
            raise RuntimeError("⚠️ TELEGRAM_TOKEN не задан!")

        if not CHAT_ID:
            raise RuntimeError("⚠️ CHAT_ID не задан!")

        print("Starting Binance Futures Screener...")
        print(f"24h volume filter: >= {fmt_usd(MIN_24H_VOLUME_USDT)}")
        print(f"1m price impulse: >= {PRICE_1M_PERCENT}%")
        print(f"5m price impulse: >= {PRICE_5M_PERCENT}%")
        print(f"5m volume anomaly: >= x{VOLUME_MULTIPLIER}")
        print(f"Volume average period: {LOOKBACK_5M_CANDLES} closed 5m candles")

        await self.refresh_universe()

        if not self.symbols:
            raise RuntimeError("No symbols found after volume filter.")

        telegram_task = asyncio.create_task(self.telegram_worker())
        prune_task = asyncio.create_task(self.prune_alerts_loop())

        ws_tasks = self.start_ws_tasks()

        while True:
            await asyncio.sleep(UNIVERSE_REFRESH_SEC)

            changed = await self.refresh_universe()

            if changed:
                print("Symbol list changed. Restarting WebSocket connections...")

                for task in ws_tasks:
                    task.cancel()

                await asyncio.gather(*ws_tasks, return_exceptions=True)

                ws_tasks = self.start_ws_tasks()


async def main():
    global BOT
    BOT = ScreenerBot()
    await BOT.run()


if __name__ == "__main__":
    health_thread = threading.Thread(target=run_health_server, daemon=True)
    health_thread.start()

    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Stopped by user.")
