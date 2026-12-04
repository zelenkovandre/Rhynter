"""
Hunter — поиск мемкоинов Solana, которые могут дать ×5+. Ничего не покупает, только карточки в твой Telegram-бот.

Как работает (всё бесплатно: DexScreener, GeckoTerminal, RugCheck, публичный узел Solana, Telegram):
  1) РЫНОК: собирает молодые монеты из 6 лент (новые профили/бусты/takeover DexScreener, новые и трендовые пулы
     GeckoTerminal) и следит за ними до суток. Раз в минуту — капа/объём пачкой по 30 монет.
  2) TELEGRAM: твои чаты (chats.txt, «папка: Имя») и каналы из tg_watch.txt (читаются без подписки).
  3) СИГНАЛ: монета прошла капу SIGNAL_MCAP (по умолчанию $200K) и не выше $2M → проверка держателей
     (без пулов и кривых), mint/freeze → баллы → карточка, если баллов хватает.
  4) КАРТОЧКА одна и сама обновляется: «🟢 Сильный 8/10», ✅/❌ по правилам, сейчас ×…, пик, раг.
  5) КАНАЛЫ: по каждому — сколько его монет выросли ×2 / ×5 от цены поста и сколько рагнулись (ниже $10K).
     🏆 топ — растёт большинство и почти нет рагов.
  6) СВОДКА чатов раз в час (ИИ Groq), знания.txt / уроки.txt, «Пропуски», догон после выключения.
Кнопки бота: Статистика · Каналы · Экспорт · Сводка · Знания · Пропуски · Фильтры. Прислать боту адрес — разбор монеты.

  python hunter.py            — работать
  python hunter.py check АДРЕС — разобрать монету в консоли (без Telegram)
  python hunter.py stats      — итоги в консоли
"""
from __future__ import annotations

import asyncio
import base64
import csv
import html
import io
import json
import os
import queue
import re
import sys
import threading
import time
from collections import Counter, deque
from datetime import datetime

import requests
from dotenv import load_dotenv

HERE = os.path.dirname(os.path.abspath(__file__))
os.chdir(HERE)
load_dotenv()                 # как в coin_watcher: .env, _env и settings.env (токены могут лежать в любом)
load_dotenv("_env")
load_dotenv("settings.env")


def env_f(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except ValueError:
        return float(default)


# ===================== НАСТРОЙКИ (любую можно переопределить в settings.env) =====================
API_ID = os.getenv("TG_API_ID")
API_HASH = os.getenv("TG_API_HASH")
SESSION = os.getenv("SESSION_NAME", "watcher_session")          # та же сессия, что у coin_watcher
BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN") or os.getenv("BOT_TOKEN")
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID") or os.getenv("CHAT_ID")
SOLANA_RPC = os.getenv("SOLANA_RPC", "https://api.mainnet-beta.solana.com")
HELIUS_KEY = (os.getenv("HELIUS_KEY") or "").strip()      # задание 20: есть ключ — Helius вместо публичного узла
if HELIUS_KEY:
    SOLANA_RPC = f"https://mainnet.helius-rpc.com/?api-key={HELIUS_KEY}"
RPC_NAME = "Helius" if ("helius" in SOLANA_RPC.lower()) else ("свой узел" if "mainnet-beta.solana.com" not in SOLANA_RPC
                                                                 else "публичный")
OWN_RPC = "mainnet-beta.solana.com" not in SOLANA_RPC     # свой узел (ключ Helius и т. п.) — лимиты выше сами

SIGNAL_MCAP = env_f("SIGNAL_MCAP", 200_000)       # сигнал, когда монета прошла эту капу…
SIGNAL_MCAP_MAX = env_f("SIGNAL_MCAP_MAX", 2_000_000)   # …и ещё не выше этой
MAX_AGE_H = env_f("MAX_AGE_H", 72)                # монеты старше 3 суток — не сигнал (кроме постов каналов)
CARD_HOT = env_f("CARD_HOT", 4)                   # баллов для «🔥 Смотреть» (со звуком): капа $300K–1M + быстрая
# «👀 Можно» (2–3 балла) на поздних монетах истории ×5 не дал ни разу (0 из 9) — по умолчанию выключено,
# приходят только 🔥 (~2 в день). Включить 👀 без звука: CARD_OK=2 в settings.env.
CARD_OK = env_f("CARD_OK", 4)
RUG_MCAP = env_f("RUG_MCAP", 10_000)              # раг: капа упала ниже $10K (для статистики, слежение идёт дальше)
END_MCAP = env_f("END_MCAP", env_f("DEAD_MCAP", 5_000))   # капа ниже $5K — слежение закончено…
DEAD_KEEP_X = env_f("DEAD_KEEP_X", 5)             # …кроме монет, давших настоящие ×5+ (за ними следим дальше)
END_LIQ = env_f("END_LIQ", 5_000)                 # ликвидность ниже $5K — пул слили: раг, слежение закончено всегда
FAKE_JUMP = env_f("FAKE_JUMP", 50)                # цена ×50 за одну проверку при падении ликвидности — слив, а не икс
LP_LOCK_MIN = env_f("LP_LOCK_MIN", 90)            # пул не сожжён/не заблокирован хотя бы на 90% — блок
LIQ_RATIO_MAX = env_f("LIQ_RATIO_MAX", 0.35)      # монете < 6 ч, а ликвидность > 35% капы — пул положил создатель
LIQ_RATIO_AGE_H = env_f("LIQ_RATIO_AGE_H", 6)
SMART_MIN_LIQ = env_f("SMART_MIN_LIQ", 15_000)    # умные кошельки учим только по ×5 с ликвидностью на пике от $15K
SCAM_DELETE = os.getenv("SCAM_DELETE", "0") == "1"
# --- задание 5: помощник трейдера ---
BLOCK_LIQ = env_f("BLOCK_LIQ", 5_000)              # блок только ниже $5K; меньше MIN_LIQ ($15K) — строка ❌
WATCH_MC_MIN = env_f("WATCH_MC_MIN", 70_000)       # список наблюдения: капа от $70K…
WATCH_MC_MAX = env_f("WATCH_MC_MAX", 2_000_000)    # …до $2M
SURVIVE_MIN = env_f("SURVIVE_MIN", 45)             # «выжившая»: 45+ мин с первого появления
SURVIVE_AGE_H = env_f("SURVIVE_AGE_H", 1)          # монеты младше часа карточками не присылаем
SURVIVE_PEAK = env_f("SURVIVE_PEAK", 0.6)          # упала больше чем на 40% от пика наблюдения — не слать
SURVIVE_GROW = env_f("SURVIVE_GROW", 0.2)          # держателей +20% с первого появления…
SURVIVE_HOLDERS = int(env_f("SURVIVE_HOLDERS", 500))  # …и не меньше 500
SURVIVE_SELL = env_f("SURVIVE_SELL", 0.3)          # продавцов за час ≥ 30% покупателей
SURVIVE_AVG = env_f("SURVIVE_AVG", 20)             # средняя сделка от $20
SURVIVE_LIQ = env_f("SURVIVE_LIQ", 10_000)         # ликвидность от $10K
MARKET_MAX_HOUR = int(env_f("MARKET_MAX_HOUR", 5)) # не больше 5 карточек «выжившей» в час
MAIN_MAX_AGE_H = env_f("MAIN_MAX_AGE_H", 2)        # пост главной группы старше 2 ч (догон) — без карточки
MAIN_WAIT_H = env_f("MAIN_WAIT_H", 24)             # пула ещё нет — ждём до суток
CHECK_GREEN = env_f("CHECK_GREEN", 0.75)           # 🟢 — 75%+ проверок ✅, 🟡 — 50%+, ниже — 🔴
CHECK_YELLOW = env_f("CHECK_YELLOW", 0.5)
SNAP_MINS = [int(x) for x in os.getenv("SNAP_MINS", "15,30,60,120").split(",") if x.strip().isdigit()]
# --- задание 6: идеи из открытых проектов ---
BAD_ON = os.getenv("BAD_WALLETS", "1") == "1"      # чёрный список: создатели и ранние покупатели умерших монет
BAD_WALLET_MIN = int(env_f("BAD_WALLET_MIN", 3))   # «плохой» — в 3+ умерших и ни одной выросшей (×3+)
BAD_GOOD_X = env_f("BAD_GOOD_X", 3)
VF_AVG = env_f("VF_AVG", 5)                        # объём накручен: сделка < $5 при 1000+ сделок…
VF_TRADES = env_f("VF_TRADES", 1000)
VF_SELL_RATIO = env_f("VF_SELL_RATIO", 0.3)        # …или продавцов меньше 30% от покупателей при объёме от $50K
HOLD_ON = os.getenv("HOLD_CHECK", "1") == "1"      # «держит уровень / ложный пробой» после нового максимума
HOLD_MIN = env_f("HOLD_MIN", 10)                   # минут после максимума
HOLD_KEEP = env_f("HOLD_KEEP", 0.85)               # держится не ниже 85% максимума
HOLD_FAIL = env_f("HOLD_FAIL", 0.30)               # упала больше чем на 30% — ложный пробой
THEME_ON = os.getenv("THEME", "1") == "1"          # лидер темы: строка ✅/❌ (задание 8: карточку не отменяет)
THEME_H = env_f("THEME_H", 24)
FALSE_BREAK_PAUSE_MIN = env_f("FALSE_BREAK_PAUSE_MIN", 30)   # после ложного пробоя — пауза, а не приговор
FAST_HOLDERS_X = env_f("FAST_HOLDERS_X", 2)        # «🚀 держатели быстро растут»: держателей ×2 от первого появления…
FAST_HOLDERS_MIN = int(env_f("FAST_HOLDERS_MIN", 1000))  # …и не меньше 1000…
FAST_MIN = env_f("FAST_MIN", 15)                   # …и прошло 15+ мин
FAST_MAX_HOUR = int(env_f("FAST_MAX_HOUR", 5))
SNAP_WIN = env_f("SNAP_WIN", 10)
# --- задание 11 ---
LIQ_BLOCK_ANY = env_f("LIQ_BLOCK_ANY", 0.5)        # ликвидность больше 50% капы — блок при любом возрасте
MARKET_MIN_MC = env_f("MARKET_MIN_MC", 70_000)     # карточка с рынка любого вида — капа от $70K…
MARKET_MIN_LIQ = env_f("MARKET_MIN_LIQ", 10_000)   # …и ликвидность от $10K
TINY_MC = env_f("TINY_MC", 20_000)                 # монета из групп меньше $20K — тихая, «очень мелкая»
FAST_WINDOW_H = env_f("FAST_WINDOW_H", 2)          # быстрая дорожка — только в первые 2 ч от первого появления
SURVIVE_PEAK_MIN = env_f("SURVIVE_PEAK_MIN", 60)   # с пика прошло больше 60 мин без нового максимума — не слать
PROFILE_ON = os.getenv("PROFILE_CARD", "1") == "1" # «⭐ платный профиль» (пробно)
PROFILE_MAX_HOUR = int(env_f("PROFILE_MAX_HOUR", 6))
PROFILE_AGE_H = env_f("PROFILE_AGE_H", 3)
PROFILE_MC_MAX = env_f("PROFILE_MC_MAX", 1_000_000)
RUN_FIRST_MAX = env_f("RUN_FIRST_MAX", 2.5)        # с первого появления уже больше ×2.5 — «рост уже прошёл»
CHAT_FOLDER = os.getenv("CHAT_FOLDER", "Xтвитер")  # чаты — папка Telegram (если chats.txt пустой)
H0_MIN = int(env_f("H0_MIN", 20))
# --- задание 13 ---
CHAT_MC_MIN = env_f("CHAT_MC_MIN", 50_000)         # группы папки, кроме главной: карточка от $50K…
CHAT_LIQ_MIN = env_f("CHAT_LIQ_MIN", 10_000)       # …и ликвидности от $10K; мельче — только в сводку
MIN_HOLDERS_CARD = int(env_f("MIN_HOLDERS_CARD", 300))   # выжившие и платный профиль — от 300 держателей
SKIP_SYM_FILE = "skip_symbols.txt"
_SKIP_SYM_DEFAULT = """# Не мемы: тикер или название — стейблкоины и обёртки. Через пробел или по строке, регистр не важен.
USD USDT USDC RUSD USDS USDE PYUSD USDH USD1 FDUSD DAI SOL WSOL MSOL JITOSOL BSOL JUPSOL INF ETH WETH BTC WBTC CBBTC
"""
MC_WAIT_MIN = env_f("MC_WAIT_MIN", 10)             # капа 0 — ждать данных до 10 мин, раз в минуту
DIP_CAP_MIN = env_f("DIP_CAP_MIN", 10_000)         # касание — только при капе от $10K
# --- задание 14 ---
CLONE_H = env_f("CLONE_H", 24)                     # по такому же тикеру карточка уже была за 24 ч — «👯 клон», тихо
# задание 21: карточки только из главной группы и с рынка; «дно удержано», второй шанс, пазл — выключены
DIP_CARD = os.getenv("DIP_ENABLED", os.getenv("DIP_CARD", "0")) == "1"   # «🪃 дно удержано»
SECOND_ENABLED = os.getenv("SECOND_ENABLED", "0") == "1"   # «второй шанс» — в этой версии нет (задание 9 не приходило)
PUZZLE_ENABLED = os.getenv("PUZZLE_ENABLED", "0") == "1"   # пазл — в этой версии нет (оставлен в hunter_with_bridge.py)
MARKET_ENABLED = os.getenv("MARKET_ENABLED", "1") == "1"   # 📈 рынок: профили, бусты, тренды
MARKET_CAP_MIN = env_f("MARKET_CAP_MIN", 50_000)        # задание 32: от $50K, верхней границы нет
MARKET_CAP_MAX = env_f("MARKET_CAP_MAX", 0)                # 0 — без верхнего предела
MARKET_LIQ_MIN = env_f("MARKET_LIQ_MIN", 0)                # 0 — без фильтра ликвидности
MARKET_AGE_MAX_HOURS = env_f("MARKET_AGE_MAX_HOURS", 0)    # 0 — без ограничения возраста
MARKET_MAX_PER_HOUR = int(env_f("MARKET_MAX_PER_HOUR", 12))   # задание 35: до 12 в час
STRICT_BLOCKS = os.getenv("STRICT_BLOCKS", "0") == "1"           # задание 35: 0 — жёстко только mint/freeze, honeypot,
                                                                 # чёрный список создателя, подделка; остальное — 🔴 на карточке
MARKET_LIQ_BLOCK = env_f("MARKET_LIQ_BLOCK", 0)            # блок по ликвидности для рынка (0 — нет)
INSIDER_BLOCK = env_f("INSIDER_BLOCK_PCT", env_f("INSIDER_BLOCK", 20))   # инсайдеры RugCheck держат > 20% — блок
DIP_CARD_MAX_HOUR = int(env_f("DIP_CARD_MAX_HOUR", 3))
# задание 19: «дно удержано» — только недавний рывок молодой монеты, а не старые крупные (Lucia, BURNIE, VTC, mihao)
DIP_PEAK_MAX_DAYS = env_f("DIP_PEAK_MAX_DAYS", 7)          # пик был не раньше 7 дней назад
DIP_PEAK_CAP_MIN = env_f("DIP_PEAK_CAP_MIN", 150_000)      # капа на пике от $150K…
DIP_PEAK_CAP_MAX = env_f("DIP_PEAK_CAP_MAX", 5_000_000)    # …до $5M
DIP_COIN_MAX_AGE_DAYS = env_f("DIP_COIN_MAX_AGE_DAYS", 14) # монете не больше 14 дней
DIP_VOL_MIN = env_f("DIP_VOL_MIN", 1_000)                  # объём за час есть (от $1K)
DIP_MAX_PER_DAY = int(env_f("DIP_MAX_PER_DAY", 6))         # не больше 6 в сутки   # задание 15: не больше 3 в час, при избытке — больше держателей
# --- задание 15 ---
WAVE_N = int(env_f("WAVE_N", 3))                   # 3+ разных адреса по одному тикеру…
WAVE_H = env_f("WAVE_H", 6)                        # …за 6 ч — «волна клонов»: карточка только лидеру
FLUX_ALLOW = os.getenv("FLUX_ALLOW", "1") == "1"   # fluxbeam без сожжённой ликвидности — не блок, а тихая карточка                  # держателей при входе меньше 20 при живом пуле — «нет данных»                   # снимок на 15/30/60/120 мин — только если успели в течение 10 мин
LAUNCH_ON = os.getenv("LAUNCH_CHECK", "1") == "1"  # первый блок и создатель — только для карточек (RPC)
LAUNCH_SNIPE = env_f("LAUNCH_SNIPE", 10)           # выкуп в блоке создания и 2 следующих больше 10% — ❌
SWATCH_ON = os.getenv("SMART_WATCH", "1") == "1"   # слежка за покупками кошельков из smart_wallets.txt
SWATCH_MIN = env_f("SWATCH_MIN", 3)                # раз в 3 мин
SWATCH_MAX = int(env_f("SWATCH_MAX", 30))          # не больше 30 кошельков
SWATCH_USD = env_f("SWATCH_USD", 300)              # покупка от $300…
SWATCH_N = int(env_f("SWATCH_N", 2))               # …2+ кошелька за 30 мин — «🧠 кошельки сошлись»
SWATCH_WIN = env_f("SWATCH_WIN", 30)
SWATCH_TX = int(env_f("SWATCH_TX", 40))            # разборов сделок за один круг (бережём публичный RPC)  # «💀 Скам»: 1 — удалить карточку совсем, 0 — свернуть в строку
TRACK_H = env_f("TRACK_H", 480)                   # следить за монетой 20 суток (mihao выстрелила через ~76 ч после поста)
UNIVERSE_H = env_f("UNIVERSE_H", 24)              # сколько держать молодую монету в списке слежения без сигнала
POSTED_H = env_f("POSTED_H", 480)                 # монету из твоих каналов — 20 суток (Cousins росла $12K→$150K двое суток)
# план сделки (проверен на истории — см. «Статистика»): стоп, на ×TP1 продать долю, остаток — трейлинг-стоп
# на истории лучшее: стоп −40%, на ×2 продать половину, остаток — до отката −50% от пика
# (у «быстрых» 70% сделок в плюс, медиана +50%; стоп −30% выбивают обычные качели)
PLAN_SL = env_f("PLAN_SL", 0.40)
PLAN_TP1 = env_f("PLAN_TP1", 2.0)
PLAN_PART = env_f("PLAN_PART", 0.5)
PLAN_TRAIL = env_f("PLAN_TRAIL", 0.50)
# каналы
CH_MIN_N = int(env_f("CH_MIN_N", 6))              # меньше монет с итогом — оценки нет
CH_TOP_X2 = env_f("CH_TOP_X2", 0.6)               # 🏆 топ: ×2 у 60%+ монет…
CH_TOP_RUG = env_f("CH_TOP_RUG", 0.10)            # …и рагов не больше 10%
CH_OK_X2 = env_f("CH_OK_X2", 0.4)                 # ✅ неплохой: ×2 у 40%+, рагов ≤ 25%
CH_OK_RUG = env_f("CH_OK_RUG", 0.25)
CH_SPAM_DAY = env_f("CH_SPAM_DAY", 25)            # больше монет в день — 🌀 спам
# оценка /10 в заголовке карточки — из баллов Hunter: оценка = S10_BASE + баллы × S10_STEP (0…10)
S10_BASE = env_f("S10_BASE", 3)
S10_STEP = env_f("S10_STEP", 1)
S10_STRONG = env_f("S10_STRONG", 7)              # от 7/10 — «🟢 Сильный» (это 4+ балла, как прежний 🔥)
S10_WATCH = env_f("S10_WATCH", 5)                # от 5/10 — «🟡 Смотри», ниже — «🔴 Риск»
# догон после выключения компьютера
BACKFILL_HOURS = env_f("BACKFILL_HOURS", 12)      # дочитать пропущенные сообщения чатов, но не старше 12 ч
BACKFILL_MAX = int(env_f("BACKFILL_MAX", 400))    # и не больше 400 сообщений на чат
# главная группа: из неё карточки со звуком, из остальных чатов — без звука
MAIN_CHATS = [x.strip() for x in (os.getenv("CARD_GROUPS") or os.getenv("MAIN_CHATS") or "Rebirth Lounge;PUMPY gamble")
              .replace(",", ";").split(";") if x.strip()]      # задания 29/31: группы-источники карточек
# ИИ (Groq, ключ AI_KEY в settings.env — как у coin_watcher): сводка чатов и пересказ монеты в строке 📖
AI_PROVIDER = (os.getenv("AI_PROVIDER") or "groq").strip().lower()
AI_KEY = (os.getenv("AI_KEY") or os.getenv("GROQ_API_KEY") or "").strip()
AI_MODEL = (os.getenv("AI_MODEL") or "").strip()
AI_SEARCH_KEY = (os.getenv("AI_SEARCH_KEY") or "").strip()     # ключ Google — запасной ИИ, если Groq не пускает
AI_DIGEST_MIN = int(env_f("AI_DIGEST_MIN", 60))  # сводка по чатам раз в 60 мин (0 — только кнопкой «Сводка»)
AI_PER_HOUR = int(env_f("AI_PER_HOUR", 60))      # свой лимит запросов ИИ в час

DATA_FILE = "hunter_data.json"
CHATS_FILE = "chats.txt"
WATCH_FILE = "tg_watch.txt"
LOG_FILE = "hunter_log.txt"
UA = {"User-Agent": "hunter/1.0"}
SOL_RE = re.compile(r"(?<![1-9A-HJ-NP-Za-km-z])[1-9A-HJ-NP-Za-km-z]{32,44}(?![1-9A-HJ-NP-Za-km-z])")
SKIP_MINTS = {"So11111111111111111111111111111111111111112", "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
              "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"}
BIG_TICKERS = {"SOL", "BTC", "ETH", "USDC", "USDT", "BONK", "WIF", "TRUMP", "POPCAT", "JUP", "PEPE", "DOGE", "MELANIA",
               "FARTCOIN", "PENGU", "AI16Z", "GOAT", "MEW", "BOME", "PNUT", "MOODENG"}

_LOCK = threading.RLock()


def log(msg: str) -> None:
    s = f"{datetime.now().strftime('%Y-%m-%d %H:%M:%S')} {msg}"
    if BOT_TOKEN:
        s = s.replace(BOT_TOKEN, "***")
    if HELIUS_KEY:
        s = s.replace(HELIUS_KEY, "***")             # ключ никогда не выводим
    s = re.sub(r"(api[-_]key=)[^&\s]+", r"\1***", s)
    print(s, flush=True)
    try:
        with open(LOG_FILE, "a", encoding="utf-8") as f:
            f.write(s + "\n")
    except Exception:
        pass


def _k(x: float | None) -> str:
    x = float(x or 0)
    return f"${x / 1e6:.2f}M" if x >= 1e6 else (f"${x / 1e3:.0f}K" if x >= 1e3 else f"${x:.0f}")


def _end(c: dict, why: str) -> bool:
    if c.get("dead"):
        return False
    c["dead"], c["end_reason"], c["end_ts"] = True, why, time.time()
    return True


def death_word(c: dict) -> str:
    """«Слив пула» — только для несожжённых пулов; у pump.fun / PumpSwap / Bonk пул сжечь нельзя — «умерла»."""
    return f"умерла: капа ниже {_k(END_MCAP)}" if is_pump(c) else "слив пула"


def frozen_check(c: dict) -> bool:
    """Пул слит, а «сейчас» равно пику (цена застыла) — это не икс (JENSWAN ×24, Max ×20, mihao ×6.9)."""
    mx, now_m = float(c.get("max") or 1), float(c.get("now") or 1)
    if mx >= 2 and abs(now_m / mx - 1) < 0.05:
        c["fake_x"], c["frozen"] = True, True
        c["max"] = max(1.0, min(float(c.get("max_prev") or 1.0), mx))
        if c["max"] < 2:
            c["rug"] = True
        return True
    return False


DEAD_CHECKS = int(env_f("DEAD_CHECKS", 3))     # «умерла» — только после 3 проверок подряд (раз в минуту)


def mark_low(c: dict, mcap: float | None, liq: float | None = None, dex: str | None = None) -> bool:
    """Задание 14: «умерла» — ТОЛЬКО если капа ниже $5K на самой ликвидной паре монеты 3 проверки подряд
    (≥ 1 мин между ними) и это подтвердил свежий запрос всех пар. Ликвидность ниже $5K — не смерть (отметка
    «мало ликвидности»). Пустой ответ, ошибка, пара пропала — «нет данных», монета остаётся в слежении.
    Раг (капа ниже $10K без ×2) — для статистики, тоже по трём проверкам. True — если слежение только что закончилось."""
    if c.get("max", 1) >= 2:
        c["rug"] = False                       # поднялась до ×2 — это уже не раг
    c["low_liq"] = bool(liq is not None and liq < END_LIQ)
    if mcap is None:
        return False
    low = (mcap < END_MCAP and c.get("max", 1) < DEAD_KEEP_X) or (mcap < RUG_MCAP and c.get("max", 1) < 2)
    if not low:
        c.pop("dh", None)
        return False
    now = time.time()
    dh = c.setdefault("dh", [])
    if not dh or now - dh[-1] >= 55:
        dh.append(now)
    if len(dh) < DEAD_CHECKS:
        return False
    if c.get("address"):                       # перед записью — заново все пары, самая ликвидная
        fresh = dex_batch([c["address"]]).get(c["address"])
        if fresh is None or fresh.get("mcap") is None:
            return False                       # DexScreener не ответил / пары нет — «нет данных», не смерть
        mcap, liq, dex = float(fresh["mcap"]), fresh.get("liq"), fresh.get("dex")
        if fresh.get("pair") and fresh["pair"] != c.get("pair"):
            log(f"пара у {c.get('symbol')}: {str(c.get('pair'))[:6]}… → {fresh['pair'][:6]}… ({fresh.get('dex')})")
            c["pair"] = fresh["pair"]
        if not (mcap < END_MCAP or (mcap < RUG_MCAP and c.get("max", 1) < 2)):
            c.pop("dh", None)
            return False
    if mcap < RUG_MCAP and c.get("max", 1) < 2:
        c["rug"] = True
    if mcap < END_MCAP and c.get("max", 1) < DEAD_KEEP_X:
        c["death"] = {"mc": round(mcap), "liq": round(liq) if liq is not None else None, "dex": dex,
                      "pair": c.get("pair"), "ts": round(now)}
        if c.get("mcap_at"):
            c["now"] = mcap / float(c["mcap_at"])   # «сейчас» = капа при смерти, а не последняя хорошая цена
        return _end(c, f"умерла: капа {_k(mcap)} ниже {_k(END_MCAP)} на самой ликвидной паре"
                       + (f" ({dex})" if dex else ""))
    return False


def track_price(c: dict, inf: dict, p0: float | None) -> tuple[bool, float]:
    """Сейчас/пик/минимум по свежей цене самой ликвидной пары (пара сигнала — только пока живая).
    Цена при пустом пуле (ликвидность < $5K) или скачок ×50 при падении ликвидности в пик не идут.
    «Сейчас» обновляется всегда — раньше при пустом пуле оставалась последняя хорошая цена."""
    old_max = c.get("max", 1.0)
    if not p0 or not inf:
        return False, old_max
    best = inf
    sp = (inf.get("pairs") or {}).get(c.get("pair") or "")
    if sp and (sp.get("liq") or 0) >= END_LIQ:
        inf = sp                                    # та же пара, что на сигнале (если живая)
    elif inf.get("pair") and inf["pair"] != c.get("pair") and (inf.get("liq") or 0) >= END_LIQ:
        c["pair"] = inf["pair"]                     # кривая pump.fun → PumpSwap: новая пара, старая пустеет
    liq = inf.get("liq")
    m = inf["price"] / float(p0) if inf.get("price") else None
    alt = sane_mc(best)                                 # задание 40: сверка по медианной капе всех живых пар
    if alt and c.get("mcap_at") and m:
        m2 = alt / float(c["mcap_at"])
        if m / m2 > 3 or m2 / m > 3:                    # цена этой пары в другом масштабе (иной токен-котировка, сбой)
            m = m2
    prev_now, prev_liq = float(c.get("now") or 1), c.get("liq_last")
    trust = liq is None or liq >= END_LIQ
    if m is not None and prev_now > 0 and m > prev_now * FAKE_JUMP:
        if liq is not None and prev_liq and liq < float(prev_liq) * 0.5:
            c["fake_x"] = True                      # слив пула: такой «икс» не считаем
            trust = False
        else:
            c["jump_n"] = c.get("jump_n", 0) + 1    # ×50 за 2 мин при живом пуле — сбой, ждём 3 проверки
            if c["jump_n"] < 3:
                trust = False
    else:
        c["jump_n"] = 0
    if m is not None and (trust or m <= prev_now * FAKE_JUMP):   # скачок-сбой в «сейчас» не пишем
        c["now"], c["min"] = m, min(c.get("min", 1.0), m)
        if trust and m > old_max:
            c["max_prev"] = old_max
            c["max"], c["liq_at_max"], c["max_ts"] = m, liq, time.time()
    liq_out_check(c, prev_liq, liq, prev_now, m)
    if liq is not None:
        c["liq_last"] = liq
    mc_best = best.get("mcap")
    return mark_low(c, float(mc_best) if mc_best is not None else None, best.get("liq"), best.get("dex")), old_max


# ===================== ЗАПРОСЫ С ЛИМИТАМИ =====================
class Limiter:
    """Не больше n запросов за per секунд к одному сервису (общий для всех потоков)."""

    def __init__(self, n: int, per: float):
        self.n, self.per, self.q, self.lock = n, per, deque(), threading.Lock()
        self.pause_until = 0.0

    def wait(self) -> None:
        while True:
            with self.lock:
                now = time.time()
                while self.q and now - self.q[0] > self.per:
                    self.q.popleft()
                if now >= self.pause_until and len(self.q) < self.n:
                    self.q.append(now)
                    return
                delay = max(self.pause_until - now, (self.q[0] + self.per - now) if self.q else 0.2, 0.05)
            time.sleep(min(delay, 5))

    def hit_429(self, sec: float) -> None:
        with self.lock:
            self.pause_until = max(self.pause_until, time.time() + sec)


LIMITS = {"dexscreener": Limiter(200, 60), "geckoterminal": Limiter(25, 60), "rugcheck": Limiter(40, 60),
          "rpc": Limiter(int(env_f("RPC_PER_S", 25 if OWN_RPC else 8)), 1), "telegram": Limiter(25, 1),
          # у публичного узла отдельный лимит на историю адреса — не чаще раза в ~2 с (свой RPC — поставь RPC_SIGS_PER_S)
          "rpc_sigs": Limiter(int(env_f("RPC_SIGS_PER_10S", 50 if OWN_RPC else 4)), 10)}
ERRS: Counter = Counter()


def http_get(url: str, timeout: int = 15):
    host = next((k for k in LIMITS if k in url), None)
    for i in range(3):
        if host:
            LIMITS[host].wait()
        try:
            r = requests.get(url, headers=UA, timeout=timeout)
            if r.status_code == 200:
                return r.json()
            if r.status_code == 429:
                ERRS[f"{host} 429"] += 1
                if host:
                    LIMITS[host].hit_429(10 * (i + 1))
                continue
            ERRS[f"{host} {r.status_code}"] += 1
            return None
        except Exception:
            ERRS[f"{host} сеть"] += 1
            time.sleep(1 + i)
    return None


def rpc(method: str, params: list):
    for i in range(3):
        LIMITS["rpc"].wait()
        if method == "getSignaturesForAddress":
            LIMITS["rpc_sigs"].wait()
        try:
            r = requests.post(SOLANA_RPC, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                              headers=UA, timeout=15)
            if r.status_code == 429:
                ERRS["rpc 429"] += 1
                LIMITS["rpc"].hit_429(3 * (i + 1))
                continue
            if r.status_code in (401, 403):
                ERRS["rpc ключ не принят"] += 1
                return None
            j = r.json()
            if j.get("error"):
                ERRS["rpc ошибка"] += 1
            return j.get("result")
        except Exception:
            ERRS["rpc сеть"] += 1
            time.sleep(1 + i)
    return None


def rpc_selftest() -> bool:
    """При запуске: живой запрос к RPC. В лог — работает ли узел и сколько мс ответ (ключ не выводится)."""
    t0 = time.time()
    try:
        r = requests.post(SOLANA_RPC, json={"jsonrpc": "2.0", "id": 1, "method": "getSlot"}, headers=UA, timeout=15)
        ms = round((time.time() - t0) * 1000)
        if r.status_code in (401, 403):
            log(f"RPC: {RPC_NAME} — ❌ ключ не принят (ответ {r.status_code}). Проверь HELIUS_KEY в settings.env")
            return False
        if r.status_code == 429:
            log(f"RPC: {RPC_NAME} — ⚠️ лимит запросов (429), узел отвечает, но перегружен")
            return False
        slot = (r.json() or {}).get("result")
        if isinstance(slot, int):
            log(f"RPC: {RPC_NAME} — ✅ работает (слот {slot}, ответ {ms} мс)")
            return True
        log(f"RPC: {RPC_NAME} — ❌ странный ответ (код {r.status_code})")
    except Exception as e:
        log(f"RPC: {RPC_NAME} — ❌ нет связи: {type(e).__name__}")
    return False


# ===================== БАЗА =====================
def load_data() -> dict:
    try:
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            d = json.load(f)
    except Exception:
        d = {}
    for k in ("coins", "universe", "channels", "meta", "tgcheck"):
        d.setdefault(k, {})
    return d


def save_data(d: dict) -> None:
    with _LOCK:
        tmp = DATA_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(d, f, ensure_ascii=False)
        for _ in range(5):
            try:
                os.replace(tmp, DATA_FILE)
                return
            except Exception:
                time.sleep(0.3)


# ===================== КОШЕЛЁК ИЛИ ПРОГРАММА (PDA) =====================
# У человека адрес — точка на кривой ed25519. Счета пулов, кривых (pump.fun, LaunchLab, Meteora, Moonshot…),
# локеров — «вне кривой» (PDA). Их нельзя считать держателями-людьми.
_B58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
_P = 2 ** 255 - 19
_D = (-121665 * pow(121666, _P - 2, _P)) % _P
_CURVE: dict = {}


def is_on_curve(addr: str) -> bool | None:
    if not isinstance(addr, str) or not addr:
        return None
    if addr in _CURVE:
        return _CURVE[addr]
    n = 0
    for ch in addr:
        i = _B58.find(ch)
        if i < 0:
            return None
        n = n * 58 + i
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    b = b"\x00" * (len(addr) - len(addr.lstrip("1"))) + raw
    res = None
    if len(b) == 32:
        y = int.from_bytes(b, "little") & ((1 << 255) - 1)
        if y >= _P:
            res = False
        else:
            u, v = (y * y - 1) % _P, (_D * y * y + 1) % _P
            x2 = u * pow(v, _P - 2, _P) % _P
            res = (not (b[31] >> 7)) if x2 == 0 else pow(x2, (_P - 1) // 2, _P) == 1
    if len(_CURVE) > 50000:
        _CURVE.clear()
    _CURVE[addr] = res
    return res


# ===================== ДАННЫЕ О МОНЕТЕ =====================
def _pair_info(p: dict) -> dict:
    base = p.get("baseToken") or {}
    info = p.get("info") or {}
    tx = p.get("txns") or {}
    vol = p.get("volume") or {}
    created = p.get("pairCreatedAt") or 0
    liq = (p.get("liquidity") or {}).get("usd")
    sym_c, b1 = bidi_clean(base.get("symbol") or "?")
    name_c, b2 = bidi_clean(base.get("name") or "?")
    return {
        "bidi": b1 or b2,                                  # задание 40: переворачивающие символы в названии
        "quote": str((p.get("quoteToken") or {}).get("symbol") or ""),   # задание 41: котировка пары (SOL, USDC, NVDAx…)
        "address": base.get("address"), "symbol": sym_c[:20], "name": name_c[:40],
        "pair": p.get("pairAddress"), "dex": p.get("dexId"), "price": float(p.get("priceUsd") or 0),
        "mcap": float(p.get("marketCap") or p.get("fdv") or 0),
        "liq": float(liq) if liq is not None else None,
        "liq_q": (2 * float((p.get("liquidity") or {}).get("quote") or 0) * float(p.get("priceUsd") or 0)
                  / float(p.get("priceNative") or 0)) if float(p.get("priceNative") or 0) > 0 else None,   # по SOL-стороне
        "age_h": (time.time() * 1000 - created) / 3.6e6 if created else None,
        "vol_m5": float(vol.get("m5") or 0), "vol_h1": float(vol.get("h1") or 0), "vol_h6": float(vol.get("h6") or 0),
        "vol_h24": float(vol.get("h24") or 0),
        "buys_h1": int((tx.get("h1") or {}).get("buys") or 0), "sells_h1": int((tx.get("h1") or {}).get("sells") or 0),
        "buys_m5": int((tx.get("m5") or {}).get("buys") or 0), "sells_m5": int((tx.get("m5") or {}).get("sells") or 0),
        "chg_h1": float((p.get("priceChange") or {}).get("h1") or 0),
        "chg_h6": float((p.get("priceChange") or {}).get("h6") or 0),
        "socials": [s.get("type") for s in info.get("socials") or [] if isinstance(s, dict)],
        "soc_urls": [(str(s.get("type") or "").lower(), str(s.get("url") or "")) for s in info.get("socials") or []
                     if isinstance(s, dict) and s.get("url")],
        "site_urls": [str(w.get("url")) for w in info.get("websites") or [] if isinstance(w, dict) and w.get("url")],
        "site": bool(info.get("websites")), "boosts": float((p.get("boosts") or {}).get("active") or 0),
        "url": p.get("url"), "image": info.get("imageUrl"),
    }


def dex_batch(addrs: list[str]) -> dict:
    """Капа/ликвидность/объём для многих монет: 30 адресов за запрос. {адрес: info самой ликвидной пары};
    в info["pairs"] — все пары монеты (слежение идёт по ТОЙ ЖЕ паре, что была на сигнале: у PUSSY чужой пул
    с кривой ценой дал ложный ×459 455)."""
    out, allp = {}, {}
    for i in range(0, len(addrs), 30):
        chunk = addrs[i:i + 30]
        j = http_get("https://api.dexscreener.com/tokens/v1/solana/" + ",".join(chunk))
        for p in j if isinstance(j, list) else []:
            inf = _pair_info(p)
            a = inf["address"]
            if a not in chunk:
                continue
            allp.setdefault(a, {})[inf["pair"]] = inf
            if a not in out or (inf["liq"] or 0) > (out[a]["liq"] or 0):
                out[a] = inf
    for a, inf in out.items():
        inf["pairs"] = allp.get(a, {})
    return out


def holders_check(addr: str) -> dict:
    """RugCheck: топ-держатели без пулов/кривых/PDA, mint/freeze, опасные настройки, раги создателя."""
    out = {"ok": False, "top1": None, "top10": None, "holders": None, "mint": False, "freeze": False,
           "danger": [], "excluded_pct": 0.0, "insiders": None, "lp": None}
    j = http_get(f"https://api.rugcheck.xyz/v1/tokens/{addr}/report", timeout=25)
    if not isinstance(j, dict):
        return out
    pools = set()
    for m in j.get("markets") or []:
        for k in ("pubkey", "liquidityA", "liquidityB"):
            if isinstance(m.get(k), str):
                pools.add(m[k])
        for k in ("liquidityAAccount", "liquidityBAccount"):
            acc = m.get(k) or {}
            if isinstance(acc, dict) and acc.get("owner"):
                pools.add(acc["owner"])
    best = None                              # главный пул — с самой большой ликвидностью
    for m in j.get("markets") or []:
        lp = m.get("lp") or {}
        usd = float(lp.get("quoteUSD") or 0) + float(lp.get("baseUSD") or 0)
        if best is None or usd > best[0]:
            best = (usd, str(m.get("marketType") or "?"), lp.get("lpLockedPct"))
    if best:
        out["lp"] = {"type": best[1], "usd": round(best[0]), "locked": float(best[2]) if best[2] is not None else None}
    for a, kn in (j.get("knownAccounts") or {}).items():
        if isinstance(kn, dict) and str(kn.get("type") or "").upper() in ("AMM", "POOL", "LP", "CURVE", "LOCKER", "BURN"):
            pools.add(a)
    clean = []
    ins = [h for h in j.get("topHolders") or [] if h.get("insider")]   # задание 20: топ-холдеры с отметкой insider
    out["insider_n"] = len(ins)
    out["insider_pct"] = round(sum(float(h.get("pct") or 0) for h in ins), 2)
    out["rc_risks"] = [str(r.get("name")) for r in j.get("risks") or [] if r.get("name")][:12]
    for h in j.get("topHolders") or []:
        pct = float(h.get("pct") or 0)
        own = h.get("owner")
        if h.get("address") in pools or own in pools or is_on_curve(own or "") is False:
            out["excluded_pct"] += pct
            continue
        clean.append(pct)
    if clean and sum(clean) <= 100.5:
        out["top1"], out["top10"] = round(clean[0], 1), round(sum(clean[:10]), 1)
    out["holders"] = j.get("totalHolders")
    out["creator"] = j.get("creator")
    out["creator_bal"] = j.get("creatorBalance")
    try:
        _tk = j.get("token") or {}
        _sup = float(_tk.get("supply") or 0)
        out["creator_pct"] = round(float(j.get("creatorBalance") or 0) / _sup * 100, 2) if _sup else None
    except Exception:
        out["creator_pct"] = None
    ct = j.get("creatorTokens")
    out["creator_tokens"] = len(ct) if isinstance(ct, list) else None
    tk = j.get("token") or {}
    try:
        out["supply"] = float(tk.get("supply") or 0) / 10 ** int(tk.get("decimals") or 0)
    except Exception:
        out["supply"] = None
    out["mint"] = bool(j.get("mintAuthority"))
    out["freeze"] = bool(j.get("freezeAuthority"))
    for r in j.get("risks") or []:
        n = str(r.get("name") or "").lower()
        if "copycat" in n:
            out["copycat"] = True                  # задание 5: Copycat — строка ❌, не блок (AMD ×3.9 был Copycat)
        elif any(k in n for k in ("permanent delegate", "transfer hook", "honeypot", "non-transferable")):   # комиссия — задание 41
            out["danger"].append(str(r.get("name")))
    g = j.get("graphInsidersDetected")
    out["insiders"] = int(g) if isinstance(g, (int, float)) else None
    nets = j.get("insiderNetworks")                  # сети инсайдеров RugCheck (если поле есть)
    if isinstance(nets, list) and nets:
        try:
            tot = float((j.get("token") or {}).get("supply") or 0)
            sizes = [int(n.get("size") or len(n.get("wallets") or n.get("accounts") or [])) for n in nets if isinstance(n, dict)]
            amt = sum(float(n.get("currentHolding") if n.get("currentHolding") is not None else n.get("tokenAmount") or 0)
                      for n in nets if isinstance(n, dict))  # держат СЕЙЧАС, а не сколько когда-то получили
            out["networks"] = {"n": len(nets), "max": max(sizes) if sizes else None, "wallets": sum(sizes),
                               "pct": round(amt / tot * 100, 1) if tot and amt else None}
        except Exception:
            pass
    out["excluded_pct"] = round(out["excluded_pct"], 1)
    out["ok"] = True
    return out


def candles_5m(pair: str, before: float | None = None, token: str | None = None) -> list:
    """5-минутные свечи пула за ~3 суток (GeckoTerminal): [t, open, high, low, close, volume] по возрастанию."""
    u = (f"https://api.geckoterminal.com/api/v2/networks/solana/pools/{pair}/ohlcv/minute?aggregate=5&limit=1000"
         f"&currency=usd" + (f"&before_timestamp={int(before)}" if before else "")
         # token= обязательно: в пуле PUSSY/NVDA без него приходят свечи NVDA (так появился ложный ×459 455)
         + (f"&token={token}" if token else ""))
    j = http_get(u, timeout=20)
    try:
        return sorted(([float(x) for x in c] for c in j["data"]["attributes"]["ohlcv_list"]), key=lambda c: c[0])
    except Exception:
        return []


def chart_features(pair: str, price: float, token: str | None = None) -> dict:
    """По свечам до текущего момента: насколько ниже прежнего пика, рост за 1 ч / 6 ч, всплеск объёма."""
    cs = candles_5m(pair, token=token)
    if not cs or not price:
        return {}
    now = cs[-1][0]
    hi = max(c[2] for c in cs)

    def at(sec):
        b = [c for c in cs if c[0] <= now - sec]
        return b[-1][4] if b else None
    h1, h6 = at(3600), at(6 * 3600)
    v1 = sum(c[5] for c in cs if c[0] > now - 3600)
    v5 = sum(c[5] for c in cs if now - 6 * 3600 < c[0] <= now - 3600)
    d24 = [min(c[1], c[4]) for c in cs if c[0] > now - 86400 and min(c[1], c[4]) > 0]   # тела свечей, без фитилей
    return {"run24": price / min(d24) if d24 else None, "hold": hold_state(cs),"stairs": stairs(cs), "from_high": price / hi if hi else None, "ret1h": price / h1 if h1 else None,
            "ret6h": price / h6 if h6 else None, "vspike": v1 / (v5 / 5) if v5 else None,
            "age_chart_h": (now - cs[0][0]) / 3600}


def hold_state(cs: list) -> str | None:
    """После нового максимума (за последние 2 ч): «holds» — 10+ мин не ниже 85% от него, «fake» — за 10 мин упала
    больше чем на 30% (ложный пробой), «fresh» — максимум свежий, ждём. (идея pumpfun-graduation-lab)"""
    if not HOLD_ON or len(cs) < 3:
        return None
    i = max(range(len(cs)), key=lambda k: cs[k][2])
    hi, t_hi, now = cs[i][2], cs[i][0], cs[-1][0] + 300
    if now - t_hi > 2 * 3600 or not hi:
        return None
    n = max(1, int(HOLD_MIN // 5))                     # 5-минутных свечей в окне
    win = [cs[i]] + cs[i + 1:i + 1 + n]
    if min(min(c[3], c[4]) for c in win[1:] or win) < hi * (1 - HOLD_FAIL) or cs[i][4] < hi * (1 - HOLD_FAIL):
        return "fake"
    if len(cs) - 1 - i < n:
        return "fresh"
    return "holds" if all(c[4] >= hi * HOLD_KEEP for c in cs[i + 1:]) else None


def pool_activity(pair: str) -> dict:
    """Сколько РАЗНЫХ покупателей за час и средний размер сделки (GeckoTerminal) — чтобы ловить накрутку."""
    j = http_get(f"https://api.geckoterminal.com/api/v2/networks/solana/pools/{pair}")
    try:
        a = j["data"]["attributes"]
        h1 = a["transactions"]["h1"]
        vol = float(a["volume_usd"]["h1"] or 0)
        trades = int(h1.get("buys") or 0) + int(h1.get("sells") or 0)
        res = a.get("reserve_in_usd")
        return {"buyers_h1": int(h1.get("buyers") or 0), "sellers_h1": int(h1.get("sellers") or 0), "trades_h1": trades,
                "vol_h1": vol, "avg_trade": vol / trades if trades else None,
                "reserve": float(res) if res not in (None, "") else None}
    except Exception:
        return {}


def stairs(cs: list) -> bool:
    """«Лесенка»: за последний час 11+ из 12 свечей зелёные и ни одного заметного отката — так рисует бот."""
    last = cs[-12:]
    if len(last) < 12:
        return False
    green = sum(1 for c in last if c[4] >= c[1])
    dips = max((c[1] - c[3]) / c[1] for c in last if c[1]) if last else 0
    return green >= 11 and dips < 0.03


# ===================== УМНЫЕ КОШЕЛЬКИ (без GMGN: считаем сами по блокчейну) =====================
SMART_ON = os.getenv("SMART", "1") == "1"
SMART_FILE = "smart_wallets.txt"            # твой список: «метка|адрес» или просто адрес, # — комментарий
SMART_WINS = int(env_f("SMART_WINS", 2))    # рано зашёл в 2+ монеты, которые потом дали ×5 → умный
EARLY_TXS = int(env_f("EARLY_TXS", 45))     # сколько первых сделок монеты смотреть
BOT_H = env_f("BOT_H", 12)


def early_buyers(mint: str, max_pages: int = 10) -> list[str] | None:
    """Кошельки людей (не пулы/программы), купившие монету в первых ~45 сделках. None — история слишком длинная."""
    sigs, before = [], None
    for _ in range(max_pages):
        opt = {"limit": 1000}
        if before:
            opt["before"] = before
        r = rpc("getSignaturesForAddress", [mint, opt])
        if not r:
            return None
        sigs += r
        before = r[-1]["signature"]
        if len(r) < 1000:
            break
    else:
        return None
    buyers = []
    for sg in [x for x in reversed(sigs) if not x.get("err")][:EARLY_TXS]:
        tx = rpc("getTransaction", [sg["signature"], {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}])
        meta = (tx or {}).get("meta") or {}

        def bal(key):
            out = {}
            for b in meta.get(key) or []:
                if b.get("mint") == mint and b.get("owner"):
                    out[b["owner"]] = out.get(b["owner"], 0) + float((b.get("uiTokenAmount") or {}).get("uiAmount") or 0)
            return out
        pre, post = bal("preTokenBalances"), bal("postTokenBalances")
        for o in post:
            if post[o] - pre.get(o, 0) > 0 and is_on_curve(o) and o not in buyers:
                buyers.append(o)
    return buyers[:40]


def smart_list(data: dict) -> dict:
    """{адрес: метка}: твой smart_wallets.txt + найденные сами (рано заходили в 2+ монеты ×5)."""
    out = {}
    for ln in read_list(SMART_FILE):
        parts = [x.strip() for x in ln.split("|")]
        addr = next((x for x in parts if SOL_RE.fullmatch(x or "")), None)
        if addr:
            out[addr] = (parts[0] if parts[0] != addr else addr[:6]) + " (твой)"
    for w, st in (data["meta"].get("wallets") or {}).items():
        if len(st.get("wins") or []) >= SMART_WINS and w not in out and not st.get("bot") and not st.get("bad") \
                and w not in BAD["wallets"]:
            out[w] = f"{w[:4]}…{w[-3:]} ({len(st['wins'])}×5)"
    return out


def smart_learn(data: dict) -> int:
    """Для монет с сигналом, которые дали ×5, — запомнить первых покупателей (один раз на монету)."""
    if not SMART_ON or not data["meta"].get("fake_fix_v1"):
        return 0                          # пока не пересчитаны ложные ×5 — не учимся
    n = 0
    for c in list(data["coins"].values()):
        if c.get("max", 1) < 5 or c.get("eb_learned") or not real_x5(c):
            continue
        c["eb_learned"] = True
        eb = c.get("early") if c.get("early") is not None else early_buyers(c["address"])
        for w in eb or []:
            st = data["meta"].setdefault("wallets", {}).setdefault(w, {"wins": []})
            if c["address"] not in st["wins"]:
                st["wins"].append(c["address"])
                n += 1
            if len(st["wins"]) >= SMART_WINS and "bot" not in st:
                st["bot"] = is_bot_wallet(w)   # снайпер-бот покупает всё подряд — это не «умные деньги»
    return n


def real_x5(c: dict) -> bool:
    """Настоящий ×5: не слив пула и ликвидность на пике не меньше $15K."""
    if c.get("fake_x") or c.get("max", 1) < 5:
        return False
    liq = c.get("liq_at_max") if c.get("liq_at_max") is not None else c.get("liq_check")
    return liq is not None and float(liq) >= SMART_MIN_LIQ


def is_bot_wallet(w: str) -> bool:
    """1000 сделок меньше чем за BOT_H часов — бот/снайпер (по проверке на истории такие покупают сотни монет в день)."""
    sig = rpc("getSignaturesForAddress", [w, {"limit": 1000}]) or []
    if len(sig) < 1000 or not sig[-1].get("blockTime") or not sig[0].get("blockTime"):
        return False
    return (sig[0]["blockTime"] - sig[-1]["blockTime"]) / 3600 < BOT_H


# ===================== РЫНОК: СПИСОК МОЛОДЫХ МОНЕТ =====================
def discover() -> list[tuple[str, str]]:
    """Адреса из бесплатных лент: [(адрес, откуда)]."""
    out = []
    for url, name in (("https://api.dexscreener.com/token-profiles/latest/v1", "dex:профиль"),
                      ("https://api.dexscreener.com/token-boosts/latest/v1", "dex:буст"),
                      ("https://api.dexscreener.com/community-takeovers/latest/v1", "dex:takeover"),
                      ("https://api.dexscreener.com/token-boosts/top/v1", "dex:топ-бустов")):
        j = http_get(url)
        for it in j if isinstance(j, list) else []:
            if (it.get("chainId") or "").lower() == "solana" and it.get("tokenAddress"):
                out.append((it["tokenAddress"], name))
                if it.get("icon"):
                    LOGO_URLS[it["tokenAddress"]] = it["icon"]
    for path, name in (("new_pools?page=1", "gt:новые"), ("new_pools?page=2", "gt:новые"),
                       ("trending_pools?page=1&duration=5m", "gt:тренд5м"), ("trending_pools?page=1&duration=1h", "gt:тренд1ч"),
                       ("pools?page=1&sort=h24_tx_count_desc", "gt:сделки")):
        j = http_get(f"https://api.geckoterminal.com/api/v2/networks/solana/{path}")
        for it in (j or {}).get("data") or []:
            t = (((it.get("relationships") or {}).get("base_token") or {}).get("data") or {}).get("id", "")
            if t.startswith("solana_"):
                out.append((t[7:], name))
    return [(a, n) for a, n in out if a not in SKIP_MINTS]


def universe_add(data: dict, addr: str, src: str, now: float | None = None) -> bool:
    now = now or time.time()
    u = data["universe"]
    if addr in SKIP_MINTS:
        return False
    if addr not in u:
        u[addr] = {"first": now, "src": src, "last": 0.0, "max_mc": 0.0, "profile": src == "dex:профиль", "feeds": [src],
                   "seen": {src: now}}
        return True
    u[addr].setdefault("seen", {})[src] = now           # задание 35: когда монета последний раз была в этой ленте
    if src == "dex:профиль":
        u[addr]["profile"] = True                     # видели в платных профилях DexScreener
    if src not in u[addr].setdefault("feeds", [u[addr].get("src")]):
        u[addr]["feeds"].append(src)                  # в каких лентах рынка видели монету
    return False


def universe_prune(data: dict, now: float | None = None) -> None:
    now = now or time.time()
    u = data["universe"]
    wl = data.setdefault("wl", {})
    m38 = data.get("m38") or {}
    for a in [a for a, x in u.items() if x.get("dead")
              or (now - x["first"] > (POSTED_H if x.get("posts") else UNIVERSE_H) * 3600
                  and not (a in m38 and not m38[a].get("done")))]:        # задание 38: от $50K следим 48 ч
        x = u.pop(a, None)
        if x and x.get("w0"):                     # список наблюдения — в архив для экспорта
            x.pop("last", None)
            wl[a] = x
    if len(wl) > 8000:
        for k in sorted(wl, key=lambda k: wl[k]["first"])[:len(wl) - 8000]:
            wl.pop(k, None)
    if len(u) > 4000:                                   # самые старые — вон
        for a in sorted(u, key=lambda a: u[a]["first"])[:len(u) - 4000]:
            u.pop(a, None)


# ===================== БАЛЛЫ =====================
# Веса подобраны по истории (см. README / «Статистика»): что было у монет ×5+ в момент сигнала.
# RULES: имя → (проверка признаков, вес, подпись). Подобрано на 761 монете (экспорт 07–11.11) со свечами:
#  · капа $300K–1M на сигнале: ×5 у 22–28% (в среднем 10–12%);
#  · «быстрая» — дошла до $200K+ меньше чем за час после создания пула: ×2 у 72–85%, ×5 у 23–50%;
#  остальное (каналы, клоны, концентрация) — здравый смысл трейдеров, на истории не проверено (вес ±1).
FAST_H = env_f("FAST_H", 1.0)
LW_VOL5M = env_f("LW_VOL5M", 100_000)
# «🧘 Отлежалась и пошла» (идея терпения Lucid Wizard + пример mihao: 2 недели держала $150–550K, потом ×22):
# монета старше 3 суток, капа $300K–10M, держатели живые, и вдруг объём за час в 3+ раза выше обычного и цена растёт.
# «🌱 Ранняя» (совет Грока: 2+ независимых источника на низкой капе + живые покупатели). На истории ранний вход
# в среднем хуже ($30–120K: медиана сделки отрицательная), поэтому только при сильном совпадении и без звука.
EARLY_ON = os.getenv("EARLY", "1") == "1"
EARLY_MC_MIN = env_f("EARLY_MC_MIN", 50_000)
EARLY_CH = int(env_f("EARLY_CH", 2))         # разных каналов за EARLY_WIN минут
EARLY_WIN = env_f("EARLY_WIN", 60)
EARLY_MIN = env_f("EARLY_MIN", 4)            # баллов для карточки 🌱
REVIVAL_ON = os.getenv("REVIVAL", "0") == "1"   # по первому экспорту: 7 карточек, ни одной ×2 — выключено
REV_AGE_MAX_D = env_f("REV_AGE_MAX_D", 45)
REV_MC_MIN, REV_MC_MAX = env_f("REV_MC_MIN", 300_000), env_f("REV_MC_MAX", 1_500_000)
# paws пришла на $1.13M, когда уже выросла ×6 от $170K — за 24 ч больше ×3 от минимума: «опоздали», карточки нет
REV_MAX_RUN = env_f("REV_MAX_RUN", 3)
REV_SURGE = env_f("REV_SURGE", 3)           # объём за час / средний час за сутки
REV_MIN = env_f("REV_MIN", 3)               # баллов для карточки 🧘
MIN_BUYERS_H1 = int(env_f("MIN_BUYERS_H1", 10))  # меньше разных покупателей за час — не рост, а нарисованная цена
MIN_HOLDERS = int(env_f("MIN_HOLDERS", 120))  # меньше держателей — карточки нет (твоё правило)
MIN_LIQ = env_f("MIN_LIQ", 15_000)             # ликвидность меньше $15K — карточки нет (твоё правило)
FAKE_VOL = env_f("FAKE_VOL", 50_000)       # объём за час от $50K…
FAKE_BUYERS = env_f("FAKE_BUYERS", 30)     # …а разных покупателей меньше 30 — накрутка, карточки не будет
BOT_TRADE_USD = env_f("BOT_TRADE_USD", 10)
# живой рынок 11.11: «быстрые» монеты с 17–35 тыс. сделок в час по $1–5 (Trump, NVIDIA, GTA 6 Coin) — все рагнулись
BOT_FARM_TRADES = int(env_f("BOT_FARM_TRADES", 2000))  # 300+ сделок за час по < $10 — боты накручивают число сделок
RULES: dict = {
    "cap_sweet": (lambda f: 300_000 <= f["mc"] <= 1_000_000, env_f("W_CAP_SWEET", 2),
                  lambda f: f"капа {_k(f['mc'])} — лучшая зона для ×5 ($300K–1M)"),
    "cap_edge": (lambda f: 200_000 <= f["mc"] < 300_000 or 1_000_000 < f["mc"] <= 2_000_000, env_f("W_CAP_EDGE", 1),
                 lambda f: f"капа {_k(f['mc'])} — рядом с лучшей зоной"),
    "fast": (lambda f: f["mc"] >= SIGNAL_MCAP and f["age_h"] is not None and f["age_h"] < FAST_H, env_f("W_FAST", 0),   # живой рынок 11–12.11: 100 «быстрых» — ×2 у 13%, раг 86% (大A, POPPER) → 0
             lambda f: f"быстро выросла: {_k(f['mc'])} за {f['age_h'] * 60:.0f} мин после запуска"),
    # чек-лист Lucid Wizard: «объём от $100K за 5 минут» — на истории (от $200K): ×5 у 40% против 19%, рагов 20% против 46%
    "lw_volume": (lambda f: f["mc"] >= SIGNAL_MCAP and (f["vol5m"] or 0) >= LW_VOL5M and not f.get("vol_fake"),
                  env_f("W_VOL5M", 1),
                  lambda f: f"объём большой: {_k(f['vol5m'])} за 5 мин"),
    # защита от искусственного графика (на истории не проверить — нет данных о покупателях; это фильтр, а не плюс)
    "bot_trades": (lambda f: (f["trades_h1"] or 0) >= 300 and f["avg_trade"] is not None and f["avg_trade"] < BOT_TRADE_USD,
                   env_f("W_BOT_TRADES", -2), lambda f: f"бот-сделки: {f['trades_h1']} сделок за час по ~${f['avg_trade']:.0f}"),
    "wash": (lambda f: (f["vol_liq"] or 0) > 10, env_f("W_WASH", -1), lambda f: f"объём в {f['vol_liq']:.0f} раз больше ликвидности — гоняют туда-обратно"),
    "stairs": (lambda f: f["stairs"], env_f("W_STAIRS", -1), "график «лесенкой» без откатов — похоже на бота"),
    # проверка на истории (35 монет, без подглядывания): 2+ ранних кошелька с прошлыми ×5 — ×5 у 45%, раг 9%
    # (без них 22% / 22%). Мало данных и часть таких кошельков — снайперы, поэтому вес осторожный.
    "smart": (lambda f: f["smart"] >= 1, env_f("W_SMART", 1), lambda f: f"умный кошелёк купил рано ({f['smart']})"),
    "smart2": (lambda f: f["smart"] >= 2, env_f("W_SMART2", 1), "2+ умных кошелька"),
    "top_channel": (lambda f: f["top_channels"] >= 1, env_f("W_TOP_CH", 1), lambda f: f"выложил 🏆 топ-канал ({f['top_channels']})"),
    "bad_channel": (lambda f: f["bad_channels"] >= 1 and f["top_channels"] == 0, env_f("W_BAD_CH", -1), "выложил канал, у которого много рагов"),
    "clone": (lambda f: f["clone"], env_f("W_CLONE", -1), "клон: такой тикер уже был"),
    "bad_early": (lambda f: f.get("bad_early", 0) >= 2, env_f("W_BAD_EARLY", -2),
                  lambda f: f"рано купили кошельки из прошлых скамов ({f['bad_early']})"),
    "holds": (lambda f: f.get("hold") == "holds", env_f("W_HOLDS", 1), "держит уровень: 10+ мин не ниже 85% от нового максимума"),
    "concentrated": (lambda f: (f["top10"] or 0) > 40 or (f["top1"] or 0) > 20, env_f("W_CONC", -1),
                     lambda f: f"топ-10 большой: {f['top10'] or 0:.0f}% у десяти кошельков"),
}


def features(coin: dict, data: dict) -> dict:
    """Признаки на момент сигнала (только то, что известно в этот момент)."""
    mc = float(coin.get("mcap_at") or 0)
    f = {"mc": mc}
    liq = coin.get("liq_at")
    f["liq_ratio"] = (float(liq) / mc) if (liq and mc) else None
    f["vol1h_mc"] = float(coin.get("vol_h1_at") or 0) / mc if mc else None
    f["vol5m"] = coin.get("vol_m5_at")
    act = coin.get("act") or {}
    f["buyers_h1"], f["avg_trade"], f["trades_h1"] = act.get("buyers_h1"), act.get("avg_trade"), act.get("trades_h1")
    f["vol_liq"] = float(coin.get("vol_h1_at") or 0) / float(liq) if liq else None
    f["stairs"] = bool((coin.get("chart") or {}).get("stairs"))
    bs = (coin.get("buys_h1_at") or 0), (coin.get("sells_h1_at") or 0)
    f["buy_ratio"] = bs[0] / max(1, bs[1]) if sum(bs) else None
    for k in ("from_high", "ret1h", "ret6h", "vspike"):
        f[k] = (coin.get("chart") or {}).get(k)
    f["age_h"] = coin.get("age_h_at")
    hc = coin.get("hold") or {}
    f["top10"], f["top1"], f["holders"] = hc.get("top10"), hc.get("top1"), hc.get("holders")
    f["channels"] = len(coin.get("posts") or {})
    f["top_channels"] = sum(1 for ch in (coin.get("posts") or {}) if channel_grade(data, ch)[0] == "top")
    f["bad_channels"] = sum(1 for ch in (coin.get("posts") or {}) if channel_grade(data, ch)[0] in ("bad", "spam"))
    f["socials"] = len(coin.get("socials") or []) + int(bool(coin.get("site")))
    f["clone"] = is_clone(data, coin)
    f["smart"] = len(coin.get("smart") or [])
    f["vol_fake"] = vol_fake(coin)
    f["bad_early"] = len(coin.get("bad_early") or [])
    f["hold"] = (coin.get("chart") or {}).get("hold")
    return f


def vol_fake(coin: dict) -> str:
    """Объём похож на накрутку? Пусто — объём настоящий, иначе причина. (идея elixir)"""
    act = coin.get("act") or {}
    vol = float(coin.get("vol_h1_at") or act.get("vol_h1") or 0)   # «объём больше капы» убрано (задание 8)
    if act.get("avg_trade") is not None and act["avg_trade"] < VF_AVG and (act.get("trades_h1") or 0) >= VF_TRADES:
        return f"сделки по ~${act['avg_trade']:.1f} при {act['trades_h1']} за час"
    b, sl = act.get("buyers_h1"), act.get("sellers_h1")
    if b and sl is not None and vol >= FAKE_VOL and sl < VF_SELL_RATIO * b:
        return f"продавцов {sl} при {b} покупателях — продают только свои"
    return ""


def dump_drop(liq: float | None, mc: float | None, share_pct: float | None) -> float | None:
    """Если держатели доли share продадут в пул: падение = 1 − (r / (r + f))², r = (ликв/2)/капа. (идея QuantOrb)"""
    if not liq or not mc or share_pct is None:
        return None
    r, f = (float(liq) / 2) / float(mc), float(share_pct) / 100
    return 1 - (r / (r + f)) ** 2 if r + f > 0 else None


def is_clone(data: dict, coin: dict) -> bool:
    """Тикер большой монеты или такой же тикер у другой монеты за 72 ч, которая была больше."""
    sym = str(coin.get("symbol") or "").upper().lstrip("$")
    if sym in BIG_TICKERS:
        return True
    for a, c in data["coins"].items():
        if a != coin.get("address") and str(c.get("symbol") or "").upper().lstrip("$") == sym \
                and time.time() - float(c.get("ts") or 0) < 72 * 3600 and float(c.get("ts") or 0) < float(coin.get("ts") or time.time()) \
                and float(c.get("mcap_at") or 0) * float(c.get("max") or 1) >= float(coin.get("mcap_at") or 0):
            return True                     # раньше была такая же монета, и она была больше
    return False


def is_pump(c: dict) -> bool:
    lp = (c.get("hold") or {}).get("lp") or {}
    s_ = (str(lp.get("type") or "") + " " + str(c.get("dex") or "") + " " + str(c.get("address") or "")[-4:]).lower()
    return any(k in s_ for k in ("pump", "bonk", "launchlab"))


def score(coin: dict, data: dict) -> tuple[float, list[str], str]:
    """(баллы, за что, фильтр-стоп). Задание 35: жёсткий стоп — только mint/freeze, honeypot и опасные настройки,
    создатель из чёрного списка (подделка — в проверке перед карточкой). Остальное при STRICT_BLOCKS=0 — не блок,
    а 🔴 на карточке (coin["red"]) и строки предупреждений (coin["warns"])."""
    hc = coin.get("hold") or {}
    coin.pop("red", None)
    warns: list[str] = []
    coin["warns"] = warns
    if hc.get("mint") or hc.get("freeze"):
        return 0, [], "mint/freeze: могут допечатать или заморозить"
    if hc.get("danger"):
        return 0, [], "опасная настройка токена: " + ", ".join(hc["danger"][:2])
    cr = hc.get("creator")
    if BAD_ON and cr and cr in BAD["wallets"]:
        return 0, [], f"создатель уже делал скам ({BAD['wallets'][cr]['dead']} раз) — кошелёк в чёрном списке"
    soft: list[str] = []
    nets = hc.get("networks") or {}
    for v, name in ((nets.get("pct"), "сети инсайдеров RugCheck"), (hc.get("insider_pct"), "инсайдеры RugCheck")):
        if v is None:
            continue
        if float(v) > 100:                                # задание 35: больше 100% — ошибка расчёта, не блок
            warns.append(f"❔ {name}: ошибка расчёта ({float(v):.0f}%)")
            log(f"❔ {coin.get('symbol')}: {name} {v}% — больше 100%, сырые данные: сети {nets}, инсайдеров "
                f"{hc.get('insider_n')}, доля {hc.get('insider_pct')}")
        elif float(v) > INSIDER_BLOCK:
            soft.append(f"{name} держат {float(v):.0f}% предложения")
    rf = coin_red(coin)
    if coin.get("bidi"):
        rf = rf or "название с подменой текста (невидимый символ переворачивает буквы)"
    main_like = coin.get("kind") in ("main", "manual")
    if rf:
        soft.insert(0, rf)
    lp = hc.get("lp") or {}
    pump = is_pump(coin)                     # pump.fun / PumpSwap / Bonk сжигают LP сами
    met = "meteora" in (str(lp.get("type") or "") + str(coin.get("dex") or "")).lower()
    young = coin.get("age_h_at") is None or float(coin["age_h_at"]) <= MAX_AGE_H
    coin["flux_risk"] = False
    if lp.get("locked") is not None and not pump and young and float(lp["locked"]) < LP_LOCK_MIN:
        if met:                                           # задание 35: DAMM v2 / DLMM — запирают позицией, не сжиганием
            warns.append(f"ℹ️ пул Meteora: заперто {float(lp['locked']):.0f}% по RugCheck — ликвидность считается иначе")
        elif FLUX_ALLOW and "flux" in str(lp.get("type") or "").lower():
            coin["flux_risk"] = True
        else:
            soft.append(f"создатель может забрать ликвидность: пул {lp.get('type')} сожжён/заблокирован на "
                        f"{float(lp['locked']):.0f}%")
    if coin.get("liq_unknown"):
        warns.append("❔ ликвидность не загрузилась")
    elif coin.get("liq_at") is not None and float(coin["liq_at"]) < BLOCK_LIQ and \
            (float(coin["liq_at"]) >= 100 or coin.get("liq_zero_ok")):
        soft.append(f"ликвидность {_k(coin['liq_at'])} — меньше {_k(BLOCK_LIQ)}, продать почти невозможно")
    if coin.get("kind") in ("market", "dip70", "wallets", "rise", "corridor", "wave2") and MARKET_LIQ_BLOCK and coin.get("liq_at") is not None \
            and float(coin["liq_at"]) < MARKET_LIQ_BLOCK:
        soft.append(f"ликвидность {_k(coin['liq_at'])} меньше {_k(MARKET_LIQ_BLOCK)}")
    if soft:
        if STRICT_BLOCKS and not (main_like and soft[0] == rf):
            return 0, [], soft[0]
        coin["red"] = soft[0]                             # не блок — 🔴 на карточке, решаешь сам
        warns[:0] = ["🔴 " + x for x in soft[1:]]
    return _score_rules(coin, data)


def _score_rules(coin: dict, data: dict) -> tuple[float, list[str], str]:
    """Баллы (только для экспорта) — после блоков."""
    f = features(coin, data)
    coin["feat"] = {k: (round(v, 4) if isinstance(v, float) else v) for k, v in f.items()}
    pts, why, lines = 0.0, [], []
    if coin.get("kind") == "revival":
        avg_h = float(coin.get("vol_h24_at") or 0) / 24
        sx = float(coin.get("vol_h1_at") or 0) / avg_h if avg_h else 0
        t = f"отлежалась {float(coin.get('age_h_at') or 0) / 24:.0f} дн., объём за час ×{sx:.0f} к обычному"
        why.append(t)
        lines.append((0, t))
    rules = {"revival": REV_RULES, "early": EARLY_RULES}.get(coin.get("kind"), RULES)
    for key, (test, w, name) in rules.items():
        try:
            on = test(f)
        except Exception:
            on = False
        if on and w:
            pts += w
            t = name(f) if callable(name) else name
            why.append(f"{t} {w:+g}")
            lines.append((w, t))
    coin["lines"] = lines
    return round(pts, 1), why, ""


def score10(pts: float) -> int:
    """Оценка из 10 для заголовка — пересчёт баллов Hunter (не старая оценка coin_watcher)."""
    return int(max(0, min(10, round(S10_BASE + float(pts or 0) * S10_STEP))))


def grade10(pts: float) -> str:
    s = score10(pts)
    return (f"🟢 Сильный {s}/10" if s >= S10_STRONG else f"🟡 Смотри {s}/10" if s >= S10_WATCH else f"🔴 Риск {s}/10")


def level(pts: float) -> str:
    return "hot" if pts >= CARD_HOT else ("ok" if pts >= CARD_OK else "quiet")


# ===================== КАНАЛЫ =====================
GRADE = {"top": "🏆", "good": "✅", "mid": "➖", "bad": "⛔", "spam": "🌀", "?": "❔"}


def channel_grade(data: dict, ch: str) -> tuple[str, dict]:
    """По монетам, которые канал выложил (итог — от цены ЕГО поста): ×2 у скольких, рагов сколько."""
    st = data["channels"].get(ch) or {}
    calls = [c for c in (st.get("calls") or {}).values() if c.get("done") or c.get("rug") or c.get("max", 1) >= 2]
    hist = st.get("hist")                      # проверка истории канала (если была)
    n = len(calls)
    x2 = sum(1 for c in calls if c["max"] >= 2)
    x5 = sum(1 for c in calls if c["max"] >= 5)
    rug = sum(1 for c in calls if c.get("rug"))
    if n < CH_MIN_N and hist and hist.get("n", 0) >= CH_MIN_N:
        n, x2, x5, rug = hist["n"], hist["x2"], hist["x5"], hist["rug"]
    per_day = st.get("per_day") or 0
    info = {"n": n, "x2": x2, "x5": x5, "rug": rug, "per_day": per_day}
    if per_day > CH_SPAM_DAY:
        return "spam", info
    if n < CH_MIN_N:
        return "?", info
    w, r = x2 / n, rug / n
    if w >= CH_TOP_X2 and r <= CH_TOP_RUG:
        return "top", info
    if w >= CH_OK_X2 and r <= CH_OK_RUG:
        return "good", info
    if r >= 0.4 or w < 0.2:
        return "bad", info
    return "mid", info


def channel_post(data: dict, ch: str, addr: str, ts: float, price: float | None) -> None:
    """Запомнить пост канала: цена на момент поста — от неё считаем, выросло или нет."""
    st = data["channels"].setdefault(ch, {"calls": {}, "days": {}})
    if addr in st["calls"]:
        return
    st["calls"][addr] = {"ts": ts, "p0": price, "max": 1.0, "min": 1.0, "done": False, "rug": False}
    day = datetime.fromtimestamp(ts).strftime("%Y-%m-%d")
    st["days"][day] = int(st["days"].get(day, 0)) + 1
    recent = sorted(st["days"].items())[-7:]
    st["days"] = dict(recent)
    st["per_day"] = sum(v for _, v in recent) / max(1, len(recent))


def channels_update(data: dict, prices: dict, now: float | None = None) -> None:
    """Обновить итоги постов каналов по текущим ценам. Итог фиксируется через 72 ч (или раньше: ×2 / раг)."""
    now = now or time.time()
    for st in data["channels"].values():
        for a, c in st["calls"].items():
            if c.get("done") or not c.get("p0") or a not in prices:
                continue
            if track_price(c, prices[a], c["p0"])[0]:
                c["done"] = True
            elif now - c["ts"] > TRACK_H * 3600:
                c["done"] = True


def channels_line(data: dict, coin: dict) -> str:
    posts = coin.get("posts") or {}
    if not posts:
        return ""
    items = sorted(posts.items(), key=lambda kv: kv[1])
    cnt = Counter(channel_grade(data, ch)[0] for ch, _ in items)
    summ = " ".join(f"{GRADE[g]}{cnt[g]}" for g in ("top", "good", "mid", "bad", "spam", "?") if cnt.get(g))
    tops = [ch for ch, _ in items if channel_grade(data, ch)[0] == "top"][:2]
    ch0, t0 = items[0]
    names = [("⭐" if is_main(ch) else "") + html.escape(ch[:18]) for ch, _ in items[:5]]
    return (f"📣 Писали в {len(items)} ({summ}): " + ", ".join(names) + (" …" if len(items) > 5 else "")
            + f" · первый {html.escape(ch0[:20])} {datetime.fromtimestamp(t0).strftime('%H:%M')}"
            + (" · топ: " + ", ".join(html.escape(c[:18]) for c in tops) if tops else ""))


def is_main(ch: str) -> bool:
    return any(fold(ch).startswith(fold(m)) or fold(m) in fold(ch) for m in MAIN_CHATS)


def channels_text(data: dict) -> str:
    rows = []
    for ch in data["channels"]:
        g, i = channel_grade(data, ch)
        if i["n"]:
            rows.append((g, ch, i))
    order = {"top": 0, "good": 1, "mid": 2, "?": 3, "bad": 4, "spam": 5}
    rows.sort(key=lambda r: (order[r[0]], -(r[2]["x2"] - r[2]["rug"]) / max(1, r[2]["n"])))
    out = [f"📣 Каналы (итог от цены поста; раг — капа ниже {_k(RUG_MCAP)}):"]
    for g, ch, i in rows[:30]:
        out.append(f"{GRADE[g]} {html.escape(ch[:30])}: монет {i['n']} · ×2 {i['x2'] * 100 // max(1, i['n'])}% · "
                   f"×5 {i['x5']} · раг {i['rug'] * 100 // max(1, i['n'])}% · ~{i['per_day']:.0f}/день")
    out.append(f"\n🏆 топ — ×2 у {CH_TOP_X2 * 100:.0f}%+ и рагов ≤ {CH_TOP_RUG * 100:.0f}% · ✅ — ×2 у {CH_OK_X2 * 100:.0f}%+, "
               f"рагов ≤ {CH_OK_RUG * 100:.0f}% · ⛔ — рагов 40%+ или растёт меньше 20% · оценка от {CH_MIN_N} монет.")
    return "\n".join(out) if rows else "📣 По каналам пока нет итогов (нужны сутки-трое)."


# ===================== КАРТОЧКА =====================
def status_line(coin: dict) -> str:
    mx, now_m = float(coin.get("max") or 1), coin.get("now")
    if coin.get("dead"):
        return (f"🏁 слежение закончено: пик ×{mx:.1f}" + (" · раг" if coin.get("rug") else "")
                + (f" ({html.escape(str(coin['end_reason']))})" if coin.get("end_reason") else ""))
    if coin.get("rug"):
        return f"💀 раг: капа ниже {_k(RUG_MCAP)}" + (f" (пик был ×{mx:.1f})" if mx >= 1.3 else "") + " · слежу дальше"
    if now_m is None or (mx < 1.3 and float(now_m) > 0.75):
        return ""
    mc0, now_m = float(coin.get("mcap_at") or 0), float(now_m)
    ic = "🚀" if mx >= 5 else ("📈" if mx >= 2 else ("📉" if now_m < 0.75 else "↗️"))
    return (f"{ic} сейчас ×{now_m:.1f} ({_k(mc0 * now_m)}) · пик ×{mx:.1f} ({_k(mc0 * mx)})"
            + (f" · откат {(1 - now_m / mx) * 100:.0f}%" if mx > now_m * 1.15 else ""))


def card_text(coin: dict, data: dict) -> str:
    """Карточка «как трейдер» (задание 5): заголовок «N из M проверок», блоки 📖 📣 ⚡ 🧠 🛡 простыми словами."""
    lv = coin.get("level")
    kind = {"main": "📣 главная группа", "survivor": "👀 выжившая", "smart": "🧠 кошельки сошлись", "hot": "🔥",
            "fast_holders": coin.get("fast_note") or "🚀 держатели быстро растут", "profile": "⭐ платный профиль",
            "dip_hold": "🪃 дно удержано", "flux_risk": "⚠️ fluxbeam (пробно)", "wave": "👯 новый лидер волны",
            "ok": "👀", "quiet": "▫️ тихо", "revival": "🧘 отлежалась", "early": "🌱 ранняя"}.get(lv, "")
    if source_label(coin):
        kind = source_label(coin)
    hc = coin.get("hold") or {}
    cs = checks(coin, data)
    coin["checks"] = {c["k"]: c["ok"] for c in cs}
    row = " · ".join(x for x in (
        f"📈 {_k(coin.get('mcap_at'))}", f"💧 {_k(coin.get('liq_at'))}" if coin.get("liq_at") else "",
        (f"⏱ {coin['age_h_at']:.1f} ч" if coin["age_h_at"] < 48 else f"⏱ {coin['age_h_at'] / 24:.0f} дн.")
        if coin.get("age_h_at") is not None else "",
        f"👥 {hc['holders']}" if hc.get("holders") else "") if x)
    if lv == "blocked":
        head = f"<b>⛔ Не брать: {html.escape(coin.get('block', ''))}</b>"
    elif coin.get("flux_risk"):
        head = ("<b>⚠️ пул не сожжён (fluxbeam) — создатель может забрать ликвидность</b>\n"
                f"<b>{check_head(cs)}</b>" + (f" · {kind}" if kind else ""))
    else:
        head = f"<b>{check_head(cs)}</b>" + (f" · {kind}" if kind else "") + (" · 👯 клон" if coin.get("clone_of") else "")
    lines = [head, f"<b>{html.escape(str(coin.get('name')))}</b> (${html.escape(str(coin.get('symbol')))})",
             f"<code>{coin['address']}</code>", row]
    if (st := status_line(coin)):
        lines.append(st)
    if (dl := dip_line(data, coin["address"])):
        lines.append(html.escape(dl))
    if (cll := cluster_line(coin.get("clu"))):
        lines.append(html.escape(cll))
    lines.append(html.escape(insider_line(coin)))
    if (ol := own_line(coin)):
        lines.append(html.escape(ol))
    if (nm := chat_mentions(data, coin)):
        lines.append(f"💬 упоминаний в чатах: {nm}")
    if coin.get("wave"):
        lines.append(html.escape(wave_line(coin["wave"])))
    if (cl := coin.get("clone_of")):
        lines.append(f"👯 по ${html.escape(str(coin.get('symbol')))} уже была карточка {cl['h']:g} ч назад: "
                     f"<code>{cl['addr']}</code>, та сейчас ×{cl['x']:.1f}")
    if (dh := coin.get("dip_info")):
        lines.append(html.escape(dip_hold_line(dh)))
    if coin.get("tiny"):
        lines.append("🐜 очень мелкая (капа меньше " + _k(TINY_MC) + ")")
    for r in (coin.get("reasons") or [])[1:]:
        lines.append("➕ " + html.escape(r))

    def grp(g):
        return [("✅ " if c["ok"] else "ℹ️ ") + html.escape(c["t"]) for c in cs if c["g"] == g and c["ok"] is not False]
    # 📖 нарратив
    narr = coin.get("narr") or narr_fallback(coin, data)
    lines += ["", "📖 <b>Нарратив</b>: " + html.escape(narr) if narr else "📖 <b>Нарратив</b>: нет данных",
              "   " + html.escape(theme_word(coin.get("theme")))]
    lines += ["   " + x for x in grp("narr")]
    # 📣 популярность
    pop = []
    if (cl := channels_line(data, coin)):
        pop.append(cl.replace("📣 ", ""))
    ms = (data.get("mentions") or {}).get(coin["address"]) or []
    xs = sorted({m["chat"] for m in ms if is_x_chat(m["chat"])})
    pop.append(f"посты из X: {len(xs)} ({html.escape(', '.join(xs[:2]))})" if xs else "постов из X нет")
    src = str(coin.get("src") or "")
    paid = src.startswith(("dex:профиль", "dex:буст", "dex:топ-бустов")) or float(coin.get("boosts") or 0) > 0
    pop.append("платный профиль / буст DexScreener есть" if paid else "платного профиля DexScreener нет")
    lines += ["📣 <b>Популярность</b>: " + " · ".join(pop)] + ["   " + x for x in grp("pop")]
    lines += ["⚡ <b>Активность</b>:"] + ["   " + x for x in grp("act")]
    w = grp("wal")
    if w:
        lines += ["🧠 <b>Кошельки</b>:"] + ["   " + x for x in w]
    risks = [c for c in cs if c["ok"] is False]
    if risks:
        lines += ["🛡 <b>Риски</b>:"] + ["   ❌ " + html.escape(c["t"]) for c in risks]
    for ln in launch_lines(coin):
        if ln.startswith("ℹ️"):
            lines.append("   " + html.escape(ln))
    a = coin["address"]
    lines += ["", f"<a href='https://dexscreener.com/solana/{a}'>DexScreener</a> · <a href='https://gmgn.ai/sol/token/{a}'>GMGN</a>"
                  f" · <a href='https://x.com/search?q={a}'>X</a>"]
    return "\n".join(lines)


def narr_fallback(coin: dict, data: dict) -> str:
    """ИИ не ответил: название + первые 100 знаков описания или поста."""
    d = (coin.get("desc") or "").strip()
    ms = (data.get("mentions") or {}).get(coin["address"]) or []
    t = d or (ms[0]["snip"] if ms else "")
    return f"{coin.get('name')}" + (f" — {t[:100]}" if t else "")


# ===================== TELEGRAM-БОТ =====================
def tg(method: str, payload: dict) -> dict | None:
    if not BOT_TOKEN or not CHAT_ID:
        return None
    LIMITS["telegram"].wait()
    try:
        r = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}", json=payload, timeout=20)
        j = r.json()
        if not j.get("ok") and "message is not modified" not in str(j.get("description")):
            log(f"❗ Telegram {method}: {j.get('error_code')} {j.get('description')}"
                + (" — проверь TELEGRAM_CHAT_ID и что ты нажал /start в своём боте" if j.get("error_code") in (400, 403) else "")
                + (" — неверный TELEGRAM_BOT_TOKEN" if j.get("error_code") in (401, 404) else ""))
        return j
    except Exception as e:
        log(f"❗ Telegram {method}: нет связи ({type(e).__name__})")
        return None


KEYBOARD = {"keyboard": [[{"text": "Статистика"}, {"text": "Каналы"}, {"text": "Экспорт"}],
                         [{"text": "Сводка"}, {"text": "Знания"}, {"text": "Пропуски"}, {"text": "Фильтры"}],
                         [{"text": "Наблюдаю"}, {"text": "Темы"}, {"text": "Чаты"}, {"text": "Чёрный список"}],
                         [{"text": "Тест ИИ"}, {"text": "📤 Тексты"}, {"text": "Кошельки"}]],
            "resize_keyboard": True}


def send(text: str, silent: bool = False, kb: bool = False, markup: dict | None = None) -> int | None:
    if not BOT_TOKEN or not CHAT_ID:
        log("(без бота) " + re.sub(r"<[^>]+>", "", text)[:300].replace("\n", " | "))
        return None
    p = {"chat_id": CHAT_ID, "text": text[:4000], "parse_mode": "HTML", "disable_web_page_preview": True,
         "disable_notification": silent}
    if kb:
        p["reply_markup"] = KEYBOARD
    if markup:
        p["reply_markup"] = markup
    j = tg("sendMessage", p) or {}
    return (j.get("result") or {}).get("message_id")


# ===================== СИГНАЛ =====================
def evaluate(data: dict, addr: str, inf: dict, src: str, posts: dict | None = None, quiet: bool = False,
             kind: str = "new", key: str | None = None, store: str = "coins") -> dict:
    """Разбор монеты в момент сигнала: держатели, свечи, баллы. Возвращает запись монеты (и шлёт карточку)."""
    coin = {"address": addr, "symbol": inf.get("symbol"), "name": inf.get("name"), "ts": time.time(), "src": src,
            "pair": inf.get("pair"), "price_at": inf.get("price"), "mcap_at": inf.get("mcap"), "liq_at": inf.get("liq"),
            "age_h_at": inf.get("age_h"), "vol_h1_at": inf.get("vol_h1"), "vol_m5_at": inf.get("vol_m5"), "buys_h1_at": inf.get("buys_h1"),
            "sells_h1_at": inf.get("sells_h1"), "socials": inf.get("socials"), "site": inf.get("site"),
            "soc_urls": inf.get("soc_urls") or [], "site_urls": inf.get("site_urls") or [],
            "posts": dict(posts or {}), "max": 1.0, "min": 1.0, "now": 1.0, "kind": kind,
            "vol_h24_at": inf.get("vol_h24"), "chg_h6_at": inf.get("chg_h6"), "dex": inf.get("dex"), "key": key or addr,
            "liq_last": inf.get("liq"), "liq_q_at": inf.get("liq_q"), "bidi": inf.get("bidi"), "quote": inf.get("quote")}
    if coin["liq_at"] is not None and float(coin["liq_at"]) < 100:     # задание 35: $0 — это «нет данных», а не $0
        again = (dex_batch([addr]).get(addr) or {}).get("liq")
        coin["liq_dex2"] = again
        coin["liq_at"] = again if again is not None and float(again) >= 100 else None
        coin["liq_last"] = coin["liq_at"]
    t0 = time.time()
    coin["hold"] = holders_check(addr)
    tm(coin, "RugCheck", t0)
    t0 = time.time()
    hr = holders_rpc(addr)                          # живое число держателей (RugCheck отдаёт старое)
    tm(coin, "держатели", t0)
    if hr is not None:
        coin["hold"]["holders_rc"], coin["hold"]["holders"] = coin["hold"].get("holders"), hr
    if SMART_ON and store == "coins":           # проверка постов чатов — без истории кошельков (долго)
        coin["early"] = early_buyers(addr)
        sm = smart_list(data)
        coin["smart"] = [sm[w] for w in (coin["early"] or []) if w in sm]
        coin["bad_early"] = [w for w in (coin["early"] or []) if w in BAD["wallets"]]
    if inf.get("pair"):
        t0 = time.time()
        coin["chart"] = chart_features(inf["pair"], inf.get("price") or 0, addr)
        coin["act"] = pool_activity(inf["pair"])
        tm(coin, "GeckoTerminal", t0)
        if coin.get("liq_at") is None and (coin["act"] or {}).get("reserve") is not None:
            rv = float(coin["act"]["reserve"])
            if rv >= 100:
                coin["liq_at"] = rv                      # DexScreener не знает ликвидность — берём из GeckoTerminal
            elif coin.get("liq_dex2") is not None:
                coin["liq_at"], coin["liq_zero_ok"] = rv, True   # $0 и у DexScreener (дважды), и у GT — подтверждено
    if coin.get("liq_at") is None:
        coin["liq_unknown"] = True
        a_ = coin["act"] or {}
        if a_.get("buyers_h1") == 0 and (int(coin["hold"].get("holders") or 0) >= 100 or (coin.get("buys_h1_at") or 0) > 0
                                         or (a_.get("trades_h1") or 0) > 0):
            a_["buyers_h1"] = a_["sellers_h1"] = None    # «0 покупателей» при живой монете — нет данных, а не ноль
            a_["no_data"] = True
    coin["boosts"] = inf.get("boosts")
    coin["image"] = inf.get("image")
    coin["h_hour"] = h_hour_of(data, addr)
    pts, why, block = score(coin, data)
    lvl = "blocked" if block else "quiet"           # задание 5: баллы карточку больше не решают
    if not block and kind in ("main", "survivor", "fast_holders", "profile", "dip_hold", "wave", "market", "manual", "dip70",
                              "wallets", "rise", "corridor", "wave2"):
        lvl = kind
    if kind == "revival" and not block:
        lvl = "revival" if pts >= REV_MIN else "quiet"
    if kind == "early" and not block:
        lvl = "early" if pts >= EARLY_MIN else "quiet"
    if kind == "smart" and not block:
        lvl = "smart"                                   # кошельки сошлись: карточка, если фильтры пройдены
    market = not posts and kind in ("new",)
    if store == "coins" and not block:
        coin["theme"] = t = theme_info(data, coin)
        if t and not t["is_leader"] and market and lvl in ("hot", "ok"):
            lvl = "quiet"                               # с рынка — только лидер темы
            why.append("не лидер темы (карточка только лидеру)")
            coin.setdefault("lines", []).append((0, "не лидер темы — карточку получает лидер"))
        hs = (coin.get("chart") or {}).get("hold")
        if market and lvl in ("hot", "ok") and hs == "fake":
            lvl = "quiet"
            why.append("ложный пробой")
            coin.setdefault("lines", []).append((-1, "ложный пробой: за 10 мин после максимума упала больше чем на 30%"))
        elif market and lvl in ("hot", "ok") and hs == "fresh":
            coin["hold_wait"] = time.time()             # максимум только что — карточка, если удержит 10 мин
    coin.update(score=pts, why=why, block=block, level=lvl)
    with _LOCK:
        data[store][key or addr] = coin
    if store != "coins":
        log(f"проверка из чата {coin['symbol']} {_k(coin['mcap_at'])} {src}: {coin['level']} {pts:g} {block or ''}")
        return coin
    log(f"сигнал {coin['symbol']} {_k(coin['mcap_at'])} {src}: {coin['level']} {pts:g} {block or ' · '.join(why)}")
    if coin.get("flux_risk") and coin["level"] == "quiet" and not block and not carded(data, addr) and not MARKET_ENABLED:
        coin["level"] = "flux_risk"                     # fluxbeam (пробно): тихая карточка с предупреждением
        card_send(coin, data, reason="⚠️ пул fluxbeam не сожжён")
        return coin
    if not quiet and coin["level"] in ("hot", "ok", "revival", "early", "smart", "main", "survivor", "fast_holders", "profile") \
            and not coin.get("hold_wait"):
        card_send(coin, data)
    return coin


def signal_ready(inf: dict, from_channel: bool = False) -> bool:
    mc = float(inf.get("mcap") or 0)
    if not (SIGNAL_MCAP <= mc <= SIGNAL_MCAP_MAX):
        return False
    if not from_channel and inf.get("age_h") is not None and inf["age_h"] > MAX_AGE_H:
        return False
    return True


def revival_ready(inf: dict) -> bool:
    if not REVIVAL_ON or inf.get("age_h") is None:
        return False
    if not (MAX_AGE_H < inf["age_h"] <= REV_AGE_MAX_D * 24 and REV_MC_MIN <= inf["mcap"] <= REV_MC_MAX):
        return False
    avg_h = (inf.get("vol_h24") or 0) / 24
    surge = (inf.get("vol_h1") or 0) / avg_h if avg_h else 0
    return surge >= REV_SURGE and (inf.get("chg_h1", 0) >= 20 or inf.get("chg_h6", 0) >= 50) and (inf.get("liq") or 0) >= 30_000


EARLY_RULES: dict = {
    "channels": (lambda f: f["channels"] >= EARLY_CH, 2, lambda f: f"{f['channels']} разных канала выложили за час"),
    "top_channel": (lambda f: f["top_channels"] >= 1, 2, lambda f: f"выложил 🏆 топ-канал ({f['top_channels']})"),
    "spread": (lambda f: f["top10"] is not None and f["top10"] <= 30, 1, lambda f: f"монеты розданы: топ-10 {f['top10']:.0f}%"),
    "real_buyers": (lambda f: (f["buyers_h1"] or 0) >= 100 and (f["avg_trade"] or 0) >= 20, 1,
                    lambda f: f"живые покупатели: {f['buyers_h1']} за час"),
    "socials": (lambda f: f["socials"] >= 1, 1, "есть X/сайт"),
    "bad_channel": RULES["bad_channel"], "bot_trades": RULES["bot_trades"], "wash": RULES["wash"],
    "stairs": RULES["stairs"], "concentrated": RULES["concentrated"], "clone": RULES["clone"],
    "bad_early": RULES["bad_early"],
}


REV_RULES: dict = {
    "holders": (lambda f: (f["holders"] or 0) >= 3000, 1, lambda f: f"много держателей: {f['holders']}"),
    "spread": (lambda f: f["top10"] is not None and f["top10"] <= 30, 1, lambda f: f"монеты розданы: топ-10 {f['top10']:.0f}%"),
    "socials": (lambda f: f["socials"] >= 1, 1, "есть X/сайт"),
    "real_buyers": (lambda f: (f["buyers_h1"] or 0) >= 300 and (f["avg_trade"] or 0) >= 20, 1,
                    lambda f: f"живые покупатели: {f['buyers_h1']} за час"),
    "top_channel": RULES["top_channel"][:2] + (RULES["top_channel"][2],),
    "bot_trades": RULES["bot_trades"], "wash": RULES["wash"], "concentrated": RULES["concentrated"],
}


def market_round(data: dict) -> int:
    """Список слежения пачками: запись монет от $200K (тихо, для статистики), список наблюдения от $70K,
    карточки «👀 выжившая» (задание 5) и монеты главной группы, у которых появился пул."""
    now = time.time()
    u = data["universe"]
    addrs = [a for a, x in u.items() if now - x.get("last", 0) >= 50]
    mw = data["meta"].setdefault("main_wait", {})
    infos = dex_batch(list(dict.fromkeys(addrs + list(mw))))
    n = 0
    for a, w in list(mw.items()):                       # главная группа: пул появился — карточка
        if a in infos:
            mw.pop(a, None)
            main_card(data, a, infos[a], w["ch"], w["ts"])
        elif now - w["ts"] > MAIN_WAIT_H * 3600:
            mw.pop(a, None)
    cands = []
    for a in addrs:
        x = u.get(a)
        if x is None:
            continue
        x["last"] = now
        inf = infos.get(a)
        if not inf:
            x["miss"] = x.get("miss", 0) + 1
            x["dead"] = x["miss"] >= (60 if x.get("posts") else 30)   # нет данных долго — убрать из наблюдения
            continue
        x["miss"] = 0
        x["max_mc"] = max(x.get("max_mc", 0), inf["mcap"])
        dip_seen(data, a, inf.get("mcap"), now, inf.get("liq"), inf)
        if inf.get("age_h") is not None and inf["age_h"] > MAX_AGE_H and not x.get("posts") and not x.get("w0"):
            if revival_ready(inf):                           # старая монета ожила — 🧘 (выключено по умолчанию)
                evaluate(data, a, inf, x.get("src", "market"), x.get("posts"), kind="revival")
                n += 1
            elif inf["age_h"] > REV_AGE_MAX_D * 24 or not REVIVAL_ON:
                x["dead"] = True
            continue
        if not x.get("ev") and a not in data["coins"] and signal_ready(inf, from_channel=bool(x.get("posts"))):
            x["ev"] = True                               # запись для статистики и чёрного списка — без карточки
            evaluate(data, a, inf, x.get("src", "market"), x.get("posts"), quiet=True)
            n += 1
        if (cd := watch_step(data, a, x, inf, now)):
            cands.append(cd)
    if MARKET_ENABLED:
        market_cards(data, infos)                      # задание 21: рынок вместо «выживших» / «держатели растут» / «профиль»
        prof = [cd for cd in cands if cd[0] == "profile"]
        if SIMPLE_MARKET and prof:
            survivors_send(data, prof)                 # задание 43: ⭐ платный профиль DexScreener — снова карточкой
    elif cands:
        survivors_send(data, cands)
    return n


HIT_UP, HIT_DOWN = env_f("HIT_UP", 0.40), env_f("HIT_DOWN", 0.25)


def hit40_update(c: dict, inf: dict) -> None:
    """Задание 20, честная проверка (только экспорт): от цены на момент карточки — что раньше, +40% или −25%;
    и максимум за 24 ч. Ложные смерти — по правилу 3 проверок (track_price/mark_low)."""
    if c.get("card_mid") and not c.get("card_px") and c.get("price_at"):
        c["card_px"] = c["price_at"]                   # задание 43: max_x_24h — у всех карточек
    if not c.get("card_mid") or not c.get("card_px") or not inf or not inf.get("price"):
        return
    # задание 35: множитель — от уже проверенного «сейчас» (та же пара, защита от скачков), а не от цены чужой пары
    x = float(c.get("now") or 1) * float(c.get("price_at") or c["card_px"]) / float(c["card_px"])
    el = time.time() - float(c.get("card_ts") or time.time())
    if el <= 86400:
        c["max_x_24h"] = round(max(float(c.get("max_x_24h") or 1.0), x), 3)
    if c.get("hit_40") in ("да", "нет"):
        return
    if x >= 1 + HIT_UP:
        c["hit_40"], c["hit_minutes"] = "да", round(el / 60)
    elif x <= 1 - HIT_DOWN or c.get("dead"):
        c["hit_40"], c["hit_minutes"] = "нет", round(el / 60)


def track_round(data: dict) -> None:
    """Цены монет с сигналом (до 72 ч) и постов каналов; правка карточек."""
    now = time.time()
    # с карточкой (и не «Скам») — без срока, пока слежение не закончено; остальные — TRACK_H (для статистики)
    coins = [c for c in data["coins"].values() if not c.get("dead") and (
        (c.get("card_mid") and c.get("user_mark") != "scam") or now - float(c.get("ts") or 0) < TRACK_H * 3600)]
    calls = {a for st in data["channels"].values() for a, c in st["calls"].items() if not c.get("done")}
    checks = [c for c in data["tgcheck"].values() if now - float(c.get("ts") or 0) < TRACK_H * 3600 and not c.get("dead")]
    infos = dex_batch(list({c["address"] for c in coins + checks} | calls))
    for c in checks:                  # токены из чатов: следим 20 дней (TRACK_H), даже если фильтр их отсеял
        inf = infos.get(c["address"])
        if not inf or not c.get("price_at"):
            continue
        track_price(c, inf, c["price_at"])
    if len(data["tgcheck"]) > 4000:   # старые проверки (итог уже есть) — вон
        for k in sorted(data["tgcheck"], key=lambda k: data["tgcheck"][k]["ts"])[:len(data["tgcheck"]) - 4000]:
            data["tgcheck"].pop(k, None)
    for c in coins:
        inf = infos.get(c["address"])
        if not inf:                       # DexScreener не ответил / пары нет — «нет данных», а не смерть
            c["miss"] = c.get("miss", 0) + 1
            c["nodata"] = c["miss"] >= 30
            continue
        c["miss"], c["nodata"] = 0, False
        if not c.get("price_at"):
            continue
        if c.get("hold_wait") and not c.get("card_mid") and time.time() - c["hold_wait"] >= HOLD_MIN * 60 + 300:
            c.pop("hold_wait", None)                       # прошло 10+ мин после максимума — удержала или нет
            hs = (chart_features(c["pair"], inf.get("price") or 0, c["address"]) or {}).get("hold") if c.get("pair") else None
            c.setdefault("chart", {})["hold"] = hs
            if hs == "fake" or (hs != "holds" and float(c.get("now") or 1) < HOLD_KEEP):
                c["level"] = "quiet"
                c.setdefault("why", []).append("ложный пробой")
                c.setdefault("lines", []).append((-1, "ложный пробой: после максимума не удержала уровень"))
                log(f"ложный пробой {c.get('symbol')}: карточки нет")
            else:
                pts, why, block = score(c, data)
                c.update(score=pts, why=why, block=block, level="blocked" if block else level(pts))
                if c["level"] in ("hot", "ok"):
                    card_send(c, data)
        old_rug = c.get("rug", False)
        died, old_max = track_price(c, inf, c["price_at"])
        hit40_update(c, inf)
        if c["address"] not in data["universe"]:          # в наблюдении замер уже сделан
            dip_seen(data, c["address"], inf.get("mcap"), None, inf.get("liq"), inf)
        big = any(old_max < x <= c["max"] for x in (2, 3, 5, 10, 20, 50, 100))
        card_edit(c, data, force=big or died or c.get("rug", False) != old_rug)
        if c.get("kind") == "early" and not c.get("upgraded") and signal_ready(inf, from_channel=True):
            c["upgraded"] = True                 # ранняя дошла до $200K — оценить как обычный сигнал (вдруг 🔥)
            new = evaluate(data, c["address"], inf, c.get("src", "tg"), c.get("posts"), key=c["address"] + "#200k")
            new["early_from"] = {k: c.get(k) for k in ("ts", "mcap_at", "price_at", "level", "score")}
    channels_update(data, infos, now)
    rug_sweep(data)
    try:
        if (k := smart_learn(data)):
            log(f"🧠 запомнил ранних покупателей монет ×5: +{k}, умных сейчас {len(smart_list(data))}")
    except Exception as e:
        log(f"умные кошельки: {type(e).__name__} {e}")


# ===================== ФАЙЛ РАГОВ (для разбора: что общего у монет, которые умерли) =====================
RUG_FILE = "раги.csv"
RUG_CRASH = env_f("RUG_CRASH", 0.9)       # упала на 90%+ от пика (как POPPER: $692K → $1.7K) — тоже в файл
RUG_COLS = ["записано", "set", "address", "symbol", "сигнал", "src", "kind", "карточка", "отметка", "оценка10", "баллы",
            "за_что", "фильтр", "капа_сигнал", "ликв_сигнал", "возраст_ч", "держателей", "топ10", "топ1", "покупателей_ч",
            "сделок_ч", "ср_сделка", "умных", "чатов", "главный_чат", "dex", "пул_тип", "пул_заблок_%", "ликв/капа",
            "пик_x", "пик_капа", "мин_до_пика", "мин_до_смерти", "как_умерла", "причина_конца", "address_link"]


def rug_reason(c: dict) -> str | None:
    if c.get("drained"):
        return death_word(c) + (" (ложный икс)" if c.get("fake_x") else "")
    if c.get("rug"):
        return f"раг: капа ниже {_k(RUG_MCAP)}"
    mx, now_m = float(c.get("max") or 1), c.get("now")
    if now_m is not None and mx > 0 and float(now_m) <= mx * (1 - RUG_CRASH):
        return f"обвал −{(1 - float(now_m) / mx) * 100:.0f}% от пика"
    return None


def rug_sweep(data: dict) -> int:
    """Каждую умершую монету (раг, слив пула, обвал −90% от пика) — один раз в раги.csv со всем, что было на сигнале."""
    new = []
    for st, d in (("signal", data["coins"]), ("chat", data["tgcheck"])):
        for c in d.values():
            if c.get("rug_logged"):
                continue
            how = rug_reason(c)
            if how:
                c["rug_logged"] = time.time()
                new.append((st, c, how))
    if not new:
        return 0
    try:
        first = not os.path.exists(RUG_FILE)
        with open(RUG_FILE, "a", newline="", encoding="utf-8-sig" if first else "utf-8") as f:
            w = csv.writer(f)
            if first:
                w.writerow(RUG_COLS)
            for st, c, how in new:
                hc, act = c.get("hold") or {}, c.get("act") or {}
                lp = hc.get("lp") or {}
                posts = c.get("posts") or {}
                mc0, liq0 = float(c.get("mcap_at") or 0), c.get("liq_at")
                t_peak = c.get("max_ts")
                w.writerow([datetime.now().strftime("%d.%m %H:%M"), st, c["address"], c.get("symbol"),
                            datetime.fromtimestamp(c["ts"]).strftime("%d.%m %H:%M"), c.get("src"), c.get("kind"),
                            str(CARD_ICON.get(c.get("level"), c.get("level")) or "") + (" (пришла)" if c.get("card_mid") else ""),
                            c.get("user_mark") or "", score10(c.get("score") or 0), c.get("score"),
                            " · ".join(c.get("why") or []), c.get("block"), mc0, liq0,
                            round(c["age_h_at"], 2) if c.get("age_h_at") is not None else None,
                            hc.get("holders"), hc.get("top10"), hc.get("top1"), act.get("buyers_h1"), act.get("trades_h1"),
                            round(act["avg_trade"], 1) if act.get("avg_trade") is not None else None,
                            len(c.get("smart") or []), len(posts), int(any(is_main(ch) for ch in posts)), c.get("dex"),
                            lp.get("type"), lp.get("locked"), round(float(liq0) / mc0, 3) if liq0 and mc0 else None,
                            round(float(c.get("max") or 1), 2), round(mc0 * float(c.get("max") or 1)),
                            round((t_peak - c["ts"]) / 60) if t_peak else None,
                            round((time.time() - c["ts"]) / 60), how, c.get("end_reason"),
                            f"https://dexscreener.com/solana/{c['address']}"])
    except Exception as e:
        log(f"раги.csv: {type(e).__name__} {e}")
        return 0
    log(f"💀 в {RUG_FILE} записано рагов: {len(new)}")
    return len(new)


# ===================== СТАТИСТИКА / ЭКСПОРТ =====================
def outcome(c: dict) -> str:
    if c["max"] >= 5:
        return "x5"
    if c["max"] >= 2:
        return "x2"
    if c.get("rug"):
        return "rug"
    return "wait" if time.time() - float(c.get("ts") or 0) < TRACK_H * 3600 else "flat"


def plan_result(c: dict) -> float | None:
    """Итог плана сделки по уже известным max/min (грубо, без порядка свечей): для статистики."""
    if c["min"] <= 1 - PLAN_SL and c["max"] < PLAN_TP1:
        return -PLAN_SL
    if c["max"] >= PLAN_TP1:
        rest = max(c["max"] * (1 - PLAN_TRAIL), 1.0) if outcome(c) != "wait" else c.get("now", 1)
        return PLAN_PART * PLAN_TP1 + (1 - PLAN_PART) * rest - 1
    return None if outcome(c) == "wait" else float(c.get("now") or 1) - 1


KIND_NAMES = {"main": "📣 группы", "rise": "🚀 пошёл рост", "market": "📈 пробила $50K", "dip70": "📉 откат", "dip_hold": "🪃 дно удержано",
              "profile": "⭐ профиль", "survivor": "👀 выжившая", "wave2": "🔔 второй виток", "corridor": "🧱 коридор",
              "wallets": "🧠 мои кошельки", "manual": "👤 вручную", "fast_holders": "🚀 держатели растут"}


def success_of(c: dict) -> tuple[bool, bool, bool, bool]:
    """Задание 43: (успех ×2 за 24 ч, сильный ×3 или $1M, отмечен «Скам», раг/слив). «Скам» — провал всегда."""
    mx = float(c.get("max_x_24h") or c.get("max") or 1)
    scam = c.get("user_mark") == "scam"
    rug = bool(c.get("rug") or c.get("drained") or c.get("fake_x"))
    ok = mx >= 2 and not scam and not rug
    strong = ok and (mx >= 3 or float(c.get("mcap_at") or 0) * mx >= 1_000_000)
    return ok, strong, scam, rug


def success_table(data: dict, days: float) -> str:
    now = time.time()
    first: dict = {}
    for c in data["coins"].values():
        if c.get("card_mid") and now - float(c.get("card_ts") or c.get("ts") or 0) <= days * 86400 and \
                (c["address"] not in first or float(c.get("card_ts") or 0) < float(first[c["address"]].get("card_ts") or 0)):
            first[c["address"]] = c
    by: dict = {}
    for c in first.values():
        by.setdefault(KIND_NAMES.get(c.get("kind"), str(c.get("kind") or "?")), []).append(success_of(c))
    if not by:
        return f"За {days:g} дн. карточек нет"
    rows = [f"<b>За {days:g} дн.</b> (успех = ×2 за 24 ч, не «Скам», не раг)"]
    for k, g in sorted(by.items(), key=lambda kv: -len(kv[1])):
        n = len(g)
        rows.append(f"{k}: {n} · успех {sum(x[0] for x in g) * 100 // n}% · сильных {sum(x[1] for x in g)} · "
                    f"скам {sum(x[2] for x in g)} · раг {sum(x[3] for x in g)}")
    return "\n".join(rows)


def stats_text(data: dict) -> str:
    cs = list(data["coins"].values())
    out = ["📊 <b>Статистика</b> (итог от цены сигнала; ложные иксы после слива не считаются)",
           success_table(data, 1), success_table(data, 7), ""]   # задание 43: по типам карточек
    first: dict = {}                                    # одна карточка на монету — первая присланная
    for c in cs:
        if c.get("card_mid") and (c["address"] not in first or c["card_ts"] < first[c["address"]]["card_ts"]):
            first[c["address"]] = c
    kinds = (("⭐ Платный профиль", lambda c: c.get("kind") == "profile"),
             ("📣 Главная группа", lambda c: c.get("kind") == "main" and any(is_main(g) for g in (c.get("posts") or {}))),
             ("💬 Остальные группы папки", lambda c: c.get("kind") == "main" and not any(is_main(g) for g in (c.get("posts") or {}))),
             ("👀 Выжившие", lambda c: c.get("kind") == "survivor"),
             ("🚀 Держатели растут", lambda c: c.get("kind") == "fast_holders"),
             ("🪃 Дно удержано", lambda c: c.get("kind") == "dip_hold"),
             ("⚠️ fluxbeam (пробно)", lambda c: c.get("level") == "flux_risk"),
             ("👯 Новый лидер волны", lambda c: c.get("kind") == "wave"),
             ("📈 Рынок", lambda c: c.get("kind") == "market"))
    out.append("<b>По видам карточек</b> (карточек · ×2 · ×3 · ×5 · выше входа · ниже половины · умерло):")
    for name, f_ in kinds:
        g = [c for c in first.values() if f_(c) and not c.get("fake_x")]
        if g:
            out.append(f"{name}: {len(g)} · ×2 {sum(c['max'] >= 2 for c in g)} · ×3 {sum(c['max'] >= 3 for c in g)} · "
                       f"×5 {sum(c['max'] >= 5 for c in g)} · выше входа "
                       f"{sum(float(c.get('now') or 0) > 1 and not c.get('dead') for c in g)} · ниже половины "
                       f"{sum(float(c.get('now') or 0) < 0.5 for c in g)} · умерло {sum(bool(c.get('dead')) for c in g)}")
    out.append("")
    for name, g in (("📣 Главная группа", [c for c in cs if c.get("level") == "main" or c.get("kind") == "main"]),
                    ("👀 Рынок — выжившие", [c for c in cs if c.get("kind") == "survivor"]),
                    ("🚀 Рынок — держатели быстро растут", [c for c in cs if c.get("kind") == "fast_holders"]),
                    ("▫️ Остальное", [c for c in cs if c.get("kind") not in ("main", "survivor", "fast_holders")])):
        if not g:
            continue
        real = [c for c in g if not c.get("fake_x")]
        cards = sum(1 for c in g if c.get("card_mid"))
        died = sum(1 for c in g if c.get("dead") or c.get("rug") or c.get("drained"))
        hold2 = sum(1 for c in real if float(c.get("now") or 0) >= 2 and not c.get("dead"))
        out.append(f"<b>{name}</b>: монет {len(g)}, карточек {cards} · ×2 {sum(c['max'] >= 2 for c in real)} · "
                   f"×3 {sum(c['max'] >= 3 for c in real)} · ×5 {sum(c['max'] >= 5 for c in real)} · умерло {died} · "
                   f"держат ×2 сейчас {hold2}")
    out.append("")
    for lv, name in (("hot", "🔥 Смотреть"), ("smart", "🧠 Кошельки сошлись"), ("revival", "🧘 Отлежалась"), ("early", "🌱 Ранняя"),
                     ("ok", "👀 Можно"),
                     ("quiet", "▫️ тихо"),
                     ("blocked", "⛔ фильтр")):
        g = [c for c in cs if c.get("level") == lv]
        done = [c for c in g if outcome(c) != "wait"]
        if not g:
            continue
        n = max(1, len(done))
        cnt = Counter(outcome(c) for c in done)
        pr = [r for r in (plan_result(c) for c in done) if r is not None]
        out.append(f"{name}: {len(g)} монет, с итогом {len(done)} · ×5+ {cnt['x5'] * 100 // n}% · ×2+ "
                   f"{(cnt['x5'] + cnt['x2']) * 100 // n}% · раг {cnt['rug'] * 100 // n}%"
                   + (f" · план сделки в среднем {sum(pr) / len(pr) * 100:+.0f}%" if pr else ""))
    sm = [c for c in cs if c.get("smart") and outcome(c) != "wait"]
    if sm:
        n = len(sm)
        out.append(f"🧠 С умными кошельками среди первых: {n} · ×5+ {sum(outcome(c) == 'x5' for c in sm) * 100 // n}% · "
                   f"раг {sum(outcome(c) == 'rug' for c in sm) * 100 // n}% · умных сейчас {len(smart_list(data))}")
    out += dip_stats(data)
    src_rows: dict = {}                                     # задание 29: по источникам
    for c in first.values():
        k = {"market": "📈 рынок", "dip70": "🪃 откат 70%", "wallets": "🧠 мои кошельки", "manual": "👤 вручную"}.get(
            c.get("kind"), ("📣 " + (group_of(c) or "группа")) if c.get("kind") == "main" else "другие")
        src_rows.setdefault(k, []).append(c)
    for k, g in sorted(src_rows.items(), key=lambda kv: -len(kv[1])):
        h = sum(1 for c in g if c.get("hit_40") == "да")
        out.append(f"{k}: карточек {len(g)} · +40% раньше −25%: {h} ({h * 100 // max(1, len(g))}%) · ×2 {sum(c['max'] >= 2 for c in g)}")
    own = [c for c in first.values() if own_buyers(c)]
    rest = [c for c in first.values() if not own_buyers(c)]
    if own:
        f2 = lambda g: (sum(c["max"] >= 2 for c in g) * 100 // max(1, len(g)), sum(bool(c.get("dead")) for c in g) * 100 // max(1, len(g)))   # noqa: E731
        a2, ad = f2(own)
        b2, bd = f2(rest)
        out.append(f"🧠 Карточки, где купили свои кошельки: {len(own)} — ×2 {a2}%, умерло {ad}% | остальные: {len(rest)} — "
                   f"×2 {b2}%, умерло {bd}%")
    sc = [c for c in cs if c.get("user_mark") == "scam"]
    gd = [c for c in cs if c.get("user_mark") == "good"]
    if sc or gd:
        sc_rug = sum(1 for c in sc if c.get("rug") or c.get("drained"))
        sc_done = sum(1 for c in sc if outcome(c) != "wait" or c.get("drained"))
        out.append(f"💀 Ты отметил скамом: {len(sc)} · из них правда рагнулись {sc_rug}"
                   + (f" ({sc_rug * 100 // max(1, sc_done)}% из {sc_done} с итогом)" if sc_done else "")
                   + (f" · а выросли ×2+ {sum(c['max'] >= 2 for c in sc)}" if any(c["max"] >= 2 for c in sc) else ""))
        if gd:
            out.append(f"👍 Отметил гудом: {len(gd)} · ×2+ {sum(c['max'] >= 2 for c in gd)} · ×5+ {sum(c['max'] >= 5 for c in gd)}"
                       f" · раг {sum(bool(c.get('rug')) for c in gd)}")
    if (sw := swatch_text(data)):
        out.append(html.escape(sw))
    if BAD["wallets"]:
        out.append(f"🚫 Чёрный список: {len(BAD['wallets'])} кошельков")
    fk = sum(1 for c in cs if c.get("fake_x") or c.get("drained"))
    if fk:
        out.append(f"🚰 Слив пула (ложные иксы считаются рагом): {fk}")
    day = [c for c in cs if time.time() - float(c.get("card_ts") or 0) < 86400]
    out.append(f"Карточек за сутки: {len(day)} · следит за молодыми монетами: {len(data['universe'])}")
    if ERRS:
        out.append("Ошибки запросов: " + ", ".join(f"{k} ×{v}" for k, v in ERRS.most_common(4)))
    return "\n".join(out)


CARD_ICON = {"market": "market", "hot": "🔥", "ok": "👀", "revival": "🧘", "early": "🌱", "smart": "🧠", "quiet": "тихо", "blocked": "фильтр",
             "main": "📣", "survivor": "👀", "fast_holders": "fast_holders", "dip_hold": "dip_hold", "profile": "profile",
             "flux_risk": "flux_risk", "wave": "wave"}


def export(data: dict, path: str = "hunter_export.csv") -> str:
    try:
        rank_csv(data)                                  # задание 28: все кандидаты рынка с рейтингом — отдельным файлом
        silent_csv(data)                                # задание 31: тихая запись — отдельным файлом
        m38_csv(data)                                   # задание 38: честный счёт по всем монетам от $50K
        wave2_csv(data)                                 # задание 41: второй виток
        pm_csv(data)                                    # задание 42: скачки ставок (set=pm)
    except Exception as e:
        log(f"{RANK_FILE}: {e}")
    """Всё на момент сигнала + итог — чтобы потом проверить, какие баллы работают."""
    fk = sorted({k for c in data["coins"].values() for k in (c.get("feat") or {})})
    cols = ["set", "address", "symbol", "time", "src", "kind", "card", "sent", "score", "score10", "why", "block",
            "mcap_at", "liq_at", "age_h_at", "holders", "top10", "top1", "buyers_h1", "sellers_h1", "trades_h1",
            "avg_trade", "smart_n", "smart", "channels", "main_chat", "run24",
            "max", "min", "now", "rug", "dead", "drained", "fake_x", "end_reason", "user_mark", "outcome", "сколько_раз_видели",
            "причины_карточки", "с_первого_появления_x", "flux_risk", "волна_клонов", "ai_score", "ai_reason",
            "cluster_max_pct", "cluster_total_pct", "cluster_count", "bundle_pct", "bundle_hold_pct",
            "insider_count", "insider_pct", "creator_pct", "rc_risks", "hit_40", "hit_minutes", "max_x_24h",
            "own_wallets", "own_converge", "kol_converge",
            "verdict", "verdict_reason", "farm_wallets", "farm_pct", "fresh_pct", "buy_sell_ratio_1h", "liq_cap_ratio",
            "bundle_transferred", "soc_x_type", "soc_x_handle", "soc_x_age", "soc_tg", "soc_site", "soc_named_as_coin",
            "soc_reused_n", "soc_famous", "fee_ratio", "terminal_share", "micro_share", "dev_tokens",
            "smart_hold", "kol_bought", "kol_transfer_in", "market_score", "market_rank",
            "source", "mode", "fake_suspect", "original_addr", "x_caller", "x_caller_time", "mc_at_call", "dip_pct", "dip_hold_min",
            "buyers_1h", "vol_1h", "holders_delta_1h", "my_wallets_in", "my_wallets_out",
            "attention_15m", "attention_1h", "attention_up", "original", "meta", "meta_grown", "stream", "x_fresh", "caller",
            "dip_hours", "vol_ratio_bottom", "holders_delta_6h", "lower_highs", "second_wave", "dip_why", "max_from_bottom",
            "insiders_share_pct", "reward_token", "transfer_fee_pct", "fee_can_change", "quote",
            "hold", "vol_fake", "bad_early", "creator", "creator_bad", "theme_rank", "theme_n", "theme_leader",
            "dump_top10_pct", "launch_snipe_pct", "creator_sold"]
    # задание 5, п.6: держатели и цена через 15/30/60/120 мин после первого появления, пик и когда; все ✅/❌
    snap_cols = [f"{k}_{m}м" for m in SNAP_MINS for k in ("держ", "капа", "цена")]
    ck_keys = ["holders", "trade2", "avg", "botfarm", "vol", "peak", "hold", "smart", "top1", "top10", "insiders",
               "bad_early", "snipe", "creator", "liq", "drawn", "copycat", "inpool", "run24", "dump", "dump1", "theme"]
    extra = ["первое_появление", "держ_при_входе", "пик_капа_набл", "пик_через_мин", "выжившая"] + snap_cols \
        + ["проверок_✅", "проверок_всего"] + ["ck_" + k for k in ck_keys] \
        + ["dip_n", "dip_time", "dip_cap", "dip_max", "dip_min", "dip_now", "dip_peak_min", "dip_dead", "dip_held"]
    wlx = {**(data.get("wl") or {}), **data["universe"]}

    def extra_vals(c: dict | None, a: str) -> list:
        x = wlx.get(a) or {}
        sn = x.get("snaps") or {}
        row = [datetime.fromtimestamp(x["first"]).strftime("%d.%m %H:%M") if x.get("first") else "", x.get("h0"),
               x.get("pk"), round((x["pk_ts"] - x["first"]) / 60) if x.get("pk_ts") and x.get("first") else "",
               x.get("surv_why") or ("да" if isinstance(x.get("surv"), float) else "")]
        for m in SNAP_MINS:
            z = sn.get(str(m)) or {}
            row += [z.get("h"), z.get("mc"), z.get("p")]
        st = (data.get("dips") or {}).get(a) or {}
        dip = ([st["n"], datetime.fromtimestamp(st["t"]).strftime("%d.%m %H:%M"), round(st["cap"]),
                round(st["max"] / st["cap"], 2), round(st["min"] / st["cap"], 3), round(st["now"] / st["cap"], 3),
                round((st["max_ts"] - st["t"]) / 60), int(bool(st.get("dead"))),
                {True: "удержала", False: "провалилась"}.get(st.get("held"), "ждём")] if st.get("n") and not st.get("bad")
               else ([st["n"]] + ["нет данных"] * 8 if st.get("n") else [""] * 9))
        if c is None:
            return row + ["", ""] + [""] * len(ck_keys) + dip
        try:
            cs = {k["k"]: k["ok"] for k in checks(c, data)}
        except Exception:
            cs = {}
        n = [v for v in cs.values() if v is not None]
        return row + [sum(1 for v in n if v), len(n)] + [{True: "✅", False: "❌"}.get(cs.get(k), "") for k in ck_keys] + dip
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(cols + extra + ["f_" + k for k in fk])
        allr = [("signal", c) for c in data["coins"].values()] + [("chat", c) for c in data["tgcheck"].values()]
        seen = Counter(c["address"] for _, c in allr)
        best: dict = {}                                  # одна строка на монету: карточка > разбор рынка > чат
        for st, c in allr:
            rank = (bool(c.get("card_mid")), st == "signal", -float(c["ts"]))
            if c["address"] not in best or rank > best[c["address"]][0]:
                best[c["address"]] = (rank, st, c)
        rows = [(st, c) for _, st, c in best.values()]
        known = set(best)
        for row in wave2_rows(data, cols, extra):           # задание 41: «второй виток» — отдельные строки
            w.writerow(row)
        for a, s_ in (data.get("mkt_skip") or {}).items():   # задание 21: не попали в карточки из-за лимита 8/час
            if a not in known:
                w.writerow(["skip", a, s_.get("sym"), datetime.fromtimestamp(s_["first"]).strftime("%d.%m %H:%M"),
                            "рынок: " + "/".join(s_.get("feeds") or []), "market", "", 0]
                           + [""] * (cols.index("mcap_at") - 8) + [s_.get("mcap"), s_.get("liq")]
                           + [""] * (len(cols) - cols.index("mcap_at") - 2) + [""] * len(extra) + [f"skip_reason={s_.get('reason')}" + (f" ({s_['why']})" if s_.get("why") else "")])
                known.add(a)
        for a, x in wlx.items():                       # список наблюдения без разбора — тоже в экспорт
            if (x.get("w0") or ((data.get("dips") or {}).get(a) or {}).get("n")) and a not in known:
                w.writerow(["watch", a, x.get("sym"), datetime.fromtimestamp(x["first"]).strftime("%d.%m %H:%M"), x.get("src")]
                           + [""] * (len(cols) - 5) + extra_vals(None, a))
        for st, c in sorted(rows, key=lambda r: r[1]["ts"]):
            hc, act = c.get("hold") or {}, c.get("act") or {}
            posts = c.get("posts") or {}
            w.writerow([st, c["address"], c.get("symbol"), datetime.fromtimestamp(c["ts"]).strftime("%d.%m %H:%M"), c.get("src"),
                        c.get("kind"), CARD_ICON.get(c.get("level"), c.get("level")), int(bool(c.get("card_mid"))),
                        c.get("score"), score10(c.get("score") or 0), " · ".join(c.get("why") or []), c.get("block"),
                        c.get("mcap_at"), c.get("liq_at"),
                        round(c["age_h_at"], 2) if c.get("age_h_at") is not None else None,
                        hc.get("holders"), hc.get("top10"), hc.get("top1"), act.get("buyers_h1"), act.get("sellers_h1"),
                        act.get("trades_h1"), round(act["avg_trade"], 1) if act.get("avg_trade") is not None else None,
                        len(c.get("smart") or []), "; ".join(c.get("smart") or []), len(posts),
                        int(any(is_main(ch) for ch in posts)),
                        round((c.get("chart") or {}).get("run24") or 0, 2) or None,
                        round(c["max"], 2), round(c["min"], 3), round(float(c.get("now") or 0), 3), int(bool(c.get("rug"))),
                        int(bool(c.get("dead"))), int(bool(c.get("drained"))), int(bool(c.get("fake_x"))),
                        c.get("end_reason"), c.get("user_mark") or "", outcome(c), seen[c["address"]],
                        " | ".join(c.get("reasons") or []), round(rf, 2) if (rf := run_first(data, c)) else "",
                        int(bool(c.get("flux_risk"))),
                        (f"{c['wave']['n']} монет, {c['wave'].get('rank') or '-'}-я" if c.get("wave") else ""),
                        ((c.get("ai") or {}).get("оценка_1_10") if (c.get("ai") or {}).get("оценка_1_10") is not None
                         else (f"ошибка: {c['ai_err']}" if c.get("ai_err") else ("ошибка: ИИ не запрашивали" if c.get("card_mid") else ""))),
                        str((c.get("ai") or {}).get("почему") or (f"ошибка: {c['ai_err']}" if c.get("ai_err") else ""))[:200],
                        (c.get("clu") or {}).get("max_pct", ""), (c.get("clu") or {}).get("total_pct", ""),
                        (c.get("clu") or {}).get("count", ""), bundle_cell(c, "bundle_pct"), bundle_cell(c, "bundle_hold"),
                        hc.get("insider_n") if hc.get("insider_n") is not None else hc.get("insiders", ""),
                        hc.get("insider_pct", "нет данных" if c.get("card_mid") else ""), hc.get("creator_pct", ""),
                        "; ".join(hc.get("rc_risks") or []),
                        (c.get("hit_40") or "ждём") if c.get("card_mid") else "", c.get("hit_minutes", ""),
                        c.get("max_x_24h") or (round(float(c.get("max") or 1), 2) if c.get("card_mid") else ""),
                        len(own_buyers(c)), "да" if own_converge(c) else "нет",
                        "да" if c["address"] in (data["meta"].get("kol") or {}) else "нет",
                        *export_24(c, data),
                        {"holds": "держит уровень", "fake": "ложный пробой", "fresh": "ждала"}.get(
                            (c.get("chart") or {}).get("hold"), ""), vol_fake(c) if c.get("act") else "",
                        len(c.get("bad_early") or []), hc.get("creator"), int(hc.get("creator") in BAD["wallets"]),
                        (c.get("theme") or {}).get("rank"), (c.get("theme") or {}).get("n"),
                        int(bool((c.get("theme") or {}).get("is_leader"))) if c.get("theme") else "",
                        round(dd * 100) if (dd := dump_drop(c.get("liq_at"), c.get("mcap_at"), hc.get("top10"))) is not None else "",
                        (c.get("launch") or {}).get("snipe_pct"),
                        "" if not (c.get("launch") or {}).get("creator_bought_pct") else int(not (c.get("launch") or {}).get("creator_bal"))]
                       + extra_vals(c, c["address"]) + [(c.get("feat") or {}).get(k) for k in fk])
    return os.path.abspath(path)


# ===================== ПРОВЕРКА ИСТОРИИ КАНАЛА =====================
def history_check(posts: list[tuple[float, str]]) -> dict:
    """posts [(время, текст)] → что стало с монетами от цены поста (по 5-мин свечам GeckoTerminal)."""
    seen, calls = set(), []
    for ts, txt in sorted(posts):
        for a in SOL_RE.findall(txt or ""):
            if len(a) >= 32 and a not in seen and a not in SKIP_MINTS:
                seen.add(a)
                calls.append((ts, a))
    calls = calls[-40:]
    infos = dex_batch([a for _, a in calls])
    n = x2 = x5 = rug = 0
    for ts, a in calls:
        inf = infos.get(a)
        if not inf:                      # пары уже нет нигде — почти всегда раг
            n += 1
            rug += 1
            continue
        cs = candles_5m(inf["pair"], before=ts + 72 * 3600, token=a)
        b = [c for c in cs if c[0] <= ts]
        af = [c for c in cs if c[0] > ts]
        if not b or not af or not b[-1][4]:
            continue
        p0 = b[-1][4]
        mx = max(c[2] for c in af) / p0
        supply = inf["mcap"] / inf["price"] if inf.get("price") else 0
        low = sorted(c[3] for c in af)[min(2, len(af) - 1)]
        n += 1
        x2 += mx >= 2
        x5 += mx >= 5
        rug += bool(supply and low * supply < RUG_MCAP and mx < 2)
    days = max(1.0, (time.time() - calls[0][0]) / 86400) if calls else 1.0
    return {"n": n, "x2": x2, "x5": x5, "rug": rug, "per_day": len(calls) / days, "ts": time.time()}


# ===================== РАЗБОР ПРИСЛАННОГО АДРЕСА =====================
def manual_check(data: dict, addr: str) -> str:
    inf = dex_batch([addr]).get(addr)
    if not inf:
        return f"<code>{addr}</code>: нет данных DexScreener (монета мертва или ещё без пула)."
    old = data["coins"].get(addr)
    kind = "revival" if (inf.get("age_h") or 0) > MAX_AGE_H else "new"
    coin = evaluate(data, addr, inf, "ты", (old or {}).get("posts"), quiet=True, kind=kind) if not old else old
    if old:                                        # уже в базе — пересчёт баллов с текущими держателями
        coin["hold"] = holders_check(addr)
        pts, why, block = score(coin, data)
        coin.update(score=pts, why=why, block=block, level="blocked" if block else level(pts))
    return card_text(coin, data)


# ===================== ИИ (из coin_watcher: Groq, запасной — Google) =====================
_AI_URL = {
    "groq": "https://api.groq.com/openai/v1/chat/completions",
    "gemini": "https://generativelanguage.googleapis.com/v1beta/openai/chat/completions",
    "openrouter": "https://openrouter.ai/api/v1/chat/completions",
}
_AI_MODEL_DEFAULT = {"groq": "openai/gpt-oss-120b", "gemini": "gemini-2.5-flash",
                     "openrouter": "meta-llama/llama-3.3-70b-instruct:free"}
AI_ON = (bool(AI_KEY) and AI_PROVIDER in _AI_URL) or bool(AI_SEARCH_KEY)
_AI_SYSTEM = (
    "Ты помощник трейдера мемкоинов на Solana. Тебе дают сообщения из Telegram-каналов и групп. "
    "Отвечай по-русски, коротко и по делу, без воды. Будь скептичен: колл-каналы часто шиллят и продают на своих же "
    "покупателях. Не выдумывай фактов, которых нет в тексте; если не уверен — так и скажи. Не давай финансовых "
    "гарантий. Адреса монет переписывай точно."
)
_AI = {"provider": AI_PROVIDER if (AI_KEY and AI_PROVIDER in _AI_URL) else "gemini",
       "key": AI_KEY if (AI_KEY and AI_PROVIDER in _AI_URL) else AI_SEARCH_KEY,
       "model": AI_MODEL or "", "picked": set(), "dead": set(), "last_err": "", "fallback_done": False}
_AI["model"] = _AI["model"] or _AI_MODEL_DEFAULT.get(_AI["provider"], "")
_MODEL_PREF = ("gpt-oss-120b", "llama-4-maverick", "llama-4-scout", "llama-3.3-70b", "qwen3", "qwen", "kimi",
               "gpt-oss-20b", "llama-3.1-8b")
_SKIP_MODEL = ("whisper", "tts", "guard", "embed", "vision", "image", "audio", "live", "lite", "aqa", "learnlm",
               "gemma", "robotics", "computer-use", "native")
_AI_TIMES: list = []
_AI_PAUSE = {"until": 0.0}
_AI_LOCK = threading.Lock()

LESSONS_FILE = "уроки.txt"
_DEFAULT_LESSONS = """# Уроки для ИИ: твои наблюдения. ИИ учитывает их в сводках и пересказе монет.
# Пиши одну мысль в строке. Строки с # не читаются. Меняй и дописывай когда угодно — перезапуск не нужен.
Много кошельков с почти одинаковой долей (например 10 штук по 0.55%) — это бандл, один человек.
Инсайдеры или снайперы больше 50% — почти всегда слив, даже если топ-10 выглядит нормально.
Дев, запустивший тысячи монет, — серийный запускальщик, его монеты живут недолго.
Твиты KOL часто приходят на пике, после них цена падает — это скорее сигнал выхода, чем входа.
Колл-каналы часто постят уже после первого роста; ранний вход — до них.
Ликвидность меньше 3% от капы — продать почти невозможно, высокий риск.
Каналы с платным VIP и мало просмотров к подписчикам — накрутка, их «up 2X» — реклама.
"""
KNOWLEDGE_FILE = "знания.txt"
KNOWLEDGE_MAX = 7000          # больше — ИИ сам сжимает файл до главного


def load_lessons() -> str:
    """Читает уроки при каждом запросе — можно править файл на ходу."""
    try:
        if not os.path.exists(LESSONS_FILE):
            with open(LESSONS_FILE, "w", encoding="utf-8") as f:
                f.write(_DEFAULT_LESSONS)
        with open(LESSONS_FILE, "r", encoding="utf-8") as f:
            lines = [ln.strip() for ln in f if ln.strip() and not ln.strip().startswith("#")]
        return "\n".join(f"- {ln}" for ln in lines)[:2500]
    except Exception:
        return ""


def load_knowledge() -> str:
    try:
        with open(KNOWLEDGE_FILE, "r", encoding="utf-8") as f:
            lines = [ln.strip() for ln in f if ln.strip() and not ln.strip().startswith("#")]
        return "\n".join(lines)[-2500:]
    except Exception:
        return ""


def _ver(name: str) -> tuple:
    nums = re.findall(r"\d+(?:\.\d+)?", name)
    return tuple(float(n) for n in nums[:2]) if nums else (0.0,)


def pick_model(provider: str, key: str) -> str | None:
    """Модель пропала — спрашиваем у сервиса список доступных и берём самую подходящую."""
    base = _AI_URL[provider].rsplit("/chat/completions", 1)[0]
    try:
        r = requests.get(base + "/models", timeout=20, headers={"Authorization": f"Bearer {key}"})
        ids = [m.get("id", "") for m in (r.json().get("data") or [])] if r.status_code == 200 else []
    except Exception:
        ids = []
    ids = [i for i in ids if i not in _AI["dead"] and not any(x in i.lower() for x in _SKIP_MODEL)]
    if provider == "openrouter":
        ids = [i for i in ids if i.endswith(":free")]
    if provider == "gemini":
        fl = [i for i in ids if "flash" in i.lower()]
        fl.sort(key=lambda i: ("preview" not in i.lower() and "exp" not in i.lower(), _ver(i)), reverse=True)
        return fl[0].replace("models/", "") if fl else None
    for pref in _MODEL_PREF:
        hit = next((i for i in ids if pref in i.lower()), None)
        if hit:
            return hit
    return ids[0] if ids else None


def _switch_to_google(reason: str) -> bool:
    if _AI["fallback_done"] or not AI_SEARCH_KEY or _AI["provider"] == "gemini":
        return False
    _AI["fallback_done"] = True
    m = pick_model("gemini", AI_SEARCH_KEY)
    if not m:
        return False
    log(f"ИИ: {reason} — переключаюсь на Google ({m}) с ключом AI_SEARCH_KEY")
    _AI.update(provider="gemini", key=AI_SEARCH_KEY, model=m)
    return True


GROQ_TRIES = int(env_f("GROQ_TRIES", 5))
GROQ_WAIT_DEFAULT = env_f("GROQ_WAIT_DEFAULT", 60)
GROQ_TEST_PAUSE = env_f("GROQ_TEST_PAUSE", 20)
_GROQ_LOCK = threading.Lock()                           # задание 33: не больше 1 запроса к Groq одновременно


def _retry_after(r) -> float:
    """Сколько ждать после 429: заголовок retry-after (секунды), иначе x-ratelimit-reset-* («7.6s», «1m2s»), иначе 60."""
    h = r.headers or {}
    v = h.get("retry-after")
    try:
        if v:
            return max(1.0, float(v))
    except ValueError:
        pass
    for k in ("x-ratelimit-reset-requests", "x-ratelimit-reset-tokens"):
        m = re.fullmatch(r"(?:(\d+)m)?(?:([\d.]+)s)?(?:(\d+)ms)?", str(h.get(k) or "").strip())
        if m and any(m.groups()):
            return max(1.0, float(m.group(1) or 0) * 60 + float(m.group(2) or 0) + float(m.group(3) or 0) / 1000)
    return GROQ_WAIT_DEFAULT


def groq_post(url: str, body: dict, key: str, timeout: float, what: str = "ИИ"):
    """Запрос к ИИ по одному (очередь). 429 — ждать retry-after и повторить тот же запрос, до 5 попыток.
    В лог — размер запроса в символах и токенах (по ответу Groq). Возвращает (ответ или None, причина)."""
    size = sum(len(str(m.get("content") or "")) for m in body.get("messages") or [])
    with _GROQ_LOCK:
        for k in range(1, GROQ_TRIES + 1):
            try:
                r = requests.post(url, json=body, timeout=timeout,
                                  headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json"})
            except Exception as e:
                return None, ("таймаут" if "imeout" in type(e).__name__ else f"нет связи ({type(e).__name__})")
            if r.status_code == 429:
                w = min(_retry_after(r), 300)
                log(f"Groq 429, жду {w:.0f} сек, попытка {k}/{GROQ_TRIES}")
                if k < GROQ_TRIES:
                    time.sleep(w)
                continue
            try:
                u = (r.json() or {}).get("usage") or {}
            except Exception:
                u = {}
            log(f"{what}: запрос {size} симв. (~{size // 3} ток.)" + (f", Groq: запрос {u.get('prompt_tokens')} ток., ответ "
                                                                     f"{u.get('completion_tokens')}" if u else ""))
            return r, ""
        return None, f"лимит Groq, {GROQ_TRIES} попыток"


def ai_chat(prompt: str, max_tokens: int = 700) -> str | None:
    """Один запрос к бесплатному ИИ. None — если ИИ выключен или не ответил (причина — в _AI['last_err'])."""
    if not AI_ON:
        return None
    with _AI_LOCK:
        now = time.time()
        _AI_TIMES[:] = [t for t in _AI_TIMES if now - t < 3600]
        if len(_AI_TIMES) >= AI_PER_HOUR:
            _AI["last_err"] = f"свой лимит {AI_PER_HOUR} запросов ИИ в час исчерпан"
            return None
        _AI_TIMES.append(now)
    sysmsg = _AI_SYSTEM + ("\n\nУроки владельца (его наблюдения — учитывай их):\n" + les
                           if (les := load_lessons()) else "") + (
        "\n\nЗнания, собранные из каналов (не проверены, могут быть шиллом — учитывай осторожно):\n" + kn
        if (kn := load_knowledge()) else "")
    extra_ok = True
    for i in range(5):
        model = _AI["model"]
        body = {"model": model, "messages": [{"role": "system", "content": sysmsg}, {"role": "user", "content": prompt}],
                "max_tokens": max_tokens, "temperature": 0.2}
        if "gpt-oss" in model.lower() or "thinking" in model.lower():
            body["max_tokens"] = max_tokens + 800   # «думающим» моделям нужен запас на рассуждения
            if extra_ok:
                body["reasoning_effort"] = "low"
        r, why = groq_post(_AI_URL[_AI["provider"]], body, _AI["key"], 90, "ИИ сводка")
        if r is None:
            _AI["last_err"] = why
            log(f"ИИ: {why}")
            if why.startswith("лимит"):
                return None
            if i >= 1 and _switch_to_google("Groq недоступен по сети"):
                continue
            time.sleep(5)
            continue
        txt = r.text[:300]
        if r.status_code == 400 and "reasoning" in txt.lower() and extra_ok:
            extra_ok = False
            continue
        if r.status_code in (400, 404) and "model" in txt.lower() and model not in _AI["picked"]:
            _AI["picked"].add(model)
            _AI["dead"].add(model)
            new = pick_model(_AI["provider"], _AI["key"])
            if new and new != model:
                log(f"ИИ: модель «{model}» недоступна, переключаюсь на «{new}»")
                _AI["model"] = new
                continue
        if r.status_code in (401, 403) and _switch_to_google(f"Groq не пускает (ответ {r.status_code})"):
            continue
        if r.status_code != 200:
            _AI["last_err"] = f"ответ {r.status_code}"
            log(f"ИИ: ответ {r.status_code}")
            if _switch_to_google(f"ошибка {r.status_code}"):
                continue
            return None
        try:
            content = ((r.json().get("choices") or [{}])[0].get("message") or {}).get("content")
        except Exception:
            content = None
        if content and content.strip():
            _AI["last_err"] = ""
            return content
        _AI["last_err"] = "пустой ответ (модель не уложилась в лимит слов)"
        max_tokens += 600
    return None


def update_knowledge(digest: str) -> int:
    """Из свежей сводки ИИ выписывает долговечные знания (не новости дня) и копит их в знания.txt."""
    have = load_knowledge()
    new = ai_chat(
        "Вот свежая сводка из Telegram-каналов про мемкоины:\n\n" + digest[:3500] +
        "\n\nУже известные знания:\n" + (have or "пока нет") +
        "\n\nВыпиши только НОВЫЕ долговечные знания, полезные и через неделю: приёмы и стратегии трейдеров, "
        "признаки скама и схем, правила входа/выхода, чем отличаются конкретные каналы или люди (кто шиллит, "
        "кто даёт ранние коллы). Не пиши новости дня и конкретные монеты. Каждое знание — одна строка, начни "
        "с «- ». Если нового нет — ответь одним словом: нет.", max_tokens=400)
    if not new or new.strip().lower().startswith("нет"):
        return 0
    lines = [ln.strip() for ln in new.splitlines() if ln.strip().startswith("-")]
    if not lines:
        return 0
    day = datetime.now().strftime("%d.%m")
    try:
        if not os.path.exists(KNOWLEDGE_FILE):
            with open(KNOWLEDGE_FILE, "w", encoding="utf-8") as f:
                f.write("# Знания, которые ИИ сам собрал из твоих каналов. Это НЕ проверенные уроки — может быть и шилл.\n"
                        "# Правь и удаляй строки сколько хочешь. Проверенное переноси в уроки.txt.\n")
        with open(KNOWLEDGE_FILE, "a", encoding="utf-8") as f:
            for ln in lines[:8]:
                f.write(f"{ln} [{day}]\n")
        if os.path.getsize(KNOWLEDGE_FILE) > KNOWLEDGE_MAX * 2:   # ~UTF-8 байты
            with open(KNOWLEDGE_FILE, "r", encoding="utf-8") as f:
                body = f.read()
            short = ai_chat("Сожми эти знания до 40 самых полезных строк, убери повторы и устаревшее. Каждая строка "
                            "начинается с «- ». Только сам список:\n\n" + body[-12000:], max_tokens=1500)
            if short and short.count("\n- ") >= 5:
                with open(KNOWLEDGE_FILE, "w", encoding="utf-8") as f:
                    f.write("# Знания, которые ИИ собрал из твоих каналов (сжато). Может быть и шилл — проверяй.\n"
                            + short.strip() + "\n")
    except Exception as e:
        log(f"знания: {e}")
    return len(lines[:8])


def knowledge_text() -> str:
    kn = load_knowledge()
    les = load_lessons()
    return ("📚 <b>Что ИИ узнал из каналов</b> (не проверено, может быть шилл):\n\n"
            + (html.escape(kn[-3000:]) if kn else "пока пусто — знания копятся после каждой сводки")
            + f"\n\n📝 Твоих уроков в {LESSONS_FILE}: {les.count(chr(10)) + 1 if les else 0} строк — ИИ учитывает их в сводках.")


def ai_digest(msgs: list, period_min: int) -> str | None:
    """Сводка по всем чатам: темы, предупреждения, советы, новости (монеты Hunter собирает сам — см. coins_block)."""
    by_chat = {}
    for m in msgs:
        by_chat.setdefault(m["chat"], []).append(m)
    # все чаты делим на куски по ~12 тыс. знаков: каждый кусок ИИ сжимает отдельно, потом сводит вместе
    chunks, cur, size = [], [], 0
    for ch, lst in sorted(by_chat.items(), key=lambda kv: -len(kv[1])):
        block = f"### {ch}\n" + "\n".join(f"- {x['text'][:300]}" for x in lst[-40:])[:6000]
        if size + len(block) > 12000 and cur:
            chunks.append(cur)
            cur, size = [], 0
        cur.append(block)
        size += len(block)
    if cur:
        chunks.append(cur)
    if not chunks:
        return None
    chunks = chunks[:6]   # не больше 7 запросов на сводку — бесплатного лимита хватает с запасом
    if len(chunks) == 1:
        body = "\n\n".join(chunks[0])
    else:
        notes = []
        for k, ch_blocks in enumerate(chunks, 1):
            n = ai_chat("Сообщения из Telegram-каналов (часть " + str(k) + "):\n\n" + "\n\n".join(ch_blocks) +
                        "\n\nВыпиши только полезное для торговли мемкоинами: монеты (тикер, адрес, кто и что пишет), "
                        "предупреждения, нарративы, советы, новости. Каждый пункт — одна строка, с названием канала.",
                        max_tokens=500)
            if n:
                notes.append(n)
            time.sleep(10)  # у бесплатного тарифа лимит токенов в минуту — не спешим
        if not notes:
            return None
        body = "Заметки по частям:\n\n" + "\n\n".join(notes)
    prompt = (
        f"Сообщения из моих Telegram-каналов и групп за последние {period_min} мин:\n\n" + body +
        "\n\nСделай сводку по разделам (пропускай пустые):\n"
        "🔥 Темы и нарративы: что сейчас хайпует, какая мета.\n"
        "⚠️ Предупреждения: раги, скам, кто сливает, какие монеты не брать.\n"
        "💡 Полезное для заработка: советы, стратегии, уровни входа/выхода, что делают сильные трейдеры.\n"
        "📰 Новости, которые могут двигать рынок.\n"
        "Раздел о монетах НЕ пиши — список монет я соберу сам. Коротко, не больше 12 пунктов всего."
    )
    return ai_chat(prompt, max_tokens=900)


# ===================== УПОМИНАНИЯ МОНЕТ В ЧАТАХ (для сводки) =====================
MSGBUF: deque = deque(maxlen=6000)          # все сообщения всех чатов (и догнанные) — для сводки
TICKER_RE = re.compile(r"\$([A-Za-z][A-Za-z0-9]{2,14})\b")
_NEG_RE = re.compile(r"не покупа|не бери|не брать|не заход|скам|\bscam|\brug(ged|pull)?\b|рагн|\bраг\b|\bavoid\b|"
                     r"stay away|don'?t buy|honeypot|dev (sold|dumped)|дев (слил|продал)|\bfake\b|фейк|осторожно|careful|"
                     r"red flag|exit liquidity", re.I)
_NOT_NEG = re.compile(r"rug ?check|anti-?rug|no rug|not a rug|non-?rug|rugcheck\.xyz", re.I)
_POS_RE = re.compile(r"\baped\b|\baping\b|\bbought\b|\bbuying\b|\bloaded\b|\bentry\b|send it|\blfg\b|\bbullish\b|"
                     r"взял|купил|закупил|захожу|заходим|\bберу\b|добрал|долил", re.I)


def sentiment(text: str) -> int:
    t = _NOT_NEG.sub(" ", text or "")
    return -1 if _NEG_RE.search(t) else (1 if _POS_RE.search(t) else 0)


def ticker_match(data: dict, sym: str) -> str | None:
    """$ТИКЕР без адреса → монета из базы за сутки, только если совпадение одно."""
    if sym.upper() in BIG_TICKERS:
        return None
    hits = {c["address"] for c in data["coins"].values()
            if str(c.get("symbol") or "").upper() == sym.upper() and time.time() - float(c.get("ts") or 0) < 86400}
    return hits.pop() if len(hits) == 1 else None


def record_mention(data: dict, addr: str, ch: str, ts: float, text: str, author: str, mc: float | None,
                   sym: str | None = None) -> None:
    ms = data.setdefault("mentions", {}).setdefault(addr, [])
    snip = " ".join((text or "").split())[:300]
    if any(m["chat"] == ch and abs(m["ts"] - ts) < 1 and m["snip"] == snip for m in ms):
        return
    ms.append({"chat": ch, "ts": ts, "author": (author or "")[:30], "mc": mc, "snip": snip, "sent": sentiment(text),
               "sym": sym})
    del ms[:-60]


def mentions_prune(data: dict) -> None:
    m = data.setdefault("mentions", {})
    for a in [a for a, ms in m.items() if not ms or time.time() - ms[-1]["ts"] > 7 * 86400]:
        m.pop(a, None)


def on_message(data: dict, ch: str, text: str, ts: float, author: str = "") -> None:
    """Любое сообщение любого чата: в буфер сводки; адреса и $тикеры — в упоминания; адреса — в слежение."""
    if not text:
        return
    MSGBUF.append({"chat": ch, "ts": ts, "text": text[:600], "author": author})
    raw_save(data, ch, ts, author, text)                # задание 21: сбор текстов для обучения
    addrs = [a for a in dict.fromkeys(SOL_RE.findall(text)) if len(a) >= 32 and a not in SKIP_MINTS][:5]
    fresh = time.time() - ts < 600
    infos = dex_batch(addrs) if addrs else {}
    for a in addrs:
        inf = infos.get(a) or {}
        record_mention(data, a, ch, ts, text, author, inf.get("mcap") if fresh else None, inf.get("symbol"))
    if not addrs:
        for sym in dict.fromkeys(TICKER_RE.findall(text)):
            a = ticker_match(data, sym)
            if a:
                record_mention(data, a, ch, ts, text, author, None, sym.upper())
    if addrs:
        on_post(data, ch, text, ts, infos)


def coin_mc_at(data: dict, addr: str, m: dict) -> float | None:
    """Капа при упоминании: записанная, или по цене поста канала (догнанные посты)."""
    if m.get("mc"):
        return float(m["mc"])
    call = ((data["channels"].get(m["chat"]) or {}).get("calls") or {}).get(addr) or {}
    c = data["coins"].get(addr) or {}
    if call.get("p0") and c.get("price_at") and c.get("mcap_at"):
        return float(call["p0"]) * float(c["mcap_at"]) / float(c["price_at"])
    return None


def ai_coin_notes(items: list[tuple[str, str, list]]) -> dict:
    """items [(адрес, тикер, [фразы])] → {адрес: 1–2 строки ИИ: о чём монета и что про неё пишут}. Один запрос."""
    if not AI_ON or not items:
        return {}
    body = "\n\n".join(f"### {sym} {a}\n" + "\n".join(f"- [{ch[:25]}] {t[:220]}" for ch, t in posts[:6])
                       for a, sym, posts in items[:15])
    out = ai_chat("Монеты и что о них пишут в моих Telegram-чатах:\n\n" + body +
                  "\n\nДля КАЖДОЙ монеты ответь одной строкой: «АДРЕС: о чём монета (повод, мем, человек, новость) и что "
                  "про неё пишут — за/против, есть ли предупреждения». Не больше 25 слов на монету. Если по постам "
                  "непонятно — так и напиши. Только эти строки.", max_tokens=900)
    res = {}
    for ln in (out or "").splitlines():
        m = re.search(r"([1-9A-HJ-NP-Za-km-z]{32,44})\s*[:—-]\s*(.+)", ln)
        if m:
            res[m.group(1)] = m.group(2).strip()[:260]
    return res


def coins_block(data: dict, since: float, notes: dict | None = None) -> tuple[str, list]:
    """🪙 каждая монета одной строкой из всех чатов. Сверху — монеты из 2+ разных чатов."""
    rows = []
    for a, ms in (data.get("mentions") or {}).items():
        new = [m for m in ms if m["ts"] >= since]
        if not new:
            continue
        chats = Counter(m["chat"] for m in ms)
        first = min(ms, key=lambda m: m["ts"])
        rows.append((len(chats), len(new), a, ms, chats, first))
    rows.sort(key=lambda r: (-(r[0] >= 2), -r[0], -r[1]))
    rows = rows[:15]
    if not rows:
        return "", []
    infos = dex_batch([r[2] for r in rows])
    out = ["🪙 <b>Монеты</b> (сверху — из 2+ разных чатов)"]
    for nch, _, a, ms, chats, first in rows:
        inf = infos.get(a) or {}
        sym = inf.get("symbol") or next((m.get("sym") for m in ms if m.get("sym")), None) or (data["coins"].get(a) or {}).get("symbol") or "?"
        mc0 = coin_mc_at(data, a, first)
        mc1 = inf.get("mcap")
        cap = (f"{_k(mc0)} → {_k(mc1)}" + (f" (×{mc1 / mc0:.1f})" if mc0 and mc1 else "")) if mc0 else (
            f"сейчас {_k(mc1)}" if mc1 else "нет данных DexScreener")
        pos, neg = sum(m["sent"] > 0 for m in ms), sum(m["sent"] < 0 for m in ms)
        who = html.escape(first["chat"][:22]) + (f" ({html.escape(first['author'])})" if first.get("author") else "")
        line = (f"{'⭐ ' if nch >= 2 else '• '}<b>${html.escape(str(sym))}</b> <code>{a}</code>\n"
                f"   чатов {nch}: " + ", ".join(f"{html.escape(ch[:18])} ×{n}" for ch, n in chats.most_common(4))
                + f" · первый {who} {datetime.fromtimestamp(first['ts']).strftime('%H:%M')} · {cap}"
                + (f" · 👍{pos} 👎{neg}" if pos or neg else ""))
        note = (notes or {}).get(a)
        if note:
            line += "\n   🧠 " + html.escape(note)
        else:                                    # ИИ не ответил — 2–3 цитаты
            for m in ms[-3:][::-1][:2 if len(ms) > 2 else len(ms)]:
                line += f"\n   «{html.escape(m['snip'][:110])}» — {html.escape(m['chat'][:18])}"
        out.append(line)
    return "\n".join(out), rows


def gt_info(addr: str) -> dict:
    """Описание, X и сайты монеты (GeckoTerminal; pump.fun закрыт для скриптов)."""
    j = http_get(f"https://api.geckoterminal.com/api/v2/networks/solana/tokens/{addr}/info")
    try:
        a = j["data"]["attributes"]
        return {"desc": (a.get("description") or "").strip()[:600], "twitter": a.get("twitter_handle"),
                "sites": a.get("websites") or []}
    except Exception:
        return {}



DIGEST_LOCK = threading.Lock()


def run_digest(data: dict, auto: bool = True) -> None:
    """Сводка по всем чатам за время с прошлой сводки. Пустую не присылаем."""
    if not DIGEST_LOCK.acquire(blocking=False):
        return
    try:
        since = float(data["meta"].get("digest_last") or (time.time() - max(AI_DIGEST_MIN, 60) * 60))
        msgs = [m for m in MSGBUF if m["ts"] >= since]
        data["meta"]["digest_last"] = time.time()
        if len(msgs) < 5:
            if not auto:
                send(f"🧠 С прошлой сводки новых сообщений мало ({len(msgs)}) — сводки нет.", silent=True)
            return
        mins = max(1, int((time.time() - since) / 60))
        rows = coins_block(data, since)[1]
        notes = ai_coin_notes([(r[2], str(next((m.get("sym") for m in r[3] if m.get("sym")), "") or ""),
                                [(m["chat"], m["snip"]) for m in r[3][-6:]]) for r in rows]) if rows else {}
        for a, t in notes.items():                # тот же пересказ — в строку 📖 карточки (если ИИ-описания ещё нет)
            c = data["coins"].get(a)
            if c and not c.get("ai") and c.get("narr") != t:
                c["narr"] = t
                card_edit(c, data, force=True)
        cb = coins_block(data, since, notes)[0]
        txt = ai_digest(msgs, mins)
        if not cb and not txt:
            if not auto:
                send("🧠 ИИ не ответил — проверь AI_KEY в settings.env или попробуй позже.", silent=True)
            return
        head = f"🧠 <b>Сводка чатов за {mins} мин</b> ({len(msgs)} сообщений, чатов {len({m['chat'] for m in msgs})})"
        parts = [head]
        if cb:
            parts.append(cb)
        if txt:
            parts.append(html.escape(txt.strip()))
        elif AI_ON:
            parts.append("ИИ не ответил — темы и советы в этот раз без пересказа.")
        else:
            parts.append("ИИ выключен (нет AI_KEY) — только список монет.")
        full = "\n\n".join(parts)
        for i in range(0, len(full), 3900):
            send(full[i:i + 3900], silent=True)
        if DIGEST_IMAGE and (png := top_image(data)):
            tg_file("sendPhoto", {"chat_id": CHAT_ID, "caption": "📊 Топ рынка за час (рост держателей)",
                                  "disable_notification": True}, png)
        if txt:
            try:
                n_new = update_knowledge(txt)
                if n_new:
                    log(f"📚 в {KNOWLEDGE_FILE} добавлено знаний: {n_new}")
            except Exception as e:
                log(f"знания: {e}")
    finally:
        DIGEST_LOCK.release()


def digest_loop(data: dict) -> None:
    while AI_DIGEST_MIN > 0:
        time.sleep(AI_DIGEST_MIN * 60)
        try:
            run_digest(data, auto=True)
        except Exception as e:
            log(f"сводка: {type(e).__name__} {e}")


# ===================== ПРОПУСКИ =====================
def missed_text(data: dict, days: float | None = None) -> str:
    """Монеты, которые Hunter отсеял или оценил тихо (без карточки), а они потом выросли ×2+."""
    days = days or TRACK_H / 24
    rows = [c for c in list(data["coins"].values()) + [c for c in data["tgcheck"].values() if c.get("block")
                                                        and c["address"] not in data["coins"]]
            if not c.get("card_mid") and c.get("src") != "ты" and float(c.get("max") or 1) >= 2
            and time.time() - float(c.get("ts") or 0) < days * 86400]
    rows.sort(key=lambda c: -float(c["max"]))
    if not rows:
        return f"🙈 Пропусков нет: ни одна отсеянная или тихая монета за {days:.0f} дн. не выросла ×2."
    out = [f"🙈 <b>Пропуски</b> — без карточки, а выросли ×2+ (от цены сигнала), за {days:.0f} дн.: {len(rows)}"]
    for c in rows[:25]:
        why = c.get("block") or (f"тихо, {score10(c.get('score', 0))}/10: " + ("; ".join(c.get("why") or []) or "баллов нет"))
        out.append(f"• <b>${html.escape(str(c.get('symbol')))}</b> ×{c['max']:.1f}"
                   + (" 💀" if c.get("rug") else "") + f" · {_k(c.get('mcap_at'))} {datetime.fromtimestamp(c['ts']).strftime('%d.%m %H:%M')}\n"
                   f"   <code>{c['address']}</code>\n   почему: {html.escape(why[:200])}")
    return "\n".join(out)


# ===================== ДОГОН ЦЕН ПОСЛЕ ВЫКЛЮЧЕНИЯ =====================
def _robust(cs: list) -> tuple[float, float, bool]:
    """Максимум и минимум по свечам без диких фитилей (фитиль выше ×3 тела не считаем).
    Свеча, где цена прыгнула ×50 к прошлой, — слив пула: дальше свечи не считаем. (пик, дно, был ли слив)"""
    ok, prev = [], None
    for c in cs:
        if prev and max(c[2], c[4]) > prev * FAKE_JUMP:
            return (max(min(x[2], 3 * max(x[1], x[4])) for x in ok) if ok else 0.0,
                    min(min(x[1], x[4]) for x in ok) if ok else 0.0, True)
        ok.append(c)
        prev = c[4] or prev
    return max(min(c[2], 3 * max(c[1], c[4])) for c in cs), min(min(c[1], c[4]) for c in cs), False


def drained_end(c: dict) -> bool:
    c["drained"] = c["fake_x"] = True
    if c.get("max", 1) < 2:
        c["rug"] = True
    return _end(c, death_word(c) + f" (цена прыгнула ×{FAKE_JUMP:g}+ за 5 мин)")


CATCHUP_PAUSE = env_f("CATCHUP_PAUSE", 4)     # пауза между запросами свечей при догоне (с)


def fix_fake(data: dict) -> None:
    """Один раз: пересчитать иксы всех монет в базе. Слив пула (ликвидность < $5K, пары нет или свеча ×50) — раг,
    а не ×. Пик — только до слива. Потом умные кошельки учатся заново только на настоящих ×5."""
    if data["meta"].get("fake_fix_v1"):
        return
    recs = [c for c in list(data["coins"].values()) + list(data["tgcheck"].values()) if c.get("max", 1) >= 2]
    pair_of = {c["address"]: c.get("pair") for c in recs if c.get("pair")}
    calls = [(a, call) for st in data["channels"].values() for a, call in st["calls"].items() if call.get("max", 1) >= 2]
    addrs = list({c["address"] for c in recs} | {a for a, _ in calls})
    log(f"пересчёт ложных иксов: монет {len(recs)}, постов каналов {len(calls)}")
    infos = dex_batch(addrs)
    cache: dict = {}
    n_fake = 0

    def check(rec: dict, addr: str, p0: float, ts: float) -> None:
        nonlocal n_fake
        inf = infos.get(addr)
        liq = (inf or {}).get("liq")
        pair = rec.get("pair") or pair_of.get(addr) or (inf or {}).get("pair")
        drained = False
        if pair and p0:
            key = (pair, addr, int(ts // 3600))
            if key not in cache:
                cache[key] = candles_5m(pair, before=ts + 3.4 * 86400, token=addr)
                time.sleep(CATCHUP_PAUSE)
            af = [x for x in cache[key] if x[0] >= ts - 300]
            if af:
                hi, _, drained = _robust(af)
                if drained or not inf or (liq is not None and liq < END_LIQ):
                    real = max(1.0, hi / p0) if hi else 1.0
                    if real < rec["max"]:
                        rec["max"] = real
        if inf is None or drained or (liq is not None and liq < END_LIQ):
            n_fake += 1
            rec["fake_x"] = rec.get("fake_x") or drained
            rec["drained"] = True
            if rec["max"] < 2:
                rec["rug"] = True
            _end(rec, "пересчёт: пул слит" if inf is not None else "пересчёт: пары больше нет")
        else:
            rec["liq_check"] = liq
    for c in recs:
        try:
            check(c, c["address"], float(c.get("price_at") or 0), float(c["ts"]))
        except Exception as e:
            log(f"пересчёт {c.get('symbol')}: {type(e).__name__} {e}")
    for a, call in calls:
        try:
            if call.get("p0"):
                check(call, a, float(call["p0"]), float(call["ts"]))
                if call.get("dead"):
                    call["done"] = True
        except Exception as e:
            log(f"пересчёт поста {a[:8]}: {type(e).__name__} {e}")
    # умные кошельки: все найденные автоматически — заново (smart_wallets.txt не трогаем)
    data["meta"]["wallets"] = {}
    for c in data["coins"].values():
        c.pop("eb_learned", None)
    data["meta"]["fake_fix_v1"] = time.time()
    save_data(data)
    log(f"пересчёт готов: сливов пула найдено {n_fake}; автоматические умные кошельки удалены, учатся заново "
        f"по настоящим ×5")


def fix_frozen(data: dict) -> None:
    """Один раз: пересчитать базу — слитые монеты с «сейчас» = пику не считаются иксами."""
    if data["meta"].get("fake_fix_v4"):
        return
    n = 0
    for c in list(data["coins"].values()) + list(data["tgcheck"].values()):
        if c.get("drained") and frozen_check(c):
            n += 1
    for st in data["channels"].values():
        for call in st["calls"].values():
            if call.get("drained") and frozen_check(call):
                n += 1
    data["meta"]["fake_fix_v4"] = time.time()
    if n:
        data["meta"]["wallets"] = {}
        for c in data["coins"].values():
            c.pop("eb_learned", None)
    save_data(data)
    log(f"застывшая цена после слива: ложных иксов убрано {n}")


def fix_false_death(data: dict) -> None:
    """Один раз (задание 13): монеты, записанные умершими/слитыми, проверить заново по всем парам.
    Живые (ликвидность от $5K и капа от $5K) — вернуть в слежение, обновить карточки; чёрный список — пересчитать."""
    if data["meta"].get("fix_death_v1"):
        return
    recs = [c for c in list(data["coins"].values()) + list(data["tgcheck"].values())
            if c.get("dead") or c.get("drained") or c.get("rug")]
    calls = [(a, call) for st in data["channels"].values() for a, call in st["calls"].items() if call.get("rug") or call.get("dead")]
    infos = dex_batch(list({c["address"] for c in recs} | {a for a, _ in calls}))
    n = 0
    for c in recs:
        inf = infos.get(c["address"])
        if not inf or (inf.get("liq") or 0) < END_LIQ or float(inf.get("mcap") or 0) < max(END_MCAP, RUG_MCAP):
            continue
        for k in ("dead", "drained", "end_reason", "end_ts", "dh", "frozen", "rug_logged"):
            c.pop(k, None)
        c["rug"] = c["fake_x"] = False
        c["revived"] = time.time()
        if inf.get("pair"):
            c["pair"] = inf["pair"]
        if c.get("price_at") and inf.get("price"):
            c["now"] = inf["price"] / float(c["price_at"])
        n += 1
        if c.get("card_mid"):
            card_edit(c, data, force=True)
    for a, call in calls:
        inf = infos.get(a)
        if inf and (inf.get("liq") or 0) >= END_LIQ and float(inf.get("mcap") or 0) >= max(END_MCAP, RUG_MCAP):
            call["rug"] = call["dead"] = call["done"] = False
            call.pop("end_reason", None)
    for a, st in (data.get("dips") or {}).items():
        inf = infos.get(a)
        if st.get("dead") and inf and (inf.get("liq") or 0) >= END_LIQ and float(inf.get("mcap") or 0) >= END_MCAP:
            st["dead"] = False
    data["meta"]["fix_death_v1"] = time.time()
    bad_rebuild(data)                                  # кошельки, попавшие в список из-за ложной смерти, — вон
    save_data(data)
    log(f"ложная смерть: вернул в слежение {n} монет, чёрный список пересчитан ({len(BAD['wallets'])})")


DEATH_LOG = "проверка_смертей.txt"


def pairs_report(data: dict, recs: list, infos: dict | None = None) -> list[str]:
    """По каждой монете: какие пары вернул DexScreener по адресу — dexId, капа, ликвидность (задание 14)."""
    infos = infos if infos is not None else dex_batch(list({c["address"] for c in recs}))
    out = []
    for c in recs:
        a = c["address"]
        inf = infos.get(a)
        out.append(f"${c.get('symbol')} {a} | записано: {c.get('end_reason') or ('раг' if c.get('rug') else 'жива')}"
                   f" | «сейчас» ×{float(c.get('now') or 0):.2f} от входа {_k(c.get('mcap_at'))}"
                   + (f" | при смерти: капа {_k(c['death']['mc'])}, ликв. {_k(c['death'].get('liq'))}, {c['death'].get('dex')}"
                      if c.get("death") else ""))
        if not inf:
            out.append("    DexScreener: пар нет (пустой ответ)")
            continue
        for pa, p in sorted((inf.get("pairs") or {}).items(), key=lambda kv: -(kv[1].get("liq") or 0)):
            out.append(f"    пара {pa[:8]}… {p.get('dex')}: капа {_k(p.get('mcap'))}, ликвидность "
                       f"{_k(p.get('liq')) if p.get('liq') is not None else 'нет'}" + ("  ← пара сигнала" if pa == c.get("pair") else ""))
    return out


def fix_false_death2(data: dict) -> None:
    """Один раз (задание 14): все записанные смерти — заново по самой ликвидной паре. Жива (капа от $5K) — вернуть
    в слежение, обновить карточку; отчёт по парам — в проверка_смертей.txt; чёрный список — пересчитать."""
    if data["meta"].get("fix_death_v2"):
        return
    recs = [c for c in list(data["coins"].values()) + list(data["tgcheck"].values())
            if c.get("dead") or c.get("drained") or c.get("rug")]
    infos = dex_batch(list({c["address"] for c in recs}))
    rep_ = pairs_report(data, recs, infos)
    n = 0
    for c in recs:
        inf = infos.get(c["address"])
        if not inf or float(inf.get("mcap") or 0) < END_MCAP:
            continue
        for k in ("dead", "drained", "end_reason", "end_ts", "dh", "frozen", "rug_logged", "death"):
            c.pop(k, None)
        c["fake_x"] = False
        c["rug"] = bool(float(inf["mcap"]) < RUG_MCAP and c.get("max", 1) < 2)
        c["revived"] = time.time()
        if inf.get("pair"):
            c["pair"] = inf["pair"]
        if c.get("mcap_at"):
            c["now"] = float(inf["mcap"]) / float(c["mcap_at"])
        n += 1
        if c.get("card_mid"):
            card_edit(c, data, force=True)
    for st in data["channels"].values():
        for a, call in st["calls"].items():
            inf = infos.get(a)
            if (call.get("rug") or call.get("dead")) and inf and float(inf.get("mcap") or 0) >= END_MCAP:
                call["dead"] = call["done"] = False
                call["rug"] = bool(float(inf["mcap"]) < RUG_MCAP and call.get("max", 1) < 2)
    for a, st in (data.get("dips") or {}).items():
        if st.get("dead") and a in infos and float(infos[a].get("mcap") or 0) >= END_MCAP:
            st["dead"] = False
    try:
        with open(DEATH_LOG, "w", encoding="utf-8") as f:
            f.write(f"Проверка записанных смертей {datetime.now().strftime('%d.%m %H:%M')}: монет {len(recs)}, "
                    f"вернул в слежение {n}\n\n" + "\n".join(rep_) + "\n")
    except Exception as e:
        log(f"{DEATH_LOG}: {e}")
    data["meta"]["fix_death_v2"] = time.time()
    bad_rebuild(data)
    save_data(data)
    log(f"ложная смерть (задание 14): проверено {len(recs)}, вернул в слежение {n}; пары — в {DEATH_LOG}")


def fix_old_deaths(data: dict) -> None:
    """Один раз (задание 15): все «умершие» — заново по адресу, по новым правилам (капа на самой ликвидной паре).
    Жива (капа от $5K) — вернуть в слежение. Мертва — оставить, но записать настоящую капу сейчас (раньше в экспорте
    оставалась последняя хорошая цена — отсюда «умерла» при капе $20K+). Нет данных — пометка «нет данных»."""
    if data["meta"].get("fix_death_v3"):
        return
    recs = [c for c in list(data["coins"].values()) + list(data["tgcheck"].values()) if c.get("dead")]
    infos = dex_batch(list({c["address"] for c in recs}))
    alive = dead = nodata = 0
    lines = []
    for c in recs:
        inf = infos.get(c["address"])
        last = float(c.get("mcap_at") or 0) * float(c.get("now") or 0)
        if not inf or inf.get("mcap") is None:
            c["death_nodata"] = True
            nodata += 1
            lines.append(f"${c.get('symbol')} {c['address']}: нет данных DexScreener — оставил как есть")
            continue
        mc = float(inf["mcap"])
        if mc >= END_MCAP:
            for k in ("dead", "drained", "end_reason", "end_ts", "dh", "frozen", "rug_logged", "death"):
                c.pop(k, None)
            c["fake_x"], c["revived"] = False, time.time()
            c["rug"] = bool(mc < RUG_MCAP and c.get("max", 1) < 2)
            if inf.get("pair"):
                c["pair"] = inf["pair"]
            if c.get("mcap_at"):
                c["now"] = mc / float(c["mcap_at"])
            alive += 1
            lines.append(f"${c.get('symbol')} {c['address']}: ЖИВА — капа {_k(mc)} ({inf.get('dex')}), вернул в слежение")
            if c.get("card_mid"):
                card_edit(c, data, force=True)
        else:
            if c.get("mcap_at"):
                c["now"] = mc / float(c["mcap_at"])
            c["death"] = {"mc": round(mc), "liq": round(inf["liq"]) if inf.get("liq") is not None else None,
                          "dex": inf.get("dex"), "pair": inf.get("pair"), "ts": round(time.time())}
            c["end_reason"] = f"умерла: капа {_k(mc)} ниже {_k(END_MCAP)} на самой ликвидной паре ({inf.get('dex')}), пересчёт"
            dead += 1
            lines.append(f"${c.get('symbol')} {c['address']}: мертва — капа {_k(mc)} ({inf.get('dex')}); "
                         f"раньше в записи была капа {_k(last)}")
    try:
        with open(DEATH_LOG, "a", encoding="utf-8") as f:
            f.write(f"\nПересчёт старых смертей (задание 15) {datetime.now().strftime('%d.%m %H:%M')}: всего {len(recs)}, "
                    f"живы {alive}, мертвы {dead}, нет данных {nodata}\n" + "\n".join(lines) + "\n")
    except Exception as e:
        log(f"{DEATH_LOG}: {e}")
    data["meta"]["fix_death_v3"] = time.time()
    bad_rebuild(data)
    save_data(data)
    log(f"старые смерти: всего {len(recs)}, живы {alive} (вернул в слежение), мертвы {dead}, нет данных {nodata}")


def fix_glitch(data: dict) -> None:
    """Один раз: пик ×20+ при живом пуле — сверить со свечами той же пары (сбой цены вроде PUSSY ×459 455)."""
    if data["meta"].get("fake_fix_v3"):
        return
    n = 0
    for c in list(data["coins"].values()) + list(data["tgcheck"].values()):
        if c.get("max", 1) < 20 or not c.get("pair") or not c.get("price_at"):
            continue
        cs = [x for x in candles_5m(c["pair"], before=float(c["ts"]) + 3.4 * 86400, token=c["address"]) if x[0] >= float(c["ts"]) - 300]
        time.sleep(CATCHUP_PAUSE)
        if not cs:
            continue
        hi, _, drained = _robust(cs)
        real = max(1.0, hi / float(c["price_at"])) if hi else 1.0
        if real < c["max"] / 3:
            log(f"сбой цены {c.get('symbol')}: пик ×{c['max']:.0f} → по свечам ×{real:.1f}")
            c["max"], c["glitch_fixed"] = real, True
            c["now"] = min(float(c.get("now") or 1), real)
            n += 1
    data["meta"]["fake_fix_v3"] = time.time()
    data["meta"]["wallets"] = {} if n else data["meta"].get("wallets", {})
    if n:
        for c in data["coins"].values():
            c.pop("eb_learned", None)
    save_data(data)
    log(f"сверка пиков со свечами: исправлено {n}")


def catch_up(data: dict, since: float | None) -> None:
    """Пик и раг монет за время простоя — по 5-мин свечам GeckoTerminal, а не только по текущей цене.
    Плюс цена поста для догнанных постов каналов (чтобы они попали в оценку каналов)."""
    now = time.time()
    n_c = n_ch = 0
    cache: dict = {}

    def cands(pair, token):     # свечи один раз на пул и не спеша: живым сигналам GeckoTerminal нужнее
        if (pair, token) not in cache:
            cache[(pair, token)] = candles_5m(pair, token=token)
            time.sleep(CATCHUP_PAUSE)
        return cache[(pair, token)]
    if since and now - since > 600:
        coins = [c for c in list(data["coins"].values()) + list(data["tgcheck"].values())
                 if c.get("pair") and c.get("price_at") and not c.get("dead") and float(c.get("ts") or 0) < now
                 and (c.get("card_mid") and c.get("user_mark") != "scam" or now - float(c.get("ts") or 0) < TRACK_H * 3600)]
        coins.sort(key=lambda c: (not c.get("card_mid"), -float(c.get("ts") or 0)))
        log(f"догон цен: простой {(now - since) / 3600:.1f} ч, монет {len(coins)} (свечи GeckoTerminal)")
        for c in coins:
            cs = [x for x in cands(c["pair"], c["address"]) if x[0] > max(since, float(c["ts"])) - 300]
            if not cs:
                continue
            hi, lo, drained = _robust(cs)
            p0 = float(c["price_at"])
            sup = float(c.get("mcap_at") or 0) / p0 if p0 else 0
            for x_ in cs if sup else []:                 # откат −70% за время простоя — по тем же свечам
                dip_update(data, c["address"], x_[4] * sup, x_[0])
            old = c["max"]
            old_rug = c.get("rug", False)
            if hi:
                c["max"], c["min"] = max(c["max"], hi / p0), min(c["min"], lo / p0)
                if not drained and cs[-1][4]:
                    c["now"] = cs[-1][4] / p0          # чтобы первая живая цена не выглядела «скачком»
            supply = float(c.get("mcap_at") or 0) / p0
            died = drained_end(c) if drained else mark_low(c, lo * supply if supply and lo else None)
            if c["max"] > old * 1.05 or died or c.get("rug", False) != old_rug:
                n_c += 1
                card_edit(c, data, force=True)
    # посты каналов: цена поста для догнанных (p0 нет) и пик/раг за простой
    need = {}
    for ch, st in data["channels"].items():
        for a, call in st["calls"].items():
            if call.get("done"):
                continue
            if not call.get("p0") and now - call["ts"] < (BACKFILL_HOURS + 1) * 3600:
                need.setdefault(a, []).append(call)
            elif call.get("p0") and since and now - since > 600:
                need.setdefault(a, []).append(call)
    if need:
        infos = dex_batch(list(need))
        for a, calls in need.items():
            inf = infos.get(a)
            if not inf or not inf.get("pair"):
                continue
            cs = cands(inf["pair"], a)
            for call in calls:
                if not call.get("p0"):
                    b = [x for x in cs if x[0] <= call["ts"]]
                    if not b or not b[-1][4]:
                        continue
                    call["p0"] = b[-1][4]
                    n_ch += 1
                    start = call["ts"]
                else:
                    start = max(since or now, call["ts"])
                af = [x for x in cs if x[0] > start - 300]
                if not af:
                    continue
                hi, lo, drained = _robust(af)
                if hi:
                    call["max"] = max(call["max"], hi / call["p0"])
                    call["min"] = min(call["min"], lo / call["p0"])
                supply = inf["mcap"] / inf["price"] if inf.get("price") else 0
                if drained_end(call) if drained else mark_low(call, lo * supply if supply and lo else None):
                    call["done"] = True
    save_data(data)
    rug_sweep(data)
    log(f"догон цен готов: обновлено монет {n_c}, цена поста найдена для {n_ch} догнанных постов")



# ===================== ЧЁРНЫЙ СПИСОК КОШЕЛЬКОВ (идея elixir: память о скамерах) =====================
BAD_FILE = "bad_wallets.json"
BAD: dict = {"wallets": {}, "ts": 0.0}         # {кошелёк: {"dead": n, "good": n, "creator": n}} — только «плохие»


def _rec_state(c: dict) -> str | None:
    """dead — умерла (раг/слив/обвал) и не выросла ×3; good — настоящий ×3+; иначе None."""
    if float(c.get("max") or 1) >= BAD_GOOD_X and not c.get("fake_x") and not c.get("glitch_fixed"):
        return "good"
    if rug_reason(c):
        return "dead"
    return None


def bad_rebuild(data: dict) -> int:
    """Пересчитать чёрный список по всей базе: создатели и ранние покупатели умерших монет."""
    if not BAD_ON:
        return 0
    stat: dict = {}
    seen = set()
    for c in list(data["coins"].values()) + list(data["tgcheck"].values()):
        a = c["address"]
        if a in seen:
            continue
        st = _rec_state(c)
        if not st:
            continue
        seen.add(a)
        cr = (c.get("hold") or {}).get("creator")
        ws = set(c.get("early") or [])
        if cr:
            ws.add(cr)
        for w in ws:
            x = stat.setdefault(w, {"dead": set(), "good": set(), "creator": set()})
            x[st].add(a)
            if w == cr:
                x["creator"].add(a)
    botw = data["meta"].setdefault("botw", {})
    bad = {}
    for w, x in stat.items():
        if len(x["dead"]) >= BAD_WALLET_MIN and not x["good"]:
            if not x["creator"] and botw.get(w) is not False:   # ранний покупатель: сначала проверка на бота
                if w not in botw:
                    botw[w] = None                              # в очередь проверки
                if botw.get(w) is not False:
                    continue
            bad[w] = {"dead": len(x["dead"]), "good": 0, "creator": len(x["creator"])}
    BAD["wallets"], BAD["ts"] = bad, time.time()
    for w in bad:                                   # «умные», которые на деле были в сливах, — сюда
        st = (data["meta"].get("wallets") or {}).get(w)
        if st and not st.get("bad"):
            st["bad"] = True
    try:
        with open(BAD_FILE, "w", encoding="utf-8") as f:
            json.dump({"updated": datetime.now().strftime("%d.%m %H:%M"), "rule": f"в {BAD_WALLET_MIN}+ умерших и ни одной ×{BAD_GOOD_X:g}+",
                       "wallets": dict(sorted(bad.items(), key=lambda kv: -kv[1]["dead"]))}, f, ensure_ascii=False, indent=1)
    except Exception as e:
        log(f"{BAD_FILE}: {e}")
    return len(bad)


def bad_worker(data: dict) -> None:
    """Фон: дописать создателей умерших монет (RugCheck) и проверить кандидатов на бота (1 запрос RPC)."""
    time.sleep(200)
    first = True
    while BAD_ON:
        try:
            n = 0
            for c in list(data["coins"].values()) + list(data["tgcheck"].values()):
                if _rec_state(c) and not (c.get("hold") or {}).get("creator") and not c.get("creator_try"):
                    c["creator_try"] = True
                    j = http_get(f"https://api.rugcheck.xyz/v1/tokens/{c['address']}/report", timeout=25)
                    if isinstance(j, dict) and j.get("creator"):
                        c.setdefault("hold", {})["creator"] = j["creator"]
                    n += 1
                    time.sleep(3)                       # не мешаем живым сигналам
            bad_rebuild(data)
            botw = data["meta"].setdefault("botw", {})
            for w in [w for w, v in botw.items() if v is None][:30]:
                botw[w] = is_bot_wallet(w)
            k = bad_rebuild(data)
            if first or n:
                log(f"🚫 чёрный список: {k} кошельков (дописано создателей {n})")
            first = False
        except Exception as e:
            log(f"чёрный список: {type(e).__name__} {e}")
        time.sleep(600)


def bad_text() -> str:
    b = BAD["wallets"]
    if not b:
        return ("🚫 Чёрный список пока пуст: кошелёк попадает туда, если был создателем или ранним покупателем "
                f"в {BAD_WALLET_MIN}+ умерших монетах и ни в одной выросшей ×{BAD_GOOD_X:g}+.")
    cr = sum(1 for x in b.values() if x["creator"])
    out = [f"🚫 <b>Чёрный список</b>: {len(b)} кошельков (из них создателей {cr}) · файл {BAD_FILE}",
           f"Правило: в {BAD_WALLET_MIN}+ умерших монетах и ни в одной ×{BAD_GOOD_X:g}+; боты не считаются.", ""]
    for w, x in sorted(b.items(), key=lambda kv: -kv[1]["dead"])[:10]:
        out.append(f"• <code>{w}</code> — скамов {x['dead']}" + (f" (создатель {x['creator']})" if x["creator"] else ""))
    return "\n".join(out)


# ===================== ЛИДЕР ТЕМЫ (идея elixir: 1-й, 2-й, 3-й запуск одной темы) =====================
def _theme_keys(c: dict) -> set:
    out = set()
    for v in (c.get("symbol"), c.get("name")):
        k = re.sub(r"[^0-9a-zа-я]", "", fold(str(v or "")))
        if len(k) >= 3:
            out.add(k)
    return out


def _same_theme(a: set, b: set) -> bool:
    return any(x == y or (min(len(x), len(y)) >= 4 and (x in y or y in x)) for x in a for y in b)


def theme_info(data: dict, coin: dict) -> dict | None:
    """Похожие по названию/тикеру монеты за сутки (задание 8): лидер — у кого СЕЙЧАС больше капа и держателей.
    Пересчитывается при каждой проверке. Не лидер — только строка ❌, карточку не отменяет."""
    if not THEME_ON:
        return None
    keys = _theme_keys(coin)
    if not keys:
        return None
    mem = {coin["address"]: int((coin.get("hold") or {}).get("holders") or 0)}
    now = time.time()
    for c in list(data["coins"].values()) + list(data["tgcheck"].values()):
        if c["address"] not in mem and now - float(c.get("ts") or 0) < THEME_H * 3600 and not c.get("dead") \
                and _same_theme(keys, _theme_keys(c)):
            mem[c["address"]] = int((c.get("hold") or {}).get("holders") or 0)
    for a, x in data["universe"].items():                 # список наблюдения — там тоже соседи по теме
        if a not in mem and x.get("sym") and not x.get("dead") and now - x["first"] < THEME_H * 3600 \
                and _same_theme(keys, _theme_keys({"symbol": x["sym"]})):
            mem[a] = int(x.get("hl") or x.get("h0") or 0)
    if len(mem) < 2:
        return None
    infos = dex_batch(list(mem)[:60])
    alive = [a for a in mem if a in infos and float(infos[a].get("mcap") or 0) >= END_MCAP]
    if coin["address"] not in alive:
        alive.append(coin["address"])
    order = sorted(alive, key=lambda a: (float((infos.get(a) or {}).get("mcap") or 0), mem[a]), reverse=True)
    return {"n": len(order), "rank": order.index(coin["address"]) + 1, "leader": order[0],
            "is_leader": order[0] == coin["address"], "name": str(coin.get("symbol") or "")}


def theme_line(t: dict | None, me: str) -> str:
    if not t:
        return ""
    n = t["n"]
    w = "монета" if n % 10 == 1 and n % 100 != 11 else ("монеты" if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14 else "монет")
    s_ = f"тема ${t['name']}: {n} {w} за сутки, эта — {t['rank']}-я по капе"
    return s_ if t["is_leader"] else s_ + f" (лидер — {t['leader']})"


# ===================== СТАРТ МОНЕТЫ: ПЕРВЫЙ БЛОК И СОЗДАТЕЛЬ (идея bundle-snout; только для карточек) =====================
def launch_check(coin: dict) -> dict:
    """Сколько выкупили в блоке создания и 2 следующих (доля предложения), покупал ли создатель и держит ли."""
    mint, hc = coin["address"], coin.get("hold") or {}
    supply = hc.get("supply") or (float(coin["mcap_at"]) / float(coin["price_at"]) if coin.get("price_at") else 0)
    sigs, before = [], None
    for _ in range(10):
        opt = {"limit": 1000}
        if before:
            opt["before"] = before
        r = rpc("getSignaturesForAddress", [mint, opt])
        if not r:
            return {"err": "нет ответа узла"}
        sigs += r
        before = r[-1]["signature"]
        if len(r) < 1000:
            break
    else:
        return {"err": "история длинная (10 000+ сделок) — старт не виден на публичном узле"}
    ok = [x for x in reversed(sigs) if not x.get("err")]
    if not ok:
        return {"err": "нет сделок"}
    s0 = ok[0]["slot"]
    first = [x for x in ok if x["slot"] - s0 <= 2][:30]
    got, cr_buy = 0.0, 0.0
    creator = hc.get("creator")
    for sg in first:
        tx = rpc("getTransaction", [sg["signature"], {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}])
        meta = (tx or {}).get("meta") or {}

        def bal(key):
            o = {}
            for b in meta.get(key) or []:
                if b.get("mint") == mint and b.get("owner"):
                    o[b["owner"]] = o.get(b["owner"], 0) + float((b.get("uiTokenAmount") or {}).get("uiAmount") or 0)
            return o
        pre, post = bal("preTokenBalances"), bal("postTokenBalances")
        for o, v in post.items():
            d = v - pre.get(o, 0)
            if d > 0 and is_on_curve(o):
                got += d
                if o == creator:
                    cr_buy += d
    pct = got / supply * 100 if supply else None
    return {"snipe_pct": round(pct, 1) if pct is not None else None, "n_tx": len(first),
            "creator_bought_pct": round(cr_buy / supply * 100, 1) if supply else None,
            "creator_bal": hc.get("creator_bal"), "creator_tokens": hc.get("creator_tokens")}


def launch_lines(coin: dict) -> list[str]:
    L = coin.get("launch")
    if not L:
        return []
    if L.get("err"):
        return ["ℹ️ старт: " + L["err"]]
    out = []
    if L.get("snipe_pct") is not None:
        bad = L["snipe_pct"] > LAUNCH_SNIPE
        out.append(("❌ выкуп на старте " if bad else "✅ на старте выкупили всего ")
                   + f"{L['snipe_pct']:.0f}% ({L['n_tx']} сделок в первых 3 блоках)")
    cb, bal = L.get("creator_bought_pct"), L.get("creator_bal")
    if cb:
        out.append("❌ создатель продал свои монеты" if not bal else "✅ создатель держит свои монеты")
    elif bal is not None:
        out.append("ℹ️ создатель на старте не покупал" + ("" if not bal else ", но монеты у него есть"))
    if L.get("creator_tokens"):
        out.append(f"ℹ️ создатель запускал монет: {L['creator_tokens']} (по RugCheck)")
    return out


def launch_async(data: dict, coin: dict) -> None:
    if not LAUNCH_ON:
        return

    def run():
        try:
            coin["launch"] = launch_check(coin)
            card_edit(coin, data, force=True)
        except Exception as e:
            log(f"старт {coin.get('symbol')}: {type(e).__name__} {e}")
    threading.Thread(target=run, daemon=True).start()


# ===================== СЛЕЖКА ЗА КОШЕЛЬКАМИ ИЗ smart_wallets.txt (идея asterism) =====================
_SOLP = {"p": 0.0, "ts": 0.0}


def sol_price() -> float:
    if time.time() - _SOLP["ts"] > 600:
        j = http_get("https://api.dexscreener.com/tokens/v1/solana/So11111111111111111111111111111111111111112")
        ps = [float(p.get("priceUsd") or 0) for p in j if (p.get("baseToken") or {}).get("symbol") in ("SOL", "WSOL")] \
            if isinstance(j, list) else []
        if ps:
            _SOLP.update(p=sorted(ps)[len(ps) // 2], ts=time.time())
    return _SOLP["p"]


def my_wallets() -> dict:
    return dict(list(all_my_wallets().items())[:SWATCH_MAX])   # задание 32: smart_wallets.txt + auto_wallets.txt


def _my_wallets_old() -> dict:
    out = {}
    for ln in read_list(SMART_FILE):
        parts = [x.strip() for x in ln.split("|")]
        addr = next((x for x in parts if SOL_RE.fullmatch(x or "")), None)
        if addr:
            out[addr] = parts[0] if parts[0] != addr else addr[:6]
    return dict(list(out.items())[:SWATCH_MAX])


def tx_trades(tx: dict, w: str) -> list[tuple[str, float, float]]:
    """[(монета, изменение количества у кошелька, потрачено SOL)] из одной сделки."""
    meta = (tx or {}).get("meta") or {}
    keys = [k.get("pubkey") if isinstance(k, dict) else k for k in
            ((tx or {}).get("transaction") or {}).get("message", {}).get("accountKeys") or []]
    sol = 0.0
    if w in keys:
        i = keys.index(w)
        try:
            sol = (meta["preBalances"][i] - meta["postBalances"][i]) / 1e9
        except Exception:
            sol = 0.0
    d: dict = {}
    for key, sign in (("preTokenBalances", -1), ("postTokenBalances", 1)):
        for b in meta.get(key) or []:
            if b.get("owner") == w and b.get("mint") not in SKIP_MINTS:
                d[b["mint"]] = d.get(b["mint"], 0) + sign * float((b.get("uiTokenAmount") or {}).get("uiAmount") or 0)
    return [(m, v, sol) for m, v in d.items() if abs(v) > 0]


def swatch_round(data: dict) -> None:
    ws = my_wallets()
    st = data["meta"].setdefault("swatch", {})
    budget, seen_new, parsed, bot_left = SWATCH_TX, 0, 0, 0
    sp = sol_price()
    now = time.time()
    # сначала обычные кошельки, боты (сотни сделок в сутки) — на остаток лимита
    for w, name in sorted(ws.items(), key=lambda kv: bool((st.get(kv[0]) or {}).get("bot"))):
        x = st.setdefault(w, {"name": name, "buys": [], "flip": 0})
        x["name"] = name
        if now - float(x.get("bot_ts") or 0) > 86400:          # раз в сутки: не бот ли (300+ сделок в сутки)
            r = rpc("getSignaturesForAddress", [w, {"limit": 1000}]) or []
            x["bot_ts"] = now
            x["per_day"] = sum(1 for s in r if s.get("blockTime") and now - s["blockTime"] < 86400)
            x["bot"] = x["per_day"] >= 300
        opt = {"limit": 25}                              # задание 17: KOL с сотнями сделок не отбрасываем — учитываем отдельно
        if x.get("last"):
            opt["until"] = x["last"]
        r = rpc("getSignaturesForAddress", [w, opt]) or []
        if not r:
            continue
        if not x.get("last"):                                    # первый круг — только запомнить, где мы
            x["last"] = r[0]["signature"]
            continue
        x["last"] = r[0]["signature"]
        good = [sg for sg in r if not sg.get("err")]          # неудачные транзакции не разбираем и не считаем
        take = good[:max(0, budget)]                          # не хватает лимита — самые свежие
        if x.get("bot"):
            bot_left += len(good) - len(take)
        else:
            seen_new += len(good)
        budget -= len(take)
        parsed += len(take) if not x.get("bot") else 0
        txs = rpc_batch("getTransaction", [[sg["signature"], {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}]
                                           for sg in take])
        for sg, tx in reversed(list(zip(take, txs))):
            t = sg.get("blockTime") or now
            for mint, dv, sol in tx_trades(tx, w):
                if dv > 0 and sol > 0 and sol * sp >= SWATCH_USD:
                    x["buys"].append({"mint": mint, "ts": t, "usd": round(sol * sp), "sol": round(sol, 3)})
                    if "тест" in str(name).lower():
                        silent_add(data, "тест_кошельки", mint, None, src=str(name))
                elif dv < 0:
                    x.setdefault("sells", []).append({"mint": mint, "ts": t})
                    x["sells"] = x["sells"][-300:]
                    if any(b["mint"] == mint and 0 <= t - b["ts"] <= 60 for b in x["buys"]):
                        x["flip"] = x.get("flip", 0) + 1         # продал за минуту — «флиппер»
        x["buys"] = [b for b in x["buys"] if now - b["ts"] < 7 * 86400][-200:]
    x_n = sum(1 for w in ws if (st.get(w) or {}).get("bot"))
    if seen_new > parsed:
        log(f"🧠 слежка: кошельков {len(ws)}, у обычных новых сделок {seen_new}, разобрано {parsed} — не успевает: "
            f"подними SWATCH_TX или убери кошельки")
    elif bot_left and time.time() - float(data["meta"].get("swatch_botlog") or 0) > 3600:
        data["meta"]["swatch_botlog"] = time.time()
        log(f"🧠 слежка: обычные кошельки — всё разобрано; у {x_n} ботов (сотни сделок в сутки) пропущено {bot_left} "
            f"старых сделок — это нормально")
    swatch_converge(data, ws)


def wallet_rate(x: dict) -> tuple[int, int]:
    rated = [b for b in x.get("buys") or [] if b.get("x2") is not None]
    return sum(1 for b in rated if b["x2"]), len(rated)


def kol_check(data: dict, ws: dict) -> None:
    """«🧠 KOL сошлись» (флаг для экспорта, без карточки): 2+ кошелька из smart_wallets.txt купили монету за 30 мин,
    каждый от 2 SOL, и через 30 мин оба ещё держат. Одиночные покупки KOL плюсом не считаются."""
    st = data["meta"].get("swatch") or {}
    kol = data["meta"].setdefault("kol", {})
    now = time.time()
    by_mint: dict = {}
    for w, x in st.items():
        if w not in ws:
            continue
        for b in x.get("buys") or []:
            if float(b.get("sol") or 0) >= KOL_SOL and now - b["ts"] <= 3 * 3600:
                by_mint.setdefault(b["mint"], []).append((w, b["ts"]))
    for mint, lst in by_mint.items():
        if mint in kol:
            continue
        lst.sort(key=lambda z: z[1])
        for i in range(len(lst) - 1):
            g = [z for z in lst if 0 <= z[1] - lst[i][1] <= 1800]
            ws_ = {z[0] for z in g}
            if len(ws_) < 2 or now - max(z[1] for z in g) < KOL_HOLD_MIN * 60:
                continue
            sold = any(s_["mint"] == mint and s_["ts"] > min(z[1] for z in g if z[0] == w)
                       for w in ws_ for s_ in (st.get(w) or {}).get("sells") or [])
            if not sold:
                kol[mint] = now
                silent_add(data, "KOL_сошлись", mint, None, src=", ".join((st.get(w) or {}).get("name") or w[:4] for w in ws_))
                log(f"🧠 KOL сошлись на {mint[:6]}…: {', '.join((st.get(w) or {}).get('name') or w[:4] for w in ws_)} — держат 30+ мин")
            break


def swatch_converge(data: dict, ws: dict) -> None:
    kol_check(data, ws)
    st = data["meta"]["swatch"]
    alerted = data["meta"].setdefault("swatch_alerted", {})
    now = time.time()
    by_mint: dict = {}
    for w, x in st.items():
        if w not in ws or x.get("bot"):
            continue
        n_b = len(x.get("buys") or [])
        if n_b >= 10 and x.get("flip", 0) > n_b / 2:            # больше половины покупок продаёт за минуту — не учитываем
            continue
        for b in x.get("buys") or []:
            if now - b["ts"] <= SWATCH_WIN * 60:
                by_mint.setdefault(b["mint"], {})[w] = b
    for mint, who in by_mint.items():
        if len(who) < SWATCH_N or mint in alerted:
            continue
        alerted[mint] = now
        inf = dex_batch([mint]).get(mint)
        if not inf:
            continue
        names = []
        for w in who:
            g, n = wallet_rate(st[w])
            names.append(st[w]["name"] + (f" (×2 у {g} из {n})" if n >= 10 else ""))
        key = mint if mint not in data["coins"] else mint + "#smart"
        c = evaluate(data, mint, inf, "🧠 кошельки: " + ", ".join(names), kind="smart", key=key, quiet=True)
        c["converge"] = names
        log(f"🧠 кошельки сошлись на {c.get('symbol')}: {', '.join(names)} → {c['level']} {c.get('block') or ''}")
        if c["level"] == "smart" and not MARKET_ENABLED:   # задание 21: карточки только группа + рынок
            card_send(c, data)


def swatch_rate(data: dict) -> None:
    """Оценка кошельков: дала ли покупка ×2 за сутки (по свечам), один раз на покупку."""
    for x in (data["meta"].get("swatch") or {}).values():
        for b in x.get("buys") or []:
            if b.get("x2") is not None or time.time() - b["ts"] < 86400:
                continue
            inf = dex_batch([b["mint"]]).get(b["mint"])
            if not inf:
                b["x2"] = False
                continue
            cs = candles_5m(inf["pair"], before=b["ts"] + 86400, token=b["mint"])
            p0 = [c for c in cs if c[0] <= b["ts"]]
            af = [c for c in cs if c[0] > b["ts"]]
            if p0 and af and p0[-1][4]:
                b["x2"] = _robust(af)[0] / p0[-1][4] >= 2
            else:
                b["x2"] = False
            time.sleep(CATCHUP_PAUSE)


def swatch_loop(data: dict) -> None:
    if not SWATCH_ON or not my_wallets():
        return
    log(f"🧠 слежка за кошельками из {SMART_FILE}: {len(my_wallets())} шт., раз в {SWATCH_MIN:g} мин")
    k = 0
    while True:
        try:
            swatch_round(data)
            k += 1
            if k % 20 == 0:
                swatch_rate(data)
        except Exception as e:
            log(f"слежка за кошельками: {type(e).__name__} {e}")
        time.sleep(SWATCH_MIN * 60)


def swatch_text(data: dict) -> str:
    st = data["meta"].get("swatch") or {}
    if not st:
        return ""
    rows = []
    for w, x in st.items():
        g, n = wallet_rate(x)
        rows.append(f"{x.get('name')}: покупок {len(x.get('buys') or [])}"
                    + (f", ×2 за сутки у {g * 100 // n}% ({n})" if n >= 10 else "")
                    + (" · бот, не учитываю" if x.get("bot") else "")
                    + (f" · флиппер {x.get('flip')}" if x.get("flip") else ""))
    return "🧠 Кошельки из списка: " + " | ".join(rows)


# ===================== ПРОВЕРКИ «КАК ТРЕЙДЕР» (задание 5): ✅ / ❌ простыми словами =====================
X_CHAT_HINTS = ("tweet", "twitter", "x alerts", "x feed", "x tracker", "𝕏", "kol", "твит", "xтвитер", "x твитер")


def is_x_chat(name: str) -> bool:
    n = fold(name)
    return any(h in n for h in X_CHAT_HINTS)


def checks(coin: dict, data: dict) -> list[dict]:
    """Все проверки монеты: {k: ключ, ok: True/False/None, g: блок (pop/act/wal/risk/narr), t: текст}.
    ok=None — информация без оценки (не считается в «N из M»)."""
    hc, act, ch = coin.get("hold") or {}, coin.get("act") or {}, coin.get("chart") or {}
    liq, mc = coin.get("liq_at"), float(coin.get("mcap_at") or 0)
    out = []

    def add(k, ok, g, t):
        out.append({"k": k, "ok": ok, "g": g, "t": t})
    # 📣 популярность
    h = hc.get("holders")
    if h is not None:
        hh = coin.get("h_hour")
        add("holders", int(h) >= SURVIVE_HOLDERS, "pop",
            f"держателей {h}" + (f" ({hh:+d} за час)" if hh is not None else "")
            + ("" if int(h) >= SURVIVE_HOLDERS else f" — мало (нужно {SURVIVE_HOLDERS}+)"))
    # ⚡ активность
    b, sl = act.get("buyers_h1"), act.get("sellers_h1")
    if act.get("no_data") or (b is None and act):
        add("trade2", None, "act", "покупатели/продавцы: нет данных (GeckoTerminal не ответил)")
    elif b is not None:
        add("trade2", sl is not None and sl >= SURVIVE_SELL * max(1, b), "act",
            f"покупателей {b} / продавцов {sl} за час" + (" — торгуют в обе стороны" if sl is not None and sl >= SURVIVE_SELL * max(1, b)
                                                        else " — продают мало, похоже, держат искусственно"))
    if act.get("avg_trade") is not None:
        add("avg", act["avg_trade"] >= SURVIVE_AVG, "act", f"средняя сделка ${act['avg_trade']:.0f}"
            + ("" if act["avg_trade"] >= SURVIVE_AVG else f" — мелкие (нужно от ${SURVIVE_AVG:g})"))
    if (act.get("trades_h1") or 0) >= BOT_FARM_TRADES and act.get("avg_trade") is not None and act["avg_trade"] < BOT_TRADE_USD:
        add("botfarm", False, "act", f"ферма ботов: {act['trades_h1']} сделок за час по ~${act['avg_trade']:.0f}")
    if act:
        vf = vol_fake(coin)
        add("vol", not vf, "act", "объём настоящий" if not vf else "объём накручен: " + vf)
    v5, v1 = coin.get("vol_m5_at"), coin.get("vol_h1_at")
    if v5 is not None and v1:
        r = float(v5) * 12 / float(v1)
        add("vol5", None, "act", f"объём за 5 мин {_k(v5)} — " + ("растёт" if r >= 1.2 else "падает" if r <= 0.8 else "ровно")
            + f" (×{r:.1f} к среднему за час)")
    rf = run_first(data, coin) if "address" in coin else None
    if rf:
        add("run_first", False if rf > RUN_FIRST_MAX else None, "act",
            f"с первого появления уже ×{rf:.1f}" + (" — рост уже прошёл" if rf > RUN_FIRST_MAX else ""))
    if coin.get("h_note"):
        add("h_note", None, "pop", coin["h_note"])
    fh = ch.get("from_high")
    if fh:
        add("peak", fh >= SURVIVE_PEAK, "act", "у максимума" if fh >= 0.97 else f"−{(1 - fh) * 100:.0f}% от пика")
    hs = ch.get("hold")
    if hs in ("holds", "fake"):
        add("hold", hs == "holds", "act", "держит уровень: 10+ мин не ниже 85% от нового максимума" if hs == "holds"
            else "ложный пробой: за 10 мин после максимума упала больше чем на 30%")
    # 🧠 кошельки
    if coin.get("smart") or coin.get("converge"):
        add("smart", True, "wal", "купили умные кошельки: " + ", ".join((coin.get("converge") or coin.get("smart"))[:4]))
    if hc.get("top1") is not None:
        add("top1", hc["top1"] <= 5, "wal", f"крупнейший держатель {hc['top1']:.1f}%" + ("" if hc["top1"] <= 5 else " — больше 5%"))
    if hc.get("top10") is not None:
        add("top10", hc["top10"] <= 30, "wal", f"топ-10 {hc['top10']:.0f}%" + ("" if hc["top10"] <= 30 else " — больше 30%"))
    if hc.get("insiders") is not None:
        add("insiders", not hc["insiders"], "wal", "связанных групп кошельков нет (RugCheck)" if not hc["insiders"]
            else f"связанная группа кошельков: {hc['insiders']} (RugCheck)")
    if coin.get("bad_early"):
        add("bad_early", False, "wal", f"рано купили кошельки из прошлых скамов: {len(coin['bad_early'])}")
    r = coin.get("clu") or {}
    if r and not r.get("err"):
        tot, mx = float(r.get("total_pct") or 0), float(r.get("max_pct") or 0)
        add("cluster", True if mx < 5 and tot < 10 else (False if tot >= 10 else None), "wal",
            f"связанные кошельки: кластеров {r['count']}, крупнейший {mx:.0f}%, вместе {tot:.0f}%")
        bp = r.get("bundle_pct")
        if bp is not None:
            add("bundle", True if bp < 5 else (False if bp >= 10 else None), "wal",
                f"бандл на старте {bp:.0f}%" + (f" (держат {r['bundle_hold']}%)" if r.get("bundle_hold") is not None else ""))
        if (r.get("creator_pct") or 0) >= 3:
            add("creator_cl", False, "wal", f"создатель и его кластер держат {r['creator_pct']:.0f}%")
    L = coin.get("launch") or {}
    if L.get("snipe_pct") is not None:
        add("snipe", L["snipe_pct"] <= LAUNCH_SNIPE, "wal", f"на старте выкупили {L['snipe_pct']:.0f}%"
            + (" — выкуп на старте" if L["snipe_pct"] > LAUNCH_SNIPE else ""))
    if L.get("creator_bought_pct"):
        add("creator", bool(L.get("creator_bal")), "wal", "создатель держит свои монеты" if L.get("creator_bal")
            else "создатель продал свои монеты")
    # 🛡 риски / ликвидность
    if liq is None:
        add("liq", None, "risk", "ликвидность неизвестна")
    else:
        add("liq", float(liq) >= MIN_LIQ, "risk", f"ликвидность {_k(liq)}" + ("" if float(liq) >= MIN_LIQ else f" — меньше {_k(MIN_LIQ)}"))
        if mc and (not float(liq) or mc / float(liq) > 200):
            add("drawn", False, "risk", "ликвидности нет — пул пуст" if not float(liq) else
                f"капа в {mc / float(liq):.0f} раз больше ликвидности — нарисована")
    if hc.get("copycat"):
        add("copycat", False, "risk", "RugCheck: Copycat — копия чужой монеты")
    if float(hc.get("excluded_pct") or 0) >= 95 and int(hc.get("holders") or 0) < 200:
        add("inpool", False, "risk", f"почти никто не купил: {hc['excluded_pct']:.0f}% монет в пуле")
    run = ch.get("run24")
    if run and run > REV_MAX_RUN:
        add("run24", False, "risk", f"уже выросла ×{run:.1f} за сутки от минимума")
    d10 = dump_drop(liq, mc, hc.get("top10"))
    if d10 is not None:
        big_pool = bool(liq and mc and float(liq) / mc > LIQ_RATIO_MAX)     # там пул положил создатель — не ✅
        add("dump", (None if big_pool else True) if d10 < 0.5 else (False if d10 > 0.8 else None), "risk", f"если топ-10 продаст — цена упадёт ~{d10 * 100:.0f}%")
    if hc.get("top1") is not None and hc["top1"] > 5 and (d1 := dump_drop(liq, mc, hc["top1"])) is not None:
        add("dump1", d1 < 0.8, "risk", f"если крупнейший продаст — цена упадёт ~{d1 * 100:.0f}%")
    # 📖 тема дня DexScreener и оригинальность (ИИ только описывает)
    tr = coin.get("trend")
    if tr is not None:
        if tr.get("slug"):
            add("trend", True, "narr", f"тема: {tr['name']} — в тренде DexScreener {tr['days']}-й день, место {tr['rank']} {tr['arrow']}".strip())
        else:
            add("trend", False, "narr", "темы нет в трендах DexScreener")
    org = (coin.get("ai") or {}).get("оригинальность")
    if org is not None and org <= 2:
        add("copy", None, "narr", "похоже на копию (ИИ: оригинальность " + str(org) + "/5)")
    ai = coin.get("ai") or {}
    for k_, lab in (("тема", "тема (ИИ)"), ("оригинал_или_клон", "оригинал или клон (ИИ)"), ("стадия_темы", "стадия темы (ИИ)"),
                    ("что_пишут", "что пишут (ИИ)")):
        if str(ai.get(k_) or "").strip() and str(ai.get(k_)).strip().lower() != "непонятно":
            add("ai_" + k_, None, "narr", f"{lab}: {str(ai[k_]).strip()[:150]}")
    t = coin.get("theme")
    if t:
        add("theme", t["is_leader"], "narr", theme_line(t, coin["address"]))
    elif is_clone(data, coin):
        add("theme", False, "narr", "клон: такой тикер уже был и был крупнее")
    return out


def check_head(cs: list[dict]) -> str:
    n = [c for c in cs if c["ok"] is not None]
    ok = sum(1 for c in n if c["ok"])
    r = ok / len(n) if n else 0
    ic = "🟢" if r >= CHECK_GREEN else ("🟡" if r >= CHECK_YELLOW else "🔴")
    return f"{ic} {ok} из {len(n)} проверок"


def theme_word(t: dict | None) -> str:
    n = (t or {}).get("n") or 1
    return "тема новая" if n <= 1 else (f"тема горячая ({n} монеты за 72 ч)" if n <= 4 else f"тема уставшая ({n} монет за 72 ч)")


# ===================== СПИСОК НАБЛЮДЕНИЯ И «ВЫЖИВШИЕ» (задание 5, пункт 3) =====================
HQ: "queue.Queue" = queue.Queue()
HQ_PENDING: set = set()


_MINT_PROG: dict = {}
TOKEN_PROGS = {"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA": 165, "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb": None}


def holders_rpc(mint: str) -> int | None:
    """Живое число держателей: счета монеты с ненулевым балансом (узел Solana). RugCheck отдавал старое число
    (6478 → 6481 → 6495 у монеты ×5; проверка 15.11: RugCheck 573 и через минуту 572, узел — 488)."""
    prog = _MINT_PROG.get(mint)
    if prog is None:
        r = rpc("getAccountInfo", [mint, {"encoding": "base64", "dataSlice": {"offset": 0, "length": 0}}])
        prog = ((r or {}).get("value") or {}).get("owner")
        if prog not in TOKEN_PROGS:
            return None
        _MINT_PROG[mint] = prog
    flt = [{"memcmp": {"offset": 0, "bytes": mint}}]
    if TOKEN_PROGS[prog]:
        flt.insert(0, {"dataSize": TOKEN_PROGS[prog]})
    res = rpc("getProgramAccounts", [prog, {"encoding": "base64", "dataSlice": {"offset": 64, "length": 8}, "filters": flt}])
    if not isinstance(res, list):
        return None
    n = 0
    for acc in res:
        try:
            if int.from_bytes(base64.b64decode(acc["account"]["data"][0]), "little") > 0:
                n += 1
        except Exception:
            continue
    return n or None


def holders_count(addr: str) -> int | None:
    h = holders_rpc(addr)
    if h is not None:
        return h
    j = http_get(f"https://api.rugcheck.xyz/v1/tokens/{addr}/report", timeout=25)
    h = j.get("totalHolders") if isinstance(j, dict) else None
    return int(h) if isinstance(h, (int, float)) else None


def hq_put(addr: str, slot: str) -> None:
    if (addr, slot) not in HQ_PENDING:
        HQ_PENDING.add((addr, slot))
        HQ.put((addr, slot))


def holders_worker(data: dict) -> None:
    """Число держателей для списка наблюдения: при входе, через 15/30/60/120 мин и перед карточкой."""
    while True:
        addr, slot = HQ.get()
        HQ_PENDING.discard((addr, slot))
        try:
            x = data["universe"].get(addr)
            if x is None:
                continue
            h = holders_count(addr)
            if h is None:
                continue
            now = time.time()
            if slot in ("hl", "h0") and x.get("hl") and h < float(x["hl"]) * 0.2:
                continue                                    # 1702 → 26: сбой ответа — не верим
            x.setdefault("hist", []).append([round(now), h])
            del x["hist"][:-30]
            x["hl"], x["hl_ts"] = h, now
            if slot == "h0" and x.get("h0") is None:
                x["h0"] = h if h >= H0_MIN else None        # < 20 держателей при живом пуле — «нет данных»
            elif slot.startswith("s"):
                prev = [v.get("h") for k, v in sorted((x.get("snaps") or {}).items(), key=lambda kv: int(kv[0]))
                        if int(k) < int(slot[1:]) and v.get("h")]
                bad = prev and h < prev[-1] * 0.2           # упало больше чем на 80% — сбой источника, «нет данных»
                x.setdefault("snaps", {}).setdefault(slot[1:], {})["h"] = None if bad else h
        except Exception as e:
            log(f"держатели {addr[:8]}: {type(e).__name__} {e}")


def h_hour_of(data: dict, addr: str) -> int | None:
    """Сколько держателей прибавилось за последний час (по замерам списка наблюдения)."""
    x = data["universe"].get(addr) or (data.get("wl") or {}).get(addr) or {}
    hs = x.get("hist") or []
    if len(hs) < 2:
        return None
    now_t, now_h = hs[-1]
    old = [p for p in hs if now_t - p[0] >= 2400]
    base = old[-1] if old else hs[0]
    return int(now_h - base[1]) if now_t - base[0] >= 1200 else None


def watch_step(data: dict, a: str, x: dict, inf: dict, now: float) -> tuple | None:
    """Шаг списка наблюдения. Кандидат: «surv» — выжившая, «fast» — держатели быстро растут, «profile» — ⭐ платный
    профиль. Почему не прошла — в x["surv_why"] («нет: …»), для экспорта."""
    mc = float(inf.get("mcap") or 0)
    x["sym"] = inf.get("symbol")
    x["pair"], x["vol_h1"], x["liq_last"] = inf.get("pair"), inf.get("vol_h1"), inf.get("liq")
    if inf.get("price") and inf.get("mcap"):
        x["supply"] = float(inf["mcap"]) / float(inf["price"])
    x["mc_last"], x["mc_last_ts"] = mc, now
    live = (inf.get("liq") or 0) >= BLOCK_LIQ
    if "mc_first" not in x and mc >= 100:
        x["mc_first"] = mc                               # капа при первом появлении
    if not x.get("w0"):
        if WATCH_MC_MIN <= mc <= WATCH_MC_MAX:
            x["w0"], x["pk"], x["pk_ts"] = now, mc, now
            hq_put(a, "h0")
        return None
    if mc > float(x.get("pk") or 0):
        x["pk"], x["pk_ts"] = mc, now
    take_snaps(a, x, inf, now, mc, live)
    if mc < END_MCAP:                                     # мёртвые на «выжившую» больше не проверяем
        x["surv_why"] = f"нет: капа {_k(mc)} — умерла"
        return None
    if x.get("surv") or x.get("fast") or x.get("prof") or now - float(x.get("surv_try") or 0) < 300:
        return None
    if mc < MARKET_MIN_MC or (inf.get("liq") or 0) < MARKET_MIN_LIQ:
        x["surv_why"] = f"нет: с рынка нужна капа от {_k(MARKET_MIN_MC)} и ликвидность от {_k(MARKET_MIN_LIQ)}"
        return None
    h0 = x.get("h0")
    hl = x.get("hl") if now - float(x.get("hl_ts") or 0) <= 600 else None
    paid = bool(x.get("profile")) or str(x.get("src") or "").startswith("dex:") or float(inf.get("boosts") or 0) > 0
    ment = len((data.get("mentions") or {}).get(a) or [])
    # ⭐ платный профиль: возраст < 3 ч, капа $70K–$1M — сразу, без ожидания (пробно)
    if PROFILE_ON and (x.get("profile") or str(x.get("src") or "").startswith("dex:профиль")) \
            and (inf.get("age_h") or 99) < PROFILE_AGE_H and mc <= PROFILE_MC_MAX:
        return ("profile", mc, int(paid), ment, a, x, inf)
    # 🚀 быстрая дорожка: держатели ×2 и 1000+, 15 мин – 2 ч от первого появления, капа не ниже первой, не до простоя
    before_boot = x["first"] < BOOT["ts"] and BOOT.get("downtime", 0) > 600
    if FAST_HOLDERS_MIN and FAST_MIN * 60 <= now - x["first"] <= FAST_WINDOW_H * 3600 and h0 and live \
            and mc >= float(x.get("mc_first") or 0) and not before_boot:
        if hl is None:
            if now - float(x.get("hl_ts") or 0) > 600:
                hq_put(a, "hl")
        elif hl != h0 and hl >= max(FAST_HOLDERS_MIN, FAST_HOLDERS_X * h0):
            return ("fast", hl / max(1, h0), int(paid), ment, a, x, inf)
    if now - x["first"] < SURVIVE_MIN * 60:
        return None
    why = None
    if (inf.get("age_h") or 0) < SURVIVE_AGE_H:
        why = "монете меньше часа"
    elif not (WATCH_MC_MIN <= mc <= WATCH_MC_MAX):
        why = f"капа {_k(mc)} вне {_k(WATCH_MC_MIN)}–{_k(WATCH_MC_MAX)}"
    elif mc < SURVIVE_PEAK * float(x["pk"]):
        why = f"упала больше чем на {(1 - SURVIVE_PEAK) * 100:.0f}% от пика"
    elif now - float(x.get("pk_ts") or now) > SURVIVE_PEAK_MIN * 60:
        why = f"с пика прошло больше {SURVIVE_PEAK_MIN:g} мин без нового максимума"
    elif (inf.get("liq") or 0) < SURVIVE_LIQ:
        why = f"ликвидность меньше {_k(SURVIVE_LIQ)}"
    elif x.get("fb_ts") and now - x["fb_ts"] < FALSE_BREAK_PAUSE_MIN * 60 and float(x["pk"]) <= float(x.get("fb_pk") or 0):
        why = "пауза после ложного пробоя"
    elif inf.get("buys_h1") and (inf.get("sells_h1") or 0) < SURVIVE_SELL * inf["buys_h1"] * 0.8:
        why = "продают мало"
    if why:
        x["surv_why"] = "нет: " + why
        return None
    if h0 is not None and hl is None and now - float(x.get("hl_ts") or 0) > 600:
        hq_put(a, "hl")                                  # спросим свежее число и вернёмся
        return None
    if h0 is None or hl is None or hl == h0:             # нет данных / число не меняется — правило не применяем
        x["h_note"] = "держатели: нет данных"
    elif hl < SURVIVE_HOLDERS or hl < h0 * (1 + SURVIVE_GROW):
        x["surv_why"] = f"нет: держателей {h0} → {hl} (нужно +{SURVIVE_GROW * 100:.0f}% и {SURVIVE_HOLDERS}+)"
        return None
    grow = ((hl / max(1, h0) - 1) if (h0 and hl and hl != h0) else 0) / max(0.25, (now - x["w0"]) / 3600)
    return ("surv", grow, int(paid), ment, a, x, inf)


def take_snaps(a: str, x: dict, inf: dict, now: float, mc: float, live: bool) -> None:
    """Снимки 15/30/60/120 мин: только свежий ответ и только в своё окно; иначе пусто (старое не копируем)."""
    for m in SNAP_MINS:
        k = str(m)
        if k in (x.get("snaps") or {}) or now - x["first"] < m * 60:
            continue
        if now - x["first"] > (m + SNAP_WIN) * 60:
            x.setdefault("snaps", {})[k] = {"p": None, "mc": None, "at": None}
            continue
        ok_mc = mc >= 100 or not live                     # капа < $100 при живом пуле — «нет данных»
        x.setdefault("snaps", {})[k] = {"p": inf.get("price") if ok_mc else None, "mc": round(mc) if ok_mc else None,
                                        "at": round((now - x["first"]) / 60)}
        hq_put(a, f"s{m}")


def survivors_send(data: dict, cands: list) -> int:
    """Не больше MARKET_MAX_HOUR карточек 👀 в час: сначала самый быстрый рост держателей."""
    now = time.time()
    sent = [t for t in data["meta"].get("surv_sent") or [] if now - t < 3600]
    n = 0
    fsent = [t for t in data["meta"].get("fast_sent") or [] if now - t < 3600]
    psent = [t for t in data["meta"].get("prof_sent") or [] if now - t < 3600]
    for typ, grow, _, _, a, x, inf in sorted(cands, key=lambda c: (c[0] == "fast", c[0] == "profile", c[1], c[2], c[3]),
                                             reverse=True):
        if (typ == "surv" and len(sent) >= MARKET_MAX_HOUR) or (typ == "fast" and len(fsent) >= FAST_MAX_HOUR) \
                or (typ == "profile" and len(psent) >= PROFILE_MAX_HOUR):
            x["surv_why"] = "нет: лимит карточек в час"
            continue
        x["surv_try"] = now
        if (nm := not_meme(inf)):
            x["surv"], x["prof"], x["surv_why"] = "skip", now, "нет: " + nm
            continue
        if typ == "profile":                              # ⭐ блоки явного скама + проверки задания 13 — и сразу карточка
            b5, s5 = int(inf.get("buys_m5") or 0), int(inf.get("sells_m5") or 0)
            why = ("ниже 70% от пика наблюдения" if float(inf.get("mcap") or 0) < 0.7 * float(x.get("pk") or 0) else
                   f"продавцов за 5 мин {s5} — вдвое больше покупателей {b5}" if s5 >= 2 * max(1, b5) else
                   "раньше уже записана умершей" if was_dead(data, a) else "")
            if why:
                x["surv_why"] = "нет: " + why
                continue
            key = a if a not in data["coins"] else a + "#prof"
            c = evaluate(data, a, inf, x.get("src", "dex:профиль"), x.get("posts"), kind="profile", key=key, quiet=True)
            x["prof"] = now
            if c["level"] == "profile" and int((c.get("hold") or {}).get("holders") or 0) < MIN_HOLDERS_CARD:
                c["level"], x["surv_why"] = "quiet", f"нет: держателей {(c.get('hold') or {}).get('holders')} (нужно {MIN_HOLDERS_CARD}+)"
                continue
            if c["level"] != "profile":
                x["surv_why"] = "нет: " + str(c.get("block") or "фильтр")
                continue
            c["first"], c["mc_first"] = x.get("first"), x.get("mc_first")
            x["surv_why"] = "да: ⭐ платный профиль"
            psent.append(now)
            card_send(c, data, reason="⭐ платный профиль DexScreener")
            n += 1
            continue
        act = pool_activity(inf["pair"]) if inf.get("pair") else {}
        b, sl = act.get("buyers_h1"), act.get("sellers_h1")
        if b and (sl is None or sl < SURVIVE_SELL * b):
            x["surv_why"] = f"нет: продавцов {sl} при {b} покупателях"
            continue
        if typ == "surv" and act.get("avg_trade") is not None and act["avg_trade"] < SURVIVE_AVG:
            x["surv_why"] = f"нет: средняя сделка ${act['avg_trade']:.0f}"
            continue
        if typ == "surv":
            hs = hold_state(candles_5m(inf["pair"], token=a)) if inf.get("pair") else None
            if hs == "fake":                              # пауза, а не приговор (задание 8)
                x["fb_ts"], x["fb_pk"] = now, x.get("pk")
                x["surv_why"] = f"нет: ложный пробой (пауза {FALSE_BREAK_PAUSE_MIN:g} мин или до нового максимума)"
                continue
            if hs == "fresh":                             # новый максимум только что — ждём 10 мин
                x["surv_why"] = "нет: свежий максимум, ждём 10 мин"
                continue
        kind = "survivor" if typ == "surv" else "fast_holders"
        key = a if a not in data["coins"] else a + ("#surv" if typ == "surv" else "#fast")
        c = evaluate(data, a, inf, x.get("src", "market"), x.get("posts"), kind=kind, key=key, quiet=True)
        if c["level"] != kind:
            x["surv"], x["surv_why"] = "blocked", "нет: " + str(c.get("block") or "фильтр")
            continue
        if int((c.get("hold") or {}).get("holders") or 0) < MIN_HOLDERS_CARD:
            c["level"], x["surv_why"] = "quiet", f"нет: держателей {(c.get('hold') or {}).get('holders')} (нужно {MIN_HOLDERS_CARD}+)"
            continue
        c["h0"], c["w0"], c["first"], c["mc_first"] = x.get("h0"), x.get("w0"), x.get("first"), x.get("mc_first")
        if x.get("h_note"):
            c["h_note"] = x["h_note"]
        if typ == "fast":
            c["fast_note"] = f"🚀 держатели ×{grow:.1f} за {(now - x['first']) / 60:.0f} мин"
            x["fast"], x["surv_why"] = now, "да: 🚀 держатели быстро растут"
            fsent.append(now)
        else:
            x["surv"], x["surv_why"] = now, "да"
            sent.append(now)
        card_send(c, data, reason=c.get("fast_note") or "👀 выжившая")
        n += 1
        log(f"{'🚀' if typ == 'fast' else '👀'} {kind} {c.get('symbol')}: держателей {x.get('h0')} → {x.get('hl')}, "
            f"капа {_k(inf.get('mcap'))}")
    data["meta"]["surv_sent"], data["meta"]["fast_sent"], data["meta"]["prof_sent"] = sent, fsent, psent
    return n


def watch_text(data: dict) -> str:
    """Кнопка «Наблюдаю»: топ-15 списка наблюдения по росту держателей."""
    now = time.time()
    rows = []
    for a, x in data["universe"].items():
        if not x.get("w0") or x.get("dead"):
            continue
        h0, hl = x.get("h0"), x.get("hl") or x.get("h0")
        g = (hl / h0 - 1) if h0 and hl else None
        rows.append((g if g is not None else -1, a, x, hl))
    rows.sort(key=lambda r: -r[0])
    if not rows:
        return f"👁 Список наблюдения пуст (монеты от {_k(WATCH_MC_MIN)} появятся в течение часа)."
    out = [f"👁 <b>Наблюдаю</b>: {len(rows)} монет (капа {_k(WATCH_MC_MIN)}–{_k(WATCH_MC_MAX)}). Топ-15 по росту держателей:"]
    for g, a, x, hl in rows[:15]:
        snaps = x.get("snaps") or {}
        last_mc = max(snaps.items(), key=lambda kv: int(kv[0]))[1].get("mc") if snaps else x.get("pk")
        out.append(f"• <b>${html.escape(str(x.get('sym') or '?'))}</b> {_k(last_mc)} (пик {_k(x.get('pk'))}) · "
                   f"держателей {x.get('h0') or '?'} → {hl or '?'}" + (f" ({g * 100:+.0f}%)" if g is not None and g > -1 else "")
                   + f" · в наблюдении {(now - x['first']) / 60:.0f} мин"
                   + (" · 👀 карточка была" if isinstance(x.get("surv"), float) else "")
                   + f"\n   <code>{a}</code>")
    return "\n".join(out)


# ===================== КАРТОЧКА-КАРТИНКА (задание 7) =====================
CARD_IMAGE = os.getenv("CARD_IMAGE", "1") == "1"
DIGEST_IMAGE = os.getenv("DIGEST_IMAGE", "0") == "1"
CARD_EDIT_SEC = env_f("CARD_EDIT_SEC", 480)          # подпись — не чаще раза в 8 мин (и сразу на ×2/×3/×5/×10)
LOGO_DIR = "logos"
LOGO_URLS: dict = {}                                 # иконки из token-profiles DexScreener
try:
    import card_image as _CI                         # рисует картинку; нужна Pillow (pip install pillow)
except Exception as _e:                              # нет Pillow / файла — будут текстовые карточки
    _CI = None
    _CI_ERR = f"{type(_e).__name__}: {_e}"


def logo_bytes(coin: dict) -> bytes | None:
    """Логотип: imageUrl пары DexScreener → icon из token-profiles. Таймаут 5 с, до 300 КБ, кеш в logos/."""
    a = coin["address"]
    path = os.path.join(LOGO_DIR, a + ".img")
    if os.path.exists(path):
        try:
            with open(path, "rb") as f:
                b = f.read()
            return b or None
        except Exception:
            return None
    b = None
    for url in (coin.get("image"), LOGO_URLS.get(a)):
        if not url:
            continue
        try:
            r = requests.get(url, headers=UA, timeout=5, stream=True)
            if r.status_code != 200:
                continue
            buf = b""
            for chunk in r.iter_content(16384):
                buf += chunk
                if len(buf) > 300_000:
                    buf = b""
                    break
            if buf:
                b = buf
                break
        except Exception:
            continue
    try:
        os.makedirs(LOGO_DIR, exist_ok=True)
        with open(path, "wb") as f:
            f.write(b or b"")                        # пустой файл — «не скачалось», не пробуем снова
    except Exception:
        pass
    return b


SHORT = {"holders": "держатели", "trade2": "покупают и продают", "avg": "сделка", "vol": "объём настоящий", "peak": "у пика",
         "hold": "держит уровень", "top1": "крупнейший", "top10": "топ-10", "insiders": "нет связанных", "liq": "ликвидность",
         "theme": "лидер темы", "trend": "тема в тренде", "smart": "умные кошельки", "snipe": "чистый старт",
         "creator": "создатель держит", "copy": "оригинальная"}
SHORT_BAD = {"holders": "мало держателей", "trade2": "продают мало", "avg": "мелкие сделки", "vol": "объём накручен",
             "peak": "далеко от пика", "hold": "ложный пробой", "top1": "крупный держатель", "top10": "топ-10 большой",
             "insiders": "связанные кошельки", "liq": "мало ликвидности", "theme": "не лидер темы", "trend": "темы нет в трендах",
             "botfarm": "ферма ботов", "copycat": "Copycat", "run24": "уже ×3 за сутки", "dump": "топ-10 обвалит",
             "dump1": "крупный обвалит", "bad_early": "скамеры среди первых", "snipe": "выкуп на старте",
             "creator": "создатель продал", "drawn": "капа нарисована", "inpool": "всё в пуле", "copy": "похоже на копию"}


def card_data(coin: dict, data: dict) -> dict:
    cs = checks(coin, data)
    n = [c for c in cs if c["ok"] is not None]
    hc = coin.get("hold") or {}
    x = data["universe"].get(coin["address"]) or (data.get("wl") or {}).get(coin["address"]) or {}
    mc0, p0 = float(coin.get("mcap_at") or 0), float(coin.get("price_at") or 0)
    supply = mc0 / p0 if p0 else 0
    candles, sig_i = [], None
    if coin.get("pair") and supply:
        raw = candles_5m(coin["pair"], token=coin["address"])[-80:]
        for i, c in enumerate(raw):
            o, h, lo, cl = c[1] * supply, c[2] * supply, c[3] * supply, c[4] * supply
            h = min(h, 3 * max(o, cl))                    # дикие фитили не рисуем
            candles.append((o, h, lo, cl))
            if c[0] <= float(coin["ts"]):
                sig_i = i
    age = coin.get("age_h_at")
    if age is not None:
        age = float(age) + (time.time() - float(coin["ts"])) / 3600
    age_s = "" if age is None else (f"возраст {age * 60:.0f} мин" if age < 1 else
                                    f"возраст {age:.1f} ч" if age < 48 else f"возраст {age / 24:.0f} дн.")
    act = coin.get("act") or {}
    hn = x.get("hl") or hc.get("holders")
    num = {"holders": f"держателей {hn}" if hn else None,
           "avg": f"сделка ${act['avg_trade']:.0f}" if act.get("avg_trade") is not None else None,
           "top1": f"крупнейший {hc['top1']:.0f}%" if hc.get("top1") is not None else None,
           "top10": f"топ-10 {hc['top10']:.0f}%" if hc.get("top10") is not None else None,
           "liq": f"ликвидность {_k(coin.get('liq_at'))}" if coin.get("liq_at") else None}
    chips = [((num.get(c["k"]) or SHORT.get(c["k"], c["t"][:24])) if c["ok"]
              else (num.get(c["k"]) and SHORT_BAD.get(c["k"], "") + ": " + num[c["k"]].split(" ", 1)[-1]
                    or SHORT_BAD.get(c["k"], c["t"][:24])), bool(c["ok"])) for c in n]
    chips = [c for c in chips if not c[1]][:4] + [c for c in chips if c[1]]          # сначала риски, потом плюсы
    posts = coin.get("posts") or {}
    src = (", ".join(list(posts)[:2]) + (f" + ещё {len(posts) - 2}" if len(posts) > 2 else "")) if posts else \
        {"survivor": "рынок: выжившая", "fast_holders": "рынок: держатели быстро растут", "smart": "кошельки сошлись"}.get(
            coin.get("level"), str(coin.get("src") or ""))
    return {"name": str(coin.get("name") or "?"), "symbol": str(coin.get("symbol") or "?"), "age": age_s,
            "ok": sum(1 for c in n if c["ok"]), "total": max(1, len(n)),
            "mcap": mc0 * float(coin.get("now") or 1), "liq": coin.get("liq_last") or coin.get("liq_at"),
            "holders": x.get("hl") or hc.get("holders"), "holders_delta": coin.get("h_hour") or h_hour_of(data, coin["address"]),
            "avg_trade": (coin.get("act") or {}).get("avg_trade"), "candles": candles, "signal_i": sig_i,
            "prices": [], "checks": chips[:8], "source": src, "verdict": verdict(coin, data)[0] if SIMPLE_CARD else None,
            "time": datetime.fromtimestamp(float(coin["ts"])).strftime("%d.%m %H:%M"), "logo": logo_bytes(coin)}


def caption_text(coin: dict, data: dict) -> str:
    """Подпись под картинкой: до 900 знаков (лимит Telegram 1024)."""
    if coin.get("user_mark") == "scam":
        return f"💀 <b>Скам (отметил я)</b> — ${html.escape(str(coin.get('symbol')))}"
    if SIMPLE_CARD:
        return simple_caption(coin, data)
    cs = checks(coin, data)
    head = check_head(cs)
    e = html.escape
    narr = coin.get("narr") or narr_fallback(coin, data)
    posts = coin.get("posts") or {}
    ms = (data.get("mentions") or {}).get(coin["address"]) or []
    xs = {m["chat"] for m in ms if is_x_chat(m["chat"])}
    where = (f"📣 {len(posts)} чат(ов): " + ", ".join(list(posts)[:2])) if posts else "📣 с рынка"
    if xs:
        where += f" · X: {len(xs)}"
    act = coin.get("act") or {}
    a_ = []
    if act.get("buyers_h1") is not None:
        a_.append(f"{act['buyers_h1']}/{act.get('sellers_h1')} покуп/прод за час")
    if act.get("avg_trade") is not None:
        a_.append(f"сделка ${act['avg_trade']:.0f}")
    risk = [c["t"] for c in cs if c["ok"] is False]
    mx, now_m = float(coin.get("max") or 1), float(coin.get("now") or 1)
    cl = coin.get("clone_of")
    lines = (["⚠️ <b>пул не сожжён (fluxbeam) — создатель может забрать ликвидность</b>"] if coin.get("flux_risk") else []) + [f"{head.split()[0]} <b>{e(str(coin.get('name')))}</b> (${e(str(coin.get('symbol')))}) — "
             + " ".join(head.split()[1:]) + (f" · {e(coin['fast_note'])}" if coin.get("fast_note") else "")
             + (" · 👯 клон" if cl else ""),
             (f"👯 по ${e(str(coin.get('symbol')))} уже была карточка {cl['h']:g} ч назад: <code>{cl['addr']}</code>, "
              f"та сейчас ×{cl['x']:.1f}") if cl else "",
             e(dip_hold_line(coin["dip_info"])) if coin.get("dip_info") else "",
             e(wave_line(coin["wave"])) if coin.get("wave") else "",
             e(cluster_line(coin.get("clu"))) if coin.get("clu") else "❔ связи: нет данных",
             e(insider_line(coin)),
             e(own_line(coin)),
             (f"💬 упоминаний в чатах: {nm}" if (nm := chat_mentions(data, coin)) else ""),
             "📖 " + e(narr[:230]),
             e(where[:120]) + (" · ⚡ " + e(", ".join(a_)) if a_ else ""),
             "🛡 " + (e(risk[0][:120]) + (f" (+ ещё {len(risk) - 1})" if len(risk) > 1 else "") if risk else "явных рисков нет"),
             ("➕ " + e("; ".join(coin["reasons"][1:])[:150]) if len(coin.get("reasons") or []) > 1 else "")
             + ("🐜 очень мелкая" if coin.get("tiny") else ""),
             (f"📈 сейчас ×{now_m:.1f} · пик ×{mx:.1f} (после сигнала)" if not coin.get("dead") else e(status_line(coin))),
             e(dip_line(data, coin["address"])),
             f"<code>{coin['address']}</code>"]
    out = "\n".join(x for x in lines if x)
    return out if len(out) <= 900 else out[:880] + "…"


def card_kb(coin: dict) -> dict:
    """Кнопки: Гуд/Скам · Обновить/Подробно · GMGN/DexScreener/X · скопировать адрес."""
    k, mk, a = coin.get("key") or coin["address"], coin.get("user_mark"), coin["address"]
    if SIMPLE_CARD:                                    # задание 23: [𝕏] [GMGN] [DexScreener] / [Подробнее] [Гуд] [Скам]
        xu = ((coin.get("soc") or {}).get("x") or {}).get("url")
        orig = (coin.get("fake") or {}).get("orig")
        r1 = ([{"text": "🔎 Оригинал", "url": f"https://dexscreener.com/solana/{orig}"}] if orig else []) + \
            ([{"text": "𝕏", "url": xu if "://" in xu else "https://" + xu}] if xu else []) + [
            {"text": "GMGN", "url": f"https://gmgn.ai/sol/token/{a}"},
            {"text": "DexScreener", "url": f"https://dexscreener.com/solana/{a}"}, x_btn(a)]
        return {"inline_keyboard": [r1, [
            {"text": "🔼 Свернуть" if coin.get("expanded") else "📋 Подробнее", "callback_data": f"d|{k}"[:64]},
            {"text": "✅ Гуд" if mk == "good" else "👍 Гуд", "callback_data": f"g|{k}"[:64]},
            {"text": "☑️ Скам" if mk == "scam" else "💀 Скам", "callback_data": f"s|{k}"[:64]}],
            [{"text": "📎 Скопировать адрес", "copy_text": {"text": a}}]]}
    return {"inline_keyboard": [
        [{"text": "✅ Гуд" if mk == "good" else "👍 Гуд", "callback_data": f"g|{k}"[:64]},
         {"text": "☑️ Скам (отмечено)" if mk == "scam" else "💀 Скам", "callback_data": f"s|{k}"[:64]}],
        [{"text": "🔄 Обновить", "callback_data": f"r|{k}"[:64]}, {"text": "📋 Подробно", "callback_data": f"d|{k}"[:64]}],
        [{"text": "GMGN", "url": f"https://gmgn.ai/sol/token/{a}"}, {"text": "DexScreener", "url": f"https://dexscreener.com/solana/{a}"},
         x_btn(a)],
        [{"text": "📎 Скопировать адрес", "copy_text": {"text": a}}]]}


def tg_file(method: str, payload: dict, png: bytes) -> dict | None:
    """Запрос Telegram с картинкой (multipart)."""
    if not BOT_TOKEN or not CHAT_ID:
        return None
    LIMITS["telegram"].wait()
    body = {k: (json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v) for k, v in payload.items()}
    try:
        r = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/{method}", data=body,
                          files={"photo": ("card.png", png, "image/png")}, timeout=40)
        j = r.json()
        if not j.get("ok") and "not modified" not in str(j.get("description")):
            log(f"❗ Telegram {method}: {j.get('error_code')} {j.get('description')}")
        return j
    except Exception as e:
        log(f"❗ Telegram {method}: нет связи ({type(e).__name__})")
        return None


def card_png(coin: dict, data: dict) -> bytes | None:
    if not CARD_IMAGE or _CI is None:
        return None
    try:
        return _CI.make_card(card_data(coin, data))
    except Exception as e:
        log(f"картинка {coin.get('symbol')}: {type(e).__name__} {e} — шлю текстом")
        return None


def sym_key(sym) -> str:
    """Тикер без регистра и похожих букв (латинская e и русская е и т.п.)."""
    return re.sub(r"[^0-9a-z]", "", fold(str(sym or "").lstrip("$")))


def clone_of(data: dict, coin: dict) -> dict | None:
    """По монете с таким же тикером (другой адрес) уже была карточка за CLONE_H часов?"""
    k = sym_key(coin.get("symbol"))
    if not k:
        return None
    now = time.time()
    best = None
    for c in data["coins"].values():
        if c["address"] != coin["address"] and c.get("card_mid") and sym_key(c.get("symbol")) == k \
                and now - float(c.get("card_ts") or 0) < CLONE_H * 3600:
            if best is None or c["card_ts"] > best["card_ts"]:
                best = c
    if not best:
        return None
    return {"addr": best["address"], "h": round((now - best["card_ts"]) / 3600, 1), "x": round(float(best.get("now") or 1), 2)}


def wave_info(data: dict, sym, me: str | None = None) -> dict | None:
    """Волна клонов: по тикеру за 6 ч 3+ разных адреса. Лидер — самая большая капа и держатели сейчас среди живых
    и не заблокированных как явный скам."""
    k = sym_key(sym)
    if not k:
        return None
    now = time.time()
    mem: dict = {}
    for a, x in data["universe"].items():
        if x.get("sym") and now - x["first"] < WAVE_H * 3600 and sym_key(x["sym"]) == k:
            mem[a] = int(x.get("hl") or x.get("h0") or 0)
    for c in list(data["coins"].values()) + list(data["tgcheck"].values()):
        if now - float(c.get("ts") or 0) < WAVE_H * 3600 and sym_key(c.get("symbol")) == k:
            mem[c["address"]] = max(mem.get(c["address"], 0), int((c.get("hold") or {}).get("holders") or 0))
    if me:
        mem.setdefault(me, 0)
    if len(mem) < WAVE_N:
        return None
    infos = dex_batch(list(mem)[:90])
    bad = {c["address"] for c in data["coins"].values() if c.get("block") or c.get("dead")}
    alive = [a for a in mem if a in infos and float(infos[a].get("mcap") or 0) >= END_MCAP and a not in bad]
    order = sorted(alive, key=lambda a: (float(infos[a].get("mcap") or 0), mem[a]), reverse=True)
    if not order:
        return None
    return {"n": len(mem), "leader": order[0], "rank": (order.index(me) + 1) if me in order else None,
            "is_leader": me == order[0], "sym": str(sym), "key": k}


def wave_line(w: dict) -> str:
    n = w["n"]
    wd = "монета" if n % 10 == 1 and n % 100 != 11 else ("монеты" if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14 else "монет")
    return (f"👯 волна клонов ${w['sym']}: {n} {wd} за {WAVE_H:g} ч, эта — "
            + (f"{w['rank']}-я по капе" if w.get("rank") else "не среди живых") + ("" if w.get("is_leader") else f" (лидер — {w['leader']})"))


def wave_round(data: dict) -> None:
    """Раз в 2 мин: пересчитать лидеров волн. Сменился — старому строку «лидер сменился», новому — тихая карточка."""
    waves = data["meta"].setdefault("waves", {})
    now = time.time()
    for k, w in list(waves.items()):
        if now - w["ts"] > WAVE_H * 3600 * 2:
            waves.pop(k, None)
            continue
        wi = wave_info(data, w["sym"], w["leader"])
        if not wi or wi["is_leader"]:
            continue
        new = wi["leader"]
        old = carded(data, w["leader"])
        if old:
            old.setdefault("reasons", ["первая карточка"]).append(f"👯 лидер сменился → {new}")
            old["wave"] = wi
            card_edit(old, data, force=True)
        log(f"👯 волна ${w['sym']}: лидер сменился {w['leader'][:6]}… → {new[:6]}…")
        w["leader"], w["ts"] = new, now
        if carded(data, new):
            continue
        inf = dex_batch([new]).get(new)
        if inf:
            silent_add(data, "волна", new, inf, src=f"лидер волны ${w['sym']}")
            c = evaluate(data, new, inf, f"👯 лидер волны ${w['sym']}", kind="wave", key=new + "#wave", quiet=True)
            if c["level"] == "wave" and not MARKET_ENABLED:
                card_send(c, data, reason="👯 новый лидер волны клонов")


def carded(data: dict, addr: str, skip: dict | None = None) -> dict | None:
    """Уже присланная карточка по этой монете (любого вида)."""
    for c in data["coins"].values():
        if c["address"] == addr and c.get("card_mid") and c is not skip and not c.get("card_deleted"):
            return c
    return None


def first_mc(data: dict, coin: dict) -> float | None:
    """Капа, когда скрипт увидел монету впервые."""
    a = coin["address"]
    x = data["universe"].get(a) or (data.get("wl") or {}).get(a) or {}
    if coin.get("mc_first") or x.get("mc_first"):
        return float(coin.get("mc_first") or x["mc_first"])
    recs = [c for c in list(data["coins"].values()) + list(data["tgcheck"].values()) if c["address"] == a and c.get("mcap_at")]
    return float(min(recs, key=lambda c: c["ts"])["mcap_at"]) if recs else None


def run_first(data: dict, coin: dict) -> float | None:
    m0 = first_mc(data, coin)
    now_mc = float(coin.get("mcap_at") or 0) * float(coin.get("now") or 1)
    return now_mc / m0 if m0 and now_mc else None


_CARD_LOCK = threading.Lock()
_CARD_PENDING: set = set()


def card_send(coin: dict, data: dict, reason: str | None = None) -> None:
    """Одна монета — одна карточка (по адресу, а не по паре или виду): если карточка уже была, обновляем её и
    дописываем причину строкой. Капа 0 — карточку не шлём, ждём данных до 10 минут."""
    a = coin["address"]
    if not carded(data, a, skip=coin) and not coin.get("gate_done"):   # задание 40: перед любой новой карточкой
        coin["gate_done"] = True
        why = fake_gate(coin) or (ticker_dupe(data, coin) if coin.get("kind") in ("market", "rise", "dip70", "corridor", "wallets") else "")
        if why:
            coin.update(block=why, level="blocked")
            log(f"⛔ {coin.get('symbol')}: карточки нет — {why}")
            return
    if CLUSTER_ON and not coin.get("clu_done") and float(coin.get("mcap_at") or 0) and not carded(data, a, skip=coin):
        threading.Thread(target=cluster_then_send, args=(coin, data, reason), daemon=True).start()
        return                                         # 🫧 сначала связи кошельков (тяжело) — потом карточка или блок
    if not float(coin.get("mcap_at") or 0):
        data["meta"].setdefault("mc_wait", {})[coin.get("key") or a] = {"ts": time.time(), "reason": reason}
        log(f"капа 0 у {coin.get('symbol')} — жду данных до {MC_WAIT_MIN:g} мин")
        return
    for _ in range(60):                               # другой поток прямо сейчас шлёт карточку по этой монете
        with _CARD_LOCK:
            old = carded(data, a, skip=coin)
            if old or a not in _CARD_PENDING:
                if not old:
                    _CARD_PENDING.add(a)
                break
        time.sleep(0.5)
    try:
        _card_send(coin, data, reason, old)
    finally:
        with _CARD_LOCK:
            _CARD_PENDING.discard(a)


def mc_wait_round(data: dict) -> None:
    """Раз в минуту: монеты с капой 0 — данные появились → карточка; 10 мин нет — в лог, без карточки."""
    w = data["meta"].get("mc_wait") or {}
    if not w:
        return
    keys = [k for k in w if k in data["coins"]]
    infos = dex_batch(list({data["coins"][k]["address"] for k in keys}))
    for k in list(w):
        c = data["coins"].get(k)
        inf = infos.get(c["address"]) if c else None
        if c and inf and float(inf.get("mcap") or 0) > 0:
            c.update(mcap_at=inf["mcap"], price_at=inf.get("price") or c.get("price_at"),
                     liq_at=c.get("liq_at") or inf.get("liq"), liq_last=inf.get("liq"))
            r = w.pop(k)
            card_send(c, data, reason=r.get("reason"))
        elif not c or time.time() - w[k]["ts"] > MC_WAIT_MIN * 60:
            log(f"капа так и не пришла у {(c or {}).get('symbol') or k[:8]} — карточку не шлю")
            w.pop(k, None)


def _card_send(coin: dict, data: dict, reason: str | None, old: dict | None) -> None:
    if old:
        if not old.get("reasons"):
            old["reasons"] = ["первая карточка"]
        if reason and reason not in (old.get("reasons") or []):
            old.setdefault("reasons", []).append(reason)
        for ch, t in (coin.get("posts") or {}).items():
            old.setdefault("posts", {}).setdefault(ch, t)
        coin["merged_into"] = old.get("key")
        card_edit(old, data, force=True)
        return
    # со звуком: главная группа, 2+ группы, «кошельки сошлись»; рынок, «очень мелкая», «рост уже прошёл» — тихо
    silent = not (coin.get("sound") or coin.get("level") in ("smart", "hot"))
    wi = wave_info(data, coin.get("symbol"), coin["address"])
    main_grp = any(is_main(g) for g in (coin.get("posts") or {}))
    if wi:
        coin["wave"] = wi
        if not wi["is_leader"] and not main_grp and not MARKET_ENABLED:   # волна клонов: только лидер (пока рынок без фильтров — нет)
            coin["wave_skip"] = True
            log(f"👯 волна ${coin.get('symbol')}: {coin['address'][:6]}… не лидер ({wi['n']} монет) — без карточки")
            return
        if wi["is_leader"]:
            data["meta"].setdefault("waves", {})[wi["key"]] = {"leader": coin["address"], "sym": coin.get("symbol"),
                                                               "ts": time.time()}
    cl = clone_of(data, coin) if not wi else None
    if cl:
        coin["clone_of"], silent = cl, True             # 👯 клон: другая монета с таким же тикером — тихо
    if coin.get("flux_risk") or coin.get("level") == "wave":
        silent = True
    rf = run_first(data, coin)
    if rf and rf > RUN_FIRST_MAX:
        silent = True
    if reason:
        coin["reasons"] = [reason]
    if "soc" not in coin:
        social_for(coin, data)                       # проверка связей выключена — соцсети всё равно
    coin["card_ts"] = time.time()
    coin["card_px"] = coin.get("card_px") or coin.get("price_at")     # для hit_40: цена на момент карточки
    t0 = time.time()
    png = card_png(coin, data)
    tm(coin, "картинка", t0)
    t0 = time.time()
    mid = None
    if png and BOT_TOKEN and CHAT_ID:
        cap = caption_text(coin, data)
        j = tg_file("sendPhoto", {"chat_id": CHAT_ID, "caption": cap, "parse_mode": "HTML", "disable_notification": silent,
                                  "reply_markup": card_kb(coin)}, png) or {}
        mid = (j.get("result") or {}).get("message_id")
        if mid:
            coin["photo"], coin["card_txt"], coin["img_x"] = True, cap, 1
    if not mid:                                   # Pillow нет / ошибка рисования / Telegram не принял — текстом
        txt = simple_caption(coin, data) if SIMPLE_CARD else card_text(coin, data)
        coin["card_txt"] = txt
        mid = send(txt, silent=silent, markup=card_kb(coin))
    coin["card_mid"] = mid
    tm(coin, "отправка", t0)
    log(tm_line(coin))
    if coin["card_mid"] and not coin.get("launch"):
        launch_async(data, coin)                 # тяжёлая проверка старта (RPC) — только для карточек
    threading.Thread(target=narr_for_card, args=(data, coin), daemon=True).start()


def card_edit(coin: dict, data: dict, force: bool = False, mark_change: bool = False, redraw: bool = False) -> None:
    """Подпись/текст — не чаще раза в 8 мин (сразу на ×2/×3/×5/×10); картинка — на ×2, ×5, ×10 и при смерти."""
    if not coin.get("card_mid") or coin.get("card_deleted"):
        return
    if coin.get("user_mark") == "scam" and not mark_change:
        return                                   # «Скам» — карточку больше не трогаем (следим тихо, для статистики)
    if not force and time.time() - float(coin.get("edit_ts") or 0) < CARD_EDIT_SEC:
        return
    coin["edit_ts"] = time.time()
    if coin.get("photo"):
        mx = float(coin.get("max") or 1)
        step = max([x for x in (1, 2, 5, 10) if mx >= x])
        if coin.get("dead") and not coin.get("img_dead"):
            coin["img_dead"], redraw = True, True
        if step > int(coin.get("img_x") or 1):
            coin["img_x"], redraw = step, True
        cap = caption_text(coin, data)
        if redraw and coin.get("user_mark") != "scam" and (png := card_png(coin, data)):
            coin["card_txt"] = cap
            tg_file("editMessageMedia", {"chat_id": CHAT_ID, "message_id": coin["card_mid"],
                                         "media": {"type": "photo", "media": "attach://photo", "caption": cap,
                                                   "parse_mode": "HTML"}, "reply_markup": card_kb(coin)}, png)
            return
        if cap == coin.get("card_txt") and not mark_change:
            return
        coin["card_txt"] = cap
        tg("editMessageCaption", {"chat_id": CHAT_ID, "message_id": coin["card_mid"], "caption": cap, "parse_mode": "HTML",
                                  "reply_markup": card_kb(coin)})
        return
    txt = (f"💀 <b>Скам (отметил я)</b> — ${html.escape(str(coin.get('symbol')))}"
           if coin.get("user_mark") == "scam" else (simple_caption(coin, data) if SIMPLE_CARD else card_text(coin, data)))
    if txt == coin.get("card_txt") and not mark_change:
        return
    coin["card_txt"] = txt
    tg("editMessageText", {"chat_id": CHAT_ID, "message_id": coin["card_mid"], "text": txt[:4000], "parse_mode": "HTML",
                           "disable_web_page_preview": True, "reply_markup": card_kb(coin)})


def detail_text(coin: dict, data: dict) -> str:
    """«📋 Подробно»: все блоки со всеми ✅/❌; длинные списки — в сворачиваемой цитате."""
    full = card_text(coin, data).split("\n")
    out, buf = [], []

    def flush():
        if len(buf) > 3:
            out.append("<blockquote expandable>" + "\n".join(x.strip() for x in buf) + "</blockquote>")
        else:
            out.extend(buf)
        buf.clear()
    for ln in full:
        if ln.startswith("   "):
            buf.append(ln)
        else:
            flush()
            out.append(ln)
    flush()
    ai = coin.get("ai") or {}
    if ai:
        extra = [f"откуда: {ai.get('откуда')}" if ai.get("откуда") else "",
                 f"почему могут купить: {ai.get('почему_могут_купить')}" if ai.get("почему_могут_купить") else "",
                 f"оригинальность: {ai.get('оригинальность')}/5" if ai.get("оригинальность") else ""]
        extra = [html.escape(x) for x in extra if x]
        if extra:
            out.insert(5, "🤖 <b>ИИ (только описание, не совет)</b>:\n" + "\n".join("   " + x for x in extra))
    t = "\n".join(out)
    return t if len(t) <= 4000 else t[:3990] + "…"


def on_refresh(data: dict, coin: dict) -> None:
    """«🔄 Обновить»: цифры и картинка — сейчас."""
    inf = dex_batch([coin["address"]]).get(coin["address"])
    if inf and coin.get("price_at"):
        track_price(coin, inf, coin["price_at"])
    card_edit(coin, data, force=True, mark_change=True, redraw=True)


def on_detail(data: dict, coin: dict) -> None:
    """«📋 Подробно»: ответом на карточку; повторное нажатие — правка того же сообщения."""
    txt = detail_text(coin, data)
    if coin.get("detail_mid"):
        j = tg("editMessageText", {"chat_id": CHAT_ID, "message_id": coin["detail_mid"], "text": txt, "parse_mode": "HTML",
                                   "disable_web_page_preview": True}) or {}
        if j.get("ok") or "not modified" in str(j.get("description")):
            return
    j = tg("sendMessage", {"chat_id": CHAT_ID, "text": txt, "parse_mode": "HTML", "disable_web_page_preview": True,
                           "disable_notification": True, "reply_parameters": {"message_id": coin["card_mid"]},
                           "reply_markup": reply_kb(coin["address"])}) or {}
    coin["detail_mid"] = (j.get("result") or {}).get("message_id")


# ===================== ТЕМЫ ДНЯ С DEXSCREENER (задание 7, пункт 3) =====================
METAS_ON = os.getenv("METAS", "1") == "1"


def metas_round(data: dict) -> None:
    j = http_get("https://api.dexscreener.com/metas/trending/v1")
    if not isinstance(j, list):
        return
    st = data["meta"].setdefault("metas", {})
    now = time.time()
    cur = []
    for i, m in enumerate(j[:40], 1):
        slug = str(m.get("slug") or m.get("name") or "").lower()
        if not slug:
            continue
        x = st.setdefault(slug, {"name": m.get("name") or slug, "first": now, "hist": []})
        x["name"], x["desc"] = m.get("name") or slug, (m.get("description") or "")[:120]
        x["icon"] = ((m.get("icon") or {}).get("value") or "") if isinstance(m.get("icon"), dict) else ""
        x["hist"] = (x["hist"] + [[round(now), i]])[-150:]
        x["count"], x["mcap"] = m.get("tokenCount"), m.get("marketCap")
        cur.append(slug)
    data["meta"]["metas_now"] = cur
    for slug in list(st):                         # тема выпала из трендов на 3+ суток — забыть
        if slug not in cur and now - st[slug]["hist"][-1][0] > 3 * 86400:
            st.pop(slug, None)


def metas_loop(data: dict) -> None:
    while METAS_ON:
        try:
            metas_round(data)
        except Exception as e:
            log(f"темы DexScreener: {type(e).__name__} {e}")
        time.sleep(600)


def _meta_words(x: dict, slug: str) -> list[str]:
    w = {fold(slug), fold(x.get("name") or "")}
    w |= {t for t in re.split(r"[^0-9a-zа-я]+", fold(x.get("name") or "")) if len(t) >= 2}
    return [t for t in w if len(t) >= 2]


def coin_trend(coin: dict, data: dict) -> dict | None:
    """Тема монеты среди трендов DexScreener: по словам темы в названии/тикере/описании, иначе — по ответу ИИ."""
    st = data["meta"].get("metas") or {}
    cur = data["meta"].get("metas_now") or []
    if not cur:
        return None
    text = " " + fold(" ".join(str(coin.get(k) or "") for k in ("name", "symbol", "desc"))) + " "
    ai_t = fold(str((coin.get("ai") or {}).get("тема") or ""))
    hit = None
    for slug in cur:
        x = st.get(slug) or {}
        for w in _meta_words(x, slug):
            if (len(w) <= 3 and re.search(rf"(?<![0-9a-zа-я]){re.escape(w)}(?![0-9a-zа-я])", text)) or (len(w) > 3 and w in text) \
                    or (ai_t and (w == ai_t or (len(w) > 3 and w in ai_t))):
                hit = slug
                break
        if hit:
            break
    if not hit:
        return {"slug": None}
    x = st[hit]
    rank = cur.index(hit) + 1
    old = [r for t, r in x["hist"] if time.time() - t >= 3000]
    prev = old[-1] if old else None
    arrow = "" if prev is None else ("↑" if rank < prev else "↓" if rank > prev else "→")
    days = int((time.time() - x["first"]) // 86400) + 1
    return {"slug": hit, "name": x["name"], "rank": rank, "days": days, "arrow": arrow}


def metas_text(data: dict) -> str:
    st = data["meta"].get("metas") or {}
    cur = (data["meta"].get("metas_now") or [])[:10]
    if not cur:
        return "🔥 Тем пока нет: DexScreener ещё не ответил (обновление раз в 10 мин)."
    mine = Counter((c.get("trend") or {}).get("slug") for c in data["coins"].values()
                   if time.time() - float(c.get("ts") or 0) < 86400)
    out = ["🔥 <b>Темы дня (DexScreener)</b> — место · тема · монет на DexScreener · моих за сутки"]
    for i, slug in enumerate(cur, 1):
        x = st.get(slug) or {}
        days = int((time.time() - x.get("first", time.time())) // 86400) + 1
        out.append(f"{i}. {x.get('icon', '')} <b>{html.escape(str(x.get('name')))}</b> · {x.get('count') or '?'} · "
                   f"моих {mine.get(slug, 0)} · в тренде {days}-й день")
    return "\n".join(out)


# ===================== ИИ ОПИСЫВАЕТ МОНЕТУ (задание 7, пункт 4): строго JSON, без решений =====================
AI_JSON_TIMEOUT = env_f("AI_JSON_TIMEOUT", 30)       # с базой знаний промпт большой — 15 с часто не хватало
_AI_JERR = {"last": ""}                                # почему ИИ не ответил (в экспорт: «ошибка: …»)
AI_FALLBACK_URLS = [x.strip() for x in os.getenv("AI_FALLBACK_URLS", "").split(",") if x.strip()]
_AI_JPAUSE = {"until": 0.0}


def ai_once(prompt: str, max_tokens: int = 400, kb: bool = False, timeout: float | None = None) -> str | None:
    """Один быстрый запрос (до 15 с), без повторов. Лимит Groq (429) — ИИ пропускаем 5 минут.
    Запасные провайдеры: AI_FALLBACK_URLS=адрес|модель|ИМЯ_ПЕРЕМЕННОЙ_С_КЛЮЧОМ,… (по умолчанию пусто)."""
    if not AI_ON:
        _AI_JERR["last"] = "ИИ выключен (нет AI_KEY)"
        return None
    _AI_JERR["last"] = ""
    tries = [(_AI_URL[_AI["provider"]], _AI["model"], _AI["key"])]
    for f in AI_FALLBACK_URLS:
        p = f.split("|")
        if len(p) == 3 and os.getenv(p[2]):
            tries.append((p[0], p[1], os.getenv(p[2])))
    for url, model, key in tries:
        body = {"model": model, "max_tokens": max_tokens + (600 if "gpt-oss" in model else 0), "temperature": 0.2,
                "messages": [{"role": "system", "content": _AI_SYSTEM + " Отвечай только JSON. Только русский язык, без "
                              "английских слов. Топ-10 держателей до 25% — нормально, опасно — больше 25–30%."
                              + (kb_prompt_short() if kb else "")},
                             {"role": "user", "content": prompt}]}
        if "gpt-oss" in model:
            body["reasoning_effort"] = "low"
        r, why = groq_post(url, body, key, timeout or AI_JSON_TIMEOUT, "ИИ монета")
        if r is None:
            _AI_JERR["last"] = why
            continue
        if r.status_code != 200:
            _AI_JERR["last"] = f"ответ {r.status_code}: {r.text[:80]}"
            continue
        try:
            txt = ((r.json().get("choices") or [{}])[0].get("message") or {}).get("content")
        except Exception:
            txt = None
        if txt and txt.strip():
            return txt
        _AI_JERR["last"] = "пустой ответ"
    return None


def narr_for_card(data: dict, coin: dict) -> None:
    """📖 Нарратив: ИИ только описывает (JSON). Карточку не задерживает. Один запрос на монету —
    повтор, только если появились новые посты."""
    if "desc" not in coin:
        gi = gt_info(coin["address"])
        coin["desc"], coin["x_link"] = gi.get("desc", ""), gi.get("twitter")
    n_posts = len(coin_posts(data, coin))
    if coin.get("ai") is None or n_posts > int(coin.get("ai_posts") or 0):
        t0 = time.time()
        j = ai_coin_json(coin, data)
        tm(coin, "ИИ", t0)
        log(f"⏱ {coin.get('symbol')}: ИИ {time.time() - t0:.1f} с")
        if j:
            coin["ai"], coin["ai_posts"] = j, n_posts
            coin["narr"] = str(j["о_чём"]).strip()[:300]
    coin["trend"] = coin_trend(coin, data)
    card_edit(coin, data, force=True)


def top_image(data: dict) -> bytes | None:
    """«Топ рынка за час»: до 5 монет списка наблюдения (тикер, капа, рост держателей, мини-график)."""
    if _CI is None:
        return None
    from PIL import Image, ImageDraw
    rows = []
    for a, x in data["universe"].items():
        if x.get("w0") and x.get("h0") and x.get("hl") and not x.get("dead") and time.time() - float(x.get("hl_ts") or 0) < 3600:
            rows.append((x["hl"] / x["h0"] - 1, a, x))
    rows = sorted(rows, key=lambda r: -r[0])[:5]
    if not rows:
        return None
    img = Image.new("RGB", (1200, 120 + 110 * len(rows)), _CI.BG)
    d = ImageDraw.Draw(img)
    d.text((50, 40), "Топ рынка за час — рост держателей", font=_CI.font(40, True), fill=_CI.TEXT)
    for i, (g, a, x) in enumerate(rows):
        y = 110 + i * 110
        d.rounded_rectangle((40, y, 1160, y + 96), 16, fill=_CI.PANEL)
        d.text((64, y + 18), f"${x.get('sym') or '?'}", font=_CI.font(34, True), fill=_CI.TEXT)
        sn = [v.get("mc") for k, v in sorted((x.get("snaps") or {}).items(), key=lambda kv: int(kv[0])) if v.get("mc")]
        d.text((64, y + 58), f"капа {_CI.money(sn[-1] if sn else x.get('pk'))} · держателей {x['h0']} → {x['hl']} ({g * 100:+.0f}%)",
               font=_CI.font(24), fill=_CI.MUTED)
        pts = [float(v) for v in [x.get("mc_first")] + sn if v]
        if len(pts) >= 2:
            lo, hi = min(pts), max(pts)
            span = (hi - lo) or 1
            xy = [(820 + 300 * k / (len(pts) - 1), y + 80 - 60 * (p - lo) / span) for k, p in enumerate(pts)]
            d.line(xy, fill=_CI.GREEN if pts[-1] >= pts[0] else _CI.RED, width=4)
    out = io.BytesIO()
    img.save(out, "PNG", optimize=True)
    return out.getvalue()


# ===================== ВТОРОЙ СЧЁТ: ВХОД НА ОТКАТЕ −70% ОТ ПИКА (задание 12) =====================
# Только считает и записывает — правила карточек не меняет. Пик — максимум капы за всё время наблюдения
# (список наблюдения + слежение за монетой с сигналом; после простоя — по свечам догона).
DIP_ENTRY = env_f("DIP_ENTRY", 0.70)              # капа упала на 70% от пика — «касание», второй вход
DIP_PEAK_MIN = env_f("DIP_PEAK_MIN", 150_000)     # пик для правила — не меньше $150K
DIP_HOLD_H = env_f("DIP_HOLD_H", 2)               # за 2 ч после касания…
DIP_HOLD_DROP = env_f("DIP_HOLD_DROP", 0.20)      # …не ниже капы касания больше чем на 20% — «дно удержала»


def skip_symbols() -> set:
    try:
        if not os.path.exists(SKIP_SYM_FILE):
            with open(SKIP_SYM_FILE, "w", encoding="utf-8") as f:
                f.write(_SKIP_SYM_DEFAULT)
        with open(SKIP_SYM_FILE, "r", encoding="utf-8") as f:
            return {re.sub(r"[^0-9a-z]", "", w.lower()) for ln in f if not ln.lstrip().startswith("#") for w in ln.split()}
    except Exception:
        return {w.lower() for w in _SKIP_SYM_DEFAULT.split() if w.isalnum()}


def not_meme(inf: dict) -> str:
    """Стейблкоин / обёртка (rUSD с 10 держателями при капе $839K) — причина или пусто."""
    sk = skip_symbols()
    for v in (inf.get("symbol"), inf.get("name")):
        k = re.sub(r"[^0-9a-z]", "", str(v or "").lower())
        if k and k in sk:
            return f"не мем: {v}"
    return ""


def was_dead(data: dict, a: str) -> bool:
    if ((data.get("dips") or {}).get(a) or {}).get("dead"):
        return True
    return any(c["address"] == a and (c.get("dead") or c.get("rug")) and not c.get("revived")
               for c in list(data["coins"].values()) + list(data["tgcheck"].values()))


def dip_update(data: dict, a: str, mc: float | None, now: float | None = None, liq: float | None = None) -> bool:
    """Один замер капы монеты. True — если только что случилось новое касание (−70% от пика)."""
    if not mc or a in SKIP_MINTS:
        return False
    now = now or time.time()
    d = data.setdefault("dips", {})
    st = d.get(a)
    if st is None:
        st = d[a] = {"pk": mc, "pk_ts": now, "n": 0}
    mc = float(mc)
    if mc > st["pk"]:
        st["pk"], st["pk_ts"] = mc, now
        st.pop("low", None)                              # новый пик — дно считаем заново
        if st.get("n") and mc > float(st.get("pk_dip") or 0):
            st["armed"] = True                         # новый пик выше старого — ждём новое касание
    dip70_low(st, mc, now)
    first = not st.get("n")
    if (first or st.get("armed")) and st["pk"] >= DIP_PEAK_MIN and mc <= (1 - DIP_ENTRY) * st["pk"] \
            and not (liq is not None and liq < END_LIQ) and mc >= max(END_MCAP, DIP_CAP_MIN):
        st.update(n=int(st.get("n") or 0) + 1, t=now, cap=mc, pk_dip=st["pk"], pk_dip_ts=st["pk_ts"], max=mc,
                  max_ts=now, min=mc, now=mc, dead=False, held=None, armed=False)
        return True
    if st.get("n"):
        if mc > st["max"]:
            st["max"], st["max_ts"] = mc, now
        st["min"], st["now"] = min(st["min"], mc), mc
        if float(st["max"]) / float(st["cap"]) > 100 or float(st["cap"]) > float(st.get("pk_dip") or st["pk"]):
            st["bad"] = True                           # UODF «×12283», вход $70M — мусор в данных
        if mc < END_MCAP or (liq is not None and liq < END_LIQ):
            dh = st.setdefault("dh", [])               # «умерла» — только после 3 замеров подряд
            if not dh or now - dh[-1] >= 55:
                dh.append(now)
            if len(dh) >= DEAD_CHECKS:
                st["dead"] = True
        else:
            st.pop("dh", None)
        if st.get("held") is None:
            if now - st["t"] <= DIP_HOLD_H * 3600 and mc < st["cap"] * (1 - DIP_HOLD_DROP):
                st["held"] = False                     # провалилась
            elif now - st["t"] > DIP_HOLD_H * 3600:
                st["held"] = True                      # 2 ч не опускалась ниже −20% от касания
    return False


DIP_CANDLE_MIN = env_f("DIP_CANDLE_MIN", 100_000)  # пик от $100K — уточнять его по свечам (тени, как на GMGN)
DIP_CANDLE_EVERY = env_f("DIP_CANDLE_EVERY", 15)    # не чаще раза в 15 мин на монету
DIP_Q: "queue.Queue" = queue.Queue()
_DIP_PENDING: set = set()


def dip_seen(data: dict, a: str, mc: float | None, now: float | None = None, liq: float | None = None,
             inf: dict | None = None) -> None:
    """Замер + при новом касании — обновить существующую карточку (новую не слать). Пик от $100K — раз в 15 мин
    пересчитать по 5-мин свечам: замер раз в 1–2 мин не видит короткие тени (PAW: тень $158.7K, тело $133.6K)."""
    if dip_update(data, a, mc, now, liq):
        dip_card(data, a)
        threading.Thread(target=dip_touch_holders, args=(data, a), daemon=True).start()
    dip_hold_check(data, a, inf)
    st = (data.get("dips") or {}).get(a)
    if st and inf and inf.get("pair") and inf.get("price") and float(st.get("pk") or 0) >= DIP_CANDLE_MIN \
            and time.time() - float(st.get("cs_at") or 0) >= DIP_CANDLE_EVERY * 60 and a not in _DIP_PENDING \
            and float(mc or 0) >= END_MCAP:
        _DIP_PENDING.add(a)
        DIP_Q.put((a, inf["pair"], float(inf["mcap"]) / float(inf["price"]) if inf.get("mcap") else 0, liq))


def dip_card(data: dict, a: str) -> None:
    c = carded(data, a)
    if c:
        card_edit(c, data, force=True)


def dip_hold_line(dh: dict) -> str:
    return (f"🪃 дно удержано: пик {_k(dh.get('pk'))} → вход {_k(dh.get('cap'))}, сейчас {_k(dh.get('now'))} · держит "
            f"{dh.get('hours', 0):.1f} ч · держатели {dh.get('h_t') or '?'} → {dh.get('h_now') or '?'}")


def dip_hold_check(data: dict, a: str, inf: dict | None = None) -> None:
    """Пробная карточка «🪃 дно удержано» (тихая, не больше 4 в час). Уже была карточка — обновить её строкой."""
    st = (data.get("dips") or {}).get(a) or {}
    if not DIP_CARD and st.get("held") is True and not st.get("bad") and not st.get("dead"):
        silent_add(data, "дно", a, inf, src="дно удержано")    # задание 31: тихая запись
    if not DIP_CARD or st.get("held") is not True or st.get("hold_card") or st.get("dead") or st.get("bad") \
            or float(st.get("pk_dip") or 0) < DIP_PEAK_MIN:
        return
    if dip_rules_why(st, inf):
        return
    x = data["universe"].get(a) or {}
    data["meta"].setdefault("dip_cands", {})[a] = int(x.get("hl") or st.get("h_t") or 0)   # очередь: решит dip_cards_round


def dip_rules_why(st: dict, inf: dict | None) -> str:
    """Задание 19: почему монета НЕ подходит для «дно удержано» (пусто — подходит)."""
    pk, pk_ts = float(st.get("pk_dip") or st.get("pk") or 0), float(st.get("pk_dip_ts") or st.get("pk_ts") or 0)
    if not (DIP_PEAK_CAP_MIN <= pk <= DIP_PEAK_CAP_MAX):
        return f"капа на пике {_k(pk)} вне {_k(DIP_PEAK_CAP_MIN)}–{_k(DIP_PEAK_CAP_MAX)}"
    if pk_ts and time.time() - pk_ts > DIP_PEAK_MAX_DAYS * 86400:
        return f"пик старше {DIP_PEAK_MAX_DAYS:g} дней"
    if inf:
        if inf.get("age_h") is not None and float(inf["age_h"]) > DIP_COIN_MAX_AGE_DAYS * 24:
            return f"монете больше {DIP_COIN_MAX_AGE_DAYS:g} дней"
        if float(inf.get("vol_h1") or 0) < DIP_VOL_MIN:
            return f"объём за час меньше {_k(DIP_VOL_MIN)}"
    return ""


def dip_cards_round(data: dict) -> None:
    """Раз в 2 мин: «🪃 дно удержано» — не больше DIP_CARD_MAX_HOUR в час, при избытке — у кого больше держателей."""
    q = data["meta"].get("dip_cands") or {}
    if not q:
        return
    now = time.time()
    sent = [t for t in data["meta"].get("dip_sent") or [] if now - t < 86400]
    infos = dex_batch(list(q))
    for a in [a for a in q if a in infos and dip_rules_why((data.get("dips") or {}).get(a) or {}, infos[a])]:
        q.pop(a, None)                                   # не подходит по правилам задания 19
    # при избытке — у кого выше объём за час / ликвидность
    order = sorted([a for a in q if a in infos],
                   key=lambda a: -float(infos[a].get("vol_h1") or 0) / max(1.0, float(infos[a].get("liq") or 0)))
    for a in order:
        if len(sent) >= DIP_MAX_PER_DAY or sum(1 for t in sent if now - t < 3600) >= DIP_CARD_MAX_HOUR:
            break
        q.pop(a, None)
        if dip_hold_send(data, a, infos.get(a)):
            sent.append(now)
    for a in [a for a in q if a not in infos]:
        q.pop(a, None)
    data["meta"]["dip_sent"] = sent


def dip_hold_send(data: dict, a: str, inf: dict | None) -> bool:
    st = (data.get("dips") or {}).get(a) or {}
    now = time.time()
    if not inf or float(inf.get("mcap") or 0) < END_MCAP or st.get("hold_card"):   # жива — по самой ликвидной паре
        return False
    st["hold_card"] = now
    key = a + "#dip"
    c = evaluate(data, a, inf, "🪃 дно удержано", kind="dip_hold", key=key, quiet=True)
    if c["level"] != "dip_hold":
        log(f"🪃 {inf.get('symbol')}: дно удержано, но карточки нет — {c.get('block')}")
        return False
    c["dip_info"] = {"pk": st.get("pk_dip"), "cap": st.get("cap"), "now": inf.get("mcap"),
                     "hours": (now - float(st["t"])) / 3600, "h_t": st.get("h_t"), "h_now": (c.get("hold") or {}).get("holders")}
    old = carded(data, a, skip=c)
    if old:
        old["dip_info"] = c["dip_info"]
    card_send(c, data, reason="🪃 дно удержано")
    return bool(c.get("card_mid") or old)


def dip_touch_holders(data: dict, a: str) -> None:
    st = (data.get("dips") or {}).get(a)
    if st is not None and not st.get("h_t"):
        st["h_t"] = holders_count(a)                     # держатели в момент касания («было»)


def dip_from_candles(data: dict, a: str, cs: list, supply: float, liq: float | None = None) -> bool:
    """Пересчитать счёт «от отката» по свечам (в капе). Порядок внутри свечи: зелёная — открытие, минимум,
    максимум, закрытие; красная — открытие, максимум, минимум, закрытие. Дикие тени (выше ×3 тела) обрезаем.
    True — если по свечам появилось новое касание."""
    if not cs or not supply:
        return False
    d = data.setdefault("dips", {})
    old = d.get(a) or {}
    tmp = {"dips": {}}
    if old.get("pk") and float(old.get("pk_ts") or 0) < cs[0][0]:       # пик старше окна свечей — сохраняем
        tmp["dips"][a] = {"pk": old["pk"], "pk_ts": old["pk_ts"], "n": 0}
    for c in cs:
        o, h, lo, cl = c[1], min(c[2], 3 * max(c[1], c[4])), c[3], c[4]
        seq = (o, lo, h, cl) if cl >= o else (o, h, lo, cl)
        for k, v in enumerate(seq):
            dip_update(tmp, a, v * supply, c[0] + k * 75, None)
    new = tmp["dips"].get(a)
    if not new:
        return False
    if liq is not None and liq < END_LIQ and new.get("n"):
        new["dead"] = True
    new["cs_at"] = time.time()
    for k in ("hold_card", "h_t", "d70_card"):           # не терять отметки после пересчёта по свечам
        if old.get(k) and new.get("t") == old.get("t"):
            new[k] = old[k]
    with _LOCK:
        d[a] = new
    return int(new.get("n") or 0) > int(old.get("n") or 0) or (new.get("n") and new.get("t") != old.get("t"))


def dip_worker(data: dict) -> None:
    """Фон: свечи GeckoTerminal для уточнения пика (не мешает основному циклу)."""
    while True:
        a, pair, supply, liq = DIP_Q.get()
        try:
            cs = candles_5m(pair, token=a)
            st = (data.get("dips") or {}).get(a)
            if st is not None:
                st["cs_at"] = time.time()
            if cs and dip_from_candles(data, a, cs, supply, liq):
                dip_card(data, a)
            dip_hold_check(data, a)
        except Exception as e:
            log(f"откат по свечам {a[:8]}: {type(e).__name__} {e}")
        finally:
            _DIP_PENDING.discard(a)


def dip_line(data: dict, a: str) -> str:
    st = (data.get("dips") or {}).get(a) or {}
    if not st.get("n"):
        return ""
    if st.get("bad"):
        return f"🪃 откат −{DIP_ENTRY * 100:.0f}%: нет данных (сбой капы)"
    cap = float(st["cap"])
    held = {True: "дно удержала", False: "провалилась"}.get(st.get("held"), "ждём")
    if st.get("dead"):
        held += " · умерла"
    return (f"🪃 откат −{DIP_ENTRY * 100:.0f}% от пика{' (касание №' + str(st['n']) + ')' if st['n'] > 1 else ''}: "
            f"вход {_k(cap)} · от него сейчас ×{float(st['now']) / cap:.1f}, пик ×{float(st['max']) / cap:.1f} · {held}")


def dip_stats(data: dict) -> list[str]:
    """Статистика: от сигнала и от отката — для карточек и для всех монет."""
    dips = data.get("dips") or {}
    by_addr: dict = {}
    for c in data["coins"].values():
        if not c.get("fake_x"):
            prev = by_addr.get(c["address"])
            if prev is None or (c.get("card_mid") and not prev.get("card_mid")):
                by_addr[c["address"]] = c
    out = []
    for title, addrs in (("карточки", [a for a, c in by_addr.items() if c.get("card_mid")]),
                         ("все монеты", list(set(by_addr) | set(dips)))):
        sig = [by_addr[a] for a in addrs if a in by_addr]
        if sig:
            out.append(f"📈 От сигнала ({title}): монет {len(sig)} · ×2 {sum(c['max'] >= 2 for c in sig)} · "
                       f"×3 {sum(c['max'] >= 3 for c in sig)} · умерло {sum(1 for c in sig if c.get('dead') or c.get('rug'))}")
        dd = [dips[a] for a in addrs if a in dips and dips[a].get("n") and not dips[a].get("bad")]
        if dd:
            def row(g):
                return (f"×2 {sum(float(s['max']) / float(s['cap']) >= 2 for s in g)} · ×3 "
                        f"{sum(float(s['max']) / float(s['cap']) >= 3 for s in g)} · умерло {sum(bool(s.get('dead')) for s in g)}")
            hd = [s for s in dd if s.get("held") is True]
            fl = [s for s in dd if s.get("held") is False]
            out.append(f"🪃 От отката −{DIP_ENTRY * 100:.0f}% ({title}): дошли {len(dd)} · {row(dd)}"
                       + (f" | дно удержала {len(hd)}: {row(hd)}" if hd else "")
                       + (f" | провалилась {len(fl)}: {row(fl)}" if fl else ""))
    return out


def fix_dips(data: dict) -> None:
    """Один раз (задание 13): чистка уже записанных касаний."""
    if data["meta"].get("fix_dips_v1"):
        return
    n = 0
    for st in (data.get("dips") or {}).values():
        if not st.get("n"):
            continue
        cap = float(st.get("cap") or 0)
        if cap < DIP_CAP_MIN or cap > float(st.get("pk_dip") or st.get("pk") or 0) or (cap and float(st["max"]) / cap > 100):
            st["bad"] = True
            n += 1
        st["dead"] = False                             # «умерла» — заново, по трём замерам подряд
        st.pop("dh", None)
        if st.get("held") is True and time.time() - float(st.get("t") or 0) < DIP_HOLD_H * 3600:
            st["held"] = None                          # «удержала» — не раньше чем через 2 ч
    data["meta"]["fix_dips_v1"] = time.time()
    log(f"касания отката: помечено «нет данных» {n}")


def dips_prune(data: dict) -> None:
    d = data.get("dips") or {}
    if len(d) > 30000:
        for a in sorted(d, key=lambda a: d[a].get("pk_ts") or 0)[:len(d) - 25000]:
            d.pop(a, None)


# ===================== БАЗА ЗНАНИЙ ДЛЯ ИИ И ЕЁ ПОПОЛНЕНИЕ (задание 16) =====================
# ГЛАВНОЕ: ИИ только описывает монету и собирает знания — на то, придёт карточка или нет, он НЕ влияет.
KB_FILE = "знания_мемы.txt"
EX_FILE = "примеры.txt"
KB_OLD_FILE = "знания_мемы_старое.txt"
KB_REMOVED_FILE = "знания_убрано.txt"
AI_TEST_IN, AI_TEST_OUT = "монеты_для_грока.csv", "ai_test.csv"
KB_MAX_TOKENS = int(env_f("KB_MAX_TOKENS", 6000))
KNOW_ON = os.getenv("AUTO_KNOWLEDGE", os.getenv("KNOW", "0")) == "1"   # задание 21: автодополнение знаний выключено
KNOW_FOLDER = os.getenv("KNOW_FOLDER", "1") == "1"     # знания и из остальных групп папки
KNOW_EVERY_H = env_f("KNOW_EVERY_H", 2)
KNOW_MAX = int(env_f("KNOW_MAX", 150))                 # раздел 7 — не больше 150 строк, сжатие до 100
KNOW_WEEK = os.getenv("KNOW_WEEK", "1") == "1"
EX_MAX = int(env_f("EX_MAX", 40))
_KB_LOCK = threading.Lock()
_CALL_WORDS = re.compile(r"покупа|залета|залет|не пропусти|100x|100х|\b\d{2,}x\b|бери |берём|заходи|ape in|send it|to the moon", re.I)


def _read(path: str) -> str:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return f.read()
    except Exception:
        return ""


KB_AUTO_TITLE = "Уроки, которые скрипт добавил сам"


def kb_auto_header(t: str | None = None) -> str:
    """Заголовок раздела авто-уроков как он записан в файле (номер раздела может меняться: 7 → 8)."""
    t = _read(KB_FILE) if t is None else t
    m = re.search(r"^## \d+\. " + re.escape(KB_AUTO_TITLE) + r".*$", t, re.M)
    if m:
        return m.group(0)
    n = len(re.findall(r"^## \d+\.", t, re.M)) + 1
    return f"## {n}. {KB_AUTO_TITLE}"


def kb_sections() -> tuple[str, list[str]]:
    """(все ручные разделы как текст, строки раздела авто-уроков)."""
    t = _read(KB_FILE)
    m = re.search(r"^## \d+\. " + re.escape(KB_AUTO_TITLE) + r".*$", t, re.M)
    if not m:
        return t, []
    head, s7 = t[:m.start()], t[m.start():].split("\n")[1:]
    return head, [ln for ln in s7 if ln.strip().startswith("- ")]


def kb_tokens(s: str) -> int:
    return len(s) // 3 + 1                              # русский текст: ~3 знака на токен


KB_SECTIONS = os.getenv("KB_SECTIONS", "3-7")
EX_SHORT = int(env_f("EX_SHORT", 10))


def kb_prompt_short() -> str:
    """Задание 33: короткая база для ИИ — только разделы 3–7 знаний и 10 примеров (5 выросших, 5 умерших)."""
    t = _read(KB_FILE)
    lo, hi = (int(x) for x in (KB_SECTIONS.split("-") + [KB_SECTIONS])[:2])
    parts = re.split(r"(?m)^(?=## \d+\.)", t)
    keep = [p_.strip() for p_ in parts if (m := re.match(r"## (\d+)\.", p_)) and lo <= int(m.group(1)) <= hi
            and KB_AUTO_TITLE not in p_.split("\n")[0]]
    ex = _read(EX_FILE).split("\n")
    grow = [ln for ln in ex if "ВЫРОСЛА" in ln and "НЕ ВЫРОСЛА" not in ln][-(EX_SHORT // 2):]
    dead = [ln for ln in ex if "НЕ ВЫРОСЛА" in ln][-(EX_SHORT - EX_SHORT // 2):]
    out = ""
    if keep:
        out += "\n\nБАЗА ЗНАНИЙ О МЕМКОИНАХ (для описания, не правила отбора):\n" + "\n\n".join(keep)
    if grow or dead:
        out += "\n\nПРИМЕРЫ С ИТОГОМ (образцы):\n" + "\n".join(grow + dead)
    return out


def kb_prompt() -> str:
    """База знаний + примеры для системного промпта. Больше 6000 токенов — разделы 1–6, последние 40 строк
    раздела 7 и 15 примеров (поровну выросших и умерших)."""
    kb, ex = _read(KB_FILE), _read(EX_FILE)
    if kb_tokens(kb + ex) > KB_MAX_TOKENS:
        head, s7 = kb_sections()
        kb = head + kb_auto_header() + "\n" + "\n".join(s7[-40:])
        grow = [ln for ln in ex.split("\n") if "ВЫРОСЛА" in ln and "НЕ ВЫРОСЛА" not in ln][-8:]
        dead = [ln for ln in ex.split("\n") if "НЕ ВЫРОСЛА" in ln][-7:]
        ex = "ПРИМЕРЫ (выросли):\n" + "\n".join(grow) + "\nПРИМЕРЫ (не выросли):\n" + "\n".join(dead)
    return ("\n\nБАЗА ЗНАНИЙ О МЕМКОИНАХ (используй для описания, это не правила отбора):\n" + kb.strip()
            + "\n\nПРИМЕРЫ ПРОШЛЫХ МОНЕТ С ИТОГОМ (образцы, не правила):\n" + ex.strip()) if (kb or ex) else ""


def similar_coins(data: dict, coin: dict) -> list[str]:
    """Монеты с таким же или похожим тикером/названием за 72 ч и что с ними стало."""
    keys = _theme_keys(coin)
    out, seen = [], {coin["address"]}
    for c in sorted(list(data["coins"].values()) + list(data["tgcheck"].values()), key=lambda c: -float(c.get("ts") or 0)):
        if c["address"] in seen or time.time() - float(c.get("ts") or 0) > 72 * 3600:
            continue
        if keys and _same_theme(keys, _theme_keys(c)):
            seen.add(c["address"])
            out.append(f"${c.get('symbol')} ({c.get('name')}): пик ×{float(c.get('max') or 1):.1f}, "
                       + ("умерла" if c.get("dead") else f"сейчас ×{float(c.get('now') or 1):.1f}, жива"))
        if len(out) >= 8:
            break
    return out


AI_EXAMPLES_FILE = "ai_запросы_примеры.txt"


def coin_posts(data: dict, coin: dict, n: int = 5) -> list[str]:
    """До 5 последних постов про монету — по адресу и по $ТИКЕРУ — из главной группы и чатов папки."""
    a, sym = coin["address"], str(coin.get("symbol") or "").strip()
    grp = lambda ch: is_main(ch) or ch in FOLDER_CHATS or is_x_chat(ch)   # noqa: E731
    out = []
    for m in (data.get("mentions") or {}).get(a) or []:
        if grp(m.get("chat", "")):
            out.append((m["ts"], m.get("chat"), m.get("author"), m.get("snip", "")))
    if len(sym) >= 2:
        rx = re.compile(r"\$" + re.escape(sym) + r"\b", re.I)
        for m in list(MSGBUF):
            if grp(m["chat"]) and (rx.search(m["text"]) or a in m["text"]):
                out.append((m["ts"], m["chat"], m.get("author"), " ".join(m["text"].split())[:300]))
    seen, res = set(), []
    for ts, ch, au, tx in sorted(out, key=lambda x: -x[0]):
        k = (ch, tx[:80])
        if k in seen:
            continue
        seen.add(k)
        res.append(f"[{ch}{' · ' + au if au else ''} · {datetime.fromtimestamp(ts).strftime('%d.%m %H:%M')}] {tx[:300]}")
        if len(res) >= n:
            break
    return res


def ai_coin_json(coin: dict, data: dict) -> dict | None:
    """Задание 16/19: ИИ с базой знаний описывает монету — строго JSON. Решений об отборе не принимает.
    В промпт — реально: посты (по адресу и $тикеру), темы дня (до 10), клоны за 3 дня (до 5), выдержка из базы."""
    posts = [p_[:200] for p_ in coin_posts(data, coin)[:3]]   # задание 33: короче запрос
    cur = data["meta"].get("metas_now") or []
    themes = [t for t in ((data["meta"].get("metas") or {}).get(s_, {}).get("name") for s_ in cur[:10]) if t]
    tr = coin.get("trend") or {}
    clones = similar_coins(data, coin)[:3]
    kb_ok = os.path.exists(KB_FILE) or os.path.exists(EX_FILE)
    hc = coin.get("hold") or {}
    prompt = (f"Монета: {coin.get('name')} (${coin.get('symbol')})\nОписание: {str(coin.get('desc') or 'нет')[:200]}\n"
              f"Цифры: кап {_k(coin.get('mcap_at'))}, ликвидность {_k(coin.get('liq_at'))}, возраст "
              f"{float(coin.get('age_h_at') or 0):.1f} ч, держателей {hc.get('holders') or '?'}, топ-10 {hc.get('top10') or '?'}%\n"
              f"X монеты: {coin.get('x_link') or 'нет'}\n"
              f"Посты про эту монету из главной группы и чатов «{CHAT_FOLDER}» (постов: {len(posts)}):\n"
              + ("\n".join(f"- {p}" for p in posts) or "- постов: 0")
              + f"\nТемы дня DexScreener (тем: {len(themes)}): {', '.join(themes) or 'нет'}"
              + (f" (тема монеты «{tr.get('name')}» в трендах)" if tr.get("slug") else " (темы монеты в трендах нет)")
              + f"\nМонеты с похожим тикером/названием за 3 дня (клонов: {len(clones)}):\n"
              + ("\n".join(f"- {x}" for x in clones) or "- нет")
              + "\nВыросшие монеты за неделю: " + (", ".join(grown_themes(data)[:5]) or "нет")
              + "\n\nОпиши монету по базе знаний. Ты НЕ решаешь, покупать ли. Ответь строго JSON без текста вокруг:\n"
              '{"о_чём": "1–2 строки: о чём монета и почему может зайти", "тема": "...", "оригинал_или_клон": "оригинал/клон/непонятно", '
              '"стадия_темы": "новая/горячая/уставшая/непонятно", "что_пишут": "1 строка: хвалят/ругают/предупреждают, или пусто", '
              '"оценка_1_10": 5, "почему": "1 строка"}')
    log(f"ИИ {coin.get('symbol')}: постов {len(posts)}, тем {len(themes)}, клонов {len(clones)}, знания {'да' if kb_ok else 'нет'}")
    ex = data["meta"].setdefault("ai_examples", 0)
    if ex < 3 and any(is_main(ch) for ch in (coin.get("posts") or {})):
        try:                                           # образцы полного запроса (без ключей) — для проверки
            with open(AI_EXAMPLES_FILE, "a", encoding="utf-8") as f:
                f.write(f"===== {datetime.now().strftime('%d.%m %H:%M')} ${coin.get('symbol')} {coin['address']}\n"
                        f"--- СИСТЕМНЫЙ ПРОМПТ ---\n{_AI_SYSTEM} Отвечай только JSON.{kb_prompt_short()}\n"
                        f"--- ЗАПРОС ---\n{prompt}\n\n")
            data["meta"]["ai_examples"] = ex + 1
        except Exception as e:
            log(f"{AI_EXAMPLES_FILE}: {e}")
    txt = ai_once(prompt, max_tokens=450, kb=True)
    j = parse_json(txt, dict)
    if not j or not str(j.get("о_чём") or "").strip():
        coin["ai_err"] = _AI_JERR["last"] or ("ответ не JSON" if txt else "нет ответа")
        return None
    coin.pop("ai_err", None)
    try:
        j["оценка_1_10"] = max(0, min(10, int(float(j.get("оценка_1_10")))))
    except Exception:
        j["оценка_1_10"] = None
    return j


def parse_json(txt: str | None, kind=dict):
    if not txt:
        return None
    m = re.search(r"\{.*\}" if kind is dict else r"\[.*\]", txt, re.S)
    try:
        j = json.loads(m.group(0)) if m else None
    except Exception:
        return None
    return j if isinstance(j, kind) else None


# ----- уроки: проверка и запись -----
def _words(s: str) -> set:
    return {w for w in re.findall(r"[0-9a-zа-яё]{3,}", fold(s))}


def lesson_ok(text: str) -> str:
    """Пусто — урок годится; иначе причина отказа."""
    t = str(text or "").strip()
    if len(t) < 15:
        return "пусто"
    if SOL_RE.search(t):
        return "адрес"
    if re.search(r"https?://|t\.me/|www\.|\.com\b|\.io\b", t, re.I):
        return "ссылка"
    if re.search(r"\$[A-Za-z]{2,}", t) and "например" not in t.lower():
        return "тикер монеты"
    if _CALL_WORDS.search(t):
        return "призыв"
    w = _words(t)
    if not w:
        return "пусто"
    head, s7 = kb_sections()
    old = [ln for ln in head.split("\n") + s7 + _read(KB_REMOVED_FILE).split("\n") if ln.strip()]
    for ln in old:
        o = _words(ln)
        if o and len(w & o) / min(len(w), len(o)) >= 0.7:
            return "повтор"
    return ""


def kb_append(lines: list[str]) -> None:
    with _KB_LOCK:
        t = _read(KB_FILE)
        if KB_AUTO_TITLE not in t:
            t = t.rstrip() + "\n\n" + kb_auto_header(t) + "\n"
        with open(KB_FILE, "w", encoding="utf-8") as f:
            f.write(t.rstrip("\n") + "\n" + "\n".join(lines) + "\n")


def kb_remove(line: str) -> bool:
    with _KB_LOCK:
        t = _read(KB_FILE).split("\n")
        if line not in t:
            return False
        t.remove(line)
        with open(KB_FILE, "w", encoding="utf-8") as f:
            f.write("\n".join(t))
        with open(KB_REMOVED_FILE, "a", encoding="utf-8") as f:
            f.write(line + "\n")
        return True


def know_round(data: dict) -> int:
    """Раз в 2 ч: долговечные знания из сообщений главной группы (и папки, KNOW_FOLDER) → раздел 7 после проверки."""
    st = data["meta"].setdefault("know", {})
    since = float(st.get("last") or (time.time() - KNOW_EVERY_H * 3600))
    st["last"] = time.time()
    msgs = [m for m in MSGBUF if m["ts"] >= since and (is_main(m["chat"]) or (KNOW_FOLDER and m["chat"] in FOLDER_CHATS))
            and len(SOL_RE.sub("", m["text"]).strip()) >= 25]
    if not msgs:
        return 0
    body = "\n".join(f"[{m['chat'][:20]}{' · ' + m['author'] if m.get('author') else ''}] {m['text'][:400]}" for m in msgs[-120:])[:12000]
    txt = ai_once("Сообщения из групп о мемкоинах:\n\n" + body + "\n\nВыпиши только ДОЛГОВЕЧНЫЕ полезные знания о мемкоинах: "
                  "как отличить скам, как работает нарратив, какие темы и почему заходят, приёмы входа и выхода, предупреждения "
                  "о схемах. НЕ выписывай: рекламу и призывы купить конкретную монету, прогнозы цены, адреса, ссылки, личные "
                  "мнения без объяснения, то, что уже есть в базе знаний. Ответ строго JSON-список до 5 пунктов: "
                  '[{"урок": "одна строка до 200 знаков", "раздел": "нарратив/скам/клоны/вход-выход/темы/другое", '
                  '"откуда": "автор или чат"}]. Пустой список — нормально.', max_tokens=600, kb=True, timeout=45)
    items = parse_json(txt, list) or []
    added = []
    for it in items[:5]:
        if not isinstance(it, dict):
            continue
        les = re.sub(r"\s+", " ", str(it.get("урок") or "")).strip()[:200]
        why = lesson_ok(les)
        if why:
            log(f"📚 урок отклонён ({why}): {les[:80]}")
            continue
        frm = str(it.get("откуда") or "")
        hit = next((m for m in msgs if frm and frm in (m["chat"], m.get("author"))), None)
        src = "главная группа" if (hit and is_main(hit["chat"])) or all(is_main(m["chat"]) for m in msgs) else "папка " + CHAT_FOLDER
        line = f"- {datetime.now().strftime('%d.%m')} · {src} · {les}"
        kb_append([line])
        added.append(line)
    if added:
        st.setdefault("day", []).extend(added)
        log(f"📚 в {KB_FILE} добавлено уроков: {len(added)}")
    return len(added)


def know_daily(data: dict) -> None:
    """Раз в сутки: сообщение «📚 Новые знания за сутки» с кнопкой «🗑 Убрать» под каждым; сжатие раздела 7."""
    st = data["meta"].setdefault("know", {})
    day = st.pop("day", [])
    if day:
        ids = st.setdefault("ids", {})
        kb_rows = []
        for ln in day[:20]:
            i = format(abs(hash(ln)) % 10 ** 10, "x")
            ids[i] = ln
            kb_rows.append([{"text": "🗑 Убрать: " + ln.split(" · ", 2)[-1][:40], "callback_data": f"kd|{i}"}])
        tg("sendMessage", {"chat_id": CHAT_ID, "parse_mode": "HTML", "disable_notification": True,
                           "text": "📚 <b>Новые знания за сутки</b>\n" + "\n".join(html.escape(x) for x in day[:20]),
                           "reply_markup": {"inline_keyboard": kb_rows}})
    head, s7 = kb_sections()
    if len(s7) > KNOW_MAX:
        txt = ai_once("Сожми эти уроки о мемкоинах до 100 строк: объедини похожие, убери устаревшее и повторы. Формат строки "
                      "сохрани: «- ДД.ММ · источник · урок». Ответ строго JSON-список строк.\n\n" + "\n".join(s7),
                      max_tokens=4000, timeout=90)
        new = [x for x in (parse_json(txt, list) or []) if isinstance(x, str) and x.strip().startswith("- ")]
        if 20 <= len(new) <= 110:
            with _KB_LOCK:
                hdr = kb_auto_header()                   # прочитать до перезаписи файла
                with open(KB_OLD_FILE, "w", encoding="utf-8") as f:
                    f.write(_read(KB_FILE))
                with open(KB_FILE, "w", encoding="utf-8") as f:
                    f.write(head.rstrip("\n") + "\n\n" + hdr + "\n" + "\n".join(new) + "\n")
            log(f"📚 раздел 7 сжат: {len(s7)} → {len(new)} строк (старая версия — {KB_OLD_FILE})")


def week_summary(data: dict) -> list[str]:
    """Сводка недели по карточкам: по строке на монету (до 60)."""
    now = time.time()
    rows = []
    for c in sorted(data["coins"].values(), key=lambda c: -float(c.get("card_ts") or 0)):
        if not c.get("card_mid") or now - float(c.get("card_ts") or 0) > 7 * 86400:
            continue
        ms = (data.get("mentions") or {}).get(c["address"]) or []
        life = (f"умерла через {(float(c['end_ts']) - c['ts']) / 60:.0f} мин" if c.get("dead") and c.get("end_ts") else
                ("жива" if not c.get("dead") else "умерла"))
        rows.append(f"${c.get('symbol')} | вид {c.get('kind')} | пик ×{float(c.get('max') or 1):.1f}, сейчас ×"
                    f"{float(c.get('now') or 1):.2f}, {life} | отметка {c.get('user_mark') or '-'} | тема "
                    f"{(c.get('ai') or {}).get('тема') or '-'} | {'клон' if c.get('clone_of') or (c.get('wave') and not c['wave'].get('is_leader')) else 'не клон'}"
                    f" | в чатах писали {len(ms)} раз")
        if len(rows) >= 60:
            break
    return rows


def know_week(data: dict) -> None:
    """Раз в неделю (воскресенье): 3–5 закономерностей с числами → в бот с кнопками «✅ Принять» / «🗑 Убрать»;
    и до 6 новых примеров в примеры.txt."""
    rows = week_summary(data)
    if len(rows) >= 5:
        txt = ai_once("Карточки монет за неделю и их итоги:\n" + "\n".join(rows) + "\n\nНайди 3–5 закономерностей: что общего у "
                      "выросших и у умерших. Только то, что видно в этих данных, с числом монет (например «клоны: 6 из 7 умерли "
                      'за час»). Ответ строго JSON-список: [{"урок": "одна строка с числами"}]', max_tokens=700, kb=True, timeout=60)
        items = [str(it.get("урок") or "").strip()[:220] for it in (parse_json(txt, list) or []) if isinstance(it, dict)]
        items = [x for x in items if x and not SOL_RE.search(x)][:5]
        if items:
            st = data["meta"].setdefault("know", {}).setdefault("week", {})
            kb_rows, lines = [], []
            for x in items:
                i = format(abs(hash(x)) % 10 ** 10, "x")
                st[i] = x
                lines.append("• " + html.escape(x))
                kb_rows.append([{"text": "✅ Принять", "callback_data": f"ka|{i}"}, {"text": "🗑 Убрать", "callback_data": f"kr|{i}"}])
            tg("sendMessage", {"chat_id": CHAT_ID, "parse_mode": "HTML", "disable_notification": True,
                               "text": "📊 <b>Уроки недели</b> (из итогов карточек — проверь и прими):\n" + "\n".join(lines),
                               "reply_markup": {"inline_keyboard": kb_rows}})
    try:
        n = examples_week(data)
        if n:
            log(f"📚 в {EX_FILE} добавлено примеров: {n}")
    except Exception as e:
        log(f"примеры: {type(e).__name__} {e}")


def example_line(c: dict) -> str:
    hc, act = c.get("hold") or {}, c.get("act") or {}
    src = "платный профиль DexScreener" if c.get("kind") == "profile" else (
        "главная группа" if any(is_main(g) for g in (c.get("posts") or {})) else "группы" if c.get("posts") else "рынок")
    parts = []
    if c.get("liq_at") and c.get("mcap_at"):
        parts.append(f"ликв/капа {float(c['liq_at']) / float(c['mcap_at']):.2f}")
    if hc.get("holders"):
        parts.append(f"держателей {hc['holders']}")
    if hc.get("top10") is not None:
        parts.append(f"топ-10 {hc['top10']:.0f}%")
    if c.get("smart"):
        parts.append(f"умных кошельков {len(c['smart'])}")
    if c.get("clone_of") or (c.get("wave") and not c["wave"].get("is_leader")):
        parts.append("клон тикера")
    if act.get("avg_trade") is not None:
        parts.append(f"средняя сделка ${act['avg_trade']:.0f}")
    grew = float(c.get("max") or 1) >= 2
    end = ""
    if c.get("dead") and c.get("end_ts"):
        end = f"; умерла через {(float(c['end_ts']) - c['ts']) / 60:.0f} мин"
    return (f"- ${c.get('symbol')} | капа {_k(c.get('mcap_at'))}, возраст {float(c.get('age_h_at') or 0):.1f} ч | {src} | "
            + ", ".join(parts) + f" | итог: {'ВЫРОСЛА' if grew else 'НЕ ВЫРОСЛА'}, пик ×{float(c.get('max') or 1):.1f}" + end)


def examples_week(data: dict) -> int:
    """До 6 новых примеров за неделю: 3 настоящих ×2+ и 3 умерших в первые 2 ч (сначала отмеченные «Скам»).
    Всего не больше 40 — старые удаляются первыми."""
    now = time.time()
    t = _read(EX_FILE)
    have = set(re.findall(r"\$(\S+) \| капа", t))
    week = [c for c in data["coins"].values() if now - float(c.get("ts") or 0) < 7 * 86400 and c.get("mcap_at")
            and str(c.get("symbol")) not in have]
    grow = sorted([c for c in week if float(c.get("max") or 1) >= 2 and not c.get("fake_x") and not c.get("drained")
                   and not c.get("frozen")], key=lambda c: -float(c["max"]))[:3]
    dead = sorted([c for c in week if c.get("dead") and c.get("end_ts") and float(c["end_ts"]) - c["ts"] <= 2 * 3600],
                  key=lambda c: (c.get("user_mark") != "scam", c["ts"]))[:3]
    if not grow and not dead:
        return 0
    secs: list = []                                   # [(заголовок, [строки])]
    for ln in t.split("\n"):
        if ln.startswith("## "):
            secs.append([ln, []])
        elif secs and ln.startswith("- "):
            secs[-1][1].append(ln)
    if not secs:
        secs = [["## Выросли (×2 и больше)", []], ["## Не выросли и умерли", []]]
    gs = next((s for s in secs if s[0].startswith("## Выросли")), secs[0])
    ds = next((s for s in secs if "умерли" in s[0].lower()), secs[-1])
    gs[1] += [example_line(c) for c in grow]
    ds[1] += [example_line(c) for c in dead]
    while sum(len(s[1]) for s in secs) > EX_MAX:      # старые — первыми, из самого большого раздела
        max(secs, key=lambda s: len(s[1]))[1].pop(0)
    head = t.split("\n## ", 1)[0].rstrip() if "\n## " in t else "ПРИМЕРЫ МОНЕТ С ИЗВЕСТНЫМ ИТОГОМ (из экспорта hunter)"
    with _KB_LOCK:
        with open(EX_FILE, "w", encoding="utf-8") as f:
            f.write(head + "\n\n" + "\n\n".join(s[0] + "\n" + "\n".join(s[1]) for s in secs) + "\n")
    return len(grow) + len(dead)


def know_text() -> str:
    head, s7 = kb_sections()
    if not os.path.exists(KB_FILE):
        return f"📚 Файла {KB_FILE} нет — положи его рядом с hunter.py."
    return (f"📚 <b>База знаний</b> ({KB_FILE}): уроков в разделе 7 — {len(s7)}"
            + (" (последние 15):\n" + "\n".join(html.escape(x) for x in s7[-15:]) if s7 else
               "\nРаздел 7 пока пуст: уроки из групп добавляются раз в 2 ч, итоги недели — по воскресеньям."))


def on_know_button(data: dict, cq: dict, act: str, key: str) -> None:
    st = data["meta"].setdefault("know", {})
    if act == "kd":
        ln = (st.get("ids") or {}).pop(key, None)
        ok = bool(ln) and kb_remove(ln)
        tg("answerCallbackQuery", {"callback_query_id": cq["id"], "text": "🗑 Убрал из базы" if ok else "Уже убрано"})
    elif act in ("ka", "kr"):
        x = (st.get("week") or {}).pop(key, None)
        if x and act == "ka":
            kb_append([f"- {datetime.now().strftime('%d.%m')} · итоги недели · {x}"])
        elif x:
            with open(KB_REMOVED_FILE, "a", encoding="utf-8") as f:
                f.write(x + "\n")
        tg("answerCallbackQuery", {"callback_query_id": cq["id"],
                                   "text": ("✅ Принято в базу" if act == "ka" else "🗑 Убрано") if x else "Уже решено"})


def ai_test(data: dict) -> str:
    """«Тест ИИ»: монеты_для_грока.csv → та же модель с базой знаний → ai_test.csv (№, оценка, вердикт, причина).
    Задание 33: по одной монете, 20 с между монетами, при лимите — ждём и повторяем; раз в 10 монет — прогресс в бота."""
    src, dst = os.path.join(HERE, AI_TEST_IN), os.path.join(HERE, AI_TEST_OUT)
    if not os.path.exists(src):
        return f"Файла нет. Ищу здесь: {src}"
    with open(src, "r", encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    out = []
    rows = rows[:300]
    for k, r in enumerate(rows, 1):
        num = r.get("№") or r.get("N") or r.get("num") or str(k)
        desc = "; ".join(f"{kk}: {str(v)[:120]}" for kk, v in r.items() if kk and v not in (None, ""))[:1200]
        j = parse_json(ai_once("Монета (данные на момент сигнала):\n" + desc + "\n\nОцени по базе знаний. Ответ строго JSON: "
                               '{"оценка": 0-10, "вердикт": "ВХОД/ПРОПУСК", "причина": "1 строка"}', max_tokens=200, kb=True,
                               timeout=30), dict) or {}
        out.append([num, j.get("вердикт", "") or ("ошибка: " + (_AI_JERR["last"] or "нет ответа")), j.get("оценка", ""),
                    str(j.get("причина", ""))[:300]])
        if k % 10 == 0 and k < len(rows):
            send(f"🧪 Тест ИИ: {k}/{len(rows)}…", silent=True)
        if k < len(rows):
            time.sleep(GROQ_TEST_PAUSE)              # бесплатный лимит Groq
    # итог монеты из своей базы: тот же тикер и капа на сигнале в пределах 3%
    res = []
    for row, (num, verd, sc, why) in zip(rows, out):
        sym = str(row.get("тикер") or "").strip().lower()
        try:
            cap = float(row.get("капа $") or row.get("капа") or 0)
        except ValueError:
            cap = 0
        hit = next((c for c in data["coins"].values() if str(c.get("symbol") or "").lower() == sym and cap
                    and abs(float(c.get("mcap_at") or 0) - cap) <= 0.03 * cap), None)
        mx = round(float(hit.get("max") or 1), 2) if hit and not hit.get("fake_x") else ""
        res.append([num, verd, sc, why, mx, ("да" if hit.get("dead") or hit.get("rug") else "нет") if hit else "",
                    hit["address"] if hit else ""])
    with open(dst, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["номер", "вердикт", "оценка_0_10", "причина", "итог_max_x", "умерла", "адрес"])
        w.writerows(res)
    ok = sum(1 for x in out if not str(x[1]).startswith("ошибка"))
    known = [r_ for r_ in res if r_[4] != ""]
    msg = f"🧪 Тест ИИ готов: ответов {ok} из {len(out)}. Результат — {dst}"
    if known:
        def part(v):
            g = [r_ for r_ in known if str(r_[1]).upper().startswith(v)]
            return (f"{v}: {len(g)} · ×2 {sum(1 for r_ in g if r_[4] >= 2)} · ×3 {sum(1 for r_ in g if r_[4] >= 3)} · "
                    f"умерли {sum(1 for r_ in g if r_[5] == 'да')}")
        msg += f"\nИтог нашёлся у {len(known)} монет: " + " | ".join(part(v) for v in ("ВХОД", "ПРОПУСК"))
    return msg


def know_loop(data: dict) -> None:
    while KNOW_ON:
        time.sleep(600)
        st = data["meta"].setdefault("know", {})
        now = time.time()
        for name, due, fn in (("уроки из групп", now - float(st.get("last") or 0) >= KNOW_EVERY_H * 3600, know_round),
                              ("знания за сутки", now - float(st.get("daily") or now) >= 86400, know_daily),
                              ("итоги недели", KNOW_WEEK and datetime.now().weekday() == 6
                               and now - float(st.get("weekly") or 0) >= 6 * 86400, know_week)):
            if not due:
                continue
            if fn is know_daily:
                st["daily"] = now
            if fn is know_week:
                st["weekly"] = now
            try:
                fn(data)
            except Exception as e:
                log(f"знания ({name}): {type(e).__name__} {e}")
        st.setdefault("daily", now)


# ===================== 🫧 КЛАСТЕРЫ КОШЕЛЬКОВ И БАНДЛ НА СТАРТЕ (задание 18) =====================
# Как карта связей GMGN / BubbleMaps, но по открытому блокчейну: кто первым прислал SOL каждому из топ-30 держателей.
# Тяжёлая проверка — только для монет, которые уже идут на карточку; не больше CLUSTER_RPC запросов на монету.
CLUSTER_ON = os.getenv("CLUSTER", "1") == "1"
FARM_ON = os.getenv("FARM", "1") == "1"
FARM_RPC = int(env_f("FARM_RPC", 200))            # задание 24: запросов (пакетов) на поиск фермы
CLUSTER_RPC = int(env_f("CLUSTER_RPC", 60))        # запросов к узлу на одну монету
CLUSTER_TOP = int(env_f("CLUSTER_TOP", 30))
CLUSTER_BLOCK = env_f("CLUSTER_BLOCK_PCT", env_f("CLUSTER_BLOCK", 20))         # крупнейший кластер 20%+ предложения — блок
BUNDLE_BLOCK = env_f("BUNDLE_BLOCK_PCT", env_f("BUNDLE_BLOCK", 20))   # бандл ещё держит > 20% предложения           # бандл на старте 25%+ и бандлеры держат больше половины — блок
BUNDLE_RPC = int(env_f("BUNDLE_RPC", 30))          # отдельный лимит запросов на бандл (задание 19)
BUNDLE_PAGES = int(env_f("BUNDLE_PAGES", 10))      # до 10 страниц истории монеты (10 000 сделок) до слота создания
FUNDERS_FILE = "funders.json"
EXCH_FILE = "exchanges.txt"
_EXCH_DEFAULT = """# Адреса бирж (горячие кошельки): если SOL пришёл с биржи — это не связь между держателями.
# Один адрес в строке, после него можно написать название. Список неполный — дописывай.
5tzFkiKscXHK5ZXCGbXZxdw7gTjjD1mBwuoFbhUvuAi9 Binance
9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM Binance
2ojv9BAiHUrvsm9gxDe7fJSzbNZSJcxZvf8dqmWGHG8S Binance
H8sMJSCQxfKiFTCfDR3DUMLPwcRbM61LGFJ8N4dK3WjS Coinbase
GJRs4FwHtemZ5ZE9x3FNvJ8TMwitKTh21yxdRPqn7npE Coinbase
5VCwKtCXgCJ6kit5FybXjvriW3xELsFDhYrPSqtJNmcD OKX
is6MTRHEgyFLNTfYcuV4QBWLjrZBfmhVNYR6ccgr8KV OKX
AC5RDfQFmDS1deWZos921JfqscXdByf8BKHs5ACWjtW2 Bybit
FWznbcNXWQuHTawe9RxvQ2LdCENssh12dsznf4RiouN5 Kraken
BmFdpraQhkiDQE6SnfG5omcA1VwzqfXrwtNYBwWTymy6 KuCoin
u6PJ8DtQuPFnfmwHbGFULQ4u4EgjDiyYKjVEsynXq2w Gate
ASTyfSima4LLAdDgoFGkgqoKowG1LZFDr9fAQrg7iaJZ MEXC
A77HErqtfN1hLLpvZ9pCtu66FEtM8BveoaKbbMoZ4RiR Bitget
88xTWZMeKfiTgbfEmPLdsUCQcZinwUfk25EBQZ21XMAZ HTX
"""
_FUNDERS: dict = {}
_CLU_LOCK = threading.Lock()
_CLU_RUNNING: dict = {}


def exchanges() -> set:
    try:
        if not os.path.exists(EXCH_FILE):
            with open(EXCH_FILE, "w", encoding="utf-8") as f:
                f.write(_EXCH_DEFAULT)
        return {ln.split()[0] for ln in read_list(EXCH_FILE) if ln.split() and SOL_RE.fullmatch(ln.split()[0])}
    except Exception:
        return set()


def funders_load() -> dict:
    if not _FUNDERS:
        try:
            with open(FUNDERS_FILE, "r", encoding="utf-8") as f:
                _FUNDERS.update(json.load(f))
        except Exception:
            pass
    return _FUNDERS


def funders_save() -> None:
    try:
        with _CLU_LOCK:
            tmp = FUNDERS_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(_FUNDERS, f)
            os.replace(tmp, FUNDERS_FILE)
    except Exception as e:
        log(f"{FUNDERS_FILE}: {e}")


def b58enc(b: bytes) -> str:
    n = int.from_bytes(b, "big")
    out = ""
    while n:
        n, r = divmod(n, 58)
        out = _B58[r] + out
    return "1" * (len(b) - len(b.lstrip(b"\0"))) + out


class Budget:
    def __init__(self, n: int):
        self.n = n

    def take(self, k: int = 1) -> bool:
        if self.n < k:
            return False
        self.n -= k
        return True


def holders_owners(mint: str, bud: Budget) -> tuple[dict, int, int]:
    """Все держатели одним запросом: {владелец: баланс (сырой)}, предложение (сырое), знаки после запятой."""
    prog = _MINT_PROG.get(mint)
    if prog is None and bud.take():
        r = rpc("getAccountInfo", [mint, {"encoding": "base64", "dataSlice": {"offset": 0, "length": 0}}])
        prog = ((r or {}).get("value") or {}).get("owner")
        if prog in TOKEN_PROGS:
            _MINT_PROG[mint] = prog
    if prog not in TOKEN_PROGS or not bud.take(2):
        return {}, 0, 0
    sup = rpc("getTokenSupply", [mint]) or {}
    v = sup.get("value") or {}
    supply, dec = int(v.get("amount") or 0), int(v.get("decimals") or 0)
    flt = [{"memcmp": {"offset": 0, "bytes": mint}}]
    if TOKEN_PROGS[prog]:
        flt.insert(0, {"dataSize": TOKEN_PROGS[prog]})
    res = rpc("getProgramAccounts", [prog, {"encoding": "base64", "dataSlice": {"offset": 32, "length": 40}, "filters": flt}])
    out: dict = {}
    for acc in res if isinstance(res, list) else []:
        try:
            raw = base64.b64decode(acc["account"]["data"][0])
            amt = int.from_bytes(raw[32:40], "little")
            if amt > 0:
                o = b58enc(raw[:32])
                out[o] = out.get(o, 0) + amt
        except Exception:
            continue
    return out, supply, dec


def _sol_in(tx: dict, w: str) -> str | None:
    """Кто прислал SOL кошельку в этой сделке (system transfer / createAccount)."""
    if not tx:
        return None
    msg = ((tx.get("transaction") or {}).get("message") or {})
    ins = list(msg.get("instructions") or [])
    for inner in ((tx.get("meta") or {}).get("innerInstructions") or []):
        ins += inner.get("instructions") or []
    for i in ins:
        p = i.get("parsed") if isinstance(i, dict) else None
        if not isinstance(p, dict) or i.get("program") != "system":
            continue
        info = p.get("info") or {}
        if p.get("type") in ("transfer", "transferWithSeed") and info.get("destination") == w and info.get("source") != w:
            return info.get("source")
        if p.get("type") in ("createAccount", "createAccountWithSeed") and info.get("newAccount") == w:
            return info.get("source")
    return None


def first_funder(w: str, bud: Budget) -> str | None:
    """Кто первым прислал SOL кошельку. Кеш навсегда (funders.json). "" — не нашли, "busy" — история длиннее 3000."""
    fd = funders_load()
    if w in fd:
        return fd[w]
    sigs, before = [], None
    for _ in range(3):
        if not bud.take():
            return None                                  # бюджет кончился — не кешируем
        opt = {"limit": 1000}
        if before:
            opt["before"] = before
        r = rpc("getSignaturesForAddress", [w, opt])
        if r is None:
            return None
        sigs += r
        if len(r) < 1000:
            break
        before = r[-1]["signature"]
    else:
        fd[w] = "busy"                                   # тысячи сделок — бот/активный кошелёк: связи не ищем
        return "busy"
    for sg in [x for x in reversed(sigs) if not x.get("err")][:2]:
        if not bud.take():
            return None
        f = _sol_in(rpc("getTransaction", [sg["signature"], {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}]), w)
        if f:
            fd[w] = f
            return f
    fd[w] = ""
    return ""


def bundle_check(mint: str, owners: dict, dec: int, supply: int, creator: str | None, bud: Budget, sym: str = "",
                 until: float | None = None) -> dict:
    """Бандл на старте: покупки в слоте создания и 2 следующих. Бандлер — несколько кошельков в одной сделке или
    покупка в слоте создателя. % предложения и сколько из купленного бандлеры держат до сих пор."""
    sigs, before = [], None
    for _ in range(BUNDLE_PAGES):
        if until and time.time() > until:
            log(f"бандл {sym}: не успели")
            return {"err": "не успели"}
        if not bud.take():
            log(f"бандл {sym}: нет данных — кончился лимит запросов")
            return {"err": "кончился лимит запросов"}
        opt = {"limit": 1000}
        if before:
            opt["before"] = before
        r = rpc("getSignaturesForAddress", [mint, opt])
        if not r:
            log(f"бандл {sym}: нет данных — узел не отдал историю")
            return {"err": "узел не отдал историю"}
        sigs = r                                       # нужен только самый старый кусок истории
        if len(r) < 1000:
            break
        before = r[-1]["signature"]
    else:
        log(f"бандл {sym}: нет данных — история длиннее {BUNDLE_PAGES * 1000} сделок")
        return {"err": f"история длиннее {BUNDLE_PAGES * 1000} сделок"}
    ok = [x for x in reversed(sigs) if not x.get("err")]
    if not ok:
        return {"err": "нет сделок"}
    s0 = ok[0]["slot"]
    bought: dict = {}
    bundlers: set = set()
    for sg in [x for x in ok if x["slot"] - s0 <= 2][:20]:
        if not bud.take() or (until and time.time() > until + 3):
            break
        tx = rpc("getTransaction", [sg["signature"], {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}])
        meta = (tx or {}).get("meta") or {}

        def bal(key):
            o = {}
            for b in meta.get(key) or []:
                if b.get("mint") == mint and b.get("owner"):
                    o[b["owner"]] = o.get(b["owner"], 0) + int((b.get("uiTokenAmount") or {}).get("amount") or 0)
            return o
        pre, post = bal("preTokenBalances"), bal("postTokenBalances")
        buyers = [o for o, v in post.items() if v - pre.get(o, 0) > 0 and is_on_curve(o)]
        for o in buyers:
            bought[o] = bought.get(o, 0) + post[o] - pre.get(o, 0)
        if len(buyers) >= 2 or sg["slot"] == s0 or (creator and creator in buyers):
            bundlers.update(buyers)
    got = min(sum(bought[o] for o in bundlers), supply) if supply else sum(bought[o] for o in bundlers)   # не больше 100%
    hold = sum(min(owners.get(o, 0), bought[o]) for o in bundlers)
    log(f"бандл {sym}: слот создания {s0}, покупателей {len(bought)} (бандлеров {len(bundlers)}), "
        f"бандл {got / supply * 100 if supply else 0:.1f}%, держат {hold / got * 100 if got else 0:.0f}%")
    return {"slot": s0, "buyers": len(bought), "pct": round(got / supply * 100, 1) if supply else None, "hold_pct": round(hold / got * 100) if got else None,
            "wallets": len(bundlers), "bundlers": sorted(bundlers, key=lambda o: -bought[o])[:8]}


def cluster_check(data: dict, coin: dict, budget: int | None = None) -> dict:
    """Кластеры среди топ-30 держателей (общий отправитель SOL или один финансировал другого) + бандл на старте."""
    a = coin["address"]
    t_start = time.time()
    dl = t_start + CHECK_MAX_SEC                        # задание 26: все тяжёлые проверки — не дольше 25 с
    bud = Budget(budget or CLUSTER_RPC)
    owners, supply, dec = holders_owners(a, bud)
    if not owners or not supply:
        return {"err": "нет данных о держателях"}
    exch = exchanges()
    top = [o for o in sorted(owners, key=lambda o: -owners[o]) if is_on_curve(o) and o not in exch][:CLUSTER_TOP]
    hc = coin.get("hold") or {}
    creator = hc.get("creator")
    parent: dict = {}

    def find(x):
        while parent.get(x, x) != x:
            parent[x] = parent.get(parent[x], parent[x])
            x = parent[x]
        return x

    def union(x, y):
        rx, ry = find(x), find(y)
        if rx != ry:
            parent[rx] = ry
    bundle_bud = Budget(min(18, max(0, bud.n // 3)))
    bud.n -= bundle_bud.n
    resolved = 0
    for o in top:
        if time.time() > t_start + CHECK_MAX_SEC * 0.25:
            break                                       # не успели — «проверено N из M»
        f = first_funder(o, bud)
        if f is None:
            break                                       # бюджет кончился — дальше «неполные данные»
        resolved += 1
        if f and f not in ("busy",) and f not in exch:
            union(o, f)
    if creator:
        parent.setdefault(creator, creator)
    groups: dict = {}
    for o in top[:resolved]:
        groups.setdefault(find(o), []).append(o)
    cl = [g for g in groups.values() if len(g) >= 2]
    pct = lambda g: sum(owners.get(o, 0) for o in g) / supply * 100   # noqa: E731
    biggest = max(cl, key=pct) if cl else []
    cr_pct = None
    if creator:
        root = find(creator)
        cr_pct = round((owners.get(creator, 0) + sum(owners.get(o, 0) for o in top[:resolved]
                                                       if o != creator and find(o) == root)) / supply * 100, 1)
    bud.n += bundle_bud.n
    tm(coin, "кластеры", t_start)
    fm: dict = {}
    t0 = time.time()
    try:                                                # быстрые признаки (А1–А4) — раньше тяжёлых бандла и фермы
        fm.update(flow_check(coin, min(dl, time.time() + 6)) if FLOW_ON else {})
    except Exception as e:
        fm["flow_err"] = type(e).__name__
    tm(coin, "комиссии", t0)
    try:
        fm["act2"] = activity2(coin)                    # задание 35: выкупы и активность для карточки
    except Exception:
        fm["act2"] = {}
    t0 = time.time()
    try:
        fm["dev"] = dev_tokens(creator, min(dl, time.time() + 5)) if creator else {}
    except Exception:
        fm["dev"] = {}
    tm(coin, "создатель", t0)
    t0 = time.time()
    try:
        fm["kol"] = kol_hold(data, coin, owners, min(dl, time.time() + 6))
    except Exception:
        fm["kol"] = {}
    tm(coin, "KOL", t0)
    t0 = time.time()
    bd = bundle_check(a, owners, dec, supply, creator, Budget(BUNDLE_RPC), str(coin.get("symbol") or ""),
                      until=t_start + CHECK_MAX_SEC * 0.5)
    tm(coin, "бандл", t0)
    t0 = time.time()
    try:
        fm.update(farm_check(coin, owners, supply, bd, Budget(FARM_RPC), until=dl) if FARM_ON and time.time() < dl - 3 else
                  ({"farm_err": "не успели"} if FARM_ON else {}))
    except Exception as e:
        fm["farm_err"] = type(e).__name__
        log(f"ферма {coin.get('symbol')}: {type(e).__name__} {e}")
    tm(coin, "ферма", t0)

    funders_save()
    rc = hc.get("networks") or {}
    return {"count": len(cl), "max_n": len(biggest), "max_pct": round(pct(biggest), 1) if biggest else 0.0,
            "total_pct": round(sum(pct(g) for g in cl), 1), "creator_pct": cr_pct, "checked": resolved,
            "top": len(top), "partial": resolved < len(top), "bundle_pct": bd.get("pct"), "bundle_hold": bd.get("hold_pct"),
            "bundle_err": bd.get("err"), "rpc_used": (budget or CLUSTER_RPC) - bud.n, "ts": round(time.time()),
            "rc_insiders": hc.get("insiders"), "rc_networks": rc.get("n"), "rc_net_pct": rc.get("pct"), **fm}


def bundle_cell(c: dict, k: str):
    """Экспорт: % бандла, или «нет данных: причина» — не пусто (задание 19)."""
    r = c.get("clu")
    if not r:
        return "нет данных: проверки не было" if c.get("card_mid") else ""
    if r.get(k) is not None:
        return r[k]
    return "нет данных: " + str(r.get("bundle_err") or r.get("err") or "неизвестно")


def cluster_block(r: dict) -> str:
    if not r or r.get("err"):
        return ""
    if r.get("max_pct", 0) > CLUSTER_BLOCK:
        return f"связанные кошельки: крупнейший кластер ({r['max_n']} кошельков) держит {r['max_pct']:.0f}% предложения"
    still = (r.get("bundle_pct") or 0) * (r.get("bundle_hold") or 0) / 100   # бандл ещё держит, % предложения
    if still > BUNDLE_BLOCK:
        return f"бандл на старте {r['bundle_pct']:.0f}%, бандлеры ещё держат {still:.0f}% предложения"
    return ""


def insider_line(coin: dict) -> str:
    hc = coin.get("hold") or {}
    if hc.get("insider_pct") is None and hc.get("insiders") is None:
        return "❔ инсайдеры: нет данных"
    n = hc.get("insider_n") if hc.get("insider_n") is not None else hc.get("insiders")
    if float(hc.get("insider_pct") or 0) > 100:
        return "❔ инсайдеры: ошибка расчёта"
    return f"👥 инсайдеры: {n or 0} кошельков, {float(hc.get('insider_pct') or 0):.1f}%"


def cluster_line(r: dict | None) -> str:
    if not r:
        return ""
    if r.get("err"):
        return f"🫧 связи: {r['err']}"
    s = (f"🫧 связи: {r['count']} кластеров" + (f", крупнейший {r['max_n']} кошельков · {r['max_pct']:.0f}%" if r["count"] else "")
         + f" · вместе {r['total_pct']:.0f}%")
    if r.get("bundle_pct") is not None:
        s += f" · бандл на старте {r['bundle_pct']:.0f}%" + (f" (держат {r['bundle_hold']}%)" if r.get("bundle_hold") is not None else "")
    elif r.get("bundle_err"):
        s += f" · бандл: {r['bundle_err']}"
    if r.get("partial"):
        s += f" · проверено {r['checked']} из {r['top']} держателей"
    return s


def cluster_for(data: dict, coin: dict) -> dict:
    """Кеш на 30 мин по адресу; одна проверка монеты за раз."""
    a = coin["address"]
    cache = data.setdefault("clusters", {})
    if a in cache and time.time() - cache[a].get("ts", 0) < 1800:
        return cache[a]
    with _CLU_LOCK:
        ev = _CLU_RUNNING.get(a)
        if ev is None:
            ev = _CLU_RUNNING[a] = threading.Event()
            mine = True
        else:
            mine = False
    if not mine:
        ev.wait(300)
        return cache.get(a) or {"err": "проверка не успела"}
    try:
        r = cluster_check(data, coin)
        cache[a] = r
        if len(cache) > 3000:
            for k in sorted(cache, key=lambda k: cache[k].get("ts", 0))[:1000]:
                cache.pop(k, None)
        return r
    finally:
        ev.set()
        _CLU_RUNNING.pop(a, None)


def cluster_then_send(coin: dict, data: dict, reason: str | None) -> None:
    try:
        r = cluster_for(data, coin)
    except Exception as e:
        r = {"err": f"ошибка проверки ({type(e).__name__})"}
    coin["clu"], coin["clu_done"] = r, True
    blk = cluster_block(r)
    red = clu_red(r) or flow_flags(coin)[0]
    if coin.get("age_h_at") is not None and float(coin["age_h_at"]) > 24:   # задание 39: старым монетам — только информация
        if red or blk:
            coin.setdefault("warns", []).append("ℹ️ " + (blk or red) + " (монете больше суток — не считаем скамом)")
        red = ""
        blk = "" if blk and "подделк" not in blk else blk
    try:
        coin["reward"] = reward_info(coin)              # задание 41: награды холдерам / комиссия за перевод
        rl, lvl = reward_line(coin)
        if lvl == "🔴" and not red:
            red = rl.replace("🎁 ", "")
    except Exception:
        coin["reward"] = {}
    try:
        coin["fake"] = fake_ca(coin)                    # задание 30: поддельный контракт
    except Exception:
        coin["fake"] = {}
    if coin["fake"].get("orig"):                         # задание 35: подделка — жёсткий блок
        blk = blk or f"похоже на подделку, оригинал: ${coin['fake'].get('sym')} {coin['fake'].get('orig')}"
    elif blk and not STRICT_BLOCKS:                      # кластер / бандл — при STRICT_BLOCKS=0 не блок
        red, blk = red or blk, ""
    if red and not blk and not STRICT_BLOCKS:
        coin["red"] = coin.get("red") or red
    elif red and not blk:
        if coin.get("kind") in ("main", "manual"):
            coin["red"] = coin.get("red") or red        # главная группа: карточка «🔴 Опасно — …»
        else:
            blk = red                                   # рынок: блок
    if not blk:
        t0 = time.time()
        social_for(coin, data)                          # задание 23: соцсети — только для монет, идущих в карточку
        tm(coin, "соцсети", t0)
    if blk:
        coin.update(block=blk, level="blocked")
        log(f"🫧 {coin.get('symbol')}: карточки нет — {blk}")
        log(tm_line(coin))
        return
    card_send(coin, data, reason)


CLUSTER_TEST_FILE = "cluster_test.csv"


def clusters_report(data: dict) -> str:
    """Задание 18, п.5: проверка на отметках «Скам» и 20 монетах с настоящим ×3+ → таблица и кластеры_проверка.csv."""
    seen, rows = set(), []
    scam = [c for c in data["coins"].values() if c.get("user_mark") == "scam"]
    good = sorted([c for c in data["coins"].values() if float(c.get("max") or 1) >= 3 and not c.get("fake_x")
                   and not c.get("drained") and c.get("user_mark") != "scam"], key=lambda c: -float(c["max"]))
    for label, group in (("скам (моя отметка)", scam), ("×3+", good)):
        n = 0
        for c in group:
            if c["address"] in seen or (label == "×3+" and n >= 20):
                continue
            seen.add(c["address"])
            n += 1
            r = cluster_check(data, c)
            nd = lambda v, e: v if v is not None else "нет данных" + (f": {e}" if e else "")   # noqa: E731
            rows.append([c.get("symbol"), c["address"], "Скам" if c.get("user_mark") == "scam" else "нет",
                         round(float(c.get("max") or 1), 2) if not c.get("fake_x") else "ложный икс",
                         nd(r.get("max_pct"), r.get("err")), nd(r.get("total_pct"), r.get("err")),
                         nd(r.get("bundle_pct"), r.get("bundle_err") or r.get("err")),
                         nd(r.get("bundle_hold"), r.get("bundle_err") or r.get("err"))])
            log(f"🫧 проверка {c.get('symbol')}: {cluster_line(r)}")
    with open(CLUSTER_TEST_FILE, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(["тикер", "адрес", "моя_отметка", "реальный_пик_×", "крупнейший_кластер_%", "кластеры_всего_%", "бандл_%",
                    "бандл_ещё_держат_%"])
        w.writerows(rows)
    return "\n".join(f"{r[0]:<12} {r[2]:<5} пик {r[3]} · кластер {r[4]} · всего {r[5]} · бандл {r[6]} (держат {r[7]})" for r in rows)


# ===================== ЗАДАНИЕ 42: ТИХАЯ ЗАПИСЬ СКАЧКОВ СТАВОК (KALSHI / POLYMARKET) И МОНЕТ НА ЭТО ИМЯ =====================
PM_ON = os.getenv("PM", "1") == "1"
PM_EVERY_MIN = env_f("PM_EVERY_MIN", 10)
PM_VOL_MIN = env_f("PM_VOL_MIN", 10_000)
PM_JUMP_PP = env_f("PM_JUMP_PP", 8)                    # +8 процентных пунктов за ≤ 60 мин…
PM_JUMP_X = env_f("PM_JUMP_X", 2)                      # …или ×2 (но не меньше чем 3% → 6%)
PM_REPEAT_H = env_f("PM_REPEAT_H", 3)
PM_COINS_MAX = int(env_f("PM_COINS_MAX", 10))
PM_ALIASES_FILE = "prediction_aliases.txt"
_PM_ALIASES_DEFAULT = """# Имена для поиска мем-монет по скачку ставок. Строка: Имя = вариант, вариант, …
Jensen Huang = Jensen, Huang, Hung, Nvidia, NVDA, Jacket
Elon Musk = Elon, Musk, Tesla, SpaceX, Grok
Donald Trump = Trump, Donald, Melania, Barron
"""
PM_STOP = {"will", "the", "before", "by", "in", "of", "on", "at", "to", "a", "an", "be", "is", "are", "and", "or", "for", "after",
           "who", "what", "when", "which", "than", "more", "less", "over", "under", "yes", "no", "win", "next", "this", "that",
           "january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november",
           "december", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday", "price", "above", "below",
           "between", "end", "any", "new", "how", "many", "much", "reach", "hit", "close", "top", "us", "u.s."}


def pm_aliases() -> dict:
    try:
        if not os.path.exists(PM_ALIASES_FILE):
            with open(PM_ALIASES_FILE, "w", encoding="utf-8") as f:
                f.write(_PM_ALIASES_DEFAULT)
    except Exception:
        pass
    out = {}
    for ln in read_list(PM_ALIASES_FILE):
        if "=" in ln:
            k, v = ln.split("=", 1)
            out[k.strip().lower()] = [x.strip() for x in v.split(",") if x.strip()]
    return out


def _f(v) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def pm_fetch() -> list[dict]:
    """[{src, id, q, p (0–1), vol}] — открытые рынки с объёмом от $10K. Сайт недоступен — пустой список, без падения."""
    out = []
    try:
        j = http_get("https://gamma-api.polymarket.com/markets?active=true&closed=false&limit=500&order=volume24hr&ascending=false")
        for m in j if isinstance(j, list) else []:
            vol = _f(m.get("volume")) or _f(m.get("volumeNum")) or 0
            pr = m.get("outcomePrices")
            pr = json.loads(pr) if isinstance(pr, str) else pr
            if vol < PM_VOL_MIN or not pr:
                continue
            p = _f(pr[0])
            if p is not None:
                out.append({"src": "polymarket", "id": str(m.get("id") or m.get("slug")), "q": str(m.get("question") or "")[:200],
                            "p": p, "vol": vol})
    except Exception as e:
        log(f"🎲 Polymarket недоступен: {type(e).__name__}")
    try:
        cursor = ""
        for _ in range(5):
            j = http_get("https://api.elections.kalshi.com/trade-api/v2/markets?status=open&limit=1000" + (f"&cursor={cursor}" if cursor else ""))
            if not isinstance(j, dict):
                break
            for m in j.get("markets") or []:
                vol = _f(m.get("volume")) or _f(m.get("volume_fp")) or 0
                p = _f(m.get("last_price_dollars")) or _f(m.get("yes_bid_dollars"))
                if p is None:
                    c = _f(m.get("last_price")) or _f(m.get("yes_bid"))
                    p = c / 100 if c is not None else None
                if vol < PM_VOL_MIN or p is None:
                    continue
                q = " ".join(x for x in (str(m.get("title") or ""), str(m.get("yes_sub_title") or "")) if x)[:200]
                out.append({"src": "kalshi", "id": str(m.get("ticker")), "q": q, "p": p, "vol": vol})
            cursor = j.get("cursor") or ""
            if not cursor:
                break
    except Exception as e:
        log(f"🎲 Kalshi недоступен: {type(e).__name__}")
    return out


def pm_words(q: str) -> list[str]:
    """Имена и названия из вопроса: слова с большой буквы и тикеры (без служебных слов) + варианты из prediction_aliases.txt."""
    al = pm_aliases()
    words = []
    for k, vs in al.items():
        if k in q.lower() or any(re.search(rf"\b{re.escape(v.lower())}\b", q.lower()) for v in vs):
            words += vs
    for w in re.findall(r"\b([A-Z][A-Za-z0-9\-']{2,}|[A-Z]{2,6})\b", q):
        if w.lower() not in PM_STOP and not w.isdigit():
            words.append(w)
    return list(dict.fromkeys(words))[:6]


def pm_coins(data: dict, words: list[str]) -> list[tuple[str, dict, str]]:
    """Монеты на это имя: DexScreener (Solana, ликвидность ≥ $5K, не фальшивки) + своя база. Не больше 10."""
    found: dict = {}
    for w in words:
        if len(found) >= PM_COINS_MAX:
            break
        j = http_get("https://api.dexscreener.com/latest/dex/search?q=" + requests.utils.quote(w)) or {}
        for p in (j.get("pairs") or []) if isinstance(j, dict) else []:
            if p.get("chainId") != "solana" or float((p.get("liquidity") or {}).get("usd") or 0) < 5000:
                continue
            inf = _pair_info(p)
            a = inf["address"]
            if a and a not in found and a not in SKIP_MINTS:
                found[a] = (inf, w)
        time.sleep(1.1)                                  # пауза между запросами к DexScreener
    for a, x in data["universe"].items():
        t = f"{x.get('sym') or ''} {x.get('name') or ''}".lower()
        for w in words:
            if a not in found and re.search(rf"(?<![a-z0-9]){re.escape(w.lower())}(?![a-z0-9])", t):
                found[a] = ({"address": a, "symbol": x.get("sym")}, w)
    infos = dex_batch(list(found)[:60]) if found else {}
    out = []
    for a, (inf, w) in found.items():
        inf = infos.get(a) or inf
        if not inf.get("mcap"):
            continue
        cc = {"mcap_at": inf.get("mcap"), "age_h_at": inf.get("age_h"), "pair": inf.get("pair")}
        if fake_gate(cc):
            continue
        out.append((a, inf, w))
    out.sort(key=lambda z: -float(z[1].get("liq") or 0))
    return out[:PM_COINS_MAX]


def pm_round(data: dict) -> None:
    """Раз в 10 мин: вероятности → скачки (≥ +8 п.п. или ×2 за ≤ 60 мин) → монеты на это имя → строки set=pm."""
    now = time.time()
    hist = data.setdefault("pm_hist", {})
    rows = pm_fetch()
    if not rows:
        log("🎲 ставки: рынки не загрузились (сайты недоступны или пусто)")
        return
    jumps = 0
    for m in rows:
        k = f"{m['src']}:{m['id']}"
        h = hist.setdefault(k, {"pts": []})
        h["pts"] = [pt for pt in h["pts"] if now - pt[0] <= 86400] + [[round(now), round(m["p"], 4)]]
        h["q"], h["vol"] = m["q"], m["vol"]
        win = [pt for pt in h["pts"] if now - pt[0] <= 3600]
        if len(win) < 2 or now - float(h.get("last_jump") or 0) < PM_REPEAT_H * 3600:
            continue
        p0, p1 = min(pt[1] for pt in win[:-1]), m["p"]
        if not ((p1 - p0) * 100 >= PM_JUMP_PP or (p0 > 0 and p1 / p0 >= PM_JUMP_X and p1 >= 0.06)):
            continue
        h["last_jump"] = now
        jumps += 1
        words = pm_words(m["q"])
        coins = pm_coins(data, words) if words else []
        log(f"🎲 скачок ставок ({m['src']}): «{m['q'][:80]}» {p0 * 100:.0f}% → {p1 * 100:.0f}% · слова {', '.join(words)} · монет {len(coins)}")
        base = {"ts": round(now), "src": m["src"], "q": m["q"], "p0": p0, "p1": p1, "vol": m["vol"]}
        recs = data.setdefault("pm", [])
        if not coins:
            recs.append({**base, "kw": ", ".join(words), "a": "", "note": "монет нет"})
        for a, inf, w in coins:
            x = data["universe"].get(a) or {}
            recs.append({**base, "kw": w, "a": a, "sym": inf.get("symbol"), "name": inf.get("name"), "mc": inf.get("mcap"),
                         "px": inf.get("price"), "pair": inf.get("pair"), "age_h": round(float(inf.get("age_h") or 0), 1),
                         "holders": x.get("hl"), "at": {}, "mx": 1.0})
        data["pm"] = recs[-5000:]
    for k in [k for k, h in hist.items() if not h["pts"] or now - h["pts"][-1][0] > 86400]:
        hist.pop(k, None)
    log(f"🎲 ставки: рынков {len(rows)}, скачков {jumps}")


def pm_track(data: dict) -> None:
    """Капа через 1 / 3 / 12 ч и максимум за 12 ч по монетам из скачков."""
    now = time.time()
    rs = [r for r in data.get("pm") or [] if r.get("a") and r.get("px") and now - r["ts"] <= 13 * 3600]
    if not rs:
        return
    infos = dex_batch(list({r["a"] for r in rs}))
    for r in rs:
        inf = infos.get(r["a"])
        inf = ((inf or {}).get("pairs") or {}).get(r.get("pair")) or inf
        if not inf or not inf.get("price"):
            continue
        x = float(inf["price"]) / float(r["px"])
        if x > 50 and float(r.get("mx") or 1) < 5:
            continue
        if now - r["ts"] <= 12 * 3600:
            r["mx"] = round(max(float(r.get("mx") or 1), x), 3)
        for hh in (1, 3, 12):
            if str(hh) not in r["at"] and now - r["ts"] >= hh * 3600:
                r["at"][str(hh)] = round(float(r.get("mc") or 0) * x)


def pm_loop(data: dict) -> None:
    """Отдельная фоновая задача: не мешает рынку и карточкам; любая ошибка — в лог, без падения."""
    while PM_ON:
        try:
            pm_round(data)
            pm_track(data)
        except Exception as e:
            log(f"🎲 ставки: {type(e).__name__} {e}")
        time.sleep(PM_EVERY_MIN * 60)


def pm_csv(data: dict) -> str:
    path = "ставки_pm.csv"
    with open(path, "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["set", "pm_time", "pm_source", "pm_question", "pm_prob_before", "pm_prob_after", "pm_volume", "pm_keyword",
                    "address", "symbol", "name", "mcap_at", "age_h", "holders", "mc_1h", "mc_3h", "mc_12h", "max_12h", "news_after",
                    "заметка"])
        for r in data.get("pm") or []:
            w.writerow(["pm", datetime.fromtimestamp(r["ts"]).strftime("%d.%m %H:%M"), r["src"], r["q"], round(r["p0"] * 100, 1),
                        round(r["p1"] * 100, 1), round(float(r.get("vol") or 0)), r.get("kw"), r.get("a"), r.get("sym", ""),
                        r.get("name", ""), round(float(r.get("mc") or 0)) or "", r.get("age_h", ""), r.get("holders", ""),
                        *[(r.get("at") or {}).get(h, "") for h in ("1", "3", "12")], r.get("mx", "") if r.get("a") else "", "",
                        r.get("note", "")])
    return path


def pm_day_line(data: dict) -> str:
    now = time.time()
    rs = [r for r in data.get("pm") or [] if now - r["ts"] <= 86400]
    if not rs:
        return ""
    jumps = len({(r["src"], r["q"], r["ts"]) for r in rs})
    coins = [r for r in rs if r.get("a")]
    return f"🎲 ставки: скачков {jumps} · монет найдено {len(coins)} · выросли ×2 за 12 ч: {sum(1 for r in coins if float(r.get('mx') or 1) >= 2)}"


# ===================== ЗАДАНИЕ 41: КНОПКА X, «ВТОРОЙ ВИТОК» В ЭКСПОРТ, ПАРЫ НЕ С SOL, ВОЛНА НОВОСТИ, ДОЛЯ «СВОИХ», НАГРАДЫ =====================
NEWS_METAS = ("meme hall of fame", "celebrity", "stonks")
NEWS_WINDOW_MIN = env_f("NEWS_WINDOW_MIN", 60)
NEWS_START = env_f("NEWS_START", 30_000)               # монеты волны новости — от $30K, а не $50K
NEWS_MAX_HOUR = int(env_f("NEWS_MAX_HOUR", 5))
SOL_MINTS = {"So11111111111111111111111111111111111111112"}
STABLES = {"USDC", "USDT", "PYUSD", "USD1", "USDS"}
REWARD_WORDS = ("dividend", "reward", "yield", "earn", "reflection", "holders get", "distribution", "xstock", "дивиденд",
                "награда", "кэшбэк", "cashback", "airdrop to holders", "pays holders")
STOCK_RE = re.compile(r"\b([A-Z]{2,5}x)\b")
_FEE_CACHE: dict = {}


def x_btn(a: str) -> dict:
    """Задание 41, п. 1: кнопка поиска по контракту в X (hunter в X сам не ходит)."""
    return {"text": "🔍 X", "url": f"https://x.com/search?q={a}&f=live"}


def reply_kb(a: str) -> dict:
    return {"inline_keyboard": [[x_btn(a), {"text": "GMGN", "url": f"https://gmgn.ai/sol/token/{a}"},
                                 {"text": "DexScreener", "url": f"https://dexscreener.com/solana/{a}"}]]}


def is_stock_quote(sym: str | None) -> bool:
    s_ = str(sym or "")
    return bool(STOCK_RE.fullmatch(s_)) or "xstock" in s_.lower()


# ----- п. 2: «второй виток» — отдельная строка в экспорте с итогами через 15/30/60/120 мин -----
def wave2_record(data: dict, a: str, inf: dict, r: dict, trig: str) -> None:
    x = data["universe"].get(a) or {}
    tr = coin_trend({"name": inf.get("name"), "symbol": inf.get("symbol")}, data) if data["meta"].get("metas_now") else None
    t = traders_24h([inf.get("pair")]).get(inf.get("pair")) if inf.get("pair") else None
    h1 = ((t[3] if t and len(t) > 3 else {}) or {}).get("h1") or {}
    data.setdefault("wave2", []).append({
        "ts": round(time.time()), "a": a, "sym": inf.get("symbol"), "mc": inf.get("mcap"), "px": inf.get("price"),
        "pair": inf.get("pair"), "pk": r.get("pk"), "pct": r.get("pct"), "trig": trig, "vol_ratio": r.get("vol_ratio"),
        "holders": x.get("hl"), "buyers_1h": h1.get("buyers"), "age_h": round(float(inf.get("age_h") or 0), 1),
        "meta": (tr or {}).get("name") or "", "at": {}, "mx": 1.0, "hit": None, "quote": inf.get("quote")})
    data["wave2"] = data["wave2"][-3000:]


def wave2_track(data: dict) -> None:
    """Капа через 15/30/60/120 мин, максимум и hit_40 для каждой строки «второй виток» (первые сутки)."""
    now = time.time()
    rs = [r for r in data.get("wave2") or [] if now - r["ts"] < 86400 and r.get("px")]
    if not rs:
        return
    infos = dex_batch(list({r["a"] for r in rs}))
    for r in rs:
        inf = infos.get(r["a"])
        inf = ((inf or {}).get("pairs") or {}).get(r.get("pair")) or inf
        if not inf or not inf.get("price"):
            continue
        x = float(inf["price"]) / float(r["px"])
        if x > 50 and float(r.get("mx") or 1) < 5:
            continue
        r["mx"] = round(max(float(r.get("mx") or 1), x), 3)
        for m in (15, 30, 60, 120):
            if str(m) not in r["at"] and now - r["ts"] >= m * 60:
                r["at"][str(m)] = round(float(r["mc"] or 0) * x)
        if r.get("hit") is None:
            r["hit"] = "да" if x >= 1 + HIT_UP else ("нет" if x <= 1 - HIT_DOWN else None)


def wave2_rows(data: dict, cols: list, extra: list) -> list[list]:
    """Строки для общего экспорта: set=signal, card=wave2, kind=wave2 (старые строки не трогаются)."""
    out = []
    for r in data.get("wave2") or []:
        info = (f"card=wave2; пик до отката {_k(r.get('pk'))}; dip_pct {r.get('pct')}; trigger {r.get('trig')}; "
                f"vol_ratio_bottom {r.get('vol_ratio')}; holders {r.get('holders')}; buyers_1h {r.get('buyers_1h')}; "
                f"возраст {r.get('age_h')} ч; meta {r.get('meta')}; кап +15/30/60/120 мин: "
                + "/".join(_k(r["at"].get(m)) if r["at"].get(m) else "—" for m in ("15", "30", "60", "120"))
                + f"; max ×{r.get('mx')}; hit_40 {r.get('hit') or 'ждём'}")
        row = ["signal", r["a"], r.get("sym"), datetime.fromtimestamp(r["ts"]).strftime("%d.%m %H:%M"), "🔔 второй виток",
               "wave2", "", 0] + [""] * (cols.index("mcap_at") - 8) + [r.get("mc"), ""] \
            + [""] * (len(cols) - cols.index("mcap_at") - 2) + [""] * len(extra) + [info]
        vals = {"dip_pct": r.get("pct"), "max_x_24h": r.get("mx"), "hit_40": r.get("hit") or "ждём", "buyers_1h": r.get("buyers_1h"),
                "vol_ratio_bottom": r.get("vol_ratio"), "meta": r.get("meta"), "source": "второй виток", "mode": "card",
                "second_wave": "да", "quote": r.get("quote"), "dip_why": r.get("trig")}
        for k, v in vals.items():                        # задание 43: заполнить и обычные колонки, а не только описание
            if k in cols and v not in (None, ""):
                row[cols.index(k)] = v
        out.append(row)
    return out




def wave2_csv(data: dict) -> str:
    path = "второй_виток.csv"
    with open(path, "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["set", "card", "kind", "time", "address", "symbol", "mcap_at", "peak_before_dip", "dip_pct", "trigger",
                    "vol_ratio_bottom", "holders", "buyers_1h", "age_h", "meta", "quote", "mc_15m", "mc_30m", "mc_60m",
                    "mc_120m", "max_x", "hit_40"])
        for r in data.get("wave2") or []:
            w.writerow(["signal", "wave2", "wave2", datetime.fromtimestamp(r["ts"]).strftime("%d.%m %H:%M"), r["a"], r.get("sym"),
                        round(float(r.get("mc") or 0)), round(float(r.get("pk") or 0)), r.get("pct"), r.get("trig"),
                        r.get("vol_ratio"), r.get("holders"), r.get("buyers_1h"), r.get("age_h"), r.get("meta"), r.get("quote"),
                        *[r["at"].get(m, "") for m in ("15", "30", "60", "120")], r.get("mx"),
                        r.get("hit") or ("ждём" if time.time() - r["ts"] < 86400 else "нет")])
    return path


# ----- п. 4: «📰 волна новости» -----
NEWS_STOP = {"coin", "token", "the", "and", "official", "solana", "meme", "inu", "doge", "with", "stays", "this", "that"}


def news_words(name: str, sym: str, desc: str, quote: str) -> set:
    t = f"{name} {sym} {desc}"
    w = {x.lower() for x in re.findall(r"[A-Za-z]{4,}", t)} - NEWS_STOP
    if quote and quote.upper() not in ("SOL", "WSOL") and quote.upper() not in STABLES:
        w.add(quote.lower())
        if quote.lower().endswith("x"):
            w.add(quote.lower()[:-1])                    # NVDAx → nvda
    return w


def news_open(data: dict, coin: dict, inf: dict | None, why: str) -> None:
    """Сработал «второй виток» / «пошёл рост» у новостной монеты — 60 мин ловим монеты той же новости."""
    tr = coin_trend(coin, data) or {} if data["meta"].get("metas_now") else {}
    q = (inf or {}).get("quote") or coin.get("quote") or ""
    if not (any(m in str(tr.get("name") or "").lower() for m in NEWS_METAS) or is_stock_quote(q)
            or ((coin.get("reward") or {}).get("token") and is_stock_quote(coin["reward"]["token"]))):
        return
    words = news_words(str(coin.get("name") or ""), str(coin.get("symbol") or ""), str(coin.get("desc") or ""), q)
    if not words:
        return
    data["meta"].setdefault("news", []).append({"ts": time.time(), "src": coin.get("symbol"), "a": coin["address"],
                                                "words": sorted(words), "quote": q, "why": why})
    data["meta"]["news"] = [n_ for n_ in data["meta"]["news"] if time.time() - n_["ts"] < NEWS_WINDOW_MIN * 60][-20:]
    log(f"📰 волна новости от ${coin.get('symbol')} ({why}): ловлю {', '.join(sorted(words)[:8])} 60 мин")


def news_match(data: dict, a: str, inf: dict) -> str:
    """Монета из той же новости (слово в названии/тикере или та же котируемая валюта) — источник или пусто."""
    t = f"{inf.get('name')} {inf.get('symbol')}".lower()
    for n_ in data["meta"].get("news") or []:
        if time.time() - n_["ts"] > NEWS_WINDOW_MIN * 60 or n_["a"] == a:
            continue
        if (n_.get("quote") and inf.get("quote") == n_["quote"] and is_stock_quote(n_["quote"])) or \
                any(re.search(rf"(?<![a-z]){re.escape(w)}(?![a-z])", t) for w in n_["words"]):
            return str(n_["src"])
    return ""


# ----- п. 5: доля «своих» -----
def insiders_share(coin: dict) -> float | None:
    """Дев + бандл (ещё держит) + инсайдеры RugCheck + сети инсайдеров — % предложения вместе (не больше 100)."""
    hc, r = coin.get("hold") or {}, coin.get("clu") or {}
    parts = [float(hc.get("creator_pct") or 0)]
    if r.get("bundle_pct") is not None and r.get("bundle_hold") is not None:
        parts.append(float(r["bundle_pct"]) * float(r["bundle_hold"]) / 100)
    ins = float(hc.get("insider_pct") or 0)
    nets = float((hc.get("networks") or {}).get("pct") or 0)
    parts.append(max(ins if ins <= 100 else 0, nets if nets <= 100 else 0))   # одни и те же кошельки — берём большее
    if r.get("farm_pct") and int(r.get("farm_n") or 0) >= 2:
        parts.append(float(r["farm_pct"]))
    known = hc or r
    return round(min(100.0, sum(parts)), 1) if known else None


def insiders_line(coin: dict) -> str:
    v = insiders_share(coin)
    if v is None or v < 40:
        return ""
    return ("🔴" if v > 70 else "🟡") + f" у своих {v:.0f}% (дев, бандл, инсайдеры) — могут продать в любой момент"


# ----- п. 6: «🎁 награды холдерам» -----
def reward_info(coin: dict) -> dict:
    """Слова о наградах в названии/описании + Token-2022 TransferFee (комиссия и может ли её менять владелец)."""
    a = coin["address"]
    if a in _FEE_CACHE:
        fee = _FEE_CACHE[a]
    else:
        fee = {}
        try:
            r = rpc("getAccountInfo", [a, {"encoding": "jsonParsed"}]) or {}
            v = r.get("value") or {}
            if v.get("owner") == "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb":
                for ext in (((v.get("data") or {}).get("parsed") or {}).get("info") or {}).get("extensions") or []:
                    if ext.get("extension") == "transferFeeConfig":
                        stt = ext.get("state") or {}
                        tf = stt.get("newerTransferFee") or stt.get("olderTransferFee") or {}
                        fee = {"pct": round(float(tf.get("transferFeeBasisPoints") or 0) / 100, 2),
                               "can_change": bool(stt.get("transferFeeConfigAuthority") or stt.get("withdrawWithheldAuthority"))}
        except Exception:
            fee = {}
        _FEE_CACHE[a] = fee
    text = f"{coin.get('name')} {coin.get('symbol')} {coin.get('desc') or ''}"
    words = [w for w in REWARD_WORDS if w in text.lower()]
    stock = STOCK_RE.search(text)
    if not words and not stock and not fee:
        return {}
    return {"token": stock.group(1) if stock else "", "words": words, "fee": fee.get("pct"), "can_change": fee.get("can_change")}


def reward_line(coin: dict) -> tuple[str, str]:
    """(строка 🎁, уровень флага '', '🟡', '🔴')."""
    rw = coin.get("reward") or {}
    if not rw:
        return "", ""
    s_ = "🎁 награды холдерам" + (f": {rw['token']}" if rw.get("token") else (f" ({rw['words'][0]})" if rw.get("words") else ""))
    lvl = ""
    if rw.get("fee") is not None:
        s_ += f" · комиссия {rw['fee']:g}% на покупку/продажу"
        lvl = "🔴" if rw["fee"] > 10 else ("🟡" if rw["fee"] >= 5 else "")
    if rw.get("can_change"):
        s_ += " · 🔴 комиссию могут поднять"
        lvl = "🔴"
    return s_, lvl


# ===================== ЗАДАНИЕ 40: ПРАВКИ ПОСЛЕ НОЧИ 22→23.11 + ЗАДАНИЕ 39: ПРАВИЛА ОТКАТА =====================
ROST_CAP_MAX = env_f("ROST_CAP_MAX", 3_000_000)        # «🚀 пошёл рост» — только кап ≤ $3M…
ROST_AGE_MAX_H = env_f("ROST_AGE_MAX_H", 72)           # …и монете ≤ 72 ч
HOLDERS_PCT_10M = env_f("HOLDERS_PCT_10M", 1)          # А: ещё и ≥ 1% от числа держателей за 10 мин
FAKE_CAP_YOUNG = env_f("FAKE_CAP_YOUNG", 1_000_000_000)  # кап > $1 млрд у монеты моложе 30 дней — накрутка
TICKER_HOURS = env_f("TICKER_HOURS", 6)                 # одна карточка на тикер за 6 ч
BIDI_RE = re.compile("[\\u202a-\\u202e\\u2066-\\u2069\\u200e\\u200f\\u061c]")


def sane_mc(inf: dict | None) -> float | None:
    """Медианная капа по живым парам (ликвидность от $1K): сбойная пара не делает ×1981."""
    if not inf:
        return None
    ps = [p for p in (inf.get("pairs") or {}).values() if p.get("mcap") and float(p.get("liq") or 0) >= 1000]
    if not ps:
        return float(inf["mcap"]) if inf.get("mcap") else None
    v = sorted(float(p["mcap"]) for p in ps)
    return v[len(v) // 2]


def bidi_clean(s_: str) -> tuple[str, bool]:
    """Невидимые символы, переворачивающие текст (U+202E и др.), — убрать и пометить."""
    t = BIDI_RE.sub("", str(s_ or ""))
    return t, t != str(s_ or "")


def fake_gate(coin: dict) -> str:
    """Задание 40, п. 2: перед ЛЮБОЙ карточкой — накрутка цены. Пусто — можно слать."""
    mc, age = float(coin.get("mcap_at") or 0), coin.get("age_h_at")
    if mc > FAKE_CAP_YOUNG and age is not None and float(age) < 30 * 24:
        return f"кап {_k(mc)} у монеты моложе 30 дней — накрутка цены"
    if coin.get("pair") and mc > FAKE_CAP_MIN:
        t = traders_24h([coin["pair"]]).get(coin["pair"])
        if t and t[1] < MIN_TRADERS_24H:
            return f"мало трейдеров: {t[1]} за 24 ч при капе {_k(mc)}"
    if coin.get("pair"):
        t = traders_24h([coin["pair"]]).get(coin["pair"])
        if t and t[1] < 50 and t[2] and t[2] / max(1, t[1]) > MAX_TX_PER_TRADER:
            return f"мало трейдеров: {t[1]} за 24 ч на {t[2]} сделок"
    return ""


def ticker_dupe(data: dict, coin: dict) -> str:
    """Задание 40, п. 3: одна карточка на тикер за 6 ч; другой контракт — клон, только если он больше лидера."""
    k = sym_key(coin.get("symbol"))
    if not k:
        return ""
    now = time.time()
    prev = [c for c in data["coins"].values() if c.get("card_mid") and c["address"] != coin["address"]
            and now - float(c.get("card_ts") or 0) < TICKER_HOURS * 3600 and sym_key(c.get("symbol")) == k]
    if not prev:
        return ""
    lead = max(prev, key=lambda c: float(c.get("mcap_at") or 0) * float(c.get("now") or 1))
    lmc = float(lead.get("mcap_at") or 0) * float(lead.get("now") or 1)
    lh = int((lead.get("hold") or {}).get("holders") or 0)
    if float(coin.get("mcap_at") or 0) > lmc and int((coin.get("hold") or {}).get("holders") or 0) > lh:
        return ""
    return f"по ${coin.get('symbol')} уже была карточка за {TICKER_HOURS:g} ч ({lead['address'][:6]}…, {_k(lmc)}) — клон меньше лидера"


# ----- задание 39: «📉 откат» и «🔔 второй виток» -----
DIP_MIN, DIP_MAX, DIP_TOO_DEEP = env_f("DIP_MIN", 60), env_f("DIP_MAX", 80), env_f("DIP_TOO_DEEP", 85)
DIP_VOL_RATIO, DIP_VOL_DEAD = env_f("DIP_VOL_RATIO", 0.10), env_f("DIP_VOL_DEAD", 0.05)
DIP_BIG_PEAK = env_f("DIP_BIG_PEAK", 1_000_000)        # откаты — для монет с пиком от $1M (и для «Гуд»)
DIP_HOLD_BIG_H, DIP_HOLD_FRESH_MIN = env_f("DIP_HOLD_BIG_H", 6), env_f("DIP_HOLD_FRESH_MIN", 30)
DIP_HOLDERS_DROP6 = env_f("DIP_HOLDERS_DROP6", 3)
WAVE2_X = env_f("WAVE2_X", 3)
DIP_CARDS_HOUR = int(env_f("DIP_CARDS_HOUR", 6))       # задание 43: «дно удержано» снова карточкой, до 6 в час
_HCANDLES: dict = {}


def candles_1h(pair: str) -> list:
    """Часовые свечи GeckoTerminal (до 8 суток), кеш 15 мин: [время, откр, макс, мин, закр, объём $]."""
    c = _HCANDLES.get(pair)
    if c and time.time() - c[0] < 900:
        return c[1]
    j = http_get(f"https://api.geckoterminal.com/api/v2/networks/solana/pools/{pair}/ohlcv/hour?aggregate=1&limit=200"
                 f"&currency=usd") or {}
    cs = sorted(((j.get("data") or {}).get("attributes") or {}).get("ohlcv_list") or [])
    if len(_HCANDLES) > 400:
        _HCANDLES.clear()
    _HCANDLES[pair] = (time.time(), cs)
    return cs


def dip39(data: dict, a: str, inf: dict) -> dict:
    """Разбор отката по часовым свечам: глубина, объём на дне, форма, дно держится, держатели, второй виток."""
    cs = candles_1h(inf["pair"]) if inf.get("pair") else []
    if len(cs) < 8 or not inf.get("price") or not inf.get("mcap"):
        return {"why": "нет свечей"}
    sup = float(inf["mcap"]) / float(inf["price"])
    now = time.time()
    cs = [c for c in cs if now - c[0] <= 8 * 86400]
    ip = max(range(len(cs)), key=lambda i: cs[i][2])
    pk, pk_ts = cs[ip][2] * sup, cs[ip][0]
    mc = float(sane_mc(inf) or inf["mcap"])
    pct = (1 - mc / pk) * 100 if pk else 0
    after = cs[ip:]
    ib = min(range(len(after)), key=lambda i: after[i][3])
    bottom, bot_ts = after[ib][3] * sup, after[ib][0]
    low, low_ts = None, pk_ts                            # дно держится: с последнего минимума глубже −10%
    for c in after:
        lo = c[3] * sup
        if low is None or lo < low * 0.9:
            low, low_ts = lo, c[0]
        elif lo < low:
            low = lo
    near = [c[5] for c in cs if abs(c[0] - pk_ts) <= 3 * 3600]
    vp = sum(near) / len(near) if near else 0
    vb = sum(c[5] for c in cs[-3:]) / 3
    ratio = vb / vp if vp else None
    days = [max(c[2] for c in cs if pk_ts + d * 86400 <= c[0] < pk_ts + (d + 1) * 86400) for d in range(8)
            if any(pk_ts + d * 86400 <= c[0] < pk_ts + (d + 1) * 86400 for c in cs)]
    lower_highs = (now - pk_ts >= 3 * 86400 and len(days) >= 4 and all(days[i + 1] < days[i] for i in range(len(days) - 1)))
    x = data["universe"].get(a) or {}
    hs = [p for p in x.get("hist") or [] if now - p[0] <= 6 * 3600]
    hd6 = round((hs[-1][1] - hs[0][1]) / hs[0][1] * 100, 1) if len(hs) >= 2 and hs[0][1] else None
    prev6 = [c[5] for c in cs[-7:-1]]
    vol_x = cs[-1][5] / (sum(prev6) / len(prev6)) if prev6 and sum(prev6) else None
    ms = (data.get("mentions") or {}).get(a) or []
    m1 = sum(1 for m in ms if now - float(m.get("ts") or 0) <= 3600)
    m6 = sum(1 for m in ms if 3600 < now - float(m.get("ts") or 0) <= 7 * 3600) / 6
    big = pk >= DIP_BIG_PEAK
    hold_need = DIP_HOLD_BIG_H * 3600 if big else DIP_HOLD_FRESH_MIN * 60
    r = {"pk": pk, "pk_ts": pk_ts, "mc": mc, "pct": round(pct), "dip_hours": round((bot_ts - pk_ts) / 3600, 1),
         "bottom": bottom, "vol_ratio": round(ratio, 3) if ratio is not None else None, "lower_highs": lower_highs,
         "hd6": hd6, "hold_h": round((now - low_ts) / 3600, 1), "vol_x": round(vol_x, 1) if vol_x else None, "m1": m1,
         "m6": round(m6, 1), "fast": (bot_ts - pk_ts) <= 86400}
    if pct > DIP_TOO_DEEP:
        r["why"] = f"слишком глубоко ({pct:.0f}%)"
    elif ratio is not None and ratio < DIP_VOL_DEAD:
        r["why"] = f"💀 объём ушёл ({ratio * 100:.0f}% от пика)"
    elif not DIP_MIN <= pct <= DIP_MAX:
        r["why"] = f"откат {pct:.0f}% — вне {DIP_MIN:g}–{DIP_MAX:g}%"
    elif ratio is not None and ratio < DIP_VOL_RATIO:
        r["why"] = f"дно неживое: объём {ratio * 100:.0f}% от пика"
    elif now - low_ts < hold_need:
        r["why"] = f"дно держится {(now - low_ts) / 3600:.1f} ч — меньше {hold_need / 3600:g} ч"
    elif hd6 is not None and hd6 < -DIP_HOLDERS_DROP6:
        r["why"] = f"держатели за 6 ч {hd6:+.1f}%"
    else:
        r["why"] = ""
    r["wave2"] = pct >= DIP_MIN and ((vol_x or 0) >= WAVE2_X or (m1 >= 3 and m6 and m1 >= WAVE2_X * m6) or (m1 >= 3 and not m6))
    return r


def dip39_lines(coin: dict) -> list[str]:
    d = coin.get("dip39") or {}
    if not d:
        return []
    out = [f"📉 откат {d['pct']}% от пика {_k(d['pk'])} · до дна {d['dip_hours']:g} ч" + (" (быстро)" if d.get("fast") else "")
           + f" · дно держится {d['hold_h']:g} ч · сейчас {_k(d['mc'])}"]
    if d.get("vol_ratio") is not None:
        out.append(f"объём на дне {d['vol_ratio'] * 100:.0f}% от пика" + (f" · держатели за 6 ч {d['hd6']:+.1f}%" if d.get("hd6") is not None else ""))
    if d.get("lower_highs"):
        out.append("🔻 медленный слив: каждый максимум ниже предыдущего")
    if coin.get("wave2_txt"):
        out.append(coin["wave2_txt"])
    return out


def dip39_round(data: dict) -> int:
    """Раз в 2 мин: откаты по монетам с «Гуд» и с пиком от $1M; «🔔 второй виток» по монетам на дне."""
    dips = data.get("dips") or {}
    marks: dict = {}
    for c in data["coins"].values():
        if c.get("user_mark"):
            marks.setdefault(c["address"], set()).add(c["user_mark"])
    cands = [a for a, st in dips.items() if st.get("n") and not st.get("dead") and not st.get("bad")
             and "scam" not in marks.get(a, set()) and ("good" in marks.get(a, set()) or float(st.get("pk") or 0) >= DIP_PEAK_CAP_MIN)
             and time.time() - float(st.get("d39_ts") or 0) >= 900]
    if not cands:
        return 0
    infos = dex_batch(cands[:150])
    n = 0
    for a in cands[:150]:
        inf, st = infos.get(a), dips[a]
        if not inf:
            continue
        st["d39_ts"] = time.time()
        try:
            r = dip39(data, a, inf)
        except Exception as e:
            log(f"откат {a[:6]}: {type(e).__name__} {e}")
            continue
        st["d39"] = {k: v for k, v in r.items() if k not in ("pk_ts",)}
        good = "good" in marks.get(a, set())
        dh = [t_ for t_ in data["meta"].get("dip_hour") or [] if time.time() - t_ < 3600]
        if not r.get("why") and not st.get("d39_card") and (good or len(dh) < DIP_CARDS_HOUR):
            data["meta"]["dip_hour"] = dh + [time.time()]
            st["d39_card"] = time.time()
            c = evaluate(data, a, inf, "📉 откат", kind="dip70", key=a + "#d39", quiet=True)
            c["dip39"], c["sound"] = r, True
            if c["level"] == "dip70":
                card_send(c, data, reason=f"📉 откат {r['pct']}% — дно держится {r['hold_h']:g} ч")
                n += 1
        if r.get("wave2") and not st.get("wave2_card") and r.get("pct", 0) <= DIP_TOO_DEEP:
            st["wave2_card"] = time.time()
            txt = (f"🔔 второй виток начался? объём за час ×{r['vol_x'] or 0:g} к прошлым 6 ч · упоминаний за час {r['m1']} "
                   f"(было {r['m6']:g}/ч)")
            trig = f"объём ×{r['vol_x'] or 0:g}" if (r.get("vol_x") or 0) >= WAVE2_X else f"упоминания ×{(r['m1'] / r['m6']) if r.get('m6') else r['m1']:.1f}"
            wave2_record(data, a, inf, r, trig)          # задание 41: каждый второй виток — строка в экспорте
            c = carded(data, a)
            news_open(data, c or {"address": a, "symbol": inf.get("symbol"), "name": inf.get("name")}, inf, "второй виток")
            if not (c and c.get("card_mid")) and market_slot(data):
                c = evaluate(data, a, inf, "🔔 второй виток", kind="wave2", key=a + "#w2", quiet=True)
                c["dip39"], c["wave2_txt"], c["sound"] = r, txt, True
                if c["level"] == "wave2":
                    card_send(c, data, reason=txt)
                c = None
            if c and c.get("card_mid"):
                c["wave2_txt"] = txt
                tg("sendMessage", {"chat_id": CHAT_ID, "text": txt + f" · сейчас {_k(r['mc'])}", "disable_notification": False,
                                   "reply_parameters": {"message_id": c["card_mid"]}, "reply_markup": reply_kb(a)})
                card_edit(c, data, force=True)
    return n


def dip39_export(c: dict, data: dict) -> list:
    st = (data.get("dips") or {}).get(c["address"]) or {}
    d = c.get("dip39") or st.get("d39") or {}
    if not d:
        return [""] * 7
    bottom = float(d.get("bottom") or 0)
    mx = float(st.get("max") or 0) if st.get("d39_card") else 0
    return [d.get("dip_hours", ""), d.get("vol_ratio", ""), d.get("hd6", ""), "да" if d.get("lower_highs") else "нет",
            "да" if st.get("wave2_card") else "нет", d.get("why", ""), round(mx / bottom, 2) if mx and bottom else ""]


# ===================== ЗАДАНИЕ 38: ПРОСТОЙ РЕЖИМ РЫНКА — «🚀 ПОШЁЛ РОСТ» + ЧЕСТНЫЙ СЧЁТ ДО $1M =====================
# (+ задание 37: признаки скорости, «🧱 коридор после пика»; задание 36: «🧭 нарратив», рейтинг чатов, проба поиска)
SIMPLE_MARKET = os.getenv("SIMPLE_MARKET", "1") == "1"   # 1 — карточки рынка только «🚀 пошёл рост»; рейтинг — в экспорт
HOLDERS_PER_MIN = env_f("HOLDERS_PER_MIN", 15)           # А: держатели растут ≥ 15/мин (в среднем за 10 мин)
FAST_150K_MIN = env_f("FAST_150K_MIN", 30)               # Б: $50K → $150K быстрее 30 мин
BUYERS_10M = env_f("BUYERS_10M", 100)                    # В: ≥ 100 уникальных покупателей за 10 мин…
BUY_SELL_MIN, BUY_SELL_MAX = env_f("BUY_SELL_MIN", 1.2), env_f("BUY_SELL_MAX", 5)   # …и покупателей больше в 1.2–5 раз
M38_START = env_f("M38_START", 50_000)
M38_TRACK_H = env_f("M38_TRACK_H", 48)
M38_DEAD_MC, M38_DEAD_MIN = env_f("M38_DEAD_MC", 15_000), env_f("M38_DEAD_MIN", 30)
M38_WARN_HOUR = int(env_f("M38_WARN_HOUR", 15))
M38_HOLD_N = int(env_f("M38_HOLD_N", 30))                # держателей опрашиваем у стольких свежих монет за круг
CORRIDOR_PEAK, CORRIDOR_H, CORRIDOR_LOW = env_f("CORRIDOR_PEAK", 1_000_000), env_f("CORRIDOR_H", 6), env_f("CORRIDOR_LOW", 0.40)
M38_FILE = "рынок_слежение.csv"


def _hist_rate(x: dict, minutes: float) -> float | None:
    """Прирост держателей в минуту за последние ~N минут (по замерам слежения)."""
    hs = x.get("hist") or []
    if len(hs) < 2:
        return None
    t1, h1 = hs[-1]
    old = [p for p in hs if t1 - p[0] >= minutes * 60 * 0.75]
    if not old:
        return None
    t0, h0 = old[-1] if t1 - old[-1][0] <= minutes * 60 * 1.6 else (None, None)
    if t0 is None:
        return None
    return round((h1 - h0) / ((t1 - t0) / 60), 1)


def m38_round(data: dict, infos: dict) -> int:
    """Каждый круг рынка: все монеты от $50K — на слежение; «🚀 пошёл рост» по условиям А/Б/В; ответы $300K / $1M /
    $3M / −70%; «🧱 коридор после пика»; честный счёт для экспорта."""
    now = time.time()
    m = data.setdefault("m38", {})
    for k in [k for k, r in m.items() if now - r["t50"] > 8 * 86400]:
        m.pop(k, None)                                   # счёт храним 8 дней
    act = []
    for a, x in data["universe"].items():
        inf = infos.get(a)
        if not inf or not inf.get("mcap"):
            continue
        mc = float(inf["mcap"])
        r = m.get(a)
        if r is None:
            nsrc = news_match(data, a, inf) if mc >= NEWS_START else ""
            if mc < M38_START and not nsrc:
                continue
            seen_above = now - float(x.get("first") or now) < 180      # уже была выше $50K, когда мы её нашли
            launch = now - float(inf["age_h"]) * 3600 if inf.get("age_h") is not None else None
            t50 = now
            if seen_above and launch and now - launch < 900:  # пул после миграции стартует выше $50K — отсчёт от пула
                seen_above, t50 = False, launch
            r = m[a] = {"sym": inf.get("symbol"), "t50": t50, "mc50": mc, "above": seen_above, "launch": launch,
                        "peak": mc, "peak_ts": now, "h50": x.get("hl"), "src": x.get("src"), "quote": inf.get("quote"),
                        "first_mc": x.get("first_seen_mc") or x.get("mc_first"), "first_ts": x.get("first_seen_ts") or x.get("first"),
                        "news": nsrc}
        if r.get("done"):
            continue
        r["mc"], r["sym"] = mc, r.get("sym") or inf.get("symbol")
        if mc > float(r["peak"]):
            r["peak"], r["peak_ts"], r["low_pk"] = mc, now, mc
        r["low_pk"] = min(float(r.get("low_pk") or mc), mc)
        for lvl, k in ((150_000, "t150"), (300_000, "t300"), (1_000_000, "t1m"), (3_000_000, "t3m")):
            if mc >= lvl and not r.get(k):
                r[k] = now
        if not r.get("ds_paid") and any(f in ("dex:профиль", "dex:буст", "dex:топ-бустов") for f in x.get("feeds") or []):
            r["ds_paid"] = now
        if now - r["t50"] <= 1800 and x.get("hl"):
            r["h30"] = x.get("hl")                        # держатели через ~30 мин после $50K (последний замер в окне)
        if mc < M38_DEAD_MC:
            r["low_since"] = r.get("low_since") or now
            if now - r["low_since"] >= M38_DEAD_MIN * 60 and not r.get("died"):
                r["died"] = now
        else:
            r.pop("low_since", None)
        if r.get("died") or now - r["t50"] > M38_TRACK_H * 3600:
            r["done"] = True
            continue
        act.append((a, x, inf, r))
    # держатели — почаще у свежих (первые 2 ч после $50K)
    fresh = sorted([z for z in act if now - z[3]["t50"] < 7200 and not z[3].get("card")], key=lambda z: -z[3]["t50"])
    for a, x, inf, r in fresh[:M38_HOLD_N]:
        hs = x.get("hist") or []
        if not hs or now - hs[-1][0] >= 100:
            hq_put(a, "hl")
    trd = traders_24h([z[2].get("pair") for z in fresh if z[2].get("pair")], max_age=90) if fresh else {}
    n = 0
    for a, x, inf, r in act:
        if a in (data["meta"].get("m38_scam") or {}):
            continue
        t = trd.get(inf.get("pair"))
        tx = (t[3] if t and len(t) > 3 else {}) or {}
        m15 = tx.get("m15") or {}
        b15, s15 = int(m15.get("buyers") or 0), int(m15.get("sellers") or 0)
        hpm = _hh_rate(r.get("hh") or [], 10)
        if hpm is None:
            hpm = _hist_rate(x, 10)
        v = {"hpm": hpm, "b15": b15 if m15 else None, "s15": s15 if m15 else None,
             "m50_150": round((r["t150"] - r["t50"]) / 60) if r.get("t150") and not r.get("above") else None}
        if b15 and not r.get("b15_first"):
            r["b15_first"] = b15
        r["v"] = {k: val for k, val in v.items() if val is not None} or r.get("v", {})
        for k in ("hpm", "b15"):
            if v.get(k) is not None:
                r[f"max_{k}"] = max(float(r.get(f"max_{k}") or 0), float(v[k]))
        if r.get("card"):
            m38_replies(data, a, r, float(inf["mcap"]))
            continue
        mcn = float(sane_mc(inf) or inf["mcap"])
        if mcn > ROST_CAP_MAX or (inf.get("age_h") is not None and float(inf["age_h"]) > ROST_AGE_MAX_H) or inf.get("bidi"):
            continue                                     # задание 40: большие / старые / с подменой названия — не «рост»
        hl = float(x.get("hl") or 0)
        trig = []
        if hpm is not None and hpm >= HOLDERS_PER_MIN and (not hl or hpm * 10 >= HOLDERS_PCT_10M / 100 * hl):
            trig.append(("А", f"держатели +{hpm:.0f}/мин за 10 мин"))
        if v["m50_150"] is not None and v["m50_150"] <= FAST_150K_MIN:
            mb = fast_150k_minutes(inf)                  # задание 41, п. 7: время — по свечам, а не от первого взгляда
            r["m50_150_c"] = mb
            if mb is not None and 2 <= mb <= FAST_150K_MIN:
                trig.append(("Б", f"{_k(M38_START)} → $150K за {mb} мин"))
        b10 = b15 * 10 / 15 if m15 else 0                  # GeckoTerminal отдаёт окно 15 мин — приводим к 10
        if m15 and b10 >= BUYERS_10M and s15 and BUY_SELL_MIN <= b15 / s15 <= BUY_SELL_MAX:
            trig.append(("В", f"~{b10:.0f} покупателей за 10 мин, покупателей больше в {b15 / s15:.1f} раза"))
        if not any(z[0] in ("А", "В") for z in trig):
            if trig:
                r["b_only"] = True                       # задание 43: одно Б («быстро до $150K») — без карточки
            continue
        r["card"], r["trigger"], r["mc_card"], r["trig_txt"] = now, "".join(z[0] for z in trig), float(inf["mcap"]), \
            " · ".join(z[1] for z in trig)
        c = evaluate(data, a, inf, "🚀 пошёл рост", x.get("posts"), kind="rise", key=a if a not in data["coins"] else a + "#rise",
                     quiet=True)
        c["rise"], c["sound"], c["news"] = r["trig_txt"], True, r.get("news") or ""
        if r.get("news"):
            nh = [t_ for t_ in data["meta"].get("news_hour") or [] if now - t_ < 3600]
            if len(nh) >= NEWS_MAX_HOUR:
                r["card_block"] = f"лимит волны новости {NEWS_MAX_HOUR} в час"
                continue
            data["meta"]["news_hour"] = nh + [now]
        if c["level"] != "rise":
            r["card_block"] = c.get("block")
            log(f"🚀 {inf.get('symbol')}: пошёл рост ({r['trig_txt']}), но карточки нет — {c.get('block')}")
            continue
        card_send(c, data, reason="🚀 пошёл рост: " + r["trig_txt"] + (f" · 📰 волна новости: ${r['news']}" if r.get("news") else ""))
        r["key"] = c.get("key")
        news_open(data, c, inf, "пошёл рост")
        n += 1
        hour = [t_ for t_ in data["meta"].get("m38_hour") or [] if now - t_ < 3600] + [now]
        data["meta"]["m38_hour"] = hour
        if len(hour) > M38_WARN_HOUR and now - float(data["meta"].get("m38_warn") or 0) > 3600:
            data["meta"]["m38_warn"] = now
            send(f"⚠️ много карточек «🚀»: {len(hour)} за час — поднять пороги? (HOLDERS_PER_MIN, FAST_150K_MIN, BUYERS_10M)")
    # коридор после пика (задание 37, п. 4)
    for a, x, inf, r in act:
        pk = float(r.get("peak") or 0)
        if pk < CORRIDOR_PEAK or r.get("corr_card") or now - float(r["peak_ts"]) < CORRIDOR_H * 3600:
            continue
        if float(r.get("low_pk") or 0) >= CORRIDOR_LOW * pk and (h_hour_of(data, a) or 0) > 0:
            r["corr_card"] = now
            c = evaluate(data, a, inf, "🧱 коридор после пика", x.get("posts"), kind="corridor", key=a + "#cor", quiet=True)
            c["corridor"] = f"🧱 коридор после пика {_k(pk)}: {_k(r['low_pk'])}–{_k(pk)} уже {(now - r['peak_ts']) / 3600:.0f} ч, держатели растут"
            if c["level"] == "corridor":
                card_send(c, data, reason=c["corridor"])
    return n


NP_DEXES = {"pumpswap", "raydium-cpmm", "raydium-launchlab", "meteora-dbc", "meteora-damm-v2"}
NP_MIN_MC = env_f("NP_MIN_MC", 20_000)                 # новые пулы — от $20K (кривые по $5K не берём, чтобы не копить тысячи)
NP_PAGES = int(env_f("NP_PAGES", 3))
NP_DEAD_H, NP_DEAD_MC, NP_DEAD_BUYERS = env_f("NP_DEAD_H", 2), env_f("NP_DEAD_MC", 20_000), env_f("NP_DEAD_BUYERS", 30)


def new_pools_round(data: dict) -> int:
    """Задание 41, п. 8: раз в минуту — новые пулы GeckoTerminal (миграции на PumpSwap, Raydium, Meteora) сразу
    на слежение с капой и временем первого взгляда. Через 2 ч кап < $20K и < 30 покупателей за час — снять."""
    now = time.time()
    new = 0
    for pg in range(1, NP_PAGES + 1):
        j = http_get(f"https://api.geckoterminal.com/api/v2/networks/solana/new_pools?page={pg}&include=dex")
        for it in ((j or {}).get("data") or []) if isinstance(j, dict) else []:
            rel = it.get("relationships") or {}
            dex = ((rel.get("dex") or {}).get("data") or {}).get("id")
            t = ((rel.get("base_token") or {}).get("data") or {}).get("id", "")
            at = it.get("attributes") or {}
            mc = float(at.get("market_cap_usd") or at.get("fdv_usd") or 0)
            if dex not in NP_DEXES or not t.startswith("solana_") or mc < NP_MIN_MC:
                continue
            a = t[7:]
            if universe_add(data, a, "gt:новый пул", now):
                x = data["universe"][a]
                x.update(first_seen_mc=round(mc), first_seen_ts=now, migr_ts=_iso(at.get("pool_created_at") or ""), np_dex=dex)
                new += 1
    # мёртвые новые пулы — снять со слежения
    old = [(a, x) for a, x in data["universe"].items() if x.get("migr_ts") and now - float(x["migr_ts"]) > NP_DEAD_H * 3600
           and not x.get("dead") and float(x.get("mc_last") or 0) < NP_DEAD_MC and not x.get("posts")]
    if old:
        pairs = {a: x.get("pair") for a, x in old if x.get("pair")}
        trd = traders_24h(list(pairs.values()), max_age=900) if pairs else {}
        for a, x in old:
            t = trd.get(pairs.get(a))
            b1 = int((((t[3] if t and len(t) > 3 else {}) or {}).get("h1") or {}).get("buyers") or 0)
            if b1 < NP_DEAD_BUYERS:
                x["dead"] = True
    if new:
        FEED_CNT["новый пул"] = FEED_CNT.get("новый пул", 0) + new
    return new


_C1M: dict = {}


def fast_150k_minutes(inf: dict) -> int | None:
    """Задание 41, п. 7: минуты от $50K до $150K по 1-мин свечам GeckoTerminal. None — истории нет или монета
    в свечах ни разу не была ниже $150K (тогда условие Б не засчитываем)."""
    pair = inf.get("pair")
    if not pair or not inf.get("price") or not inf.get("mcap"):
        return None
    c = _C1M.get(pair)
    if not c or time.time() - c[0] > 300:
        j = http_get(f"https://api.geckoterminal.com/api/v2/networks/solana/pools/{pair}/ohlcv/minute?aggregate=1&limit=1000"
                     f"&currency=usd") or {}
        c = _C1M[pair] = (time.time(), sorted(((j.get("data") or {}).get("attributes") or {}).get("ohlcv_list") or []))
        if len(_C1M) > 300:
            _C1M.clear()
    cs = c[1]
    sup = float(inf["mcap"]) / float(inf["price"])
    if not cs or cs[0][3] * sup >= 150_000:
        return None                                      # монету ни разу не видели ниже $150K
    if inf.get("age_h") is None or float(inf["age_h"]) * 60 > len(cs) + 5:
        return None                                      # в свечах нет запуска пула — это не первый разгон, Б не считаем
    t50 = next((x[0] for x in cs if x[2] * sup >= 50_000), None)
    t150 = next((x[0] for x in cs if t50 is not None and x[0] >= t50 and x[2] * sup >= 150_000), None)
    if t50 is None or t150 is None:
        return None
    return round((t150 - t50) / 60)


def botvol_line(coin: dict) -> str:
    """Покупок и продаж за час почти поровну (< 5%) и средняя сделка < $60 — похоже на ботов, гоняющих объём."""
    b, s_ = int(coin.get("buys_h1_at") or 0), int(coin.get("sells_h1_at") or 0)
    if b + s_ < 100:
        return ""
    avg = float(coin.get("vol_h1_at") or 0) / (b + s_)
    if abs(b - s_) / max(b, s_) < 0.05 and avg < 60:
        return f"похоже на ботов, гоняющих объём: {b} покупок / {s_} продаж за час, средняя сделка ${avg:.0f}"
    return ""


M38_HOLD_EVERY = env_f("M38_HOLD_EVERY", 45)


def gt_holders(a: str) -> int | None:
    """Запасной источник числа держателей — GeckoTerminal (если узел Solana не ответил)."""
    j = http_get(f"https://api.geckoterminal.com/api/v2/networks/solana/tokens/{a}/info") or {}
    h = ((((j.get("data") or {}).get("attributes") or {}).get("holders")) or {}) if isinstance(j, dict) else {}
    v = h.get("count") if isinstance(h, dict) else None
    return int(v) if isinstance(v, (int, float)) else None


def m38_holders_loop(data: dict) -> None:
    """Задание 43, п. 3: свои частые замеры держателей у свежих монет (первые 2 ч после $50K) — отдельно от общей
    очереди, где 170+ монет и замер приходил раз в много минут (отсюда «+?/мин» и 0.0)."""
    while SIMPLE_MARKET:
        try:
            now = time.time()
            m = data.get("m38") or {}
            fresh = sorted([(a, r) for a, r in list(m.items()) if not r.get("done") and now - r["t50"] < 7200
                            and (not r.get("card") or now - r["t50"] < 2400)], key=lambda z: -z[1]["t50"])[:M38_HOLD_N]
            for a, r in fresh:
                h = holders_rpc(a)
                if h is None:
                    h = gt_holders(a)
                if h:
                    hh = r.setdefault("hh", [])
                    if not hh or h >= 0.2 * hh[-1][1]:       # сбой ответа (1702 → 26) не пишем
                        hh.append([round(time.time()), h])
                        del hh[:-60]
        except Exception as e:
            log(f"держатели свежих монет: {type(e).__name__} {e}")
        time.sleep(M38_HOLD_EVERY)


def _hh_rate(hh: list, minutes: float) -> float | None:
    """Прирост держателей в минуту за последние ~N минут по своим замерам."""
    if not hh or len(hh) < 2:
        return None
    t1, h1 = hh[-1]
    old = [p for p in hh if t1 - p[0] >= minutes * 60 * 0.7]
    if not old:
        return None
    t0, h0 = old[-1]
    if t1 - t0 > minutes * 60 * 1.8:
        return None
    return round((h1 - h0) / ((t1 - t0) / 60), 1)


def m38_replies(data: dict, a: str, r: dict, mc: float) -> None:
    """Ответы на карточку «🚀»: 📈 $300K / $1M / $3M и 💀 −70% от пика (кратко, со временем от карточки)."""
    c = data["coins"].get(r.get("key") or "") or carded(data, a)
    if not c or not c.get("card_mid"):
        return
    sent = r.setdefault("replied", [])
    mins = (time.time() - float(r["card"])) / 60
    for lvl, word in ((300_000, "$300K"), (1_000_000, "$1M"), (3_000_000, "$3M")):
        if mc >= lvl and word not in sent and float(r.get("mc_card") or 0) < lvl:
            sent.append(word)
            tg("sendMessage", {"chat_id": CHAT_ID, "text": f"📈 {word} — через {mins:.0f} мин от карточки",
                               "reply_parameters": {"message_id": c["card_mid"]}, "disable_notification": True,
                               "reply_markup": reply_kb(a)})
    if mc <= 0.3 * float(r["peak"]) and "-70" not in sent:
        sent.append("-70")
        tg("sendMessage", {"chat_id": CHAT_ID, "text": f"💀 −70% от пика {_k(r['peak'])} — сейчас {_k(mc)}",
                           "reply_parameters": {"message_id": c["card_mid"]}, "disable_notification": True,
                           "reply_markup": reply_kb(a)})


def m38_why(r: dict) -> str:
    v = r.get("v") or {}
    return (f"держатели макс. +{r.get('max_hpm', '?')}/мин (нужно {HOLDERS_PER_MIN:g}); "
            + (f"$50K→$150K за {v['m50_150']} мин" if v.get("m50_150") is not None else
               ("$150K не дошла" if not r.get("t150") else "пробой $50K не видели (нашли выше)"))
            + f" (нужно ≤ {FAST_150K_MIN:g}); покупателей за 15 мин макс. {r.get('max_b15', '?')}"
            + (f"; блок: {r['card_block']}" if r.get("card_block") else ""))


def m38_daily(data: dict) -> str:
    """«📊 Рынок за сутки»: на слежении, карточки и сколько дошли; главное — дошли до $1M БЕЗ карточки и почему."""
    now = time.time()
    rs = [r for r in (data.get("m38") or {}).values() if now - r["t50"] <= 86400]
    cards = [r for r in rs if r.get("card") and not r.get("card_block")]
    pc = lambda k: f"{sum(1 for r in cards if r.get(k)) * 100 // max(1, len(cards))}%"   # noqa: E731
    miss = [r for r in rs if r.get("t1m") and not (r.get("card") and not r.get("card_block"))]
    nw = "монета" if len(rs) % 10 == 1 and len(rs) % 100 != 11 else ("монеты" if 2 <= len(rs) % 10 <= 4 and not 12 <= len(rs) % 100 <= 14 else "монет")
    out = [f"📊 <b>Рынок за сутки</b>: на слежении {len(rs)} {nw} (дошли до {_k(M38_START)})",
           f"Карточек «🚀»: {len(cards)} — дошли до $300K {pc('t300')}, $1M {pc('t1m')}, $3M {pc('t3m')}; "
           f"умерли {sum(1 for r in cards if r.get('died'))}",
           f"Без карточки дошли до $1M: {len(miss)}",
           f"В парах не с SOL (USDC, NVDAx и др.): {sum(1 for r in rs if r.get('quote') and r['quote'].upper() not in ('SOL', 'WSOL'))}"]
    fm = [float(r["first_mc"]) for r in cards if r.get("first_mc")]
    if fm:
        fm.sort()
        out.append(f"Первый взгляд у карточек «🚀»: медиана {_k(fm[len(fm) // 2])} · с нового пула "
                   f"{sum(1 for r in cards if r.get('src') == 'gt:новый пул')} из {len(cards)}")
    if (pl := pm_day_line(data)):
        out.append(pl)
    nw = [r for r in cards if r.get("news")]
    if nw:
        out.append(f"📰 Карточки волны новости: {len(nw)} — дошли до $300K {sum(1 for r in nw if r.get('t300'))}, "
                   f"умерли {sum(1 for r in nw if r.get('died'))}, лучшая ×"
                   f"{max(float(r['peak']) / float(r.get('mc_card') or r['peak']) for r in nw):.1f} от карточки")
    for r in miss[:15]:
        out.append(f"• ${html.escape(str(r.get('sym')))} (пик {_k(r['peak'])}): " + html.escape(m38_why(r)))
    return "\n".join(out)


def m38_csv(data: dict) -> str:
    """Честный счёт по всем монетам на слежении (и с карточкой, и без) + признаки скорости (задание 37)."""
    with open(M38_FILE, "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["адрес", "тикер", "время_50K", "источник", "card_sent", "trigger", "mc_at_card", "peak_mc", "reached_300k",
                    "reached_1m", "reached_3m", "min_to_1m", "died", "min_to_death", "min_launch_to_50k", "min_50k_to_150k",
                    "holders_per_min_30", "buyers_per_min_15", "ds_paid_time", "stream", "почему_нет_карточки", "news_source",
                    "quote", "source", "first_seen_mcap", "first_seen_time"])
        for a, r in sorted((data.get("m38") or {}).items(), key=lambda kv: kv[1]["t50"]):
            card = bool(r.get("card")) and not r.get("card_block")
            mn = lambda k: round((r[k] - r["t50"]) / 60) if r.get(k) else ""   # noqa: E731
            hh = r.get("hh") or []
            p30 = next((p for p in hh if p[0] >= r["t50"] + 25 * 60), None)
            h30 = round((p30[1] - hh[0][1]) / ((p30[0] - hh[0][0]) / 60), 1) if hh and p30 and p30[0] > hh[0][0] else \
                ((float(r["h30"]) - float(r["h50"])) / 30 if r.get("h30") and r.get("h50") and r["h30"] != r["h50"] else "")
            w.writerow([a, r.get("sym"), datetime.fromtimestamp(r["t50"]).strftime("%d.%m %H:%M"), r.get("src"),
                        "да" if card else "нет", r.get("trigger", ""), round(float(r.get("mc_card") or 0)) or "",
                        round(float(r["peak"])), "да" if r.get("t300") else "нет", "да" if r.get("t1m") else "нет",
                        "да" if r.get("t3m") else "нет", mn("t1m"), "да" if r.get("died") else "нет", mn("died"),
                        round((r["t50"] - r["launch"]) / 60) if r.get("launch") and not r.get("above") else "",
                        mn("t150") if not r.get("above") else "", round(h30, 1) if h30 != "" else "",
                        round(float(r["b15_first"]) / 15, 1) if r.get("b15_first") else "",
                        round((r["ds_paid"] - r["t50"]) / 60) if r.get("ds_paid") else "", "нет данных",
                        "" if card else m38_why(r), r.get("news") or "", r.get("quote") or "",
                        "новый пул" if r.get("src") == "gt:новый пул" else (r.get("src") or ""),
                        round(float(r["first_mc"])) if r.get("first_mc") else "",
                        datetime.fromtimestamp(r["first_ts"]).strftime("%d.%m %H:%M") if r.get("first_ts") else ""])
    return M38_FILE


# ----- задание 36, п. 2: «сила нарратива» — измеряемые признаки -----
def attention(data: dict, a: str, minutes: float) -> int:
    now = time.time()
    return len({m["chat"] for m in (data.get("mentions") or {}).get(a) or [] if now - float(m.get("ts") or 0) <= minutes * 60})


def grown_themes(data: dict, days: int = 7) -> list[str]:
    """Названия выросших (×3+ или до $1M) монет за неделю — для меты и для ИИ."""
    now = time.time()
    names = [str(c.get("name") or c.get("symbol")) for c in data["coins"].values()
             if float(c.get("max") or 1) >= 3 and now - float(c.get("ts") or 0) <= days * 86400 and not c.get("fake_x")]
    names += [str(r.get("sym")) for r in (data.get("m38") or {}).values() if r.get("t1m") and now - r["t50"] <= days * 86400]
    return list(dict.fromkeys(names))[:20]


def narrative_info(data: dict, coin: dict) -> dict:
    a = coin["address"]
    a15, a60 = attention(data, a, 15), attention(data, a, 60)
    prev = len({m["chat"] for m in (data.get("mentions") or {}).get(a) or []
                if 3600 < time.time() - float(m.get("ts") or 0) <= 7200})
    wi = coin.get("wave") or {}
    orig = "клон" if (coin.get("clone_of") or (wi and not wi.get("is_leader"))) else "оригинал"
    tr = coin.get("trend") or coin_trend(coin, data) or {}
    soc = coin.get("soc") or {}
    xk = soc.get("x") or {}
    xs = ""
    if soc.get("famous_kind") == "narr":
        xs = f"твит @{soc['famous']}"
    elif xk.get("ts") and time.time() - xk["ts"] < 48 * 3600:
        xs = "свежий " + ("твит" if xk["type"] == "tweet" else "X-сообщество")
    cl = caller_of(data, coin)
    gt = [g.lower() for g in grown_themes(data)]
    tw = (coin.get("ai") or {}).get("тема") or ""
    return {"att15": a15, "att60": a60, "att_up": a60 > prev, "orig": orig, "meta": tr.get("name") or "",
            "meta_grown": bool(tw and any(str(tw).lower() in g or g in str(tw).lower() for g in gt)),
            "stream": None, "x": xs, "caller": (cl or {}).get("author", "")}


def narrative_line(data: dict, coin: dict) -> str:
    n = narrative_info(data, coin)
    coin["narr_info"] = n
    parts = [f"внимание {n['att60']} чатов/ч" + (" ↑" if n["att_up"] and n["att60"] else ""), n["orig"]]
    if n["meta"]:
        parts.append(f"мета «{n['meta']}»")
    if n["meta_grown"]:
        parts.append("тема выросших за неделю")
    if n["x"]:
        parts.append(n["x"])
    if n["caller"]:
        parts.append(f"колер @{n['caller']}")
    return "🧭 нарратив: " + " · ".join(parts)


# ----- задание 36, п. 0: рейтинг чатов, где я уже состою -----
def chats_rating(data: dict, days: int = 7) -> str:
    """По каждому чату: сколько монет кинул, сколько потом ×2+ (от капы в момент сообщения), сколько −90%, средний кап."""
    now = time.time()
    st: dict = {}
    dips = data.get("dips") or {}
    for a, ms in (data.get("mentions") or {}).items():
        pk = dips.get(a) or {}
        x = data["universe"].get(a) or {}
        cur = float(x.get("mc_last") or (pk.get("now") or 0))
        for m in ms:
            if now - float(m.get("ts") or 0) > days * 86400 or not m.get("mc"):
                continue
            ch, mc0 = m["chat"], float(m["mc"])
            s_ = st.setdefault(ch, {"coins": {}, "caps": []})
            if a in s_["coins"]:
                continue
            peak_after = float(pk.get("pk") or 0) if float(pk.get("pk_ts") or 0) >= float(m["ts"]) else 0
            s_["coins"][a] = (peak_after >= 2 * mc0, bool(cur) and cur <= 0.1 * mc0)
            s_["caps"].append(mc0)
    rows = []
    for ch, s_ in st.items():
        n = len(s_["coins"])
        x2 = sum(1 for v in s_["coins"].values() if v[0])
        dead = sum(1 for v in s_["coins"].values() if v[1])
        rows.append((x2 / n if n else 0, ch, n, x2, dead, sum(s_["caps"]) / len(s_["caps"]) if s_["caps"] else 0))
    if not rows:
        return "📊 Рейтинг чатов: за неделю нет сообщений с монетами и капой"
    out = [f"📊 <b>Рейтинг чатов</b> за {days} дн. (×2+ — от капы в момент сообщения)"]
    for sh, ch, n, x2, dead, cap in sorted(rows, key=lambda r: (-r[0], -r[2]))[:30]:
        out.append(f"{'⚠️ ' if n >= 5 and sh < 0.10 else ''}{html.escape(ch)}: монет {n} · ×2+ {x2} ({sh * 100:.0f}%) · −90% {dead} "
                   f"· средний кап {_k(cap)}")
    if any(n >= 5 and sh < 0.10 for sh, _, n, *_ in rows):
        out.append("⚠️ — ×2+ меньше 10%: можно убрать из папки (решаешь ты)")
    return "\n".join(out)


# ----- задание 36, п. 1: проба глобального поиска Telegram (только проверка) -----
TG_CLIENT: dict = {}
PROBE_COINS = [("RIEMANN", "dkpuQdjegjU8zcwYrBzYrLW11wvtjwonBsQhjLApump"), ("NOHR", "Jd3NCawdFiDNWpLiTtsMqoeoBMjC1ZQMrMScRVzpump"),
               ("PushCoin", "3N6Mp8YQuVDfEtyuyJS72s4MRrgQuKY34gvYZD5Kpump"),
               ("Singularity", "7R4MP6VX7n3RMNhL9zsk5Zu5ibZvwq8npUYnRq7epump")]
PROBE_FILE = "поиск_каналов.txt"


def mc_at_time(a: str, ts: float, cache: dict) -> float | None:
    """Капа монеты в момент ts — по 15-мин свечам GeckoTerminal самой ликвидной пары."""
    if a not in cache:
        inf = dex_batch([a]).get(a) or {}
        sup = float(inf["mcap"]) / float(inf["price"]) if inf.get("price") and inf.get("mcap") else 0
        cs = []
        if inf.get("pair"):
            j = http_get(f"https://api.geckoterminal.com/api/v2/networks/solana/pools/{inf['pair']}/ohlcv/minute"
                         f"?aggregate=15&limit=1000&currency=usd") or {}
            cs = sorted(((j.get("data") or {}).get("attributes") or {}).get("ohlcv_list") or [])
        cache[a] = (cs, sup)
    cs, sup = cache[a]
    best = [c for c in cs if c[0] <= ts]
    return round(best[-1][4] * sup) if best and sup else None


async def search_probe() -> str:
    """Глобальный поиск по адресам 4 монет: сырые результаты (канал, время, кап, текст) → поиск_каналов.txt."""
    from telethon.tl.functions.messages import SearchGlobalRequest
    from telethon.tl.types import InputMessagesFilterEmpty, InputPeerEmpty
    from telethon import errors
    client = TG_CLIENT.get("c")
    if not client:
        return "Telegram не подключён"
    lines, summary, cache = [], [], {}
    for sym, a in PROBE_COINS:
        try:
            res = await client(SearchGlobalRequest(q=a, filter=InputMessagesFilterEmpty(), min_date=None, max_date=None,
                                                   offset_rate=0, offset_peer=InputPeerEmpty(), offset_id=0, limit=100))
        except errors.FloodWaitError as e:
            await asyncio.sleep(e.seconds + 1)
            continue
        except Exception as e:
            lines.append(f"{sym}: ошибка поиска {type(e).__name__} {e}")
            continue
        chats = {c.id: (getattr(c, "title", None) or getattr(c, "username", None) or str(c.id),
                        getattr(c, "username", None)) for c in getattr(res, "chats", [])}
        msgs = sorted(getattr(res, "messages", []), key=lambda m: m.date)
        pk = max([c[2] for c in (cache.get(a) or ([], 0))[0]] or [0])
        lines.append(f"===== {sym} {a}: найдено сообщений {len(msgs)}")
        early = 0
        for msg in msgs:
            cid = getattr(getattr(msg, "peer_id", None), "channel_id", None) or getattr(getattr(msg, "peer_id", None), "chat_id", None)
            title, un = chats.get(cid, ("?", None))
            mc = await asyncio.to_thread(mc_at_time, a, msg.date.timestamp(), cache)
            cs, sup = cache.get(a) or ([], 0)
            pk = max([c[2] for c in cs] or [0]) * sup
            is_early = mc and pk and mc <= pk / 3
            early += bool(is_early)
            lines.append(f"{msg.date.strftime('%d.%m %H:%M')} · {title}" + (f" (@{un})" if un else "") + f" · кап {_k(mc)}"
                         + (" · РАННИЙ" if is_early else "") + f" · {str(msg.message or '')[:100].replace(chr(10), ' ')}")
        summary.append(f"{sym}: сообщений {len(msgs)}, ранних (кап ≤ 1/3 пика) {early}")
        await asyncio.sleep(10)                          # не больше 1 запроса в 10 секунд
    with open(PROBE_FILE, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    return "🔎 Проба глобального поиска Telegram:\n" + "\n".join(summary) + f"\nСырые результаты — {os.path.abspath(PROBE_FILE)}"


def run_probe() -> None:
    loop = TG_CLIENT.get("loop")
    if not loop:
        send("🔎 Telegram ещё не подключён — попробуй через минуту")
        return
    fut = asyncio.run_coroutine_threadsafe(search_probe(), loop)
    try:
        send(html.escape(fut.result(timeout=900)))
    except Exception as e:
        send(f"🔎 Поиск не удался: {html.escape(type(e).__name__)}")


# ===================== ЗАДАНИЯ 29–32: ИСТОЧНИКИ КАРТОЧЕК, ТИХАЯ ЗАПИСЬ, ПОДДЕЛЬНЫЕ CA, КОЛЕРЫ, ОТКАТ 70%, КОШЕЛЬКИ =====================
# ----- тихая запись (задание 31, п. 2): без карточки, но слежение как у карточки -----
SILENT_TYPES = {"чаты": "💬 чаты папки", "колеры": "🐦 колеры X", "волна": "👯 волна клонов", "свои_сошлись": "🧠 свои сошлись",
                "KOL_сошлись": "🧠 KOL сошлись", "тест_кошельки": "🧪 тестовые кошельки", "группа_догон": "📣 группа (догон)",
                "дно": "🪃 дно удержано"}
SILENT_ON = {k: os.getenv(f"SILENT_{k.upper()}", "1") == "1" for k in SILENT_TYPES}
SILENT_TRACK_H = env_f("SILENT_TRACK_H", 72)


def silent_add(data: dict, typ: str, a: str, inf: dict | None = None, src: str = "", **extra) -> None:
    """Тихая запись монеты (один раз на тип и монету). Цена на момент записи — точка отсчёта для hit_40 и ×."""
    if not SILENT_ON.get(typ, True) or not a or a in SKIP_MINTS:
        return
    st = data.setdefault("silent", {})
    k = f"{typ}|{a}"
    if k in st:
        return
    inf = inf or {}
    st[k] = {"type": typ, "a": a, "ts": round(time.time()), "src": src, "sym": inf.get("symbol"), "px": inf.get("price"),
             "pair": inf.get("pair"),
             "mc": inf.get("mcap"), "mx": 1.0, "hit": None, "hit_min": None, "dead": False, **extra}
    if len(st) > 30000:
        for kk in sorted(st, key=lambda kk: st[kk]["ts"])[:5000]:
            st.pop(kk, None)


def silent_track(data: dict) -> None:
    """Раз в 2 мин (в track_round): ×, hit_40, смерть по тихим записям. Цены нет — дозаписать первую."""
    st = data.get("silent") or {}
    now = time.time()
    act = [r for r in st.values() if now - r["ts"] < SILENT_TRACK_H * 3600 and not r.get("dead")]
    if not act:
        return
    infos = dex_batch(list({r["a"] for r in act})[:900])
    for r in act:
        inf = infos.get(r["a"])
        inf = ((inf or {}).get("pairs") or {}).get(r.get("pair")) or inf
        if not inf or not inf.get("price"):
            continue
        if not r.get("px"):
            r.update(px=inf["price"], mc=inf.get("mcap"), sym=r.get("sym") or inf.get("symbol"), pair=inf.get("pair"))
            continue
        x = float(inf["price"]) / float(r["px"])
        if x > 50 and float(r.get("mx") or 1) < 5:
            continue                                     # скачок — сбой цены
        r["now"] = round(x, 3)
        r["mx"] = round(max(float(r.get("mx") or 1), x), 3)
        if r.get("hit") is None:
            if x >= 1 + HIT_UP:
                r["hit"], r["hit_min"] = "да", round((now - r["ts"]) / 60)
            elif x <= 1 - HIT_DOWN:
                r["hit"], r["hit_min"] = "нет", round((now - r["ts"]) / 60)
        if float(inf.get("mcap") or 0) < END_MCAP or (inf.get("liq") is not None and float(inf["liq"]) < END_LIQ):
            r["dh"] = int(r.get("dh") or 0) + 1
            if r["dh"] >= DEAD_CHECKS:
                r["dead"] = True
        else:
            r["dh"] = 0


def silent_week(data: dict, days: int = 7) -> str:
    """«🤫 Тихая запись за 7 дней»: по каждому типу — сколько, hit_40, ×2, лучшие 3."""
    now = time.time()
    rs = [r for r in (data.get("silent") or {}).values() if now - r["ts"] <= days * 86400]
    groups: dict = {}
    for r in rs:
        groups.setdefault(SILENT_TYPES.get(r["type"], r["type"]), []).append(r)
    mk = [{"sym": r.get("sym"), "mx": r.get("mx"), "hit": r.get("hit")} for r in data.get("mkt_rank") or []
          if now - r["ts"] <= days * 86400 and not r.get("sent") and r.get("score") is not None]
    if mk:
        best: dict = {}
        for r in mk:
            best[r["sym"]] = r if r["sym"] not in best or float(r["mx"] or 1) > float(best[r["sym"]]["mx"] or 1) else best[r["sym"]]
        groups["📈 рынок (не в топ / лимит)"] = list(best.values())
    if not groups:
        return f"🤫 Тихая запись за {days} дн.: пусто"
    out = [f"🤫 <b>Тихая запись за {days} дн.</b> (+40% раньше −25% от цены записи)"]
    for name, g in sorted(groups.items(), key=lambda kv: -len(kv[1])):
        h = sum(1 for r in g if r.get("hit") == "да")
        x2 = sum(1 for r in g if float(r.get("mx") or 1) >= 2)
        top = sorted(g, key=lambda r: -float(r.get("mx") or 1))[:3]
        mw = "монета" if len(g) % 10 == 1 and len(g) % 100 != 11 else ("монеты" if 2 <= len(g) % 10 <= 4 and not 12 <= len(g) % 100 <= 14 else "монет")
        out.append(f"{name}: {len(g)} {mw} · hit_40 {h} ({h * 100 // max(1, len(g))}%) · ×2 {x2} · лучшие: "
                   + ", ".join(f"${html.escape(str(r.get('sym')))} ×{float(r.get('mx') or 1):.1f}" for r in top))
    return "\n".join(out)


# ----- задание 29: группы-источники карточек -----
_SILENT_CHATS: set = set()          # группы, которые сейчас догоняются впервые (24 ч) — без карточек


def group_of(coin: dict) -> str:
    for g in coin.get("posts") or {}:
        if is_main(g):
            return g
    return ""


# ----- задание 30: поддельные контракты -----
FAKE_LIQ_X = env_f("FAKE_LIQ_X", 5)
_FAKE_CACHE: dict = {}


def fake_ca(coin: dict) -> dict:
    """Другой токен с тем же тикером, ликвиднее в 5+ раз и старше → наш, похоже, подделка. {} — всё в порядке."""
    a, sym = coin["address"], str(coin.get("symbol") or "").lstrip("$")
    if not sym or len(sym) < 2:
        return {}
    c = _FAKE_CACHE.get(a)
    if c and time.time() - c[0] < 1800:
        return c[1]
    j = http_get("https://api.dexscreener.com/latest/dex/search?q=" + requests.utils.quote(sym))
    pairs = [p for p in (j or {}).get("pairs") or [] if p.get("chainId") == "solana"] if isinstance(j, dict) else []
    mine = [p for p in pairs if (p.get("baseToken") or {}).get("address") == a]
    my_liq = max([float((p.get("liquidity") or {}).get("usd") or 0) for p in mine] or [float(coin.get("liq_at") or 0)])
    my_t = min([float(p.get("pairCreatedAt") or 9e15) for p in mine] or [9e15])
    best = None
    for p in pairs:
        b = p.get("baseToken") or {}
        if b.get("address") == a or str(b.get("symbol") or "").lstrip("$").lower() != sym.lower():
            continue
        liq, t = float((p.get("liquidity") or {}).get("usd") or 0), float(p.get("pairCreatedAt") or 9e15)
        if liq >= FAKE_LIQ_X * max(my_liq, 1) and t < my_t and (best is None or liq > best[0]):
            best = (liq, b.get("address"), b.get("symbol"))
    r = {"orig": best[1], "sym": best[2], "liq": best[0]} if best else {}
    _FAKE_CACHE[a] = (time.time(), r)
    return r


# ----- задание 30: ранние колеры X (Hunter Bridge) -----
X_CALLERS_FILE = "x_callers.txt"
_X_CALLERS_DEFAULT = """# Ранние колеры X — по логину на строку (без @), можно дописывать. Их посты приходят через Hunter Bridge.
Dmoneysme
chigawrld
kenetamaya4321   # тест
"""
BRIDGE_ON = os.getenv("BRIDGE", "1") == "1"
BRIDGE_PORT = int(env_f("BRIDGE_PORT", 8765))
BRIDGE_MAX_BODY = 2_000_000
BRIDGE_Q: "queue.Queue" = queue.Queue()
_SEEN_TW: set = set()


def x_callers() -> set:
    try:
        if not os.path.exists(X_CALLERS_FILE):
            with open(X_CALLERS_FILE, "w", encoding="utf-8") as f:
                f.write(_X_CALLERS_DEFAULT)
    except Exception:
        pass
    return {ln.split("#")[0].strip().lstrip("@").lower() for ln in read_list(X_CALLERS_FILE) if ln.split("#")[0].strip()}


def caller_note(data: dict, author: str, text: str, ts: float) -> None:
    """Пост колера из списка: адреса и $тикеры → для строки «🐦 писал @…» и тихой записи."""
    addrs = [a for a in dict.fromkeys(SOL_RE.findall(text or "")) if len(a) >= 32 and a not in SKIP_MINTS][:5]
    syms = [s.upper() for s in dict.fromkeys(TICKER_RE.findall(text or ""))][:5]
    if not addrs and not syms:
        return
    xc = data.setdefault("xcalls", [])
    xc.append({"author": author, "ts": round(ts), "addrs": addrs, "syms": syms})
    data["xcalls"] = [x for x in xc if time.time() - x["ts"] < 7 * 86400][-3000:]
    infos = dex_batch(addrs) if addrs else {}
    for a in addrs:
        silent_add(data, "колеры", a, infos.get(a), src=f"@{author}", caller=author)


def caller_of(data: dict, coin: dict) -> dict | None:
    sym = str(coin.get("symbol") or "").upper().lstrip("$")
    hits = [x for x in data.get("xcalls") or [] if coin["address"] in x["addrs"] or (sym and sym in x["syms"])]
    return max(hits, key=lambda x: x["ts"]) if hits else None


def caller_line(data: dict, coin: dict) -> str:
    x = caller_of(data, coin)
    if not x:
        return ""
    m = (time.time() - x["ts"]) / 60
    ago = f"{m:.0f} мин назад" if m < 90 else (f"{m / 60:.0f} ч назад" if m < 48 * 60 else f"{m / 1440:.0f} дн. назад")
    return f"🐦 колеры: @{x['author']} писал {ago}"


class _BridgeHandler(__import__("http.server").server.BaseHTTPRequestHandler):
    """Только 127.0.0.1, только POST /ingest с JSON. Запросы с сайтов (Origin: http…) — отказ. Данные — чужой
    текст: только храним, команд из него не выполняем."""

    def log_message(self, *a):
        pass

    def _reply(self, code: int, body: bytes = b"") -> None:
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_GET(self):
        self._reply(404)

    def do_OPTIONS(self):
        self._reply(405)

    def do_POST(self):
        if self.path != "/ingest":
            return self._reply(404)
        origin = str(self.headers.get("Origin") or "")
        if origin.startswith(("http://", "https://")) or "json" not in str(self.headers.get("Content-Type") or ""):
            return self._reply(403)
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            return self._reply(400)
        if n <= 0 or n > BRIDGE_MAX_BODY:
            return self._reply(413)
        try:
            body = json.loads(self.rfile.read(n).decode("utf-8"))
            items = body.get("items") if isinstance(body, dict) else None
            if not isinstance(items, list):
                raise ValueError
        except Exception:
            return self._reply(400)
        BRIDGE_Q.put(items[:500])
        self._reply(200, b'{"ok":true}')


def bridge_server() -> None:
    from http.server import ThreadingHTTPServer
    try:
        srv = ThreadingHTTPServer(("127.0.0.1", BRIDGE_PORT), _BridgeHandler)
    except Exception as e:
        log(f"🐦 Hunter Bridge: порт {BRIDGE_PORT} занят ({e}) — BRIDGE_PORT в settings.env")
        return
    log(f"🐦 Hunter Bridge: жду расширение на 127.0.0.1:{BRIDGE_PORT} (посты X → колеры и упоминания)")
    srv.serve_forever()


def bridge_worker(data: dict) -> None:
    while True:
        items = BRIDGE_Q.get()
        calls = x_callers()
        for it in items:
            try:
                if not isinstance(it, dict) or it.get("type") != "tweet":
                    continue
                tid = str(it.get("id") or "")[:30]
                if not tid.isdigit() or tid in _SEEN_TW:
                    continue
                _SEEN_TW.add(tid)
                if len(_SEEN_TW) > 50000:
                    _SEEN_TW.clear()
                author = re.sub(r"[^A-Za-z0-9_]", "", str(it.get("author") or "")[:30])
                text = str(it.get("text") or "")[:2000]
                links = [str(x)[:300] for x in (it.get("links") or [])[:5] if isinstance(x, str)]
                try:
                    ts = min(float(it.get("ts") or 0) or time.time(), time.time())
                except (TypeError, ValueError):
                    ts = time.time()
                full = text + ("\n" + "\n".join(links) if links else "")
                if author.lower() in calls:
                    caller_note(data, author, full, ts)
                on_message(data, f"X:@{author}", full, ts, author)
            except Exception as e:
                log(f"мост: запись пропущена ({type(e).__name__} {e})")


# ----- задание 31, п. 4: монету присылаю боту сам -----
OWNER_ID = os.getenv("OWNER_ID", "").strip()


def parse_manual(t: str) -> tuple[list[str], str]:
    """Адреса из сообщения: сам адрес или ссылка dexscreener / gmgn / pump.fun; @логин — колер."""
    login = (re.search(r"(?<![\w/])@([A-Za-z0-9_]{2,15})", t) or [None, ""])[1]
    out = []
    for m in re.finditer(r"dexscreener\.com/solana/([1-9A-HJ-NP-Za-km-z]{32,44})", t):
        p = m.group(1)
        j = http_get(f"https://api.dexscreener.com/latest/dex/pairs/solana/{p}")
        base = (((j or {}).get("pairs") or [{}])[0].get("baseToken") or {}).get("address") if isinstance(j, dict) else None
        out.append(base or p)
    for a in SOL_RE.findall(t):
        if len(a) >= 32 and a not in out and not any(a in x for x in out) and a not in SKIP_MINTS:
            out.append(a)
    return list(dict.fromkeys(out))[:3], login


def manual_card(data: dict, a: str, login: str, ts: float) -> str:
    """Карточка по монете, которую прислал я: блоки явного скама, поддельный CA; дальше слежение как обычно."""
    inf = dex_batch([a]).get(a)
    if not inf:
        return f"❔ {a[:6]}…: DexScreener не знает эту монету (пула ещё нет?)"
    old = carded(data, a)
    src = f"🐦 X: @{login}" if login else "👤 вручную"
    if old:
        old.setdefault("reasons", ["первая карточка"]).append(src)
        if login and not old.get("x_caller"):
            old.update(x_caller=login, caller_time=round(ts), mc_at_call=inf.get("mcap"))
        card_edit(old, data, force=True)
        return f"Карточка по ${html.escape(str(inf.get('symbol')))} уже есть — дописал «{html.escape(src)}»"
    c = evaluate(data, a, inf, src, kind="manual", key=a if a not in data["coins"] else a + "#man", quiet=True)
    c.update(x_caller=login or "", caller_time=round(ts), mc_at_call=inf.get("mcap"), sound=True)
    if c["level"] == "blocked":
        return f"⛔ ${html.escape(str(inf.get('symbol')))}: {html.escape(str(c.get('block')))}"
    card_send(c, data, reason=src)
    return ""


def callers_week(data: dict, days: int = 7) -> str:
    """«🐦 Колеры за 7 дней»: по логину — монет, кап при колле, максимум, сколько ×2+, лучший."""
    now = time.time()
    by: dict = {}
    for c in data["coins"].values():
        if c.get("x_caller") and now - float(c.get("caller_time") or 0) <= days * 86400:
            by.setdefault(c["x_caller"], {})[c["address"]] = (c.get("symbol"), c.get("mc_at_call"), float(c.get("max") or 1))
    for r in (data.get("silent") or {}).values():
        if r["type"] == "колеры" and now - r["ts"] <= days * 86400:
            by.setdefault(r.get("caller") or r["src"].lstrip("@"), {}).setdefault(r["a"], (r.get("sym"), r.get("mc"), float(r.get("mx") or 1)))
    if not by:
        return f"🐦 Колеры за {days} дн.: пока пусто"
    out = [f"🐦 <b>Колеры за {days} дн.</b>"]
    for login, cs in sorted(by.items(), key=lambda kv: -len(kv[1])):
        v = list(cs.values())
        best = max(v, key=lambda z: z[2])
        caps = [float(z[1]) for z in v if z[1]]
        out.append(f"@{html.escape(login)}: монет {len(v)} · кап при колле {_k(min(caps)) + '–' + _k(max(caps)) if caps else '?'} · "
                   f"×2+ {sum(1 for z in v if z[2] >= 2)} · лучший ${html.escape(str(best[0]))} ×{best[2]:.1f}")
    return "\n".join(out)


# ----- задание 32, п. 2: «🪃 откат 70%» -----
DIP70_ON = os.getenv("DIP70", "1") == "1"
DIP70_PEAK_MIN = env_f("DIP_PEAK_MIN", 200_000)
DIP70_PCT = env_f("DIP_PCT", 70)
DIP70_HOLD_MIN = env_f("DIP_HOLD_MIN", 60)
DIP70_LOW_PCT = env_f("DIP_LOW_PCT", 10)
DIP70_BUYERS = env_f("DIP_BUYERS_1H", 30)
DIP70_VOL_LIQ = env_f("DIP_VOL_LIQ", 0.10)
DIP70_HOLDERS_DROP = env_f("DIP_HOLDERS_DROP", 5)


def dip70_low(st: dict, mc: float, now: float) -> None:
    """Дно: минимум после пика; новый минимум глубже 10% — отсчёт «дно держится» заново."""
    low = float(st.get("low") or 0)
    if not low or mc < low * (1 - DIP70_LOW_PCT / 100):
        st["low"], st["low_ts"] = mc, now
    elif mc < low:
        st["low"] = mc


def dip70_why(data: dict, a: str, st: dict, inf: dict, tx: dict | None) -> str:
    """Почему монета НЕ подходит для «откат 70%» (пусто — подходит)."""
    pk, pk_ts = float(st.get("pk") or 0), float(st.get("pk_ts") or 0)
    mc = float(inf.get("mcap") or 0)
    if pk < DIP70_PEAK_MIN:
        return f"пик {_k(pk)} меньше {_k(DIP70_PEAK_MIN)}"
    if time.time() - pk_ts > DIP_PEAK_MAX_DAYS * 86400:
        return f"пик старше {DIP_PEAK_MAX_DAYS:g} дн."
    if inf.get("age_h") is not None and float(inf["age_h"]) > DIP_COIN_MAX_AGE_DAYS * 24:
        return f"монете больше {DIP_COIN_MAX_AGE_DAYS:g} дн."
    if not mc or mc > pk * (1 - DIP70_PCT / 100):
        return f"откат {(1 - mc / pk) * 100:.0f}% — меньше {DIP70_PCT:g}%"
    hold = (time.time() - float(st.get("low_ts") or time.time())) / 60
    if hold < DIP70_HOLD_MIN:
        return f"дно держится {hold:.0f} мин — меньше {DIP70_HOLD_MIN:g}"
    h1 = (tx or {}).get("h1") or {}
    if tx is not None and int(h1.get("buyers") or 0) < DIP70_BUYERS:
        return f"покупателей за час {int(h1.get('buyers') or 0)} — меньше {DIP70_BUYERS:g}"
    liq = float(inf.get("liq") or 0)
    if liq and float(inf.get("vol_h1") or 0) < DIP70_VOL_LIQ * liq:
        return f"объём за час {_k(inf.get('vol_h1'))} меньше {DIP70_VOL_LIQ * 100:.0f}% ликвидности"
    x = data["universe"].get(a) or {}
    hh, hl = h_hour_of(data, a), x.get("hl")
    if hh is not None and hl and hh < -DIP70_HOLDERS_DROP / 100 * float(hl):
        return f"держатели падают: {hh:+d} за час"
    return ""


def dip70_info(data: dict, a: str, st: dict, inf: dict, tx: dict | None) -> dict:
    x = data["universe"].get(a) or {}
    return {"pk": st.get("pk"), "pct": round((1 - float(inf.get("mcap") or 0) / float(st["pk"])) * 100),
            "hold_min": round((time.time() - float(st.get("low_ts") or time.time())) / 60), "now": inf.get("mcap"),
            "buyers": int((((tx or {}).get("h1") or {}).get("buyers")) or 0) if tx else None, "vol": inf.get("vol_h1"),
            "hd": h_hour_of(data, a), "holders": x.get("hl")}


def dip70_lines(data: dict, coin: dict) -> list[str]:
    d = coin.get("dip70") or {}
    if not d:
        return []
    hm = int(d.get("hold_min") or 0)
    out = [f"🪃 откат {d['pct']}% от пика {_k(d['pk'])} · дно держится {hm // 60}ч {hm % 60}м · сейчас {_k(d['now'])}",
           "активность: " + (f"{d['buyers']} покупателей/час, " if d.get("buyers") is not None else "")
           + f"объём {_k(d.get('vol'))}/ч" + (f", держатели {int(d['hd']):+d}/ч" if d.get("hd") is not None else "")]
    return out


def market_slot(data: dict, prio: bool = False) -> bool:
    """Общий лимит рынка 8 в час (А + Б). prio — вне лимита (откат по монете с «Гуд»)."""
    now = time.time()
    hour = [t for t in data["meta"].get("market_hour") or [] if now - t < 3600]
    if not prio and len(hour) >= MARKET_MAX_PER_HOUR:
        data["meta"]["market_hour"] = hour
        return False
    hour.append(now)
    data["meta"]["market_hour"] = hour
    return True


def dip70_round(data: dict) -> int:
    """Раз в 2 мин: монеты на слежении после касания −70% — проверка условий и карточка «🪃 откат 70%»."""
    if not DIP70_ON:
        return 0
    dips = data.get("dips") or {}
    cands = [a for a, st in dips.items() if st.get("n") and not st.get("dead") and not st.get("bad")
             and float(st.get("pk") or 0) >= DIP70_PEAK_MIN and not st.get("d70_card")
             and time.time() - float(st.get("pk_ts") or 0) <= DIP_PEAK_MAX_DAYS * 86400]
    if not cands:
        return 0
    infos = dex_batch(cands[:300])
    trd = traders_24h([i.get("pair") for i in infos.values() if i.get("pair")], max_age=300)
    n = 0
    for a in sorted(cands, key=lambda a: -float((infos.get(a) or {}).get("vol_h1") or 0)):
        inf = infos.get(a)
        if not inf:
            continue
        st = dips[a]
        marks = [c.get("user_mark") for c in data["coins"].values() if c["address"] == a and c.get("user_mark")]
        if "scam" in marks:
            continue
        t = trd.get(inf.get("pair"))
        tx = t[3] if t and len(t) > 3 else None
        why = dip70_why(data, a, st, inf, tx)
        st["d70_why"] = why
        if why:
            continue
        good = "good" in marks                          # «Гуд» — вне лимита 12 в час; «Скам» — не присылаем (выше)
        if not market_slot(data, prio=good):
            continue
        st["d70_card"] = time.time()
        c = evaluate(data, a, inf, "🪃 откат 70%", kind="dip70", key=a + "#d70", quiet=True)
        c["dip70"] = dip70_info(data, a, st, inf, tx)
        c["sound"] = True
        if c["level"] != "dip70":
            log(f"🪃 {inf.get('symbol')}: откат 70% по условиям, но карточки нет — {c.get('block')}")
            continue
        old = carded(data, a, skip=c)
        if old:
            old["dip70"] = c["dip70"]
        card_send(c, data, reason="🪃 откат 70%" + (" (была «Гуд»)" if good else ""))
        n += 1
    return n


# ----- задание 32, п. 4: мои кошельки — вошли / вышли -----
WALLETS_IN_MIN = int(env_f("WALLETS_IN_MIN", 2))


def all_my_wallets() -> dict:
    """smart_wallets.txt + auto_wallets.txt (задание 17 и найденные заданием 32)."""
    out = {}
    for ln in read_list(SMART_FILE):
        parts = [x.strip() for x in ln.split("|")]
        addr = next((x for x in parts if SOL_RE.fullmatch(x or "")), None)
        if addr:
            out[addr] = parts[0] if parts[0] != addr else addr[:4] + "…"
    for ln in read_list(AUTO_FILE):
        parts = [x.strip() for x in ln.split("|")]
        if len(parts) >= 2 and SOL_RE.fullmatch(parts[1]):
            out.setdefault(parts[1], ("⭐" if "⭐" in ln else "") + parts[1][:4] + "…")
    return out


def wallets_state(data: dict, a: str) -> dict:
    """По монете: кто из моих кошельков вошёл (купил за SOL), вышел (продал после покупки), не было."""
    sw = data["meta"].get("swatch") or {}
    ws = all_my_wallets()
    inn, out_, recent = [], [], []
    for w, name in ws.items():
        x = sw.get(w) or {}
        buys = [b for b in x.get("buys") or [] if b.get("mint") == a]
        if not buys:
            continue
        t0 = min(b["ts"] for b in buys)
        if any(s_.get("mint") == a and s_["ts"] > t0 for s_ in x.get("sells") or []):
            out_.append(name)
            continue
        inn.append(name)
        if time.time() - max(b["ts"] for b in buys) < 3600 and not x.get("bot"):
            recent.append(name)
    return {"in": inn, "out": out_, "none": len(ws) - len(inn) - len(out_), "recent": recent}


def wallets_line(data: dict, coin: dict) -> str:
    s_ = wallets_state(data, coin["address"])
    if not s_["in"] and not s_["out"]:
        return ""
    return (f"🧠 мои кошельки: вошли {len(s_['in'])}" + (f" ({', '.join(s_['in'][:3])})" if s_["in"] else "")
            + f" / вышли {len(s_['out'])} / не было {s_['none']}")


def wallets_round(data: dict) -> int:
    """Раз в 2 мин: 2+ моих кошелька (не боты) купили монету на слежении за час → «🧠 мои кошельки вошли: N»."""
    sw = data["meta"].get("swatch") or {}
    now = time.time()
    mints = {b["mint"] for x in sw.values() for b in x.get("buys") or [] if now - b["ts"] < 3600}
    done = data["meta"].setdefault("wallets_card", {})
    n = 0
    for a in mints:
        if a in done or a not in data["universe"]:
            continue
        s_ = wallets_state(data, a)
        if len(s_["recent"]) < WALLETS_IN_MIN or carded(data, a):
            continue
        inf = dex_batch([a]).get(a)
        if not inf or not market_slot(data):
            continue
        done[a] = now
        c = evaluate(data, a, inf, "🧠 мои кошельки", kind="wallets", key=a + "#w", quiet=True)
        c["sound"] = True
        if c["level"] != "wallets":
            log(f"🧠 {inf.get('symbol')}: мои кошельки вошли ({len(s_['recent'])}), но карточки нет — {c.get('block')}")
            continue
        card_send(c, data, reason=f"🧠 мои кошельки вошли: {len(s_['recent'])} (" + ", ".join(s_["recent"][:3]) + ")")
        n += 1
    for a in [a for a, t in done.items() if now - t > 7 * 86400]:
        done.pop(a, None)
    return n


# ----- задание 32, п. 5: новые кошельки из выросших монет -----
GROW_X = env_f("GROW_X", 3)
NW_MC_MIN, NW_MC_MAX = env_f("NW_MC_MIN", 30_000), env_f("NW_MC_MAX", 300_000)
NW_PROFIT_MIN = env_f("NW_PROFIT_MIN", 1000)
NW_BUYS_MIN, NW_BUYS_MAX = env_f("NW_BUYS_MIN", 20), env_f("NW_BUYS_MAX", 900)
NW_FAST_MAX, NW_GIFT_MAX, NW_WIN_MIN = env_f("NW_FAST_MAX", 10), env_f("NW_GIFT_MAX", 15), env_f("NW_WIN_MIN", 45)
NW_PER_HOUR = int(env_f("NW_PER_HOUR", 10))


def grow_candidates(data: dict, a: str, mc_now: float) -> list[tuple[str, float]]:
    """Кто покупал монету на капе $30K–300K и заработал ≥ $1K (по сделкам wallet_trades.json)."""
    by: dict = {}
    for v in list(WT.values()):
        if v[1] == a:
            by.setdefault(v[0], []).append(v)
    out = []
    for w, tr in by.items():
        buys = [t for t in tr if t[2] == "buy" and NW_MC_MIN <= t[4] <= NW_MC_MAX]
        if not buys:
            continue
        sells = [t for t in tr if t[2] == "sell"]
        tok_b = sum(t[3] / max(t[4], 1) for t in buys)            # количество ~ $ / капа
        tok_s = sum(t[3] / max(t[4], 1) for t in sells)
        pnl = sum(t[3] for t in sells) + max(0.0, tok_b - tok_s) * mc_now - sum(t[3] for t in buys)
        if pnl >= NW_PROFIT_MIN:
            out.append((w, round(pnl)))
    return sorted(out, key=lambda z: -z[1])[:15]


def wallet_audit(w: str) -> dict:
    """Проверка кошелька по истории 30 дней (оценка по выборке последних 60 сделок): темп, «за 5 сек»,
    «не куплено», винрейт и прибыль в SOL."""
    now = time.time()
    sigs = rpc("getSignaturesForAddress", [w, {"limit": 1000}]) or []
    ok = [x for x in sigs if not x.get("err") and x.get("blockTime") and now - x["blockTime"] <= 30 * 86400]
    if not ok:
        return {"ok": False, "why": "нет сделок за 30 дней"}
    smp = ok[:60]
    txs = rpc_batch("getTransaction", [[x["signature"], {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}]
                                       for x in smp])
    ev = []
    for x, tx in zip(smp, txs):
        meta = (tx or {}).get("meta") or {}
        keys = [k.get("pubkey") if isinstance(k, dict) else k for k in
                ((tx or {}).get("transaction") or {}).get("message", {}).get("accountKeys") or []]
        if w not in keys:
            continue
        i = keys.index(w)
        dsol = (int((meta.get("postBalances") or [0] * (i + 1))[i]) - int((meta.get("preBalances") or [0] * (i + 1))[i])) / 1e9
        pre = {b.get("mint"): int((b.get("uiTokenAmount") or {}).get("amount") or 0) for b in meta.get("preTokenBalances") or []
               if b.get("owner") == w}
        post = {b.get("mint"): int((b.get("uiTokenAmount") or {}).get("amount") or 0) for b in meta.get("postTokenBalances") or []
                if b.get("owner") == w}
        for m in set(pre) | set(post):
            if m == "So11111111111111111111111111111111111111112":
                continue
            d = post.get(m, 0) - pre.get(m, 0)
            if d > 0:
                ev.append(("buy" if dsol < -0.002 else "gift", m, x["blockTime"], dsol))
            elif d < 0:
                ev.append(("sell" if dsol > 0 else "out", m, x["blockTime"], dsol))
    buys = [e for e in ev if e[0] == "buy"]
    gifts = [e for e in ev if e[0] == "gift"]
    if not buys and not gifts:
        return {"ok": False, "why": "в выборке нет покупок"}
    span = max(1.0, (ok[0]["blockTime"] - smp[-1]["blockTime"]) / 86400)
    per30 = len(buys) / max(1, len(smp)) * len(ok) if len(ok) < 1000 else len(buys) / span * 30
    fast = sum(1 for b in buys if any(s_[0] == "sell" and s_[1] == b[1] and 0 <= s_[2] - b[2] < 5 for s_ in ev))
    mints = {e[1] for e in ev if e[0] == "sell"}
    pnl_by = {m: sum(e[3] for e in ev if e[1] == m and e[0] in ("buy", "sell")) for m in mints}
    wins = sum(1 for v in pnl_by.values() if v > 0)
    r = {"buys30": round(per30), "fast_pct": round(fast * 100 / max(1, len(buys))),
         "gift_pct": round(len(gifts) * 100 / max(1, len(buys) + len(gifts))),
         "win_pct": round(wins * 100 / max(1, len(pnl_by))) if pnl_by else None, "pnl_sol": round(sum(pnl_by.values()), 2),
         "sample": len(smp)}
    why = ("покупок за 30 дн. ~" + str(r["buys30"]) if not NW_BUYS_MIN <= per30 <= NW_BUYS_MAX else
           f"«за 5 сек» {r['fast_pct']}%" if r["fast_pct"] >= NW_FAST_MAX else
           f"«не куплено» {r['gift_pct']}%" if r["gift_pct"] >= NW_GIFT_MAX else
           "нет закрытых сделок в выборке" if r["win_pct"] is None else
           f"винрейт {r['win_pct']}%" if r["win_pct"] < NW_WIN_MIN else
           f"в минусе {r['pnl_sol']} SOL" if r["pnl_sol"] <= 0 else "")
    r.update(ok=not why, why=why)
    return r


def found_lines() -> list[str]:
    return [ln for ln in read_list(AUTO_FILE) if ln.startswith("found|")]


def found_write(lines: list[str]) -> None:
    keep = [ln for ln in read_list(AUTO_FILE) if not ln.startswith("found|")]
    with _WT_LOCK:
        with open(AUTO_FILE, "w", encoding="utf-8") as f:
            f.write("# Авто-список «моих» кошельков. auto| — задание 17 (входят от $50K), found| — задание 32\n"
                    "# (из выросших монет, проверены по истории 30 дн.). smart_wallets.txt не трогается.\n"
                    + "\n".join(keep + lines) + "\n")


def grow_round(data: dict) -> None:
    """Раз в час: монеты на слежении выросли ×3+ от первой точки (или от $50K) → их прибыльные покупатели →
    проверка → found| в auto_wallets.txt (⭐ — найден в 2+ монетах)."""
    done = data["meta"].setdefault("grow_done", {})
    known = {ln.split("|")[1]: ln for ln in found_lines()}
    smart = set(all_my_wallets())
    checked = data["meta"].setdefault("nw_checked", {})
    budget = NW_PER_HOUR
    for a, x in list(data["universe"].items()):
        mc, mc0 = float(x.get("mc_last") or 0), max(float(x.get("mc_first") or 0), MARKET_CAP_MIN)
        if a in done or not mc0 or mc < GROW_X * mc0:
            continue
        done[a] = time.time()
        sym = x.get("sym") or a[:6]
        for w, pnl in grow_candidates(data, a, mc):
            if w in known:
                p = known[w].split("|")
                if sym not in known[w] and "⭐" not in p[0]:
                    known[w] = "found|" + "|".join(p[1:]) + f"|⭐ ещё ${sym}"
                continue
            if w in smart or w in checked or budget <= 0:
                continue
            budget -= 1
            r = wallet_audit(w)
            checked[w] = {"ts": time.time(), "why": r.get("why")}
            log(f"🧠 кандидат {w[:6]}… из ${sym}: " + ("✅ прошёл" if r.get("ok") else "нет — " + str(r.get("why"))))
            if r.get("ok"):
                known[w] = (f"found|{w}|из ${sym}|{datetime.now().strftime('%d.%m')}|винрейт {r['win_pct']}%|"
                            f"прибыль {r['pnl_sol']} SOL|заработал на ${sym} ~${pnl}")
    found_write(list(known.values()))
    for k in [k for k, v in checked.items() if time.time() - v["ts"] > 30 * 86400]:
        checked.pop(k, None)


def found_week(data: dict) -> None:
    """Раз в неделю: «🧠 Новые кошельки» с кнопками ✅ (в smart_wallets.txt) / 🗑 (удалить); 14 дней в минусе — удалить."""
    keep = []
    for ln in found_lines():
        p = ln.split("|")
        try:
            d0 = datetime.strptime(p[3] + "." + str(datetime.now().year), "%d.%m.%Y")
        except Exception:
            d0 = datetime.now()
        if (datetime.now() - d0).days >= 14:
            r = wallet_audit(p[1])
            if r.get("pnl_sol") is not None and r["pnl_sol"] < 0:
                log(f"🧠 {p[1][:6]}… 14 дней в минусе ({r['pnl_sol']} SOL) — удалён из auto_wallets.txt")
                continue
        keep.append(ln)
    found_write(keep)
    if not keep:
        send("🧠 Новые кошельки: за неделю никто не прошёл проверку", silent=True)
        return
    for ln in keep[:20]:
        p = ln.split("|")
        tg("sendMessage", {"chat_id": CHAT_ID, "parse_mode": "HTML", "disable_notification": True,
                           "text": "🧠 <b>Новый кошелёк</b> " + ("⭐ " if "⭐" in ln else "")
                                   + f"<a href='https://gmgn.ai/sol/address/{p[1]}'>{p[1][:4]}…{p[1][-4:]}</a> — "
                                   + html.escape(" · ".join(p[2:])),
                           "reply_markup": {"inline_keyboard": [[{"text": "✅ В мои", "callback_data": f"wk|{p[1]}"},
                                                                 {"text": "🗑 Удалить", "callback_data": f"wx|{p[1]}"}]]}})


def on_wallet_button(cq: dict, act: str, w: str) -> None:
    lines = found_lines()
    ln = next((x for x in lines if x.split("|")[1] == w), None)
    if not ln:
        tg("answerCallbackQuery", {"callback_query_id": cq["id"], "text": "Уже нет в списке"})
        return
    found_write([x for x in lines if x is not ln])
    if act == "wk":
        with open(SMART_FILE, "a", encoding="utf-8") as f:
            f.write(f"\n{w[:4]} (найден {ln.split('|')[2]})|{w}\n")
        txt = "✅ Перенёс в smart_wallets.txt"
    else:
        txt = "🗑 Удалил"
    tg("answerCallbackQuery", {"callback_query_id": cq["id"], "text": txt})
    msg = cq.get("message") or {}
    tg("editMessageText", {"chat_id": CHAT_ID, "message_id": msg.get("message_id"), "parse_mode": "HTML",
                           "text": html.escape(msg.get("text") or "") + f"\n{txt}"})


# ===================== ЗАДАНИЕ 28: РЫНОК — РЕЙТИНГ «ЖИВОЙ РОСТ», А НЕ ФИЛЬТР =====================
MARKET_WINDOW_MIN = env_f("MARKET_WINDOW_MIN", 15)
MARKET_PER_WINDOW = int(env_f("MARKET_PER_WINDOW", 2))
MARKET_SCORE_MIN = env_f("MARKET_SCORE_MIN", 50)          # задание 35: при 60 на деле не проходил никто (лучший ~56)
RANK_FILE = "market_rating.csv"
RANK_W = {k: env_f(f"RANK_W_{k}", w) for k, w in {"A": 20, "B": 15, "C": 15, "D": 15, "E": 10, "F": 10, "G": 10, "H": 5}.items()}
RANK_NAMES = {"A": "средняя сделка $", "B": "рост держателей за час на $100K капы", "C": "чистый поток 15 мин",
              "D": "покупки через терминалы", "E": "комиссии к объёму", "F": "нарратив (тема дня / свежий твит)",
              "G": "свои кошельки купили", "H": "цена не на пике и не обвал"}


def rank_raw(data: dict, a: str, x: dict, inf: dict, txd: dict) -> dict:
    """Сырые признаки A–H по последнему часу. None — нет данных."""
    f: dict = {}
    n = int(inf.get("buys_h1") or 0) + int(inf.get("sells_h1") or 0)
    f["A"] = round(float(inf.get("vol_h1") or 0) / n, 1) if n >= 10 else None
    hh, mc = h_hour_of(data, a), float(inf.get("mcap") or 0)
    f["B"] = round(hh / (mc / 1e5), 2) if hh is not None and mc else None
    m15 = (txd or {}).get("m15") or {}
    b, s_ = int(m15.get("buyers") or 0), int(m15.get("sellers") or 0)
    f["C"] = round((b - s_) / (b + s_), 3) if b + s_ >= 5 else None
    clu = (data.get("clusters") or {}).get(a) or {}
    f["D"] = clu.get("terminal_share")
    f["E"] = clu.get("fee_ratio")
    fresh_x = False
    for t, u in inf.get("soc_urls") or []:
        k = x_kind(u) if t in ("twitter", "x") else {}
        if k.get("ts") and time.time() - k["ts"] < 48 * 3600:
            fresh_x = True
    tr = coin_trend({"name": inf.get("name"), "symbol": inf.get("symbol")}, data) if data["meta"].get("metas_now") else None
    f["F"] = 1 if fresh_x or (tr or {}).get("slug") else (0 if tr is not None or inf.get("soc_urls") else None)
    sw = data["meta"].get("swatch") or {}
    mine = {ln.split("|")[-1].strip() for ln in read_list(SMART_FILE) if "|" in ln}
    got = any(b_.get("mint") == a and time.time() - b_["ts"] < 86400 for w, xx in sw.items() if w in mine
              for b_ in xx.get("buys") or [])
    f["G"] = 1 if got or own_buyers({"address": a}) else 0
    f["H"] = None
    return f


def rank_score(feats: list[dict]) -> list[tuple[float, dict]]:
    """Каждый признак → 0..1 по процентилю среди текущих кандидатов (F, G, H — да/нет); нет данных → 0.5."""
    vals = {k: sorted(v[k] for v in feats if v.get(k) is not None) for k in "ABCDE"}
    out = []
    for f in feats:
        v = {}
        for k in RANK_W:
            x = f.get(k)
            if x is None:
                v[k] = 0.5
            elif k in "ABCDE":
                arr = vals[k]
                v[k] = 0.5 if len(arr) < 2 else (sum(1 for y in arr if y < x) + 0.5 * (sum(1 for y in arr if y == x) - 1)) / (len(arr) - 1)
            else:
                v[k] = float(x)
        out.append((round(sum(RANK_W[k] * v[k] for k in RANK_W), 1), v))
    return out


def price_shape(inf: dict) -> int | None:
    """H: цена ≤ 85% от максимума последнего часа и не упала больше чем на 50% за час."""
    if not inf.get("pair"):
        return None
    cs = candles_5m(inf["pair"], token=inf.get("address"))[-12:]
    if len(cs) < 6:
        return None
    hi, p, p0 = max(c[2] for c in cs), cs[-1][4], cs[0][1]
    return int(p <= 0.85 * hi and p >= 0.5 * p0)


def rank_window(data: dict, pool: dict, hour: list) -> int:
    """Раз в 15 мин: рейтинг всех кандидатов, карточки 1–2 лучшим с рейтингом ≥ MARKET_SCORE_MIN (≤ 8 в час)."""
    now = time.time()
    sent = data["meta"].setdefault("market_sent", {})
    items = [(a, p) for a, p in pool.items() if a not in sent and not carded(data, a)]
    if not items:
        return 0
    trd = traders_24h([p["inf"].get("pair") for _, p in items], max_age=60)
    rows = []
    for a, p in items:
        inf = p["inf"]
        why = coin_red({"liq_at": inf.get("liq"), "liq_q_at": inf.get("liq_q"), "mcap_at": inf.get("mcap"), "dex": inf.get("dex"),
                        "buys_h1_at": inf.get("buys_h1"), "sells_h1_at": inf.get("sells_h1")}) if STRICT_BLOCKS else ""
        t = trd.get(inf.get("pair"))
        f = rank_raw(data, a, data["universe"].get(a) or {}, inf, t[3] if t and len(t) > 3 else {})
        rows.append({"a": a, "p": p, "inf": inf, "f": f, "why": why})
    ok = [r for r in rows if not r["why"]]
    for r, (sc, v) in zip(ok, rank_score([r["f"] for r in ok])):
        r["score"], r["v"] = sc, v
    ok.sort(key=lambda r: -r["score"])
    for r in ok[:6]:                                  # H (свечи) — только для лучших, это лишний запрос
        r["f"]["H"] = price_shape(r["inf"])
        h = 0.5 if r["f"]["H"] is None else float(r["f"]["H"])
        r["score"] = round(r["score"] - RANK_W["H"] * r["v"]["H"] + RANK_W["H"] * h, 1)
        r["v"]["H"] = h
    ok.sort(key=lambda r: -r["score"])
    n = 0
    for i, r in enumerate(ok, 1):
        r["rank"] = i
        if SIMPLE_MARKET:                                # задание 38: рейтинг только пишем в экспорт
            r["why"] = r["why"] or "простой режим: рейтинг только в экспорт"
            continue
        if n >= MARKET_PER_WINDOW:
            r["why"] = r["why"] or "лимит окна"
            continue
        if r["score"] < MARKET_SCORE_MIN:
            r["why"] = f"рейтинг ниже {MARKET_SCORE_MIN:g}"
            continue
        a, inf = r["a"], r["inf"]
        wi = wave_info(data, inf.get("symbol"), a)
        if wi and not wi["is_leader"]:
            r["why"] = "клон: в волне есть лидер больше"
            continue
        sent[a] = now
        c = evaluate(data, a, inf, r["p"]["feeds"][0], (data["universe"].get(a) or {}).get("posts"), kind="market",
                     key=a if a not in data["coins"] else a + "#mkt", quiet=True)
        c["feeds"] = sorted({MARKET_FEEDS[f] for f in r["p"]["feeds"]})
        c["mkt_score"], c["mkt_rank"], c["mkt_v"], c["mkt_f"] = r["score"], i, r["v"], r["f"]
        if c["level"] != "market":
            r["why"] = c.get("block") or "блок"
            log(f"📈 рынок {c.get('symbol')}: рейтинг {r['score']:.0f}, карточки нет — {r['why']}")
            continue
        r["sent"] = True
        n += 1
        log(f"📈 рынок {c.get('symbol')}: рейтинг {r['score']:.0f}/100, место {i} из {len(ok)} — карточка")
        if not market_slot(data):
            r["why"] = "лимит 8 в час"
            continue
        card_send(c, data, reason=f"📈 пробила {_k(MARKET_CAP_MIN)} · рейтинг {r['score']:.0f}/100")
    rec = data.setdefault("mkt_rank", [])
    for r in rows:
        inf = r["inf"]
        rec.append({"ts": round(now), "a": r["a"], "sym": inf.get("symbol"), "mc": inf.get("mcap"), "px": inf.get("price"),
                    "pair": inf.get("pair"),
                    "score": r.get("score"), "rank": r.get("rank"), "n": len(ok), "f": r["f"], "v": r.get("v"),
                    "sent": bool(r.get("sent")), "why": r["why"] or "", "mx": 1.0, "hit": None, "hit_min": None})
    cut = now - 8 * 86400
    data["mkt_rank"] = [x for x in rec if x["ts"] >= cut][-20000:]
    log(f"📈 окно рынка: кандидатов {len(rows)}, в рейтинге {len(ok)}, карточек {n}"
        + (f"; лучший {ok[0]['inf'].get('symbol')} {ok[0]['score']:.0f}" if ok else ""))
    try:
        rank_csv(data)
    except Exception as e:
        log(f"{RANK_FILE}: {e}")
    return n


def rank_outcomes(data: dict, infos: dict) -> None:
    """Для всех кандидатов (и отправленных, и нет): максимум за 24 ч и hit_40 (+40% раньше −25%)."""
    now = time.time()
    for r in data.get("mkt_rank") or []:
        if now - r["ts"] > 86400 or not r.get("px"):
            continue
        inf = infos.get(r["a"])
        inf = ((inf or {}).get("pairs") or {}).get(r.get("pair")) or inf   # цена той же пары, что при записи
        if not inf or not inf.get("price"):
            continue
        x = float(inf["price"]) / float(r["px"])
        if x > 50 and float(r.get("mx") or 1) < 5:
            continue                                     # скачок ×50 за 2 мин — сбой цены, не верим
        r["mx"] = round(max(float(r.get("mx") or 1), x), 3)
        if r.get("hit") is None:
            if x >= 1 + HIT_UP:
                r["hit"], r["hit_min"] = "да", round((now - r["ts"]) / 60)
            elif x <= 1 - HIT_DOWN:
                r["hit"], r["hit_min"] = "нет", round((now - r["ts"]) / 60)


def rank_csv(data: dict) -> str:
    with open(RANK_FILE, "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["время", "адрес", "тикер", "капа", "рейтинг", "место", "кандидатов", "отправлена", "почему_нет"]
                   + [f"{k}_{RANK_NAMES[k]}" for k in RANK_W] + [f"{k}_балл" for k in RANK_W] + ["max_x_24h", "hit_40", "hit_minutes"])
        for r in data.get("mkt_rank") or []:
            w.writerow([datetime.fromtimestamp(r["ts"]).strftime("%d.%m %H:%M"), r["a"], r.get("sym"), round(float(r.get("mc") or 0)),
                        r.get("score", ""), r.get("rank", ""), r.get("n", ""), "да" if r.get("sent") else "нет", r.get("why", "")]
                       + [("нет данных" if (r.get("f") or {}).get(k) is None else r["f"][k]) for k in RANK_W]
                       + [round(float((r.get("v") or {}).get(k, 0.5)), 2) if r.get("v") else "" for k in RANK_W]
                       + [r.get("mx", ""), r.get("hit") or ("ждём" if time.time() - r["ts"] < 86400 else "нет"), r.get("hit_min", "")])
    return RANK_FILE


def rank_lines(coin: dict) -> list[str]:
    """«Подробнее»: вклад каждого признака A–H."""
    v, f = coin.get("mkt_v") or {}, coin.get("mkt_f") or {}
    if not v:
        return []
    out = [f"📈 рейтинг {coin.get('mkt_score', 0):.0f}/100 (место {coin.get('mkt_rank')} в своём окне 15 мин):"]
    for k in RANK_W:
        nd = f.get(k) is None
        out.append(f"   {k} {RANK_NAMES[k]}: {'❔ ' if nd else ''}{RANK_W[k] * float(v.get(k, 0.5)):.0f} из {RANK_W[k]:g}")
    return out


def rank_calib(data: dict, days: int = 7) -> str:
    """Раз в неделю: по каждому признаку hit_40 у верхней трети против нижней (веса НЕ меняются сами)."""
    now = time.time()
    rs = [r for r in data.get("mkt_rank") or [] if now - r["ts"] <= days * 86400 and r.get("score") is not None
          and (r.get("hit") or now - r["ts"] >= 86400)]
    if len(rs) < 15:
        return f"📊 Калибровка рынка: мало данных ({len(rs)} кандидатов с итогом за {days} дн.)"
    hit = lambda g: (sum(1 for r in g if r.get("hit") == "да") * 100 // max(1, len(g)), len(g))   # noqa: E731
    out = [f"📊 <b>Калибровка рынка</b> за {days} дн. — кандидатов с итогом: {len(rs)}", "признак: hit_40 верхняя треть | нижняя треть"]
    for k in RANK_W:
        g = sorted([r for r in rs if (r.get("f") or {}).get(k) is not None], key=lambda r: r["f"][k])
        if len(g) < 9:
            out.append(f"{k} {RANK_NAMES[k]}: мало данных ({len(g)})")
            continue
        t = len(g) // 3
        (hi, nh), (lo, nl) = hit(g[-t:]), hit(g[:t])
        out.append(f"{k} {RANK_NAMES[k]}: {hi}% ({nh}) | {lo}% ({nl})")
    s1 = [r for r in rs if r.get("sent")]
    s2 = [r for r in rs if not r.get("sent") and float(r["score"]) >= MARKET_SCORE_MIN]
    (a1, n1), (a2, n2) = hit(s1), hit(s2)
    out.append(f"Отправлено: {n1}, hit_40 — {a1}% · не отправлено с рейтингом ≥ {MARKET_SCORE_MIN:g}: {n2}, hit_40 — {a2}%")
    out.append("Веса сами не меняются — решай по таблице (RANK_W_A…RANK_W_H в settings.env).")
    return "\n".join(out)


def rank_check(data: dict, days: int = 3) -> str:
    """Проверка (п. 5): топ-20 по рейтингу и 20 случайных из нижней половины — с max_x_24h и hit_40."""
    import random
    now = time.time()
    rs = [r for r in data.get("mkt_rank") or [] if now - r["ts"] <= days * 86400 and r.get("score") is not None]
    best: dict = {}
    for r in rs:                                       # монета — один раз, с лучшим рейтингом
        if r["a"] not in best or r["score"] > best[r["a"]]["score"]:
            best[r["a"]] = r
    rs = sorted(best.values(), key=lambda r: -r["score"])
    if len(rs) < 10:
        return f"Рейтинг: мало данных ({len(rs)} монет за {days} дн.) — накопится после запуска"
    low = rs[len(rs) // 2:]
    rnd = random.sample(low, min(20, len(low)))
    fmt = lambda r: (f"{r.get('sym')} {r['score']:.0f} · ×{float(r.get('mx') or 1):.2f} за 24 ч · hit_40 "   # noqa: E731
                     f"{r.get('hit') or ('ждём' if now - r['ts'] < 86400 else 'нет')}")
    h = lambda g: sum(1 for r in g if r.get("hit") == "да") * 100 // max(1, len(g))   # noqa: E731
    return ("📈 <b>Рейтинг рынка — проверка</b>\nТоп-20 (hit_40 " + str(h(rs[:20])) + "%):\n" + "\n".join(fmt(r) for r in rs[:20])
            + "\n\n20 случайных из нижней половины (hit_40 " + str(h(rnd)) + "%):\n" + "\n".join(fmt(r) for r in rnd))


# ===================== ЗАДАНИЕ 27: ФАЛЬШИВЫЕ ГЕЙНЕРЫ, БОТЫ «5 СЕКУНД», KOL ДЕРЖИТ / ПОЛУЧИЛ БЕСПЛАТНО =====================
MIN_TRADERS_24H = env_f("MIN_TRADERS_24H", 100)
MAX_TX_PER_TRADER = env_f("MAX_TX_PER_TRADER", 10)
FAKE_CAP_MIN = env_f("FAKE_CAP_MIN", 1_000_000)
BOT_FAST_PCT = env_f("BOT_FAST_PCT", 50)               # > 50% покупок закрыты продажей быстрее 5 с — бот
BOT_FAST_SEC = env_f("BOT_FAST_SEC", 5)
_TRADERS: dict = {}                                    # пара → (время, трейдеров за 24 ч, сделок за 24 ч)


def traders_24h(pairs: list, max_age: float = 600) -> dict:
    """Трейдеры и сделки за 24 ч по пулам GeckoTerminal (до 30 пулов одним запросом, кеш 10 мин).
    Значение: (время, трейдеров за 24 ч, сделок за 24 ч, все окна transactions m5…h24)."""
    now = time.time()
    need = [p for p in dict.fromkeys(pairs) if p and (p not in _TRADERS or now - _TRADERS[p][0] > max_age)]
    for i in range(0, len(need), 30):
        j = http_get("https://api.geckoterminal.com/api/v2/networks/solana/pools/multi/" + ",".join(need[i:i + 30]))
        for it in ((j or {}).get("data") or []) if isinstance(j, dict) else []:
            at = it.get("attributes") or {}
            h24 = (at.get("transactions") or {}).get("h24") or {}
            p = at.get("address") or str(it.get("id") or "").split("_", 1)[-1]
            tr = int(h24.get("buyers") or 0) + int(h24.get("sellers") or 0)
            _TRADERS[p] = (now, tr, int(h24.get("buys") or 0) + int(h24.get("sells") or 0), at.get("transactions") or {})
    if len(_TRADERS) > 5000:
        for k in sorted(_TRADERS, key=lambda k: _TRADERS[k][0])[:2000]:
            _TRADERS.pop(k, None)
    return {p: _TRADERS[p] for p in pairs if p in _TRADERS}


def fake_gainer(mc: float, tr: int | None, tx: int | None) -> str:
    """Накрутка, а не монета: мало уникальных трейдеров при большой капе или много сделок на трейдера."""
    if tr is None:
        return ""
    if tr < MIN_TRADERS_24H and mc > FAKE_CAP_MIN:
        return f"мало трейдеров: {tr} за 24 ч при капе {_k(mc)}"
    if tr < 50 and tx and tx / max(1, tr) > MAX_TX_PER_TRADER:
        return f"мало трейдеров: {tr} за 24 ч на {tx} сделок"
    return ""


def fast_bot(w: str) -> bool:
    """Кошелёк — бот, если больше половины его покупок закрыты продажей той же монеты быстрее 5 секунд."""
    tr = sorted([(v[1], v[2], v[5]) for v in list(WT.values()) if v[0] == w], key=lambda z: z[2])
    buys = [t for t in tr if t[1] == "buy"]
    if len(buys) < 2:
        return False
    fast = sum(1 for b in buys if any(s_[0] == b[0] and s_[1] == "sell" and 0 <= s_[2] - b[2] < BOT_FAST_SEC for s_ in tr))
    return fast * 100 > BOT_FAST_PCT * len(buys)


def kol_how(w: str, mint: str, until: float) -> str:
    """Как монета попала на кошелёк: «купил» (swap) или «прислали» (transfer). "" — не узнали."""
    r = rpc("getTokenAccountsByOwner", [w, {"mint": mint}, {"encoding": "jsonParsed"}]) or {}
    accs = [x.get("pubkey") for x in r.get("value") or [] if x.get("pubkey")]
    if not accs or time.time() > until:
        return ""
    sigs = rpc("getSignaturesForAddress", [accs[0], {"limit": 20}]) or []
    for sg in [x for x in reversed(sigs) if not x.get("err")][:3]:
        if time.time() > until:
            return ""
        meta = ((rpc("getTransaction", [sg["signature"], {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}])
                 or {}).get("meta") or {})

        def bal(key):
            o = {}
            for x in meta.get(key) or []:
                if x.get("mint") == mint and x.get("owner"):
                    o[x["owner"]] = o.get(x["owner"], 0) + int((x.get("uiTokenAmount") or {}).get("amount") or 0)
            return o
        pre, post = bal("preTokenBalances"), bal("postTokenBalances")
        if post.get(w, 0) - pre.get(w, 0) <= 0:
            continue
        givers = [o for o in pre if o != w and post.get(o, 0) < pre[o]]
        if givers and all(is_on_curve(o) for o in givers):
            return "прислали"                       # токены пришли от кошелька-человека — перевод
        return "купил"                              # от пула / кривой (PDA) — покупка
    return ""


def kol_hold(data: dict, coin: dict, owners: dict, until: float) -> dict:
    """Кошельки из smart_wallets.txt, которые держат монету, и как она к ним попала."""
    mine = {}
    for ln in read_list(SMART_FILE):
        parts = [x.strip() for x in ln.split("|")]
        addr = next((x for x in parts if SOL_RE.fullmatch(x.split("#")[0].strip() or "")), None)
        if addr:
            addr = addr.split("#")[0].strip()
            mine[addr] = parts[0] if parts[0] != addr else addr[:4] + "…"
    out = {"bought": [], "gift": [], "hold": []}
    for w in [w for w in mine if owners.get(w)][:6]:
        how = kol_how(w, coin["address"], until) if time.time() < until else ""
        out["hold"].append(mine[w])
        if how == "прислали":
            out["gift"].append(mine[w])
        elif how == "купил":
            out["bought"].append(mine[w])
    return out


def kol_line(coin: dict) -> str:
    k = (coin.get("clu") or {}).get("kol") or {}
    if not k.get("hold"):
        return ""
    s = "🧠 " + ", ".join(k["hold"][:3]) + (" держит" if len(k["hold"]) == 1 else " держат")
    if k.get("gift"):
        s += " · 📢 " + ", ".join(k["gift"][:2]) + " получил монету бесплатно — похоже на рекламу"
    return s


# ===================== ЗАДАНИЕ 26: ПРИЗНАКИ «ЖИВОЙ» МОНЕТЫ (КАК В GMGN) + ЗАМЕР ВРЕМЕНИ =====================
FLOW_ON = os.getenv("FLOW", "1") == "1"
FLOW_TX = int(env_f("FLOW_TX", 40))                    # сколько покупок разобрать по комиссиям (из последних 300)
MICRO_USD = env_f("MICRO_USD", 10)
MICRO_MAX_PCT = env_f("MICRO_MAX_PCT", 50)             # ≥ 50% покупок < $10 и покупок за час ≥ 300 — 🔴
MICRO_MIN_BUYS = env_f("MICRO_MIN_BUYS", 300)
TERMINAL_MIN_PCT = env_f("TERMINAL_MIN_PCT", 15)       # < 15% покупок через терминалы при 300+ покупок — 🟡
DEV_TOKENS_MARK = int(env_f("DEV_TOKENS_MARK", 100))
BOTS_MAX_PCT = env_f("BOTS_MAX_PCT", 50)               # ≥ 50% проверенных кошельков — боты (1000+ сделок в сутки) — 🟡
CHECK_MAX_SEC = env_f("CHECK_MAX_SEC", 25)             # все тяжёлые проверки монеты — не дольше 25 с
TERMINALS_FILE = "terminals.txt"
_TERMINALS_DEFAULT = """# Адреса комиссий торговых терминалов (Axiom, Photon, BullX, GMGN, Padre, Trojan, BonkBot…).
# Один адрес в строке, после него — название через пробел. Сделка «через терминал», если в ней есть
# перевод SOL на такой адрес. Список заполняешь и проверяешь сам — hunter только читает файл.
"""
JITO_TIPS = {"96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5", "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
             "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY", "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
             "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh", "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
             "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL", "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT"}
PUMP_PROG = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
_GT_TRADES: dict = {}
_DEV_CACHE: dict = {}
_TSTAT: dict = {}


def terminals() -> dict:
    try:
        if not os.path.exists(TERMINALS_FILE):
            with open(TERMINALS_FILE, "w", encoding="utf-8") as f:
                f.write(_TERMINALS_DEFAULT)
    except Exception:
        pass
    out = {}
    for ln in read_list(TERMINALS_FILE):
        p = ln.split(None, 1)
        if p and SOL_RE.fullmatch(p[0]):
            out[p[0]] = p[1].strip() if len(p) > 1 else "терминал"
    return out


def gt_trades(pair: str) -> list:
    """Последние 300 сделок пула (GeckoTerminal), кеш 60 с — общий для фермы и комиссий."""
    c = _GT_TRADES.get(pair)
    if c and time.time() - c[0] < 60:
        return c[1]
    j = http_get(f"https://api.geckoterminal.com/api/v2/networks/solana/pools/{pair}/trades")
    out = [it.get("attributes") or {} for it in ((j or {}).get("data") or [])] if isinstance(j, dict) else []
    if len(_GT_TRADES) > 500:
        _GT_TRADES.clear()
    _GT_TRADES[pair] = (time.time(), out)
    return out


def tm(coin: dict, stage: str, t0: float) -> None:
    """Замер этапа: в монету (строка «⏱» в лог) и в часовую статистику."""
    d = time.time() - t0
    t = coin.setdefault("_tm", {})
    t[stage] = round(float(t.get(stage) or 0) + d, 1)
    _TSTAT.setdefault(stage, []).append(d)


def tm_line(coin: dict) -> str:
    t = coin.get("_tm") or {}
    order = ["RugCheck", "держатели", "GeckoTerminal", "кластеры", "бандл", "ферма", "комиссии", "создатель",
             "соцсети", "картинка", "отправка", "ИИ"]
    parts = [f"{k} {t[k]:.1f}" for k in order if k in t] + [f"{k} {v:.1f}" for k, v in t.items() if k not in order]
    return f"⏱ {coin.get('symbol')}: " + " · ".join(parts) + f" · всего {sum(t.values()):.0f} с"


def tm_hourly() -> None:
    if not _TSTAT:
        return
    st = {k: v for k, v in _TSTAT.items() if v}
    log("⏱ среднее за час: " + " · ".join(f"{k} {sum(v) / len(v):.1f} с (×{len(v)})" for k, v in st.items()))
    _TSTAT.clear()


def flow_check(coin: dict, deadline: float) -> dict:
    """А1–А3: комиссии к объёму, доля покупок через терминалы, микро-покупки — по последним 300 сделкам пула."""
    a = coin["address"]
    tr = gt_trades(coin["pair"]) if coin.get("pair") else []
    buys = [t for t in tr if t.get("kind") == "buy" and t.get("to_token_address") == a]
    if not buys:
        return {"flow_err": "нет сделок"}
    vol = lambda t: float(t.get("volume_in_usd") or 0)   # noqa: E731
    out = {"micro_share": round(sum(1 for t in buys if vol(t) < MICRO_USD) / len(buys) * 100),
           "flow_buys": len(buys)}
    sol_px = next((float(t.get("price_from_in_usd") or 0) for t in buys
                   if t.get("from_token_address") == "So11111111111111111111111111111111111111112"), 0) or None
    term = terminals()
    pick = buys[:FLOW_TX]
    if time.time() > deadline:
        return out
    if RPC_NAME == "публичный":
        pick = pick[:10]
    txs = rpc_batch("getTransaction", [[t["tx_hash"], {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}]
                                       for t in pick if t.get("tx_hash")], deadline)
    fee_lam, v_usd, n, via_term = 0, 0.0, 0, 0
    for t, tx in zip(pick, txs):
        if not tx:
            continue
        meta = tx.get("meta") or {}
        lam = int(meta.get("fee") or 0)
        hit = False
        msg = ((tx.get("transaction") or {}).get("message") or {})
        ins = list(msg.get("instructions") or [])
        for inner in meta.get("innerInstructions") or []:
            ins += inner.get("instructions") or []
        for i in ins:
            p = i.get("parsed") if isinstance(i, dict) else None
            if not isinstance(p, dict) or i.get("program") != "system" or p.get("type") != "transfer":
                continue
            dst = (p.get("info") or {}).get("destination")
            if dst in JITO_TIPS or dst in term:
                lam += int((p.get("info") or {}).get("lamports") or 0)
                hit = hit or dst in term
        fee_lam += lam
        v_usd += vol(t)
        n += 1
        via_term += hit
    if n >= 5 and sol_px and v_usd >= 50:                # мало сделок — доля комиссий ничего не значит
        out["fee_ratio"] = round(fee_lam / 1e9 * sol_px / v_usd * 100, 4)      # % комиссий от объёма
        out["fee_avg_usd"] = round(fee_lam / 1e9 * sol_px / n, 4)
    out["flow_tx"] = n
    out["terminal_share"] = round(via_term / n * 100) if n and term else None
    return out


def dev_tokens(creator: str, deadline: float) -> dict:
    """А4: сколько монет запустил создатель — оценка по выборке его сделок (pump.fun «Create»)."""
    if not creator:
        return {}
    c = _DEV_CACHE.get(creator)
    if c and time.time() - c["ts"] < 6 * 3600:
        return c
    sigs = rpc("getSignaturesForAddress", [creator, {"limit": 1000}]) or []
    ok = [x["signature"] for x in sigs if not x.get("err")]
    if not ok or time.time() > deadline:
        return {}
    k = 12 if RPC_NAME != "публичный" else 5
    smp = ok[::max(1, len(ok) // k)][:k]
    txs = rpc_batch("getTransaction", [[s_, {"encoding": "json", "maxSupportedTransactionVersion": 0}] for s_ in smp], deadline)
    got = [tx for tx in txs if tx]
    cr = sum(1 for tx in got if any("Instruction: Create" in str(m) and "Metadata" not in str(m)
                                    for m in (tx.get("meta") or {}).get("logMessages") or [])
             and PUMP_PROG in str((tx.get("transaction") or {}).get("message") or ""))
    est = round(cr / len(got) * len(ok)) if got else None
    bt = [x.get("blockTime") for x in sigs if x.get("blockTime")]
    r = {"n": est, "more": len(sigs) >= 1000, "ts": time.time(), "span": (max(bt) - min(bt)) if len(bt) > 1 else None}
    _DEV_CACHE[creator] = r
    return r


def activity2(coin: dict) -> dict:
    """Покупатели/продавцы за 5 мин и 1 ч (GT), чистый поток $ и крупные покупки (> $500) за час (последние 300 сделок)."""
    out: dict = {}
    if not coin.get("pair"):
        return out
    t = traders_24h([coin["pair"]], max_age=60).get(coin["pair"])
    tx = (t[3] if t and len(t) > 3 else {}) or {}
    for k, w in (("m5", "5"), ("h1", "60")):
        d = tx.get(k) or {}
        if d:
            out[f"b{w}"], out[f"s{w}"] = int(d.get("buyers") or 0), int(d.get("sellers") or 0)
    tr = gt_trades(coin["pair"])
    now = time.time()
    hr = [x for x in tr if now - _iso(x.get("block_timestamp") or "") <= 3600]
    if hr:
        v = lambda x: float(x.get("volume_in_usd") or 0)   # noqa: E731
        buys = [x for x in hr if x.get("kind") == "buy"]
        out["flow"] = round(sum(v(x) for x in buys) - sum(v(x) for x in hr if x.get("kind") == "sell"))
        out["big"] = sum(1 for x in buys if v(x) > 500)
        out["avg_buy"] = round(sum(v(x) for x in buys) / len(buys), 1) if buys else None
        out["span_min"] = round((now - min(_iso(x.get("block_timestamp") or "") for x in hr)) / 60)
    return out


def act2_line(coin: dict, data: dict) -> str:
    a = (coin.get("clu") or {}).get("act2") or {}
    if not a:
        return ""
    parts = []
    if "b5" in a:
        parts.append(f"5 мин: {a['b5']} покуп. / {a['s5']} прод.")
    if "b60" in a:
        parts.append(f"1 ч: {a['b60']} / {a['s60']}")
    if a.get("flow") is not None:
        parts.append(f"поток {'+' if a['flow'] >= 0 else '−'}{_k(abs(a['flow']))}" + (f" (за {a['span_min']} мин)"
                                                                                     if a.get("span_min", 60) < 55 else ""))
        parts.append(f"крупных >$500: {a.get('big', 0)}")
    if a.get("avg_buy"):
        parts.append(f"ср. покупка ${a['avg_buy']:.0f}")
    hd = coin.get("h_hour") or h_hour_of(data, coin["address"])
    if hd:
        parts.append(f"держатели {int(hd):+d}/ч")
    return "⚡ " + " · ".join(parts) if parts else ""


def flow_flags(coin: dict) -> tuple[str, str]:
    """(🔴 причина, 🟡 причина) из А2–А3."""
    r = coin.get("clu") or {}
    buys_h1 = int(coin.get("buys_h1_at") or 0)
    red = yel = ""
    if r.get("micro_share") is not None and r["micro_share"] >= MICRO_MAX_PCT and buys_h1 >= MICRO_MIN_BUYS:
        red = f"накрутка держателей микро-покупками: {r['micro_share']}% покупок меньше ${MICRO_USD:g}"
    if r.get("terminal_share") is not None and r["terminal_share"] < TERMINAL_MIN_PCT and buys_h1 >= MICRO_MIN_BUYS:
        yel = f"покупают в основном боты: через терминалы только {r['terminal_share']}% покупок"
    elif int(r.get("bots_base") or 0) >= 10 and int(r.get("bots_n") or 0) * 100 >= BOTS_MAX_PCT * int(r["bots_base"]):
        yel = f"покупают боты: {r['bots_n']} из {r['bots_base']} кошельков делают 1000+ сделок в сутки"
    return red, yel


def dev_line(coin: dict) -> str:
    d = (coin.get("clu") or {}).get("dev") or {}
    if d.get("n") is not None and d["n"] >= DEV_TOKENS_MARK:
        return f"🏭 создатель запустил {d['n']}{'+' if d.get('more') else ''} монет"
    if d.get("more") and d.get("span") is not None and d["span"] < 86400:   # 1000+ сделок меньше чем за сутки
        sp = d["span"] / 60
        return "🏭 создатель — конвейер: 1000+ сделок за " + (f"{sp:.0f} мин" if sp < 120 else f"{sp / 60:.0f} ч")
    return ""


def liq_out_check(c: dict, prev_liq, liq, prev_now: float, m) -> None:
    """А4: после карточки ликвидность резко ушла не из-за цены — «🔴 ликвидность выводят» ответом на карточку."""
    if not c.get("card_mid") or c.get("liq_out") or not prev_liq or liq is None or not m or prev_now <= 0:
        return
    lr, pr = float(liq) / float(prev_liq), float(m) / prev_now
    if lr < 0.5 and lr < 0.7 * max(pr, 0.0) ** 0.5:
        c["liq_out"] = True
        c["red"] = c.get("red") or f"ликвидность выводят: было {_k(prev_liq)}, стало {_k(liq)}"
        log(f"🔴 {c.get('symbol')}: ликвидность выводят {_k(prev_liq)} → {_k(liq)}")
        tg("sendMessage", {"chat_id": CHAT_ID, "parse_mode": "HTML", "disable_notification": False,
                           "text": f"🔴 <b>ликвидность выводят</b> — ${html.escape(str(c.get('symbol')))}: "
                                   f"было {_k(prev_liq)}, стало {_k(liq)}",
                           "reply_parameters": {"message_id": c["card_mid"]}, "reply_markup": reply_kb(c["address"])})
        c["edit_ts"] = 0


# ===================== ЗАДАНИЕ 24: ФЕРМЫ КОШЕЛЬКОВ, СВЕЖИЕ КОШЕЛЬКИ, РАЗДАЧА БАНДЛА =====================
# Красный флаг = красный вывод: рынок — блок, главная группа — карточка «🔴 Опасно — причина».
LIQ_CAP_MAX = env_f("LIQ_CAP_MAX", env_f("LIQ_BLOCK_ANY", 0.5))   # ликвидность > 50% капы — накрутка пула
BUYSELL_RATIO_MAX = env_f("BUYSELL_RATIO_MAX", 20)
BUYSELL_MIN_BUYS = env_f("BUYSELL_MIN_BUYS", 300)
BUNDLE_GIVEN_PCT = env_f("BUNDLE_GIVEN_PCT", 80)                 # бандл на старте ≥ 80%, а держат почти 0
FARM_MIN_WALLETS = int(env_f("FARM_MIN_WALLETS", 20))
FARM_HOLDERS = int(env_f("FARM_HOLDERS", 100))
FARM_BUYERS = int(env_f("FARM_BUYERS", 100))
FARM_TIME = env_f("FARM_TIME", 20)                               # секунд на монету
FARM_HOT_H = env_f("FARM_HOT_H", 48)                             # биржа/крупный кошелёк: считаем только свежих (< 48 ч)
FRESH_MAX_PCT = env_f("FRESH_MAX_PCT", 40)
FRESH_AGE_H = env_f("FRESH_AGE_H", 24)
FRESH_TX = int(env_f("FRESH_TX", 5))
CURVE_DEX = ("pumpfun", "launchlab", "moonshot", "boop")         # кривая до миграции — своя формула ликвидности
_WMETA: dict = {}                                                # кошелёк → (время первой сделки, сколько сделок, ≥1000?)


def exch_names() -> dict:
    out = {}
    for ln in read_list(EXCH_FILE):
        p = ln.split(None, 1)
        if p and SOL_RE.fullmatch(p[0]):
            out[p[0]] = (p[1].strip() if len(p) > 1 else "биржа")
    return out


def rpc_batch(method: str, params_list: list, until: float | None = None) -> list:
    """Пакетный запрос (Helius / свой узел). Публичный узел пакеты режет — там по одному (с учётом лимита времени)."""
    if not params_list:
        return []
    if RPC_NAME == "публичный":
        return [rpc(method, p) if not until or time.time() < until else None for p in params_list]
    for i in range(3):
        LIMITS["rpc"].wait()
        try:
            r = requests.post(SOLANA_RPC, json=[{"jsonrpc": "2.0", "id": k, "method": method, "params": p}
                                                for k, p in enumerate(params_list)], headers=UA, timeout=25)
            if r.status_code == 429:
                ERRS["rpc 429"] += 1
                LIMITS["rpc"].hit_429(3 * (i + 1))
                continue
            j = r.json()
            if isinstance(j, list):
                by = {x.get("id"): x.get("result") for x in j if isinstance(x, dict)}
                return [by.get(k) for k in range(len(params_list))]
            break
        except Exception:
            ERRS["rpc сеть"] += 1
            time.sleep(1 + i)
    return [rpc(method, p) if not until or time.time() < until else None for p in params_list]


def origins(ws: list, bud: Budget, deadline: float) -> dict:
    """Кто первым пополнил каждый кошелёк (+ возраст и число сделок). Кеш funders.json; пакетами по 20."""
    fd = funders_load()
    out = {w: fd[w] for w in ws if w in fd}
    todo = [w for w in ws if w not in fd or (fd[w] == "busy" and w not in _WMETA)]   # бот: нужна скорость сделок
    step = 20 if RPC_NAME != "публичный" else 4
    for i in range(0, len(todo), step):
        if time.time() > deadline or not bud.take():
            break
        chunk = todo[i:i + step]
        sigs = rpc_batch("getSignaturesForAddress", [[w, {"limit": 1000}] for w in chunk], deadline)
        need = []
        for w, r in zip(chunk, sigs):
            if r is None:
                continue
            ok = [x for x in reversed(r) if not x.get("err")]
            _WMETA[w] = (ok[0].get("blockTime") if ok else None, len(r), len(r) >= 1000)
            if len(r) >= 1000:
                fd[w] = out[w] = "busy"
            elif not ok:
                fd[w] = out[w] = ""
            else:
                need.append((w, [x["signature"] for x in ok[:2]]))
        if not need:
            continue                                   # узел не ответил по этой пачке — дальше, а не стоп
        if time.time() > deadline or not bud.take():
            break
        txs = rpc_batch("getTransaction", [[s[0], {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}]
                                           for _, s in need], deadline + 2)
        again = []
        for (w, ss), tx in zip(need, txs):
            f = _sol_in(tx, w)
            if f:
                fd[w] = out[w] = f
            elif len(ss) > 1:
                again.append((w, ss[1]))
            else:
                fd[w] = out[w] = ""
        if again and time.time() < deadline and bud.take():
            for (w, s_), tx in zip(again, rpc_batch("getTransaction", [[s_, {"encoding": "jsonParsed",
                                                                              "maxSupportedTransactionVersion": 0}]
                                                                        for _, s_ in again], deadline + 2)):
                fd[w] = out[w] = _sol_in(tx, w) or ""
    return out


def bundle_given(mint: str, bundlers: list, s0: int, bud: Budget, deadline: float) -> bool | None:
    """Бандлеры не продали, а ПЕРЕВЕЛИ токены на другие кошельки (transfer, не swap)? None — не проверили."""
    moved = checked = 0
    for b in bundlers[:5]:
        if time.time() > deadline or not bud.take():
            break
        sigs = rpc("getSignaturesForAddress", [b, {"limit": 25}]) or []
        cand = [x["signature"] for x in reversed(sigs) if not x.get("err") and int(x.get("slot") or 0) > s0 + 2][:3]
        checked += 1
        for s_ in cand:
            if time.time() > deadline or not bud.take():
                break
            meta = ((rpc("getTransaction", [s_, {"encoding": "jsonParsed", "maxSupportedTransactionVersion": 0}]) or {})
                    .get("meta") or {})

            def bal(key):
                o = {}
                for x in meta.get(key) or []:
                    if x.get("mint") == mint and x.get("owner"):
                        o[x["owner"]] = o.get(x["owner"], 0) + int((x.get("uiTokenAmount") or {}).get("amount") or 0)
                return o
            pre, post = bal("preTokenBalances"), bal("postTokenBalances")
            if post.get(b, 0) - pre.get(b, 0) >= 0:
                continue
            got = [o for o in post if o != b and post[o] - pre.get(o, 0) > 0 and is_on_curve(o)]
            if got:                                   # ушло кошельку-человеку, а не пулу — перевод
                moved += 1
                break
    if not checked:
        return None
    return moved >= 2 or (moved >= 1 and checked <= 2)


def farm_check(coin: dict, owners: dict, supply: int, bd: dict, bud: Budget, until: float | None = None) -> dict:
    """До 100 держателей (не только топ) + до 100 последних покупателей → кто пополнил SOL (+ второй шаг через
    промежуточный кошелёк с ≤ 3 сделками). Источник с 20+ кошельками — ферма, даже если это биржа. 20 сек на монету."""
    t0 = time.time()
    deadline = min(t0 + FARM_TIME, until or 1e18)
    ex = exch_names()
    a = coin["address"]
    hs = [o for o in sorted(owners, key=lambda o: -owners[o]) if is_on_curve(o) and o not in ex]
    top, rest = hs[:60], hs[60:]
    step = max(1, len(rest) // max(1, FARM_HOLDERS - len(top)))
    holders = top + rest[::step][:FARM_HOLDERS - len(top)]
    buyers = []
    if coin.get("pair"):
        for at in gt_trades(coin["pair"]):
            if at.get("kind") == "buy" and at.get("tx_from_address") and at.get("to_token_address") == a:
                buyers.append(at["tx_from_address"])
    buyers = [w for w in dict.fromkeys(buyers) if w not in ex][:FARM_BUYERS]
    ws = list(dict.fromkeys(holders + buyers))
    out: dict = {"farm_total": len(ws)}
    # 2.3: бандл раздали по кошелькам?
    if bd.get("pct") is not None and float(bd["pct"]) >= BUNDLE_GIVEN_PCT and float(bd.get("hold_pct") or 0) <= 5 \
            and bd.get("bundlers"):
        out["bundle_transferred"] = bundle_given(a, bd["bundlers"], int(bd.get("slot") or 0), bud, t0 + FARM_TIME / 3)
    fr = origins(ws, bud, deadline)
    # второй шаг: источник → промежуточный (≤ 3 сделки) → держатель
    mids = [f for f in dict.fromkeys(v for v in fr.values() if v and v != "busy") if f not in ex]
    fr2 = origins(mids, bud, deadline) if mids and time.time() < deadline else {}
    root, hot = {}, set()
    for w, f in fr.items():
        if not f or f == "busy":
            continue
        m = _WMETA.get(f)
        if f in fr2 and m and m[1] <= 3 and fr2[f] and fr2[f] != "busy":
            f = fr2[f]                                 # промежуточный кошелёк-пустышка — берём его источник
        root[w] = f
        if f in ex or (_WMETA.get(f) or (0, 0, False))[2] or fr2.get(f) == "busy":
            hot.add(f)                                 # биржа или кошелёк с тысячами сделок
    now = time.time()
    cnt: dict = {}
    for w, f in root.items():
        if f in hot:                                   # биржа пополняет многих — считаем только свежепополненных
            m = _WMETA.get(w)
            if not m or not m[0] or now - m[0] > FARM_HOT_H * 3600:
                continue
        cnt.setdefault(f, []).append(w)
    big = max(cnt.items(), key=lambda kv: len(kv[1])) if cnt else (None, [])
    out.update(farm_checked=len(fr), farm_n=len(big[1]), farm_src=big[0],
               farm_via=(ex.get(big[0]) or ("крупный кошелёк" if big[0] in hot else "")) if big[0] else "",
               farm_pct=round(sum(owners.get(w, 0) for w in big[1]) / supply * 100, 1) if supply and big[1] else 0.0)
    # 2.5: свежие кошельки среди проверенных держателей
    # боты: 1000+ сделок меньше чем за сутки (их SOL-источник не найти — история слишком длинная)
    bots = [w for w in ws if w in _WMETA and _WMETA[w][2] and _WMETA[w][0] and now - _WMETA[w][0] < 86400]
    out["bots_n"], out["bots_base"] = len(bots), sum(1 for w in ws if w in _WMETA)
    hm = [w for w in holders if w in _WMETA]
    fresh = [w for w in hm if _WMETA[w][0] and now - _WMETA[w][0] < FRESH_AGE_H * 3600 and _WMETA[w][1] <= FRESH_TX]
    out["fresh_base"] = len(hm)
    out["fresh_pct"] = round(len(fresh) / len(hm) * 100) if len(hm) >= 15 else None
    out["farm_sec"] = round(time.time() - t0, 1)
    log(f"🧑‍🌾 {coin.get('symbol')}: проверено {len(fr)} из {len(ws)} кошельков за {out['farm_sec']} с; крупнейший источник "
        f"{len(big[1])} кошельков ({out['farm_pct']}%)" + (f" через {out['farm_via']}" if out["farm_via"] else "")
        + (f"; свежих {out['fresh_pct']}% из {len(hm)}" if out["fresh_pct"] is not None else "")
        + f"; ботов {len(bots)} из {out['bots_base']}"
        + (f"; бандл раздали: {'да' if out.get('bundle_transferred') else 'нет'}" if "bundle_transferred" in out else ""))
    return out


def clu_red(r: dict | None) -> str:
    """Красные флаги из проверки кошельков (п. 2.3–2.5)."""
    if not r:
        return ""
    if int(r.get("farm_n") or 0) >= FARM_MIN_WALLETS:
        return (f"ферма: {r['farm_n']} кошельков от одного источника" + (f" (через {r['farm_via']})" if r.get("farm_via") else "")
                + f", держат {float(r.get('farm_pct') or 0):.0f}%")
    if r.get("fresh_pct") is not None and float(r["fresh_pct"]) >= FRESH_MAX_PCT:
        return f"свежие кошельки: {r['fresh_pct']:.0f}% держателей созданы за сутки и почти без сделок"
    if r.get("bundle_transferred"):
        return "бандл раздали по кошелькам"
    return ""


def coin_red(coin: dict) -> str:
    """Красные флаги из данных монеты (п. 2.1–2.2) — без запросов."""
    liq, mc = float(coin.get("liq_q_at") or coin.get("liq_at") or 0), float(coin.get("mcap_at") or 0)
    dex = str(coin.get("dex") or "").lower()
    if mc and liq / mc > LIQ_CAP_MAX and dex not in CURVE_DEX and (dex.startswith(("pump", "raydium")) or not dex):
        return f"ликвидность {_k(liq)} при капе {_k(mc)} — больше, чем может быть, накрутка пула"
    b, s_ = int(coin.get("buys_h1_at") or 0), int(coin.get("sells_h1_at") or 0)
    if b >= BUYSELL_MIN_BUYS and b / max(1, s_) >= BUYSELL_RATIO_MAX:
        return f"покупают одни боты: {b} покупок и {s_} продаж за час"
    return ""


def farm_line(r: dict | None) -> str:
    if not r or r.get("farm_total") is None:
        return ""
    s = (f"🐀 одинаковые кошельки: {r.get('farm_n', 0)} ({float(r.get('farm_pct') or 0):.0f}%) — один источник SOL"
         if int(r.get("farm_n") or 0) >= 2 else "🐀 одинаковых кошельков не нашли")
    if r.get("farm_via"):
        s += f" через {r['farm_via']}"
    if r.get("fresh_pct") is not None:
        s += f" · свежих кошельков {r['fresh_pct']:.0f}%"
    if r.get("bots_n"):
        s += f" · ботов (1000+ сделок за сутки): {r['bots_n']} из {r.get('bots_base', 0)}"
    if r.get("bundle_transferred") is not None:
        s += " · бандл раздали" if r["bundle_transferred"] else " · бандл не раздавали"
    if int(r.get("farm_checked") or 0) < int(r.get("farm_total") or 0):
        s += f" · проверено {r.get('farm_checked', 0)} из {r['farm_total']}"
    return s


# ===================== ЗАДАНИЕ 23: СОЦСЕТИ МОНЕТЫ (БЕЗ X API) И ПРОСТАЯ КАРТОЧКА =====================
SOC_TIMEOUT = env_f("SOC_TIMEOUT", 5)
SIMPLE_CARD = os.getenv("SIMPLE_CARD", "1") == "1"            # простая карточка (0 — старая длинная)
FAMOUS_FILE, SOC_SEEN_FILE = "famous_x.txt", "social_seen.json"
_FAMOUS_DEFAULT = """# Известные аккаунты X: по логину на строку (без @). Ссылка на ПРОФИЛЬ такого аккаунта у монеты — фейк,
# ссылка на ТВИТ — просто нарратив. Можно дописывать.
elonmusk
realdonaldtrump
potus
whitehouse
vitalikbuterin
binance
cz_binance
coinbase
brian_armstrong
pumpdotfun
a1lon9
solana
aeyakovenko
rajgokal
jupiterexchange
phantom
raydiumprotocol
saylor
blknoiz06
notthreadguy
cobie
mrbeast
kanyewest
snoopdogg
openai
sama
nasa
tesla
spacex
xai
grok
"""
META_PROG = "metaqbxxUerdq28cj1RbAWkYQm3ybzjb6a8bt518x1s"
X_HOSTS = ("x.com", "twitter.com", "www.x.com", "www.twitter.com", "mobile.twitter.com", "mobile.x.com")
X_RESERVED = {"i", "intent", "home", "search", "hashtag", "share", "explore", "settings", "messages", "notifications"}
SITE_GENERIC = {"pump.fun", "bonk.fun", "letsbonk.fun", "dexscreener.com", "x.com", "twitter.com", "t.me", "linktr.ee",
                "youtube.com", "tiktok.com", "instagram.com", "google.com", "github.com", "medium.com", "gmgn.ai"}
_SOC_LOCK = threading.Lock()
SOC_SEEN: dict = {}


def famous() -> set:
    try:
        if not os.path.exists(FAMOUS_FILE):
            with open(FAMOUS_FILE, "w", encoding="utf-8") as f:
                f.write(_FAMOUS_DEFAULT)
        return {ln.strip().lstrip("@").lower() for ln in read_list(FAMOUS_FILE) if ln.strip()}
    except Exception:
        return set()


def b58dec(s_: str) -> bytes:
    n = 0
    for ch in s_:
        n = n * 58 + _B58.index(ch)
    raw = n.to_bytes((n.bit_length() + 7) // 8, "big") if n else b""
    return b"\x00" * (len(s_) - len(s_.lstrip("1"))) + raw


def find_pda(seeds: list, prog: str) -> str | None:
    import hashlib
    pb = b58dec(prog)
    for bump in range(255, -1, -1):
        h = hashlib.sha256(b"".join(seeds) + bytes([bump]) + pb + b"ProgramDerivedAddress").digest()
        a = b58enc(h)
        if not is_on_curve(a):
            return a
    return None


def snow_ts(i: str | int) -> float | None:
    """Время твита/сообщества X из самого ID: (id >> 22) + 1288834974657 мс."""
    try:
        t = ((int(i) >> 22) + 1288834974657) / 1000
        return t if 1.2e9 < t < time.time() + 86400 else None
    except Exception:
        return None


def x_kind(url: str) -> dict:
    """Тип ссылки на X: аккаунт / твит / сообщество / другое — только по самой ссылке."""
    from urllib.parse import urlparse
    try:
        u = urlparse(url if "://" in url else "https://" + url)
    except Exception:
        return {"type": "other", "url": url}
    if (u.hostname or "").lower() not in X_HOSTS:
        return {"type": "other", "url": url}
    p = [x for x in u.path.split("/") if x]
    if len(p) >= 3 and p[0] == "i" and p[1] == "communities" and p[2].isdigit():
        return {"type": "community", "id": p[2], "ts": snow_ts(p[2]), "url": url}
    if len(p) >= 3 and p[1] == "status" and p[2].isdigit() and p[0].lower() not in X_RESERVED:
        return {"type": "tweet", "handle": p[0].lower(), "id": p[2], "ts": snow_ts(p[2]), "url": url}
    if len(p) >= 1 and p[0].lower() not in X_RESERVED and re.fullmatch(r"[A-Za-z0-9_]{1,15}", p[0]):
        return {"type": "account", "handle": p[0].lower(), "url": url}
    return {"type": "other", "url": url}


def _norm(s_: str) -> str:
    return re.sub(r"[^a-z0-9]", "", str(s_ or "").lower())


def named_as_coin(handle: str, sym: str, name: str) -> bool:
    h = _norm(handle)
    for w in ("official", "token", "coin", "sol"):
        h = h.replace(w, "")
    for t in {_norm(sym), _norm(name)}:
        for w in ("official", "token", "coin"):
            t = t.replace(w, "")
        if len(t) >= 3 and (t in h or (len(h) >= 3 and h in t)):
            return True
    return False


def meta_links(mint: str, left: float) -> dict:
    """Ссылки из метаданных самой монеты (json_uri): twitter / telegram / website."""
    uri = None
    t0 = time.time()
    try:
        if RPC_NAME == "Helius":
            r = requests.post(SOLANA_RPC, json={"jsonrpc": "2.0", "id": 1, "method": "getAsset", "params": {"id": mint}},
                              headers=UA, timeout=max(1.0, left))
            uri = ((((r.json() or {}).get("result") or {}).get("content") or {}).get("json_uri"))
        if not uri:
            pda = find_pda([b"metadata", b58dec(META_PROG), b58dec(mint)], META_PROG)
            for acc in (pda, mint):                    # Metaplex, затем Token-2022 (метаданные в самой монете)
                if not acc or time.time() - t0 > left:
                    break
                r = requests.post(SOLANA_RPC, json={"jsonrpc": "2.0", "id": 1, "method": "getAccountInfo",
                                                    "params": [acc, {"encoding": "base64"}]},
                                  headers=UA, timeout=max(1.0, left - (time.time() - t0)))
                d = (((r.json() or {}).get("result") or {}).get("value") or {}).get("data")
                if d:
                    m = re.search(rb"(https?://|ipfs://|ar://)[\x21-\x7e]{6,200}", base64.b64decode(d[0]))
                    if m:
                        uri = m.group(0).decode()
                        break
        if not uri:
            return {}
        if uri.startswith("ipfs://"):
            uri = "https://ipfs.io/ipfs/" + uri[7:]
        elif uri.startswith("ar://"):
            uri = "https://arweave.net/" + uri[5:]
        rest = left - (time.time() - t0)
        if rest < 0.5:
            return {"err": "таймаут"}
        j = requests.get(uri, headers=UA, timeout=rest).json()
        ext = j.get("extensions") if isinstance(j.get("extensions"), dict) else {}
        g = lambda *ks: next((str(v) for k in ks for v in (j.get(k), ext.get(k)) if v and isinstance(v, str)), "")   # noqa: E731
        return {"x": g("twitter", "x"), "tg": g("telegram"), "site": g("website", "site")}
    except Exception as e:
        return {"err": type(e).__name__}


def soc_seen_load() -> dict:
    if not SOC_SEEN:
        try:
            with open(SOC_SEEN_FILE, "r", encoding="utf-8") as f:
                SOC_SEEN.update(json.load(f))
        except Exception:
            pass
    return SOC_SEEN


def soc_seen_save() -> None:
    try:
        with _SOC_LOCK:
            tmp = SOC_SEEN_FILE + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(SOC_SEEN, f, ensure_ascii=False)
            os.replace(tmp, SOC_SEEN_FILE)
    except Exception as e:
        log(f"{SOC_SEEN_FILE}: {e}")


def coin_state(data: dict, a: str) -> str:
    cs = [c for c in data["coins"].values() if c["address"] == a]
    if any(c.get("dead") for c in cs):
        return "умерла"
    if cs:
        return f"×{float(cs[0].get('now') or 1):.1f}"
    x = data["universe"].get(a) or {}
    if x.get("dead") or (x.get("mc_last") is not None and float(x["mc_last"]) < END_MCAP):
        return "умерла"
    if x.get("mc_last") and x.get("mc_first"):
        return f"×{float(x['mc_last']) / float(x['mc_first']):.1f}"
    return "?"


def social_check(coin: dict, data: dict) -> dict:
    """Соцсети монеты: DexScreener (ссылки уже загружены) + метаданные монеты. Всё считается из самой ссылки."""
    t0 = time.time()
    a, sym, name = coin["address"], str(coin.get("symbol") or ""), str(coin.get("name") or "")
    xs, tgs, sites = [], [], []
    for t, u in coin.get("soc_urls") or []:
        (xs if t in ("twitter", "x") else tgs if t == "telegram" else sites).append(u)
    sites += list(coin.get("site_urls") or [])
    m = meta_links(a, SOC_TIMEOUT)
    soc = {"err": m.get("err") if not (xs or tgs or sites) and m.get("err") else None}
    xs += [m["x"]] if m.get("x") else []
    tgs += [m["tg"]] if m.get("tg") else []
    sites += [m["site"]] if m.get("site") else []
    for u in list(sites):                              # сайт, который на деле ссылка на X / Telegram
        if any(h in u.lower() for h in ("x.com/", "twitter.com/")):
            sites.remove(u)
            xs.append(u)
        elif "t.me/" in u.lower():
            sites.remove(u)
            tgs.append(u)
    fam = famous()
    xk = next((x_kind(u) for u in xs if x_kind(u)["type"] != "other"), x_kind(xs[0]) if xs else None)
    soc.update(x=xk, tg=tgs[0] if tgs else "", site=sites[0] if sites else "", sec=round(time.time() - t0, 1))
    if xk and xk.get("handle"):
        soc["named"] = xk["type"] == "account" and named_as_coin(xk["handle"], sym, name)
        if xk["handle"] in fam:
            soc["famous"] = xk["handle"]
            soc["famous_kind"] = "fake" if xk["type"] == "account" else "narr"
    # повторы ссылок
    keys = []
    if xk:
        if xk["type"] == "account":
            keys.append(("x:" + xk["handle"], "этот X|был"))
        elif xk["type"] == "tweet" and soc.get("famous_kind") != "narr":
            keys.append(("tw:" + xk["id"], "этот твит|был"))
        elif xk["type"] == "community":
            keys.append(("cm:" + xk["id"], "это X-сообщество|было"))
    if tgs:
        p = re.sub(r"^https?://(www\.)?(t\.me|telegram\.me)/", "", tgs[0].lower()).strip("/").split("?")[0]
        if p:
            keys.append(("tg:" + p, "этот Telegram|был"))
    if sites:
        from urllib.parse import urlparse
        dom = (urlparse(sites[0] if "://" in sites[0] else "https://" + sites[0]).hostname or "").lower().removeprefix("www.")
        if dom and dom not in SITE_GENERIC and not dom.endswith(tuple("." + g for g in SITE_GENERIC)):
            keys.append(("site:" + dom, "этот сайт|был"))
    seen = soc_seen_load()
    cr = (coin.get("hold") or {}).get("creator")
    reused, clone = [], None
    with _SOC_LOCK:
        for k, word in keys:
            prev = [p for p in seen.get(k) or [] if p[0] != a]
            if prev and not reused and not clone:
                same_theme = all(_norm(p[1]) == _norm(sym) or (_norm(p[2]) and _norm(p[2]) == _norm(name)) for p in prev)
                diff_cr = all(p[3] and cr and p[3] != cr for p in prev)
                if same_theme and diff_cr:
                    clone = prev[-1][1]
                else:
                    reused = [(word, p[1], coin_state(data, p[0])) for p in prev[-5:]]
                    soc["reused_n"] = len(prev)
            lst = seen.setdefault(k, [])
            if not any(p[0] == a for p in lst):
                lst.append([a, sym, name, cr or "", round(time.time())])
                del lst[:-30]
    soc["reused"], soc["clone_sym"] = reused, clone
    soc_seen_save()
    return soc


def soc_age(ts: float | None) -> str:
    if not ts:
        return ""
    m = (time.time() - ts) / 60
    ago = f"{m:.0f} мин назад" if m < 60 else (f"{m / 60:.0f} ч назад" if m < 48 * 60 else f"{m / 1440:.0f} дн. назад")
    return datetime.fromtimestamp(ts).strftime("%d.%m") + ", " + ago


def soc_flags(soc: dict | None) -> list[tuple[str, str]]:
    """[(уровень 🔴/🟡/📰/👯, текст)] — флаги соцсетей."""
    if not soc:
        return []
    out = []
    if soc.get("famous_kind") == "fake":
        out.append(("🔴", f"фейк: чужой аккаунт @{soc['famous']}"))
    if soc.get("reused"):
        w, verb = (soc["reused"][0][0] + "|был").split("|")[:2]
        n = int(soc.get("reused_n", len(soc["reused"])))
        mw = "монеты" if n % 10 == 1 and n % 100 != 11 else "монет"
        out.append(("🔴", f"{w} уже {verb} у {n} {mw}: "
                          + ", ".join(f"${s_} ({st})" for _, s_, st in soc["reused"][:3])))
    if soc.get("clone_sym"):
        out.append(("👯", f"ссылка как у клона ${soc['clone_sym']}"))
    if soc.get("famous_kind") == "narr":
        out.append(("📰", f"нарратив: твит @{soc['famous']}"))
    if soc.get("named"):
        out.append(("🟡", "аккаунт назван как монета — обычно создан под запуск"))
    if not soc.get("err") and not soc.get("x") and not soc.get("tg") and not soc.get("site"):
        out.append(("🟡", "нет ни одной соцсети"))
    return out


def soc_line(soc: dict | None) -> str:
    if soc is None:
        return ""
    if soc.get("err") and not soc.get("x") and not soc.get("tg") and not soc.get("site"):
        return "❔ соцсети не загрузились"
    xk = soc.get("x")
    if not xk:
        xs = "X ❌"
    elif xk["type"] == "account":
        xs = f"X: аккаунт @{xk['handle']}" + (" (назван как монета)" if soc.get("named") else "")
    elif xk["type"] == "tweet":
        xs = f"X: твит @{xk['handle']}" + (f" от {soc_age(xk.get('ts'))}" if xk.get("ts") else "")
    elif xk["type"] == "community":
        xs = "X-сообщество" + (f" создано {soc_age(xk.get('ts')).split(', ', 1)[-1]}" if xk.get("ts") else "")
    else:
        xs = "X: другая ссылка"
    return f"🔗 {xs} · TG {'✅' if soc.get('tg') else '❌'} · сайт {'✅' if soc.get('site') else '❌'}"


def social_for(coin: dict, data: dict) -> None:
    if "soc" in coin:
        return
    try:
        coin["soc"] = social_check(coin, data)
    except Exception as e:
        coin["soc"] = {"err": type(e).__name__}
    log(f"🔗 {coin.get('symbol')}: {soc_line(coin['soc'])}"
        + "".join(f" · {ic} {t}" for ic, t in soc_flags(coin["soc"])))


def near_line(coin: dict) -> str:
    """Инсайдеры / бандл / кластер у порога (15–20%) — 🔴 (выше порога — уже блок)."""
    hc, r = coin.get("hold") or {}, coin.get("clu") or {}
    lo = 15.0
    if hc.get("insider_pct") is not None and lo <= float(hc["insider_pct"]) <= INSIDER_BLOCK:
        return f"инсайдеры держат {float(hc['insider_pct']):.0f}% — близко к порогу"
    if r.get("max_pct") is not None and lo <= float(r["max_pct"]) <= CLUSTER_BLOCK:
        return f"связанные кошельки держат {float(r['max_pct']):.0f}% — близко к порогу"
    still = float(r.get("bundle_pct") or 0) * float(r.get("bundle_hold") or 0) / 100
    if lo <= still <= BUNDLE_BLOCK:
        return f"бандл ещё держит {still:.0f}% — близко к порогу"
    return ""


def verdict(coin: dict, data: dict) -> tuple[str, str]:
    """Вывод про безопасность (не про рост): 🟢 чисто / 🟡 есть вопросы / 🔴 опасно — одна главная причина."""
    if coin.get("red"):
        return "🔴", coin["red"]
    if (coin.get("fake") or {}).get("orig"):
        return "🔴", f"похоже на подделку, оригинал: ${coin['fake'].get('sym')} {coin['fake']['orig']}"
    if coin.get("flux_risk"):
        return "🔴", "пул не сожжён (fluxbeam) — создатель может забрать ликвидность"
    fl = soc_flags(coin.get("soc"))
    red = [t for ic, t in fl if ic == "🔴"]
    if red:
        return "🔴", red[0]
    if (nl := near_line(coin)):
        return "🔴", nl
    fr, fy = flow_flags(coin)
    if fr:
        return "🔴", fr
    if fy:
        return "🟡", fy
    if ((coin.get("clu") or {}).get("kol") or {}).get("gift"):
        return "🟡", "KOL получил монету бесплатно — похоже на рекламу"
    rl, lvl = reward_line(coin)
    if lvl == "🟡":
        return "🟡", rl.replace("🎁 ", "")
    if (bv := botvol_line(coin)):
        return "🟡", bv
    yel = [t for ic, t in fl if ic == "🟡"]
    if yel:
        return "🟡", yel[0]
    soc, r, hc = coin.get("soc"), coin.get("clu"), coin.get("hold") or {}
    if soc is not None and soc.get("err") and not soc.get("x") and not soc.get("tg") and not soc.get("site"):
        return "🟡", "соцсети не загрузились"
    if (r or {}).get("err"):
        return "🟡", "связи кошельков не загрузились"
    if hc.get("insider_pct") is None and hc.get("insiders") is None:
        return "🟡", "нет данных RugCheck об инсайдерах"
    return "🟢", ""


def verdict_head(coin: dict, data: dict) -> str:
    ic, why = verdict(coin, data)
    e = html.escape
    return {"🟢": "🟢 <b>Чисто</b> — явных признаков скама нет", "🟡": f"🟡 <b>Есть вопросы</b> — {e(why)}",
            "🔴": f"🔴 <b>Опасно</b> — {e(why)}"}[ic]


def _mentions_word(n: int) -> str:
    return "упоминание" if n % 10 == 1 and n % 100 != 11 else (
        "упоминания" if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14 else "упоминаний")


def simple_caption(coin: dict, data: dict) -> str:
    """Карточка за 5 секунд (задание 23): вывод словами + до 4 строк. «Подробнее» — все проверки."""
    e = html.escape
    x = data["universe"].get(coin["address"]) or {}
    hc = coin.get("hold") or {}
    age = coin.get("age_h_at")
    if age is not None:
        age = float(age) + (time.time() - float(coin.get("ts") or time.time())) / 3600
    age_s = "" if age is None else (f"{age * 60:.0f} мин" if age < 1 else f"{age:.0f} ч" if age < 48 else f"{age / 24:.0f} дн.")
    src = source_label(coin) or ("📣 группа" if coin.get("posts") else "📈 рынок")
    l1 = f"<b>${e(str(coin.get('symbol')))}</b> — {e(str(coin.get('name'))[:40])} · {src}" + (f" · {age_s}" if age_s else "")
    mc0, now_m, mx = float(coin.get("mcap_at") or 0), float(coin.get("now") or 1), float(coin.get("max") or 1)
    hn = x.get("hl") or hc.get("holders")
    hd = coin.get("h_hour") or h_hour_of(data, coin["address"])
    lq = coin.get("liq_last") or coin.get("liq_at")
    l2 = (f"Кап {_k(mc0 * now_m)} · ликвидность {_k(lq) if lq else '❔ не загрузилась'}"
          + (f" · холдеров {int(hn)}" + (f" ({int(hd):+d} за час)" if hd else "") if hn else ""))
    if coin.get("dead"):
        l2 += " · " + e(status_line(coin))
    elif coin.get("card_mid") and (abs(now_m - 1) >= 0.05 or mx >= 1.1):
        l2 += f" · ×{now_m:.1f} от карточки, пик ×{mx:.1f}"
    l3 = e(soc_line(coin.get("soc")))
    nm = chat_mentions(data, coin)
    l4 = f"💬 в чатах: {nm} {_mentions_word(nm)} · 🧠 свои кошельки: {len(own_buyers(coin))}"
    if (dl_ := dev_line(coin)):
        l4 += " · " + dl_
    if (kl := kol_line(coin)):
        l4 += "\n" + e(kl)
    head = verdict_head(coin, data)
    if (al := act2_line(coin, data)):
        l2 += "\n" + e(al)
    for extra in (wallets_line(data, coin), caller_line(data, coin), insiders_line(coin), reward_line(coin)[0],
                  ("📰 волна новости: $" + coin["news"]) if coin.get("news") else ""):
        if extra and extra not in l4:
            l4 += "\n" + e(extra)
    d70 = "\n".join(e(x) for x in dip70_lines(data, coin) + dip39_lines(coin)
                     + ([f"🚀 {coin['rise']}"] if coin.get("rise") else []) + ([coin["corridor"]] if coin.get("corridor") else []))
    try:
        l4 += "\n" + e(narrative_line(data, coin))       # задание 36: сила нарратива цифрами
    except Exception:
        pass
    out = "\n".join(s_ for s_ in (head, d70, l1, l2, l3, l4) if s_)
    if coin.get("expanded"):
        det = details_lines(coin, data)
        room = 1000 - len(out) - 2
        body = ""
        for ln in det:
            if len(body) + len(ln) + 1 > room:
                body += "\n…"
                break
            body += "\n" + ln
        out += "\n" + body
    return out


def export_24(c: dict, data: dict) -> list:
    """Экспорт заданий 23–24: вывод, ферма, свежие, покупки/продажи, ликвидность/капа, бандл раздали, соцсети."""
    if not c.get("card_mid") and c.get("level") != "blocked":
        return [""] * 60
    r, soc = c.get("clu") or {}, c.get("soc") or {}
    xk = soc.get("x") or {}
    ic, why = verdict(c, data) if c.get("card_mid") else ("", c.get("block") or "")
    b, s_ = c.get("buys_h1_at"), c.get("sells_h1_at")
    liq, mc = float(c.get("liq_at") or 0), float(c.get("mcap_at") or 0)
    bt = r.get("bundle_transferred")
    nd = "нет данных"
    return [{"🟢": "чисто", "🟡": "вопросы", "🔴": "опасно"}.get(ic, "блок" if c.get("level") == "blocked" else ""), why,
            (f"{r['farm_n']} ({r.get('farm_via') or str(r.get('farm_src') or '')[:6]})" if r.get("farm_total") is not None else nd),
            r.get("farm_pct", nd) if r.get("farm_total") is not None else nd,
            r.get("fresh_pct") if r.get("fresh_pct") is not None else nd,
            round(int(b) / max(1, int(s_ or 0)), 1) if b is not None else nd,
            round(liq / mc, 2) if mc else nd,
            "да" if bt else ("нет" if bt is False else nd),
            {"account": "аккаунт", "tweet": "твит", "community": "сообщество", "other": "другая ссылка"}.get(xk.get("type"), "нет" if soc and not soc.get("err") else nd),
            xk.get("handle", ""), soc_age(xk.get("ts")) if xk.get("ts") else "",
            "да" if soc.get("tg") else "нет", "да" if soc.get("site") else "нет",
            "да" if soc.get("named") else "нет", soc.get("reused_n", 0),
            (f"{soc['famous']} ({'фейк' if soc.get('famous_kind') == 'fake' else 'твит'})" if soc.get("famous") else ""),
            r.get("fee_ratio", nd), r.get("terminal_share") if r.get("terminal_share") is not None else
            ("нет списка терминалов" if r.get("flow_tx") else nd), r.get("micro_share", nd),
            (dev_line(c).replace("🏭 создатель ", "") or (str((r.get("dev") or {}).get("n")) + ("+" if (r.get("dev") or {}).get("more") else ""))
             if (r.get("dev") or {}).get("n") is not None or (r.get("dev") or {}).get("span") else nd),
            ", ".join((r.get("kol") or {}).get("hold") or []), ", ".join((r.get("kol") or {}).get("bought") or []),
            ", ".join((r.get("kol") or {}).get("gift") or []), c.get("mkt_score", ""), c.get("mkt_rank", ""),
            *export_32(c, data)]


def export_32(c: dict, data: dict) -> list:
    """Экспорт заданий 29–32: источник, режим, поддельный CA, колер, откат 70%, мои кошельки."""
    fk, d = c.get("fake") or {}, c.get("dip70") or {}
    xc = caller_of(data, c)
    ws = wallets_state(data, c["address"])
    return [re.sub(r"^\W+\s*", "", source_label(c) or str(c.get("src") or "")), "card" if c.get("card_mid") else "block",
            ("да" if fk.get("orig") else "нет") if "fake" in c else "нет данных", fk.get("orig", ""),
            c.get("x_caller") or (xc or {}).get("author", ""),
            datetime.fromtimestamp(c.get("caller_time") or (xc or {}).get("ts")).strftime("%d.%m %H:%M")
            if (c.get("caller_time") or xc) else "", c.get("mc_at_call", ""),
            d.get("pct", ""), d.get("hold_min", ""), d.get("buyers", ""), d.get("vol", ""), d.get("hd", ""),
            ", ".join(ws["in"]), ", ".join(ws["out"]), *_narr_cells(c, data), *dip39_export(c, data),
            insiders_share(c) if insiders_share(c) is not None else "", (c.get("reward") or {}).get("token", ""),
            (c.get("reward") or {}).get("fee", ""), "да" if (c.get("reward") or {}).get("can_change") else "",
            c.get("quote") or ""]


def _narr_cells(c: dict, data: dict) -> list:
    try:
        n = c.get("narr_info") or narrative_info(data, c)
    except Exception:
        return [""] * 9
    return [n["att15"], n["att60"], "да" if n["att_up"] else "нет", n["orig"], n["meta"], "да" if n["meta_grown"] else "нет",
            "нет данных", n["x"], n["caller"]]


def silent_csv(data: dict) -> str:
    """Тихая запись (mode=silent) — отдельным файлом рядом с экспортом."""
    path = "тихая_запись.csv"
    with open(path, "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["mode", "тип", "адрес", "тикер", "время", "источник", "капа", "max_x", "сейчас_x", "hit_40", "hit_minutes",
                    "умерла"])
        for r in sorted((data.get("silent") or {}).values(), key=lambda r: r["ts"]):
            w.writerow(["silent", SILENT_TYPES.get(r["type"], r["type"]), r["a"], r.get("sym"),
                        datetime.fromtimestamp(r["ts"]).strftime("%d.%m %H:%M"), r.get("src"), round(float(r.get("mc") or 0)),
                        r.get("mx"), r.get("now", ""), r.get("hit") or ("ждём" if time.time() - r["ts"] < 86400 else "нет"),
                        r.get("hit_min", ""), "да" if r.get("dead") else "нет"])
    return path


def details_lines(coin: dict, data: dict) -> list[str]:
    """«Подробнее»: все проверки (mint/freeze, пул, топ-10, инсайдеры, бандл, кластеры, ферма, ИИ, соцсети)."""
    e = html.escape
    hc, r = coin.get("hold") or {}, coin.get("clu") or {}
    cs = checks(coin, data)
    n = [c for c in cs if c["ok"] is not None]
    out = [f"<i>проверок пройдено {sum(1 for c in n if c['ok'])} из {len(n)}</i>"]
    out.append("✅ нельзя допечатать и заморозить" if hc and not hc.get("mint") and not hc.get("freeze")
               else ("❌ можно допечатать или заморозить" if hc else "❔ mint/freeze: нет данных"))
    lp = hc.get("lp") or {}
    if is_pump(coin):
        out.append("✅ пул pump.fun / Bonk — ликвидность сжигается сама")
    elif lp.get("locked") is not None:
        out.append(f"{'✅' if float(lp['locked']) >= LP_LOCK_MIN else '❌'} пул сожжён/заблокирован на {float(lp['locked']):.0f}%")
    liq, mc = float(coin.get("liq_at") or 0), float(coin.get("mcap_at") or 0)
    if mc:
        out.append(f"💧 ликвидность {liq / mc * 100:.0f}% капы")
    if hc.get("top10") is not None:
        out.append(f"👥 топ-10 держат {float(hc['top10']):.0f}%, крупнейший {float(hc.get('top1') or 0):.0f}%")
    out += [e(w_) for w_ in coin.get("warns") or []]
    out.append(e(insider_line(coin)).replace(".0%", "%"))
    if hc.get("creator_pct") is not None:
        out.append(f"🧑 создатель держит {float(hc['creator_pct']):.0f}%")
    out.append(e(cluster_line(r)) if r else "❔ связи: нет данных")
    if (fl := farm_line(r)):
        out.append(e(fl))
    nets = hc.get("networks") or {}
    if nets.get("wallets"):
        out.append(f"🐀 RugCheck: {nets['wallets']} кошельков в {nets.get('n')} сетях переводов (крупнейшая {nets.get('max')})")
    b, s_ = coin.get("buys_h1_at"), coin.get("sells_h1_at")
    if b is not None:
        out.append(f"⚡ за час {int(b)} покупок / {int(s_ or 0)} продаж")
    if r.get("micro_share") is not None:
        out.append(f"🪙 покупок меньше ${MICRO_USD:g}: {r['micro_share']}%"
                   + (f" · комиссии {r['fee_ratio']:.3g}% объёма (в среднем ${r['fee_avg_usd']:.3f} за сделку)"
                      if r.get("fee_ratio") is not None else ""))
    if r.get("terminal_share") is not None:
        out.append(f"👤 живые трейдеры: {r['terminal_share']}% покупок через терминалы")
    if (dv := dev_line(coin)):
        out.append(dv)
    for c in [c for c in cs if c["ok"] is False][:5]:
        out.append("❌ " + e(c["t"][:110]))
    soc = coin.get("soc") or {}
    xk = soc.get("x") or {}
    if xk.get("url"):
        out.append("🔗 X: " + e(xk["url"][:80]))
    for ic, t in soc_flags(soc):
        out.append(f"{ic} {e(t)}")
    if soc.get("tg"):
        out.append("✈️ " + e(soc["tg"][:80]))
    if soc.get("site"):
        out.append("🌐 " + e(soc["site"][:80]))
    out += [e(x) for x in rank_lines(coin)]
    narr = coin.get("narr") or narr_fallback(coin, data)
    if narr:
        out.append("🤖 " + e(narr[:160]))
    out.append(f"<code>{coin['address']}</code>")
    return out


# ===================== ЗАДАНИЕ 21: КАРТОЧКИ — ГРУППА + РЫНОК; ОСТАЛЬНЫЕ ЧАТЫ — СБОР ТЕКСТОВ =====================
MARKET_FEEDS = {"dex:профиль": "профиль", "dex:буст": "буст", "dex:топ-бустов": "буст", "gt:тренд5м": "тренд",
                "gt:тренд1ч": "тренд"}


def market_cards(data: dict, infos: dict) -> int:
    """📈 Рынок: профили (⭐), бусты, тренды. Фильтр — капа от MARKET_CAP_MIN (остальные пороги 0 = выкл.).
    Не больше MARKET_MAX_PER_HOUR в час (при избытке — больший объём за час / ликвидность); одна монета — раз в сутки.
    Не попавшие из-за лимита — в экспорт с skip_reason=«лимит»."""
    if not MARKET_ENABLED:
        return 0
    now = time.time()
    try:
        rank_outcomes(data, infos)
    except Exception as e:
        log(f"рейтинг рынка, итоги: {type(e).__name__} {e}")
    if SIMPLE_MARKET:                                    # задание 38: простой режим — «🚀 пошёл рост»
        try:
            m38_round(data, infos)
        except Exception as e:
            log(f"простой режим рынка: {type(e).__name__} {e}")
    sent = data["meta"].setdefault("market_sent", {})
    if not data["meta"].get("cross50_init"):             # задание 32: монеты, уже бывшие выше $50K, — не «пробой»
        data["meta"]["cross50_init"] = now
        for x in data["universe"].values():
            if float(x.get("mc_last") or 0) >= MARKET_CAP_MIN or float(x.get("max_mc") or 0) >= MARKET_CAP_MIN:
                x["cross50"] = 1.0
    for a in [a for a, t in sent.items() if now - t > 86400]:
        sent.pop(a, None)
    cands = []
    for a, x in data["universe"].items():
        feeds = [f for f in (x.get("feeds") or [x.get("src")]) if f in MARKET_FEEDS]
        inf = infos.get(a)
        if inf and float(inf.get("mcap") or 0) >= MARKET_CAP_MIN and not x.get("cross50"):
            x["cross50"] = now                           # задание 32: впервые выше $50K — карточка А по рейтингу
        in_feed = any(now - float((x.get("seen") or {}).get(f) or 0) < 600 for f in MARKET_FEEDS)
        if not feeds or not inf or a in sent or carded(data, a) or \
                (now - float(x.get("cross50") or 0) > MARKET_WINDOW_MIN * 120 and not in_feed):
            continue                                     # задание 35: кандидат — пробила $50K или сейчас в ленте DexScreener/GT
        mc, liq, age = float(inf.get("mcap") or 0), float(inf.get("liq") or 0), inf.get("age_h")
        if mc < MARKET_CAP_MIN or (MARKET_CAP_MAX and mc > MARKET_CAP_MAX) or (MARKET_LIQ_MIN and liq < MARKET_LIQ_MIN) \
                or (MARKET_AGE_MAX_HOURS and age is not None and age > MARKET_AGE_MAX_HOURS):
            continue
        cands.append((float(inf.get("vol_h1") or 0) / max(1.0, liq), a, x, inf, feeds))
    if not cands:
        return 0
    hour = [t for t in data["meta"].get("market_hour") or [] if now - t < 3600]
    skips = data.setdefault("mkt_skip", {})
    trd = traders_24h([c[3].get("pair") for c in cands])          # задание 27: фальшивые гейнеры — до всех проверок
    keep = []
    for cd in cands:
        inf = cd[3]
        tr, tx = (trd.get(inf.get("pair")) or (0, None, None))[1:3]
        why = fake_gainer(float(inf.get("mcap") or 0), tr, tx)
        if why:
            sent[cd[1]] = now                                       # сутки не смотрим
            s_ = skips.setdefault(cd[1], {"first": now, "n": 0})
            s_.update(ts=now, sym=inf.get("symbol"), mcap=inf.get("mcap"), liq=inf.get("liq"), vol_h1=inf.get("vol_h1"),
                      feeds=sorted({MARKET_FEEDS[f] for f in cd[4]}), reason="мало трейдеров", price=inf.get("price"),
                      why=why)
            s_["n"] += 1
            log(f"📈 рынок {inf.get('symbol')}: не шлю — {why}")
        else:
            keep.append(cd)
    cands = keep
    # задание 28: копим кандидатов, раз в 15 мин — рейтинг «живой рост», карточки только 1–2 лучшим
    pool = data["meta"].setdefault("mkt_pool", {})
    for _, a, x, inf, feeds in cands:
        pool[a] = {"inf": {k: v for k, v in inf.items() if k != "pairs"}, "feeds": feeds, "ts": now}
    for a in [a for a, p in pool.items() if now - p["ts"] > MARKET_WINDOW_MIN * 60 * 2]:
        pool.pop(a, None)
    n = 0
    if now - float(data["meta"].get("mkt_window") or 0) >= MARKET_WINDOW_MIN * 60:
        data["meta"]["mkt_window"] = now
        n = rank_window(data, pool, hour)
        pool.clear()
    if len(skips) > 5000:
        for k in sorted(skips, key=lambda k: skips[k]["ts"])[:1000]:
            skips.pop(k, None)
    return n


def source_label(coin: dict) -> str:
    k = coin.get("kind")
    if k == "manual":
        return f"🐦 X: @{coin['x_caller']}" if coin.get("x_caller") else "👤 вручную"
    if k == "dip70":
        return "🪃 откат 70%"
    if k == "rise":
        return "🚀 пошёл рост" + (" · 📰 волна новости" if coin.get("news") else "")
    if k == "wave2":
        return "🔔 второй виток"
    if k == "corridor":
        return "🧱 коридор после пика"
    if k == "wallets":
        return "🧠 мои кошельки вошли"
    if k == "market" and coin.get("mkt_score") is not None:
        return f"📈 пробила {_k(MARKET_CAP_MIN)} · рейтинг {float(coin['mkt_score']):.0f}/100"
    if coin.get("kind") == "market":
        if coin.get("mkt_score") is not None:
            return f"📈 рынок · рейтинг {float(coin['mkt_score']):.0f}/100"
        return "📈 рынок (" + "/".join(coin.get("feeds") or ["тренд"]) + ")"
    if coin.get("kind") == "main":
        return "📣 " + (group_of(coin) or "группа")
    return ""


def chat_mentions(data: dict, coin: dict) -> int:
    """Сколько раз монету кидали в остальных чатах папки (не главная группа) — строка «💬 упоминаний в чатах: N»."""
    return sum(1 for m in (data.get("mentions") or {}).get(coin["address"]) or [] if not is_main(m.get("chat", "")))


# ----- сбор текстов для обучения: knowledge_raw/knowledge_raw_ГГГГ-ММ-ДД.txt -----
RAW_DIR = "knowledge_raw"
RAW_ON = os.getenv("RAW_TEXTS", "1") == "1"
RAW_KEEP_DAYS = int(env_f("RAW_KEEP_DAYS", 60))
RAW_ZIP_DAYS = int(env_f("RAW_ZIP_DAYS", 7))
RAW_ZIP_MAX_MB = env_f("RAW_ZIP_MAX_MB", 45)
_RAW_SEEN: dict = {}                                # хеш текста → время (дубли в течение 24 ч)
_RAW_LOCK = threading.Lock()
_PHONE = re.compile(r"(?<![\w$])\+?\d[\d\s\-()]{8,}\d(?![\w])")
_EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")
_INVITE = re.compile(r"(?:https?://)?(?:t\.me|telegram\.me|telegram\.dog)/(?:\+|joinchat/)[\w-]+", re.I)


def raw_redact(t: str) -> str:
    """Телефоны, почты и ссылки-приглашения в приватные чаты — [скрыто]. Адреса монет не трогаем."""
    t = _INVITE.sub("[скрыто]", t)
    t = _EMAIL.sub("[скрыто]", t)
    keep = {m.group(0) for m in SOL_RE.finditer(t)}
    return _PHONE.sub(lambda m: m.group(0) if m.group(0) in keep else "[скрыто]", t)


def raw_path(day: str) -> str:
    return os.path.join(RAW_DIR, f"knowledge_raw_{day}.txt")


def raw_save(data: dict, ch: str, ts: float, author: str, text: str) -> bool:
    """Записать сообщение главной группы / папки в файл дня. False — не сохранили (пусто, эмодзи, дубль, коротко)."""
    if not RAW_ON or not (is_main(ch) or ch in FOLDER_CHATS):
        return False
    t = (text or "").strip()
    if not t or not re.search(r"[0-9A-Za-zА-Яа-яЁё]", t):
        return False                                # пусто или одни стикеры/эмодзи
    addrs = [a for a in dict.fromkeys(SOL_RE.findall(t)) if len(a) >= 32]
    tick = list(dict.fromkeys(TICKER_RE.findall(t)))
    if len(t) < 15 and not addrs and not tick:
        return False
    now = time.time()
    h = hash(" ".join(t.lower().split()))
    with _RAW_LOCK:
        if now - _RAW_SEEN.get(h, 0) < 86400:
            return False                            # дубль за сутки
        _RAW_SEEN[h] = now
        if len(_RAW_SEEN) > 200000:
            for k in [k for k, v in _RAW_SEEN.items() if now - v > 86400]:
                _RAW_SEEN.pop(k, None)
        day = datetime.fromtimestamp(ts).strftime("%Y-%m-%d")
        coins = [f"${x}" for x in tick] + addrs
        rec = (f"[{datetime.fromtimestamp(ts).strftime('%H:%M:%S')}] [{ch}]" + (f" [{author}]" if author else "") + "\n"
               + raw_redact(t) + "\n" + (f"монеты: {' / '.join(coins)}\n" if coins else "") + "---\n")
        try:
            os.makedirs(RAW_DIR, exist_ok=True)
            with open(raw_path(day), "a", encoding="utf-8") as f:
                f.write(rec)
        except Exception as e:
            log(f"{RAW_DIR}: {e}")
            return False
        st = data["meta"].setdefault("raw", {}).setdefault(day, {"chats": {}, "coins": {}})
        st["chats"][ch] = st["chats"].get(ch, 0) + 1
        for k in addrs + [f"${x.upper()}" for x in tick]:
            st["coins"][k] = st["coins"].get(k, 0) + 1
    return True


def raw_day_summary(data: dict, day: str) -> None:
    """Итоги дня в конец файла: сообщения по чатам и топ-20 упоминаемых монет (капа сейчас, максимум ×)."""
    st = (data["meta"].get("raw") or {}).get(day)
    if not st or st.get("done"):
        return
    top = sorted(st["coins"].items(), key=lambda kv: -kv[1])[:20]
    addrs = [k for k, _ in top if not k.startswith("$")]
    infos = dex_batch(addrs) if addrs else {}
    lines = [f"\n===== ИТОГИ ДНЯ {day} =====", "Сообщений по чатам:"]
    lines += [f"  {ch}: {n}" for ch, n in sorted(st["chats"].items(), key=lambda kv: -kv[1])]
    lines.append("Топ-20 упоминаемых монет (упоминаний · капа сейчас · максимум × после сигнала):")
    for k, n in top:
        inf = infos.get(k) or {}
        recs = [c for c in data["coins"].values() if c["address"] == k]
        mx = max((float(c.get("max") or 1) for c in recs if not c.get("fake_x")), default=None)
        sym = inf.get("symbol") or (recs[0].get("symbol") if recs else "")
        lines.append(f"  {k}{' $' + str(sym) if sym and not k.startswith('$') else ''}: {n} · "
                     f"{_k(inf.get('mcap')) if inf else 'нет данных'} · " + (f"×{mx:.1f}" if mx else "—"))
    try:
        with open(raw_path(day), "a", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        st["done"] = True
        log(f"тексты: итоги дня {day} записаны")
    except Exception as e:
        log(f"итоги дня {day}: {e}")


def raw_housekeeping(data: dict) -> None:
    """Итоги прошедших дней, удаление файлов старше 60 дней, перечитывание знания_мемы.txt при изменении."""
    today = datetime.now().strftime("%Y-%m-%d")
    for day in sorted((data["meta"].get("raw") or {})):
        if day < today:
            raw_day_summary(data, day)
    raw = data["meta"].get("raw") or {}
    for day in [d_ for d_ in raw if (datetime.now() - datetime.strptime(d_, "%Y-%m-%d")).days > RAW_KEEP_DAYS]:
        raw.pop(day, None)
    try:
        for fn in os.listdir(RAW_DIR):
            m = re.match(r"knowledge_raw_(\d{4}-\d{2}-\d{2})\.txt$", fn)
            if m and (datetime.now() - datetime.strptime(m.group(1), "%Y-%m-%d")).days > RAW_KEEP_DAYS:
                os.remove(os.path.join(RAW_DIR, fn))
                log(f"тексты: удалён старый файл {fn}")
    except FileNotFoundError:
        pass
    try:                                            # знания_мемы.txt поменяли — подхватываем без перезапуска
        mt = os.path.getmtime(KB_FILE)
        if data["meta"].get("kb_mtime") != mt:
            if data["meta"].get("kb_mtime") is not None:
                log(f"знания обновлены: {sum(1 for ln in _read(KB_FILE).split(chr(10)) if ln.strip())} строк")
            data["meta"]["kb_mtime"] = mt
    except OSError:
        pass


def hit40_daily(data: dict) -> None:
    """Раз в сутки — сводка hit_40 по видам карточек (задание 20, п. 6.4)."""
    today = datetime.now().strftime("%Y-%m-%d")
    if data["meta"].get("hit_daily") == today:
        return
    data["meta"]["hit_daily"] = today
    now = time.time()
    first: dict = {}
    for c in data["coins"].values():
        if c.get("card_mid") and now - float(c.get("card_ts") or 0) < 86400 and \
                (c["address"] not in first or c["card_ts"] < first[c["address"]]["card_ts"]):
            first[c["address"]] = c
    if not first:
        return
    parts = []
    kinds = [("📈 рынок", lambda c: c.get("kind") == "market"), ("🪃 откат 70%", lambda c: c.get("kind") == "dip70"),
             ("🧠 мои кошельки", lambda c: c.get("kind") == "wallets"), ("👤 вручную", lambda c: c.get("kind") == "manual")]
    kinds += [(f"📣 {g}", (lambda g: lambda c: c.get("kind") == "main" and is_main(g) and group_of(c) == g)(g))
              for g in sorted({group_of(c) for c in first.values() if c.get("kind") == "main"} - {""})]
    for name, f_ in kinds:
        g = [c for c in first.values() if f_(c)]
        if g:
            h = sum(1 for c in g if c.get("hit_40") == "да")
            w = sum(1 for c in g if c.get("hit_40") not in ("да", "нет"))
            parts.append(f"{name}: {len(g)} карточек, hit_40 — {h} ({h * 100 // len(g)}%)" + (f", ждём {w}" if w else ""))
    send("📊 За сутки (что раньше: +40% или −25% от цены карточки): " + " | ".join(parts), silent=True)


def raw_loop(data: dict) -> None:
    while True:
        wk = datetime.now().strftime("%G-%V")
        if datetime.now().weekday() == 6 and datetime.now().hour >= 20 and data["meta"].get("calib_week") != wk:
            data["meta"]["calib_week"] = wk               # воскресенье вечером — недельные сводки
            for fn in (rank_calib, silent_week, callers_week, chats_rating):
                try:
                    send(fn(data))
                except Exception as e:
                    log(f"{fn.__name__}: {type(e).__name__} {e}")
            try:
                found_week(data)
            except Exception as e:
                log(f"found_week: {type(e).__name__} {e}")
        today = datetime.now().strftime("%Y-%m-%d")
        if SIMPLE_MARKET and datetime.now().hour >= 9 and data["meta"].get("m38_day") != today:
            data["meta"]["m38_day"] = today              # задание 38: «📊 Рынок за сутки»
            try:
                send(m38_daily(data))
                m38_csv(data)
            except Exception as e:
                log(f"рынок за сутки: {type(e).__name__} {e}")
        if time.time() - float(data["meta"].get("tm_hour") or 0) >= 3600:
            data["meta"]["tm_hour"] = time.time()
            tm_hourly()
        for fn in (raw_housekeeping, hit40_daily):
            try:
                fn(data)
            except Exception as e:
                log(f"{fn.__name__}: {type(e).__name__} {e}")
        time.sleep(60)


def raw_zip(days: int) -> list[str]:
    """Архив .zip за последние N дней; больше 45 МБ — на части."""
    import zipfile
    files = []
    for k in range(days):
        p = raw_path((datetime.now() - __import__("datetime").timedelta(days=k)).strftime("%Y-%m-%d"))
        if os.path.exists(p):
            files.append(p)
    if not files:
        return []
    parts, cur, size = [], [], 0
    lim = RAW_ZIP_MAX_MB * 1024 * 1024
    for p in sorted(files):
        s_ = os.path.getsize(p) // 4 + 1            # текст в zip сжимается примерно в 4 раза
        if cur and size + s_ > lim:
            parts.append(cur)
            cur, size = [], 0
        cur.append(p)
        size += s_
    if cur:
        parts.append(cur)
    out = []
    for i, grp in enumerate(parts, 1):
        name = os.path.join(RAW_DIR, f"тексты_{days}дн" + (f"_часть{i}" if len(parts) > 1 else "") + ".zip")
        with zipfile.ZipFile(name, "w", zipfile.ZIP_DEFLATED) as z:
            for p in grp:
                z.write(p, os.path.basename(p))
        out.append(name)
    return out


def tg_doc(path: str, caption: str = "") -> bool:
    if not BOT_TOKEN or not CHAT_ID:
        return False
    LIMITS["telegram"].wait()
    try:
        with open(path, "rb") as f:
            r = requests.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument",
                              data={"chat_id": CHAT_ID, "caption": caption[:900]},
                              files={"document": (os.path.basename(path), f)}, timeout=300)
        j = r.json()
        if not j.get("ok"):
            log(f"❗ Telegram sendDocument: {j.get('error_code')} {j.get('description')}")
        return bool(j.get("ok"))
    except Exception as e:
        log(f"❗ Telegram sendDocument: {type(e).__name__}")
        return False


def raw_send(days: int) -> None:
    parts = raw_zip(days)
    if not parts:
        send(f"📤 Текстов за {days} дн. нет (папка {os.path.abspath(RAW_DIR)}).", silent=True)
        return
    for i, p in enumerate(parts, 1):
        tg_doc(p, f"📤 Тексты за {days} дн." + (f" — часть {i} из {len(parts)}" if len(parts) > 1 else ""))


# ===================== ЗАДАНИЕ 17: СВОИ «УМНЫЕ» КОШЕЛЬКИ — ВХОДЯТ ОТ $50K И ЗАРАБАТЫВАЮТ =====================
# В фоне, на отправку карточек не влияет (задание 20, п. 7) — только строка «🧠 свои: N» и экспорт.
WF_ON = os.getenv("WF", "1") == "1"
WF_MC_MIN = env_f("WF_MC_MIN", 50_000)
WF_MC_MAX = env_f("WF_MC_MAX", 300_000)
WF_MAX_COINS = int(env_f("WF_MAX_COINS", 10))
WF_EVERY = env_f("WF_EVERY", 180)                 # пока в зоне — раз в 3 мин
WF_SLOW_EVERY = env_f("WF_SLOW_EVERY", 600)       # вышла из зоны, но на слежении — раз в 10 мин (видеть продажи)
WF_MIN_USD = env_f("WF_MIN_USD", 100)
WF_WINS = int(env_f("WF_WINS", 2))
WF_DAYS = env_f("WF_DAYS", 14)
WF_HOLD_MIN = env_f("WF_HOLD_MIN", 10)
WF_BOT_TX = int(env_f("WF_BOT_TX", 150))          # больше 150 сделок за сутки — бот
KOL_SOL = env_f("KOL_SOL", 2)                     # «KOL сошлись»: каждый от 2 SOL…
KOL_HOLD_MIN = env_f("KOL_HOLD_MIN", 30)          # …и через 30 мин оба ещё держат
WT_FILE, WALLETS_FILE, AUTO_FILE = "wallet_trades.json", "wallets.json", "auto_wallets.txt"
WT: dict = {}                                     # хеш сделки → [кошелёк, монета, buy/sell, $, капа, время]
AUTO: dict = {}                                   # кошелёк → {wins, fails, avg_mc, avg_x}
_WT_LOCK = threading.Lock()


def wt_load() -> None:
    try:
        with open(WT_FILE, "r", encoding="utf-8") as f:
            WT.update(json.load(f))
    except Exception:
        pass
    for ln in read_list(AUTO_FILE):
        p = ln.split("|")
        if len(p) >= 2 and p[0] == "auto" and SOL_RE.fullmatch(p[1].strip()):
            AUTO[p[1].strip()] = {"line": ln}


def wt_save() -> None:
    with _WT_LOCK:
        cut = time.time() - (WF_DAYS + 2) * 86400
        for h in [h for h, t in WT.items() if t[5] < cut]:
            WT.pop(h, None)
        tmp = WT_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(WT, f)
        os.replace(tmp, WT_FILE)


def _iso(ts: str) -> float:
    try:
        return datetime.strptime(ts[:19], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=__import__("datetime").timezone.utc).timestamp()
    except Exception:
        return time.time()


def wf_poll(a: str, pair: str, supply: float) -> int:
    """Последние сделки пула от $100 (GeckoTerminal) → wallet_trades.json. Повторы по хешу не пишем."""
    j = http_get(f"https://api.geckoterminal.com/api/v2/networks/solana/pools/{pair}/trades"
                 f"?trade_volume_in_usd_greater_than={int(WF_MIN_USD)}")
    n = 0
    for it in (j or {}).get("data") or [] if isinstance(j, dict) else []:
        at = it.get("attributes") or {}
        h, w, kind = at.get("tx_hash"), at.get("tx_from_address"), at.get("kind")
        if not h or not w or kind not in ("buy", "sell") or h in WT or at.get("is_anomalous"):
            continue
        tok = at.get("to_token_address") if kind == "buy" else at.get("from_token_address")
        if tok != a:
            continue
        price = float(at.get("price_to_in_usd") if kind == "buy" else at.get("price_from_in_usd") or 0)
        with _WT_LOCK:
            WT[h] = [w, a, kind, round(float(at.get("volume_in_usd") or 0), 2), round(price * supply), _iso(at.get("block_timestamp") or "")]
        n += 1
    return n


def wf_round(data: dict) -> None:
    """Раз в минуту: какие монеты опросить. В зоне $50–300K — до 10 самых активных раз в 3 мин; бывшие в зоне —
    раз в 10 мин. Ниже по важности, чем основная работа: пауза между запросами."""
    now = time.time()
    wf = data["meta"].setdefault("wf", {})
    pool: dict = {}
    for a, x in data["universe"].items():
        if x.get("pair") and x.get("mc_last") and not x.get("dead"):
            pool[a] = (float(x["mc_last"]), x["pair"], float(x.get("vol_h1") or 0), x.get("liq_last"), float(x.get("supply") or 0))
    for c in data["coins"].values():
        if c.get("card_mid") and not c.get("dead") and c.get("pair") and c["address"] not in pool and c.get("price_at"):
            mc = float(c.get("mcap_at") or 0) * float(c.get("now") or 1)
            pool[c["address"]] = (mc, c["pair"], 0.0, c.get("liq_last"), float(c.get("mcap_at") or 0) / float(c["price_at"]))
    zone = sorted([a for a, v in pool.items() if WF_MC_MIN <= v[0] <= WF_MC_MAX], key=lambda a: -pool[a][2])[:WF_MAX_COINS]
    for a in zone:
        w = wf.setdefault(a, {"zone_ts": now, "last": 0, "samples": []})
        w["pair"], w["supply"] = pool[a][1], pool[a][4] or w.get("supply") or 0
    due = [a for a in zone if now - wf[a]["last"] >= WF_EVERY]
    due += [a for a in wf if a not in zone and a in pool and now - wf[a]["last"] >= WF_SLOW_EVERY][:3]
    for a in wf:
        if a in pool:
            wf[a]["samples"] = (wf[a]["samples"] + [[round(now), round(pool[a][0]), pool[a][3]]])[-400:]
    for a in due:
        w = wf[a]
        w["last"] = now
        if w.get("supply"):
            wf_poll(a, w["pair"], float(w["supply"]))
        time.sleep(2)                                    # бережём общий лимит GeckoTerminal
    for a in [a for a, w in wf.items() if a not in pool and now - w["last"] > 2 * 86400]:
        wf.pop(a, None)


def sustained_peak(samples: list) -> float:
    """Максимальная капа, которая держалась не меньше 10 минут (ликвидность от $15K)."""
    best = 0.0
    for i, (t, mc, liq) in enumerate(samples):
        win = [s_ for s_ in samples[i:] if s_[0] - t <= WF_HOLD_MIN * 60]
        if win[-1][0] - t < WF_HOLD_MIN * 60 - 120 or (liq is not None and float(liq or 0) < 15_000):
            continue
        best = max(best, min(s_[1] for s_ in win))
    return best


def wf_learn(data: dict) -> int:
    """Раз в час: победы и провалы кошельков → wallets.json; авто-список → auto_wallets.txt."""
    now = time.time()
    wf = data["meta"].get("wf") or {}
    by_coin: dict = {}
    for h, (w, a, kind, usd, mc, ts) in list(WT.items()):
        by_coin.setdefault(a, []).append((w, kind, usd, mc, ts))
    stats: dict = {}
    for a, trades in by_coin.items():
        recs = [c for c in data["coins"].values() if c["address"] == a]
        dead = any(c.get("dead") for c in recs) or ((data.get("dips") or {}).get(a) or {}).get("dead") or \
            float((data["universe"].get(a) or {}).get("mc_last") or 1e9) < END_MCAP
        fake = any(c.get("fake_x") or c.get("drained") for c in recs)
        peak = sustained_peak((wf.get(a) or {}).get("samples") or [])
        now_mc = float((data["universe"].get(a) or {}).get("mc_last") or 0)
        creators = {(c.get("hold") or {}).get("creator") for c in recs}
        wall: dict = {}
        for w, kind, usd, mc, ts in trades:
            wall.setdefault(w, []).append((kind, usd, mc, ts))
        for w, tr in wall.items():
            buys = [t for t in tr if t[0] == "buy" and WF_MC_MIN <= t[2] <= WF_MC_MAX and t[1] >= WF_MIN_USD]
            if not buys or w in creators:
                continue
            avg = sum(b[1] * b[2] for b in buys) / sum(b[1] for b in buys)
            t0 = min(b[3] for b in buys)
            sells = [t for t in tr if t[0] == "sell" and t[3] > t0]
            st = stats.setdefault(w, {"wins": [], "fails": []})
            win = False
            if peak >= 3 * avg and not fake:
                held = (min(s_[3] for s_ in sells) - t0) / 60 if sells else (now - t0) / 60
                good = any(s_[2] >= 1.5 * avg for s_ in sells) or (not sells and now_mc >= 2 * avg)
                if good and held >= WF_HOLD_MIN:
                    st["wins"].append({"coin": a, "entry_mc": round(avg), "x": round(peak / avg, 1), "held_min": round(held),
                                       "ts": round(t0)})
                    win = True
            if not win and dead:
                st["fails"].append({"coin": a, "entry_mc": round(avg), "ts": round(t0)})
    cut = now - WF_DAYS * 86400
    for st in stats.values():
        st["wins"] = [x for x in st["wins"] if x["ts"] >= cut]
        st["fails"] = [x for x in st["fails"] if x["ts"] >= cut]
    try:
        with open(WALLETS_FILE, "w", encoding="utf-8") as f:
            json.dump(stats, f, ensure_ascii=False)
    except Exception as e:
        log(f"{WALLETS_FILE}: {e}")
    botc = data["meta"].setdefault("wf_bot", {})
    new_auto = {}
    checks = 0
    for w, st in sorted(stats.items(), key=lambda kv: -len(kv[1]["wins"])):
        if len(st["wins"]) < WF_WINS or len(st["wins"]) <= len(st["fails"]) or w in BAD["wallets"]:
            continue
        if fast_bot(w):                                  # задание 27: «купил-продал за 5 секунд» — бот
            continue
        b = botc.get(w)
        if (b is None or now - b[1] > 86400) and checks < 30:
            r = rpc("getSignaturesForAddress", [w, {"limit": 200}]) or []
            is_bot = len(r) >= 200 and all(s_.get("blockTime") and now - s_["blockTime"] < 86400 for s_ in r) or \
                sum(1 for s_ in r if s_.get("blockTime") and now - s_["blockTime"] < 86400) > WF_BOT_TX
            botc[w] = b = [bool(is_bot), now]
            checks += 1
        if b is None or b[0]:
            continue
        ent = [x["entry_mc"] for x in st["wins"]]
        xs = [x["x"] for x in st["wins"]]
        new_auto[w] = {"wins": len(st["wins"]), "fails": len(st["fails"]), "avg_mc": sum(ent) / len(ent),
                       "avg_x": sum(xs) / len(xs), "last": max(x["ts"] for x in st["wins"]),
                       "line": f"auto|{w}|побед {len(st['wins'])}|средний вход {_k(sum(ent) / len(ent))}|средний ×{sum(xs) / len(xs):.1f}"}
    AUTO.clear()
    AUTO.update(new_auto)
    fl = found_lines()                                   # найденные заданием 32 — не терять
    try:
        with open(AUTO_FILE, "w", encoding="utf-8") as f:
            f.write("# Авто-список «моих» умных кошельков (задание 17): входят от $50K, держат 10+ мин, продают в плюс.\n"
                    "# Пересчёт раз в час; smart_wallets.txt не трогается. found| — задание 32 (из выросших монет).\n"
                    + "\n".join([v["line"] for v in new_auto.values()] + fl) + "\n")
    except Exception as e:
        log(f"{AUTO_FILE}: {e}")
    wt_save()
    log(f"🧠 свои кошельки: сделок {len(WT)}, кошельков с победами {sum(1 for s_ in stats.values() if s_['wins'])}, "
        f"в авто-списке {len(new_auto)}")
    return len(new_auto)


def own_buyers(coin: dict) -> list[tuple[str, float, float]]:
    """Авто-кошельки, купившие ЭТУ монету в зоне $50–300K: [(кошелёк, капа входа, время)]."""
    a = coin["address"]
    out = {}
    for h, (w, aa, kind, usd, mc, ts) in list(WT.items()):
        if aa == a and kind == "buy" and w in AUTO and WF_MC_MIN <= mc <= WF_MC_MAX and usd >= WF_MIN_USD \
                and not fast_bot(w):
            out.setdefault(w, (w, mc, ts))
    return list(out.values())


def own_line(coin: dict) -> str:
    ob = own_buyers(coin)
    if not ob:
        return ""
    mcs = sorted(x[1] for x in ob)
    wins = sum(AUTO[w]["wins"] for w, _, _ in ob if "wins" in AUTO[w])
    return (f"🧠 свои: {len(ob)} — купили «мои» кошельки (входы {_k(mcs[0])}–{_k(mcs[-1])}"
            + (f", раньше ×3+ по {wins} монетам" if wins else "") + ")")


def own_converge(coin: dict) -> bool:
    """«🧠 свои сошлись»: 2+ авто-кошелька купили монету за 30 мин, каждый от $100 (только флаг/экспорт)."""
    ts = sorted(x[2] for x in own_buyers(coin))
    return any(ts[i + 1] - ts[i] <= 1800 for i in range(len(ts) - 1))


def wallets_text() -> str:
    if not AUTO:
        return ("🧠 Авто-кошельков пока нет: нужен кошелёк с 2+ победами за 14 дней (вход на $50–300K, держал 10+ мин, "
                "продал от ×1.5 или держит ×2+). Сделки копятся в wallet_trades.json.")
    out = ["🧠 <b>Свои кошельки</b> (входят от $50K и зарабатывают) — топ-10:"]
    for w, v in sorted(AUTO.items(), key=lambda kv: (-kv[1].get("wins", 0), kv[1].get("fails", 0)))[:10]:
        if "wins" not in v:
            continue
        last = datetime.fromtimestamp(v["last"]).strftime("%d.%m %H:%M")
        out.append(f"• <a href='https://gmgn.ai/sol/address/{w}'>{w[:4]}…{w[-4:]}</a> — побед {v['wins']}, провалов {v['fails']}, "
                   f"средний вход {_k(v['avg_mc'])}, средний ×{v['avg_x']:.1f}, последняя покупка {last}")
    return "\n".join(out)


def wf_loop(data: dict) -> None:
    if not WF_ON:
        return
    wt_load()
    last_learn = 0.0
    while True:
        try:
            wf_round(data)
            if time.time() - last_learn >= 3600:
                last_learn = time.time()
                wf_learn(data)
                try:
                    grow_round(data)                     # задание 32: новые кошельки из выросших монет
                except Exception as e:
                    log(f"новые кошельки: {type(e).__name__} {e}")
                for a in list((data["meta"].get("wf") or {})):
                    if own_converge({"address": a}):     # задание 31: «свои сошлись» — тихая запись
                        silent_add(data, "свои_сошлись", a, None, src="авто-кошельки")
        except Exception as e:
            log(f"свои кошельки: {type(e).__name__} {e}")
        time.sleep(60)


# ===================== ПРОВЕРКА ФИЛЬТРОВ НА ТОКЕНАХ ИЗ ЧАТОВ =====================
# Каждый токен из чатов в момент поста прогоняем через те же фильтры и баллы (без карточки — карточки решает
# обычный разбор), запоминаем и следим 20 дней (TRACK_H): улетел или рагнулся. Кнопка «Фильтры» — верны ли пороги.
CHECK_Q: "queue.Queue" = queue.Queue()
CHECK_SEEN: set = set()


def check_worker(data: dict) -> None:
    while True:
        a, inf, ch, ts, fresh = CHECK_Q.get()
        try:
            if a in data["tgcheck"]:
                continue
            kind = "revival" if (inf.get("age_h") or 0) > MAX_AGE_H else "new"
            c = evaluate(data, a, inf, f"tg:{ch}", {ch: ts}, quiet=True, kind=kind, store="tgcheck")
            c["late"] = not fresh            # догнанный пост: фильтры и цена — на момент запуска, а не поста
        except Exception as e:
            log(f"проверка из чата {a[:8]}: {type(e).__name__} {e}")


_BLOCK_KINDS = (("mint/freeze", "mint/freeze"), ("опасная", "опасные настройки"), ("неизвестна", "ликвидность неизвестна"),
                ("ликвидность", f"ликвидность < {_k(MIN_LIQ)}"), ("покупателей — капа", f"покупателей за час < {MIN_BUYERS_H1}"), ("капа нарисована", "капа ≫ ликвидности"),
                ("держателей", f"держателей < {MIN_HOLDERS}"), ("почти никто", "всё в пуле"), ("ферма ботов", "ферма ботов"),
                ("накрутка", "накрутка объёма"),
                ("опоздали", "🧘 опоздали"))


def block_kind(b: str) -> str:
    return next((lab for key, lab in _BLOCK_KINDS if key in (b or "")), (b or "?")[:25])


def filters_text(data: dict) -> str:
    """По каждому фильтру: сколько токенов он отсеял и что с ними стало потом. Хороший фильтр — много рагов, мало ×2."""
    out = ["🧪 <b>Проверка фильтров</b> (итог от цены в момент проверки, раг — капа ниже " + _k(RUG_MCAP) + ")"]
    for title, cs in (("Токены из твоих чатов (в момент поста, любая капа)", list(data["tgcheck"].values())),
                      ("Сигналы рынка (от " + _k(SIGNAL_MCAP) + ")", [c for c in data["coins"].values() if c.get("src") != "ты"])):
        groups: dict = {}
        for c in cs:
            g = ("⛔ " + block_kind(c["block"])) if c.get("block") else (
                "✅ прошли, карточка" if c.get("card_mid") or c.get("level") in ("hot", "revival", "early") else "✅ прошли, тихо")
            groups.setdefault(g, []).append(c)
        if not groups:
            continue
        out.append(f"\n<b>{title}</b>")
        for g, lst in sorted(groups.items(), key=lambda kv: (not kv[0].startswith("✅"), -len(kv[1]))):
            done = [c for c in lst if outcome(c) != "wait"]
            n = max(1, len(done))
            x2 = sum(outcome(c) in ("x2", "x5") for c in done)
            x5 = sum(outcome(c) == "x5" for c in done)
            rug = sum(outcome(c) == "rug" for c in done)
            out.append(f"{html.escape(g)}: {len(lst)}, с итогом {len(done)} · ×2+ {x2 * 100 // n}% · ×5+ {x5} · "
                       f"раг {rug * 100 // n}%" + (" ⚠️ отсеивает растущие" if g.startswith("⛔") and len(done) >= 5
                                                     and x2 / n >= 0.3 else ""))
    out.append("\nКак читать: у фильтра ⛔ должно быть много рагов и мало ×2. Если ×2+ у 30%+ — фильтр режет хорошие "
               f"монеты (⚠️), порог стоит ослабить. Итог: ×2 и раг видны сразу, «не выросла» — через {TRACK_H / 24:.0f} дн. "
               "Подробно по каждой монете — «Экспорт» (строки с set=chat).")
    return "\n".join(out)


# ===================== TELEGRAM: ЧТЕНИЕ КАНАЛОВ =====================
_LOOK = str.maketrans({"А": "A", "В": "B", "Е": "E", "К": "K", "М": "M", "Н": "H", "О": "O", "Р": "P", "С": "C", "Т": "T",
                       "У": "Y", "Х": "X", "а": "a", "е": "e", "о": "o", "р": "p", "с": "c", "у": "y", "х": "x", "к": "k",
                       "м": "m", "т": "t"})


def fold(s: str) -> str:
    return " ".join(str(s or "").translate(_LOOK).lower().split())


def read_list(path: str) -> list[str]:
    try:
        with open(path, "r", encoding="utf-8-sig") as f:
            return [ln.split("#", 1)[0].strip() for ln in f if ln.split("#", 1)[0].strip()]
    except FileNotFoundError:
        return []


def watch_names() -> list[str]:
    out = []
    for ln in read_list(WATCH_FILE):
        m = re.search(r"(?:t\.me/|@)?([A-Za-z][A-Za-z0-9_]{3,31})/?$", ln)
        if m:
            out.append(m.group(1))
    return list(dict.fromkeys(out))


FOLDER_CHATS: set = set()        # группы папки Telegram (и chats.txt), которые читаем — карточки из каждой


def survivor_ok(x: dict, inf: dict, now: float | None = None) -> bool:
    """Монета сейчас проходит правила «выжившей» (без лимита в час и без ожидания очереди)."""
    now = now or time.time()
    mc = float(inf.get("mcap") or 0)
    if not x.get("first") or now - x["first"] < SURVIVE_MIN * 60 or (inf.get("age_h") or 0) < SURVIVE_AGE_H:
        return False
    if not (WATCH_MC_MIN <= mc <= WATCH_MC_MAX) or (inf.get("liq") or 0) < SURVIVE_LIQ:
        return False
    if x.get("pk") and (mc < SURVIVE_PEAK * float(x["pk"]) or now - float(x.get("pk_ts") or now) > SURVIVE_PEAK_MIN * 60):
        return False
    if inf.get("buys_h1") and (inf.get("sells_h1") or 0) < SURVIVE_SELL * inf["buys_h1"]:
        return False
    h0, hl = x.get("h0"), x.get("hl")
    if h0 and hl and hl != h0 and (hl < SURVIVE_HOLDERS or hl < h0 * (1 + SURVIVE_GROW)):
        return False
    return True


def main_card(data: dict, a: str, inf: dict, ch: str, ts: float) -> dict | None:
    """Главная группа (задание 5, пункт 2): каждая монета, прошедшая блоки явного скама, — карточка со звуком."""
    x = data["universe"].get(a) or {}
    posts = dict(x.get("posts") or {})
    posts.setdefault(ch, ts)
    if not is_main(ch) and (float(inf.get("mcap") or 0) < CHAT_MC_MIN or float(inf.get("liq") or 0) < CHAT_LIQ_MIN):
        log(f"группа «{ch}»: {inf.get('symbol')} {_k(inf.get('mcap'))} — мельче {_k(CHAT_MC_MIN)} / ликвидность "
            f"меньше {_k(CHAT_LIQ_MIN)}: только в сводку")
        return None
    if not is_main(ch):                                  # задание 14: остальные группы — только при сильном поводе
        groups = [g for g in posts if g in FOLDER_CHATS or is_main(g)]
        paid = bool(x.get("profile")) or str(x.get("src") or "").startswith("dex:профиль") or float(inf.get("boosts") or 0) > 0
        why = ("2+ группы" if len(groups) >= 2 else "платный профиль" if paid else
               "проходит правила выжившей" if survivor_ok(x, inf) else "")
        if not why:
            log(f"группа «{ch}»: {inf.get('symbol')} — одна группа, без профиля и не выжившая: только сводка")
            return None
    key = a if a not in data["coins"] else a + "#main"
    c = evaluate(data, a, inf, f"tg:{ch}", posts, kind="main", key=key, quiet=True)
    if c["level"] == "blocked":
        log(f"группа «{ch}»: {c.get('symbol')} — карточки нет: {c.get('block')}")
        return c
    c["mc_first"] = x.get("mc_first") or inf.get("mcap")
    groups = [g for g in posts if g in FOLDER_CHATS or is_main(g)]
    c["tiny"] = float(inf.get("mcap") or 0) < TINY_MC
    c["sound"] = (is_main(ch) or len(groups) >= 2) and not c["tiny"]
    card_send(c, data, reason=f"📣 кинули в группе {ch}")
    return c


def on_post(data: dict, ch: str, text: str, ts: float, infos: dict | None = None) -> list[str]:
    """Пост с адресами. Главная группа — карточка по каждой монете (пула нет — ждём). Остальные чаты — без карточек:
    монета в слежение, строка «📣 ещё писали» в её карточке, сводка. Догнанный пост — цену поста найдёт catch_up."""
    addrs = [a for a in dict.fromkeys(SOL_RE.findall(text or "")) if len(a) >= 32 and a not in SKIP_MINTS][:5]
    if not addrs:
        return []
    infos = infos if infos is not None else dex_batch(addrs)
    msgs = []
    fresh = time.time() - ts < 600
    main = is_main(ch) and time.time() - ts <= MAIN_MAX_AGE_H * 3600 and ch not in _SILENT_CHATS   # задания 21/29/31
    for a in addrs:
        inf = infos.get(a)
        channel_post(data, ch, a, ts, inf.get("price") if (inf and fresh) else None)
        if inf and a not in data["tgcheck"] and a not in CHECK_SEEN:
            CHECK_SEEN.add(a)
            CHECK_Q.put((a, inf, ch, ts, fresh))
        x = data["universe"].setdefault(a, {"first": time.time(), "src": f"tg:{ch}", "last": 0.0, "max_mc": 0.0})
        x.setdefault("posts", {}).setdefault(ch, ts)
        carded = [c for c in data["coins"].values() if c["address"] == a and c.get("card_mid")]
        for c in carded:                                  # карточка уже есть — допишем, где ещё писали
            new_grp = ch not in (c.get("posts") or {})
            c.setdefault("posts", {}).setdefault(ch, ts)
            if new_grp and main:
                c.setdefault("reasons", []).append(f"📣 кинули в группе {ch}")
                groups = [g for g in c["posts"] if g in FOLDER_CHATS or is_main(g)]
                if len(groups) >= 2 and not c.get("loud_ping"):
                    c["loud_ping"] = True                 # кинули в 2+ группах — со звуком (ответом на карточку)
                    first = min(groups, key=lambda g: c["posts"][g])
                    tg("sendMessage", {"chat_id": CHAT_ID, "parse_mode": "HTML", "disable_notification": False,
                                       "text": f"📣 ${html.escape(str(c.get('symbol')))} писали: "
                                               + html.escape(", ".join(groups[:5])) + f" (первая — {html.escape(first)})",
                                       "reply_parameters": {"message_id": c["card_mid"]}, "reply_markup": reply_kb(a)})
            card_edit(c, data, force=new_grp)
        for c in [c for c in data["coins"].values() if c["address"] == a and not c.get("card_mid")]:
            c.setdefault("posts", {}).setdefault(ch, ts)
        if not main or carded:
            if not carded:                                # задание 31: тихая запись (без карточки)
                if is_main(ch):
                    silent_add(data, "группа_догон", a, inf, src=ch)
                elif not ch.startswith("X:@"):
                    silent_add(data, "чаты", a, inf, src=ch)
            continue
        if not inf:
            data["meta"].setdefault("main_wait", {})[a] = {"ts": ts, "ch": ch}
            log(f"главная группа: {a[:8]}… — пула ещё нет, жду (до {MAIN_WAIT_H:g} ч)")
            continue
        main_card(data, a, inf, ch, ts)
        msgs.append(a)
    return msgs


async def telegram_main(data: dict) -> None:
    from telethon import TelegramClient, events
    from telethon import utils as tg_utils
    from telethon.tl.functions.messages import GetDialogFiltersRequest
    client = TelegramClient(SESSION, int(API_ID), API_HASH, connection_retries=None, retry_delay=5,
                            auto_reconnect=True)             # задание 31: обрыв связи не валит скрипт
    await client.start()
    log("Telegram: вход выполнен")
    TG_CLIENT.update(c=client, loop=asyncio.get_running_loop())   # задание 36: проба глобального поиска
    dialogs = await client.get_dialogs()
    # задание 11: чаты — папка Telegram CHAT_FOLDER («Xтвитер»), если chats.txt пустой; запасной Rebirth Lounge убран
    want = read_list(CHATS_FILE) or [f"папка: {CHAT_FOLDER}"]
    folders = [w.split(":", 1)[1].strip() for w in want if w.lower().startswith(("папка:", "folder:"))]
    names = [w for w in want if not w.lower().startswith(("папка:", "folder:"))]
    names += [g for g in MAIN_CHATS if g not in names]          # задание 29: группы-источники карточек читаем всегда
    ents, objs = {}, {}
    for nm in names:
        hit = next((d for d in dialogs if fold(d.name) == fold(nm)), None) or \
            next((d for d in dialogs if fold(d.name).startswith(fold(nm))), None) or \
            next((d for d in dialogs if fold(nm) in fold(d.name)), None)
        if hit:
            ents[hit.id] = hit.name
            objs[hit.id] = hit.entity
        else:
            log(f"❌ нет чата «{nm}»")
            if nm in MAIN_CHATS:
                msg = f"⚠️ группа {nm} не найдена — вступи в неё аккаунтом hunter"
                log(msg)
                send(html.escape(msg))

    async def read_folders(first: bool = False) -> dict:
        """{id: (название, объект)} всех групп из папок. Папки нет — сообщение в бот со списком папок."""
        out = {}
        if not folders:
            return out
        try:
            res = await client(GetDialogFiltersRequest())
        except Exception as e:
            log(f"папки: {e}")
            return out
        titles, found = [], set()
        for fl in getattr(res, "filters", res) or []:
            t = str(getattr(getattr(fl, "title", ""), "text", getattr(fl, "title", "")) or "")
            if t:
                titles.append(t)
            if not hasattr(fl, "include_peers") or not any(fold(t).startswith(fold(x)) for x in folders):
                continue
            found.add(t)
            for pr in fl.include_peers:
                try:
                    e = await client.get_entity(pr)
                    out[tg_utils.get_peer_id(e)] = (getattr(e, "title", None) or getattr(e, "first_name", "?"), e)
                except Exception:
                    pass
        if first and not found:
            msg = (f"⚠️ Папка «{', '.join(folders)}» не найдена, проверь название (CHAT_FOLDER в settings.env). "
                   f"Есть папки: {', '.join(titles) or 'ни одной'}")
            log(msg)
            send(html.escape(msg))
        return out
    for cid, (nm, e) in (await read_folders(first=True)).items():
        ents[cid], objs[cid] = nm, e
    FOLDER_CHATS.clear()
    FOLDER_CHATS.update(ents.values())
    named_ids = {cid for cid in ents if ents[cid] in names or any(fold(n) in fold(ents[cid]) for n in names)}

    async def folder_watch():
        """Раз в 5 мин перечитывать состав папки: новую группу — читать, убранную — перестать."""
        while True:
            await asyncio.sleep(300)
            try:
                fresh = await read_folders()
                if not fresh and folders:
                    continue
                before = set(ents)
                keep = {cid for cid in ents if cid in named_ids}
                new_ids = set(fresh) | keep
                added = [fresh[c][0] for c in new_ids - before if c in fresh]
                removed = [ents[c] for c in before - new_ids]
                for c in before - new_ids:
                    ents.pop(c, None)
                    objs.pop(c, None)
                for c in new_ids - before:
                    ents[c], objs[c] = fresh[c][0], fresh[c][1]
                FOLDER_CHATS.clear()
                FOLDER_CHATS.update(ents.values())
                if added or removed:
                    log(f"чаты: было {len(before)}, стало {len(ents)}" + (" (+" + ", ".join(added) + ")" if added else "")
                        + (" (−" + ", ".join(removed) + ")" if removed else ""))
            except Exception as e:
                log(f"папка: {type(e).__name__} {e}")
    asyncio.create_task(folder_watch())
    log(f"Telegram: читаю чатов {len(ents)}: " + ", ".join(list(ents.values())[:15]))
    log(f"сбор текстов: чатов {len(ents)} (главная группа + папка «{CHAT_FOLDER}»); карточки — только из главной группы")

    last_id: dict = data["meta"].setdefault("chat_last", {})   # последний прочитанный id по каждому чату

    async def author_of(m) -> str:
        if getattr(m, "post", False):            # пост канала — автор сам канал
            return ""
        try:
            snd = await m.get_sender()
            return getattr(snd, "username", None) or getattr(snd, "first_name", None) or ""
        except Exception:
            return ""

    @client.on(events.NewMessage())
    async def handler(ev):
        if ev.chat_id not in ents:
            return
        last_id[str(ev.chat_id)] = max(int(last_id.get(str(ev.chat_id)) or 0), ev.id)
        if not ev.raw_text:
            return
        await asyncio.to_thread(on_message, data, ents[ev.chat_id], ev.raw_text, ev.date.timestamp(),
                                await author_of(ev.message))

    async def read_missed(ent, key: str, ch: str) -> int:
        """Догон: сообщения чата после последнего прочитанного id, но не старше BACKFILL_HOURS. Группа-источник,
        подключённая впервые, — 24 ч в экспорт (тихо), карточки за прошлое не шлём (задание 29)."""
        got = []
        first = key not in last_id and is_main(ch)
        hours = 24 if first else BACKFILL_HOURS
        if first:
            _SILENT_CHATS.add(ch)
        async for m in client.iter_messages(ent, min_id=int(last_id.get(key) or 0), limit=BACKFILL_MAX):
            if m.date and time.time() - m.date.timestamp() > hours * 3600:
                break
            got.append(m)
        for m in sorted(got, key=lambda m: m.id):
            last_id[key] = max(int(last_id.get(key) or 0), m.id)
            if m.message and m.date:
                await asyncio.to_thread(on_message, data, ch, m.message, m.date.timestamp(), await author_of(m))
        if first:
            _SILENT_CHATS.discard(ch)
            last_id.setdefault(key, 0)
            log(f"📣 {ch}: первое подключение — догон за 24 ч записан тихо ({len(got)} сообщений)")
        return len(got)

    total = 0
    for cid, ch in list(ents.items()):
        try:
            k = await read_missed(objs.get(cid) or cid, str(cid), ch)
            total += k
            if k:
                log(f"догон «{ch}»: {k} сообщений за время простоя")
        except Exception as e:
            log(f"догон «{ch}»: {type(e).__name__} {str(e)[:80]}")
    log(f"догон чатов: {total} сообщений (не старше {BACKFILL_HOURS:g} ч)")

    # каналы из tg_watch.txt — без подписки, раз в 3 мин; новый канал — сразу проверка истории за 30 дней
    async def watch_loop():
        last: dict = data["meta"].setdefault("watch_last", {})
        cache: dict = {}
        cache_done: set = set()          # первый проход по каналу — догон за время простоя
        while True:
            for un in watch_names():
                try:
                    ent = cache.get(un) or await client.get_entity(un)
                    cache[un] = ent
                    ch = getattr(ent, "title", un) or un
                    st = data["channels"].setdefault(ch, {"calls": {}, "days": {}})
                    if not st.get("hist") and not st.get("hist_try"):
                        st["hist_try"] = True
                        posts = []
                        async for m in client.iter_messages(ent, limit=600):
                            if m.date and time.time() - m.date.timestamp() > 30 * 86400:
                                break
                            if m.message:
                                posts.append((m.date.timestamp(), m.message))
                        st["hist"] = await asyncio.to_thread(history_check, posts)
                        g, i = channel_grade(data, ch)
                        send(f"👁 Канал <b>{html.escape(ch)}</b> (история 30 дн.): монет {i['n']}, ×2 у "
                             f"{i['x2'] * 100 // max(1, i['n'])}%, ×5 — {i['x5']}, рагов {i['rug'] * 100 // max(1, i['n'])}% → "
                             f"{GRADE[g]}", silent=True)
                    msgs = await client.get_messages(ent, limit=BACKFILL_MAX if un not in cache_done else 20,
                                                     min_id=int(last.get(un) or 0))
                    cache_done.add(un)
                    for m in sorted([m for m in msgs if m], key=lambda m: m.id):
                        last[un] = max(int(last.get(un) or 0), m.id)
                        if m.message and m.date and time.time() - m.date.timestamp() <= BACKFILL_HOURS * 3600:
                            await asyncio.to_thread(on_message, data, ch, m.message, m.date.timestamp())
                except Exception as e:
                    log(f"tg_watch @{un}: {type(e).__name__} {str(e)[:80]}")
                    sec = getattr(e, "seconds", 0)
                    if sec:
                        await asyncio.sleep(min(sec, 600))
                await asyncio.sleep(2)
            await asyncio.sleep(180)
    asyncio.create_task(watch_loop())
    threading.Thread(target=catch_up_safe, args=(data, CATCHUP_SINCE["ts"]), daemon=True).start()
    await client.run_until_disconnected()


# ===================== КОМАНДЫ БОТА =====================
def chats_text(data: dict) -> str:
    """«Чаты»: какие группы читаю и сколько монет пришло из каждой за сутки."""
    if not FOLDER_CHATS:
        return f"💬 Чатов пока нет (папка «{html.escape(CHAT_FOLDER)}» ещё не прочитана или Telegram не подключён)."
    now = time.time()
    rows = []
    for ch in sorted(FOLDER_CHATS):
        calls = (data["channels"].get(ch) or {}).get("calls") or {}
        n = sum(1 for c in calls.values() if now - float(c.get("ts") or 0) < 86400)
        rows.append((n, ch))
    rows.sort(reverse=True)
    return (f"💬 <b>Читаю групп: {len(rows)}</b> (папка «{html.escape(CHAT_FOLDER)}»"
            + (", ⭐ — главная" if MAIN_CHATS else "") + ")\n"
            + "\n".join(f"{'⭐ ' if is_main(ch) else '• '}{html.escape(ch)} — монет за сутки: {n}" for n, ch in rows))



def on_button(data: dict, cq: dict) -> None:
    """«👍 Гуд» / «💀 Скам» под карточкой. Можно передумать и нажать другую."""
    msg = cq.get("message") or {}
    if str((msg.get("chat") or {}).get("id")) != str(CHAT_ID):
        return
    act, _, key = str(cq.get("data") or "").partition("|")
    if act in ("wk", "wx"):                           # задание 32: новые кошельки ✅ / 🗑
        on_wallet_button(cq, act, key)
        return
    if act in ("kd", "ka", "kr"):                     # кнопки базы знаний
        on_know_button(data, cq, act, key)
        save_data(data)
        return
    coin = data["coins"].get(key) or next((c for c in data["coins"].values() if c.get("card_mid") == msg.get("message_id")), None)
    if not coin or act not in ("g", "s", "r", "d"):
        tg("answerCallbackQuery", {"callback_query_id": cq["id"], "text": "Монета не найдена в базе"})
        return
    if act == "r":
        tg("answerCallbackQuery", {"callback_query_id": cq["id"], "text": "🔄 Обновляю…"})
        on_refresh(data, coin)
        return
    if act == "d":
        if SIMPLE_CARD:                               # задание 23: «Подробнее» — правка этого же сообщения, ещё раз — свернуть
            coin["expanded"] = not coin.get("expanded")
            tg("answerCallbackQuery", {"callback_query_id": cq["id"], "text": "📋 Подробнее" if coin["expanded"] else "🔼 Свернул"})
            card_edit(coin, data, force=True, mark_change=True)
            save_data(data)
            return
        tg("answerCallbackQuery", {"callback_query_id": cq["id"], "text": "📋 Подробный разбор"})
        on_detail(data, coin)
        return
    coin["mark_ts"] = time.time()
    if act == "g":
        coin["user_mark"] = "good"
        coin.pop("card_deleted", None)
        tg("answerCallbackQuery", {"callback_query_id": cq["id"], "text": "✅ Гуд — слежу без срока"})
        card_edit(coin, data, force=True, mark_change=True)
    else:
        coin["user_mark"] = "scam"
        tg("answerCallbackQuery", {"callback_query_id": cq["id"], "text": "💀 Скам — убрал из слежения"})
        if SCAM_DELETE and (tg("deleteMessage", {"chat_id": CHAT_ID, "message_id": coin["card_mid"]}) or {}).get("ok"):
            coin["card_deleted"] = True
        else:
            card_edit(coin, data, force=True, mark_change=True)
    log(f"отметка {coin.get('symbol')}: {coin['user_mark']}")
    save_data(data)



def bot_loop(data: dict) -> None:
    off = 0
    while True:
        j = None
        try:
            r = requests.get(f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates",
                             params={"offset": off, "timeout": 30,
                                     "allowed_updates": json.dumps(["message", "callback_query"])}, timeout=40)
            j = r.json()
        except Exception:
            time.sleep(5)
        for u in (j or {}).get("result") or []:
            off = u["update_id"] + 1
            if u.get("callback_query"):
                try:
                    on_button(data, u["callback_query"])
                except Exception as e:
                    log(f"кнопка: {type(e).__name__} {e}")
                continue
            msg = u.get("message") or {}
            if str((msg.get("chat") or {}).get("id")) != str(CHAT_ID):
                continue
            t = (msg.get("text") or "").strip()
            try:
                if t in ("/start", "Старт"):
                    send("Hunter работает. Кнопки: Статистика · Каналы · Экспорт · Сводка · Знания · Пропуски · Фильтры · Наблюдаю · Темы · Чаты · Чёрный список. "
                         "Пришли адрес — разберу монету.", kb=True)
                elif t.lower() in ("статистика", "/stats"):
                    send(stats_text(data), kb=True)
                elif t.lower() in ("каналы", "/channels"):
                    send(channels_text(data), kb=True)
                elif t.lower() in ("экспорт", "/export"):
                    send("CSV: " + html.escape(export(data)), kb=True)
                elif t.lower() in ("сводка", "/digest"):
                    if DIGEST_LOCK.locked():
                        send("🧠 Сводка уже готовится…", silent=True)
                    else:
                        send("🧠 Делаю сводку по всем чатам…", silent=True)
                        threading.Thread(target=run_digest, args=(data, False), daemon=True).start()
                elif t.lower() in ("знания", "/knowledge"):
                    send(know_text(), kb=True)
                elif t.lower().startswith(("📤 тексты", "тексты", "/texts")):
                    m_ = re.search(r"(\d+)", t)
                    days = int(m_.group(1)) if m_ else RAW_ZIP_DAYS
                    send(f"📤 Собираю тексты за {days} дн.…", silent=True)
                    threading.Thread(target=raw_send, args=(days,), daemon=True).start()
                elif t.lower() in ("поиск каналов", "/probe"):
                    send("🔎 Ищу в Telegram сообщения о RIEMANN, NOHR, PushCoin, Singularity (1 запрос в 10 с)…", silent=True)
                    threading.Thread(target=run_probe, daemon=True).start()
                elif t.lower() in ("рынок", "/market"):
                    send(m38_daily(data), kb=True)
                elif t.lower() in ("рейтинг чатов", "/chats"):
                    send(chats_rating(data), kb=True)
                elif t.lower() in ("рейтинг", "/rating"):
                    send(rank_check(data), kb=True)
                elif t.lower() in ("калибровка", "/calib"):
                    send(rank_calib(data), kb=True)
                elif t.lower() in ("кошельки", "/wallets"):
                    send(wallets_text(), kb=True)
                elif t.lower() in ("тест ии", "/aitest"):
                    send(f"🧪 Тест ИИ запущен в фоне — {GROQ_TEST_PAUSE:g} с между монетами, на 50 монет около часа. "
                         "Раз в 10 монет напишу, сколько готово.", silent=True)
                    threading.Thread(target=lambda: send(html.escape(ai_test(data)), kb=True), daemon=True).start()
                elif t.lower() in ("пропуски", "/missed"):
                    send(missed_text(data), kb=True)
                elif t.lower() in ("фильтры", "/filters"):
                    send(filters_text(data), kb=True)
                elif t.lower() in ("чаты", "/chats"):
                    send(chats_text(data), kb=True)
                elif t.lower() in ("темы", "/themes"):
                    send(metas_text(data), kb=True)
                elif t.lower() in ("наблюдаю", "/watch"):
                    send(watch_text(data), kb=True)
                elif t.lower() in ("чёрный список", "черный список", "/bad"):
                    send(bad_text(), kb=True)
                else:                                     # задание 31: монету прислал я — карточка
                    if OWNER_ID and str((msg.get("from") or {}).get("id")) != OWNER_ID:
                        continue
                    addrs, login = parse_manual(t)
                    for a in addrs:
                        r_ = manual_card(data, a, login, float(msg.get("date") or time.time()))
                        if r_:
                            send(r_)
            except Exception as e:
                log(f"команда «{t[:20]}»: {type(e).__name__} {e}")


# ===================== ГЛАВНЫЙ ЦИКЛ =====================
HB: dict = {"ts": time.time(), "step": "запуск"}         # задание 35: пульс главного цикла (для сторожа зависаний)
FEED_CNT: dict = {}
CRASH_FILE = "crash.log"


def crash_write(title: str, text: str) -> None:
    try:
        with open(CRASH_FILE, "a", encoding="utf-8") as f:
            f.write(f"===== {datetime.now().strftime('%d.%m %H:%M:%S')} {title}\n{text}\n")
    except Exception:
        pass


def crash_hooks() -> None:
    """Любое необработанное падение (главный поток или фоновый) — с полным текстом в crash.log."""
    import traceback

    def main_hook(t, v, tb):
        crash_write("ПАДЕНИЕ", "".join(traceback.format_exception(t, v, tb)))
        sys.__excepthook__(t, v, tb)

    def thread_hook(a):
        crash_write(f"ПАДЕНИЕ ПОТОКА {getattr(a.thread, 'name', '?')}",
                    "".join(traceback.format_exception(a.exc_type, a.exc_value, a.exc_traceback)))
    sys.excepthook = main_hook
    threading.excepthook = thread_hook


def watchdog() -> None:
    """Главный цикл стоит 5+ мин — в лог, на каком шаге, и стеки всех потоков в crash.log (раз за остановку)."""
    import faulthandler
    told = 0.0
    while True:
        time.sleep(60)
        st = time.time() - float(HB["ts"])
        if st >= 300 and HB["ts"] != told:
            told = HB["ts"]
            log(f"⚠️ главный цикл стоит {st / 60:.0f} мин на шаге «{HB['step']}» — стеки потоков в {CRASH_FILE}")
            try:
                with open(CRASH_FILE, "a", encoding="utf-8") as f:
                    f.write(f"===== {datetime.now().strftime('%d.%m %H:%M:%S')} ЗАВИСАНИЕ на шаге «{HB['step']}»\n")
                    f.flush()
                    faulthandler.dump_traceback(file=f, all_threads=True)
            except Exception:
                pass


def market_loop(data: dict, stop: threading.Event | None = None) -> None:
    last_disc = last_track = last_save = 0.0
    while not (stop and stop.is_set()):
        now = time.time()
        try:
            HB.update(ts=now, step="поиск монет")
            if now - last_disc >= 120:
                last_disc = now
                found = discover()
                new = 0
                for a, src in found:
                    if universe_add(data, a, src):
                        new += 1
                        g = "DexScreener" if src.startswith("dex:") else ("GT новые" if "нов" in src else "GT тренд")
                        FEED_CNT[g] = FEED_CNT.get(g, 0) + 1
                if now - float(FEED_CNT.get("_ts") or 0) >= 600:
                    log(f"рынок: DexScreener +{FEED_CNT.get('DexScreener', 0)}, новый пул +{FEED_CNT.get('новый пул', 0)}, "
                        f"GT новые +{FEED_CNT.get('GT новые', 0)}, "
                        f"GT тренд +{FEED_CNT.get('GT тренд', 0)} за 10 мин · в лентах сейчас: DexScreener "
                        f"{sum(1 for _, s_ in found if s_.startswith('dex:'))}, GT {sum(1 for _, s_ in found if s_.startswith('gt:'))}")
                    FEED_CNT.clear()
                    FEED_CNT["_ts"] = now
                universe_prune(data)
                if new:
                    log(f"рынок: +{new} в слежение, всего {len(data['universe'])}")
            if now - float(data["meta"].get("np_ts") or 0) >= 60:
                data["meta"]["np_ts"] = now
                HB.update(ts=time.time(), step="новые пулы")
                try:
                    new_pools_round(data)
                except Exception as e:
                    log(f"новые пулы: {type(e).__name__} {e}")
            HB.update(ts=time.time(), step="рынок: разбор кандидатов")
            market_round(data)
            HB.update(ts=time.time(), step="рынок: ожидание капы")
            if now - float(data["meta"].get("mcw_ts") or 0) >= 60:
                data["meta"]["mcw_ts"] = now
                mc_wait_round(data)
            if now - last_track >= 120:
                last_track = now
                HB.update(ts=time.time(), step="слежение за ценами")
                track_round(data)
                for fn in (wave_round, dip_cards_round, dip39_round, wallets_round, silent_track, wave2_track):
                    HB.update(ts=time.time(), step=fn.__name__)
                    try:
                        fn(data)
                    except Exception as e:
                        log(f"{fn.__name__}: {type(e).__name__} {e}")
            if now - last_save >= 60:
                last_save = now
                data["meta"]["alive"] = now          # когда скрипт последний раз работал — для догона после простоя
                mentions_prune(data)
                dips_prune(data)
                save_data(data)
        except Exception as e:
            log(f"цикл: {type(e).__name__} {e}")
        time.sleep(20)


CATCHUP_SINCE = {"ts": None}
BOOT = {"ts": time.time(), "downtime": 0.0}


def catch_up_safe(data: dict, since: float | None) -> None:
    time.sleep(150)          # сначала пусть догонятся каналы из tg_watch.txt — им тоже нужна цена поста
    # каждый разовый пересчёт — отдельно: раньше ошибка в одном молча отменяла все следующие
    for fx in (fix_fake, fix_glitch, fix_frozen, fix_false_death, fix_false_death2, fix_old_deaths, fix_dips):
        try:
            fx(data)
        except Exception as e:
            log(f"пересчёт {fx.__name__}: {type(e).__name__} {e}")
    try:
        catch_up(data, since)
    except Exception as e:
        log(f"догон цен: {type(e).__name__} {e}")
    try:
        downtime_report(data)
    except Exception as e:
        log(f"после простоя: {type(e).__name__} {e}")


DOWNTIME_MIN = env_f("DOWNTIME_MIN", 30)            # перерыв больше 30 мин — сообщение «что пропущено»


def downtime_report(data: dict) -> None:
    """Одно сообщение после перерыва: «был выключен N ч, пропущено:» и до 10 монет из наблюдения, выросших ×2+."""
    if BOOT.get("downtime", 0) < DOWNTIME_MIN * 60:
        return
    before = BOOT.get("mc_before") or {}
    infos = dex_batch(list(before))
    grown = []
    for a, mc0 in before.items():
        inf = infos.get(a)
        if inf and mc0 and float(inf.get("mcap") or 0) >= 2 * float(mc0):
            grown.append((float(inf["mcap"]) / float(mc0), a, inf))
    grown.sort(reverse=True)
    h = BOOT["downtime"] / 3600
    txt = f"⏸ Был выключен {h:.1f} ч, пропущено" + (":" if grown else ": из наблюдения ничего не выросло ×2.")
    for x, a, inf in grown[:10]:
        txt += f"\n• ${html.escape(str(inf.get('symbol')))} ×{x:.1f} · сейчас {_k(inf.get('mcap'))}\n  <code>{a}</code>"
    send(txt, silent=True)
    log(f"после простоя {h:.1f} ч: выросли ×2+ — {len(grown)}")


def main() -> None:
    data = load_data()
    CATCHUP_SINCE["ts"] = data["meta"].get("alive")      # до первой записи нового «alive»
    BOOT["ts"] = time.time()
    BOOT["mc_before"] = {a: x["mc_last"] for a, x in data["universe"].items()          # капа на момент выключения
                         if x.get("mc_last") and x.get("w0") and not x.get("dead") and x["mc_last"] >= END_MCAP}
    BOOT["downtime"] = (BOOT["ts"] - float(CATCHUP_SINCE["ts"])) if CATCHUP_SINCE["ts"] else 0.0
    log(f"Hunter: рынок — от {_k(MARKET_CAP_MIN)}" + (f" до {_k(MARKET_CAP_MAX)}" if MARKET_CAP_MAX else ", без верхней границы")
        + f" (рейтинг от {MARKET_SCORE_MIN:g}, до {MARKET_MAX_PER_HOUR} в час); группы — любая капа"
        + (f"; блоки: {'строгие' if STRICT_BLOCKS else 'только явный скам'}"))
    threading.Thread(target=market_loop, args=(data,), daemon=True).start()
    threading.Thread(target=check_worker, args=(data,), daemon=True).start()
    bad_rebuild(data)
    threading.Thread(target=bad_worker, args=(data,), daemon=True).start()
    threading.Thread(target=swatch_loop, args=(data,), daemon=True).start()
    threading.Thread(target=holders_worker, args=(data,), daemon=True).start()
    threading.Thread(target=dip_worker, args=(data,), daemon=True).start()
    data["meta"].setdefault("hit_daily", datetime.now().strftime("%Y-%m-%d"))   # первая сводка — завтра
    threading.Thread(target=raw_loop, args=(data,), daemon=True).start()
    threading.Thread(target=wf_loop, args=(data,), daemon=True).start()
    crash_hooks()
    threading.Thread(target=watchdog, daemon=True).start()
    if SIMPLE_MARKET:                                     # задание 43: частые замеры держателей у свежих монет
        threading.Thread(target=m38_holders_loop, args=(data,), daemon=True).start()
    if PM_ON:                                             # задание 42: ставки — отдельной фоновой задачей
        pm_aliases()
        threading.Thread(target=pm_loop, args=(data,), daemon=True).start()
    if BRIDGE_ON:                                         # задание 30: посты X из Hunter Bridge (колеры)
        threading.Thread(target=bridge_server, daemon=True).start()
        threading.Thread(target=bridge_worker, args=(data,), daemon=True).start()
    x_callers()
    log("источники карточек: " + " · ".join(["📈 рынок (пробила " + _k(MARKET_CAP_MIN) + " по рейтингу, 🪃 откат 70%, 🧠 мои кошельки)"]
                                              + [f"📣 {g}" for g in MAIN_CHATS] + ["👤 вручную (адрес боту)"])
        + " · тихо: " + ", ".join(v for k, v in SILENT_TYPES.items() if SILENT_ON.get(k)))
    rpc_selftest()
    log("карточки: " + ", ".join(x for x in ("📣 главная группа (" + ", ".join(MAIN_CHATS) + ")",
                                            ("📈 рынок: профили/бусты/тренды от " + _k(MARKET_CAP_MIN) + f", до {MARKET_MAX_PER_HOUR}/ч")
                                            if MARKET_ENABLED else "") if x)
        + f" · выключено: дно удержано={'нет' if DIP_CARD else 'да'}, автознания={'нет' if KNOW_ON else 'да'}"
        + f" · сбор текстов: {'да' if RAW_ON else 'нет'} → {os.path.abspath(RAW_DIR)}")
    if KNOW_ON:
        threading.Thread(target=know_loop, args=(data,), daemon=True).start()
        if not os.path.exists(KB_FILE):
            log(f"📚 нет {KB_FILE} — положи его рядом с hunter.py (база знаний для ИИ)")
    threading.Thread(target=metas_loop, args=(data,), daemon=True).start()
    if CARD_IMAGE and _CI is None:
        log(f"картинки карточек выключены: {_CI_ERR} — поставь Pillow: pip install pillow (пока карточки текстом)")
    log(f"бот: токен {'найден' if BOT_TOKEN else 'НЕ НАЙДЕН (TELEGRAM_BOT_TOKEN)'}, "
        f"чат {'найден' if CHAT_ID else 'НЕ НАЙДЕН (TELEGRAM_CHAT_ID)'}")
    if BOT_TOKEN and CHAT_ID:
        threading.Thread(target=bot_loop, args=(data,), daemon=True).start()
        src_ = ["📣 группы " + ", ".join(MAIN_CHATS) + " — каждая монета, со звуком"]
        if SIMPLE_MARKET:
            src_.append(f"🚀 пошёл рост — монеты от {_k(M38_START)} до {_k(ROST_CAP_MAX)}, моложе {ROST_AGE_MAX_H:g} ч, "
                        f"со звуком (держатели +{HOLDERS_PER_MIN:g}/мин, или {_k(M38_START)}→$150K быстрее {FAST_150K_MIN:g} мин, "
                        f"или {BUYERS_10M:g}+ покупателей за 10 мин)")
        else:
            src_.append(f"📈 рынок по рейтингу — до {MARKET_MAX_PER_HOUR} в час, без звука")
        src_ += ["📉 откат 60–80% — по монетам с пиком от $1M и с «Гуд»", "🔔 второй виток · 🧱 коридор после пика",
                 "🧠 мои кошельки вошли (2+ за час)", "👤 монета, которую пришлёшь сам"]
        mid = send("🟢 <b>Hunter запущен.</b> Карточки:\n" + "\n".join("• " + html.escape(x) for x in src_)
                   + (f"\nСводка чатов — раз в {AI_DIGEST_MIN:g} мин, без звука." if AI_DIGEST_MIN > 0 else "")
                   + ("" if AI_ON else "\n⚠️ ИИ выключен: нет AI_KEY — описаний монет не будет.")
                   + "\nОстальное (чаты папки, колеры X, KOL) — тихо, только в экспорт. Пришли адрес — сделаю карточку.",
                   kb=True)
        if AI_DIGEST_MIN > 0:
            threading.Thread(target=digest_loop, args=(data,), daemon=True).start()
        log("бот: сообщение о запуске отправлено ✅" if mid else "бот: сообщение о запуске НЕ ушло — причина строкой выше ❗")
    if API_ID and API_HASH:
        while True:                                       # задание 31: Telegram упал — переподключиться, а не выйти
            try:
                asyncio.run(telegram_main(data))
            except Exception as e:
                log(f"Telegram: {type(e).__name__} {str(e)[:120]} — переподключаюсь через 30 с")
            time.sleep(30)
    else:
        log("Нет TG_API_ID/TG_API_HASH — Telegram-каналы не читаю, только рынок.")
        threading.Thread(target=catch_up_safe, args=(data, CATCHUP_SINCE["ts"]), daemon=True).start()
        while True:
            time.sleep(3600)


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "run"
    if cmd == "check" and len(sys.argv) > 2:
        d = load_data()
        print(re.sub(r"<[^>]+>", "", manual_check(d, sys.argv[2].strip())))
    elif cmd == "clusters":                # python hunter.py clusters — проверка связей на моих «Скам» и 20 монетах ×3+
        d = load_data()
        print(clusters_report(d))
        print("таблица — " + os.path.abspath(CLUSTER_TEST_FILE))
    elif cmd == "pairs":                   # python hunter.py pairs Busted ANT GTA — пары DexScreener по монетам из базы
        d = load_data()
        want = {fold(x) for x in sys.argv[2:]}
        recs = [c for c in list(d["coins"].values()) + list(d["tgcheck"].values())
                if not want or fold(str(c.get("symbol") or "")) in want]
        uniq = list({c["address"]: c for c in recs}.values())
        print("\n".join(pairs_report(d, uniq)) or "в базе нет таких монет")
    elif cmd == "stats":
        print(re.sub(r"<[^>]+>", "", stats_text(load_data())))
    elif cmd == "rpc":                     # проверка узла Solana / ключа Helius: python hunter.py rpc
        shown = re.sub(r"(api-key=|api_key=)[^&]+", r"\1***", SOLANA_RPC)
        print("узел:", shown, "| свой ключ:", "да" if "api-key" in SOLANA_RPC or "api_key" in SOLANA_RPC else "нет (публичный)")
        t0 = time.time()
        slot = rpc("getSlot", [])
        print("1) ответ узла:", f"✅ блок {slot} за {time.time() - t0:.1f} с" if slot else "❌ нет ответа — проверь адрес/ключ")
        t0, ok = time.time(), 0
        for _ in range(5):
            r = requests.post(SOLANA_RPC, json={"jsonrpc": "2.0", "id": 1, "method": "getSignaturesForAddress",
                                                "params": [SKIP_MINTS.__iter__().__next__(), {"limit": 10}]}, timeout=20)
            ok += r.status_code == 200 and "result" in r.json()
        dt = time.time() - t0
        print(f"2) 5 запросов истории подряд: успешно {ok} из 5 за {dt:.1f} с",
              "✅ ключ работает, лимиты высокие" if ok == 5 else "⚠️ узел ограничивает (429) — ключ не подхватился или публичный узел")
        print("3) ошибки:", dict(ERRS) or "нет")
    elif cmd == "test":                    # проверка бота: python hunter.py test
        print("токен:", "есть" if BOT_TOKEN else "НЕТ", "| чат:", CHAT_ID or "НЕТ")
        print("ответ Telegram:", "отправлено ✅" if send("✅ Проверка Hunter: бот работает.") else "не отправлено ❗ (причина выше)")
    else:
        try:
            main()
        except KeyboardInterrupt:
            print("Стоп")
