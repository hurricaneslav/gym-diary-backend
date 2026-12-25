"""
Бэкенд дневника тренировок
FastAPI + SQLite

Поддерживает несколько профилей на одного Telegram-пользователя
(например тренер ведёт дневники нескольких клиентов) и систему друзей,
где можно посмотреть "основной" профиль друга согласно его настройкам видимости.
"""

from fastapi import FastAPI, HTTPException, Header, Depends, Request, UploadFile, File
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import HTMLResponse, FileResponse, RedirectResponse, PlainTextResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel
from typing import Optional, List
import sqlite3, json, hmac, hashlib, urllib.parse, urllib.request, urllib.error, os, secrets, shutil, time, html, html.parser, datetime, io, re
import threading, tempfile, gzip

app = FastAPI()

# ── Защита от дублей при повторных запросах ──────────────────────────────────
# Фронтенд повторяет запрос при обрыве сети. Если сервер уже успел выполнить
# POST, а ответ потерялся, повтор раньше создавал дубль (вторую тренировку,
# второй комментарий, лайк переключался обратно). Теперь каждый POST несёт
# уникальный ключ x-idempotency-key (один и тот же во всех повторах одного
# действия): сервер выполняет действие один раз и на повтор отдаёт тот же ответ.
# Middleware добавлен ПЕРВЫМ, т.е. стоит внутри CORS и gzip — ответ-повтор
# получает те же CORS-заголовки. Без заголовка (старый фронтенд) — всё как раньше.
import asyncio
import hashlib
import threading
import traceback
from starlette.concurrency import run_in_threadpool
from starlette.responses import Response as _PlainResponse, JSONResponse as _JSONResponse

_IDEM_TTL   = 24 * 3600   # ключи хранятся сутки
_IDEM_STALE = 60          # «зависший» ключ без ответа старше 60с можно перехватить

def _idem_claim(k):
    """('new',None) — выполняем; ('done',(status,body)) — вернуть сохранённое; ('busy',None) — идёт."""
    now = int(time.time())
    with get_db() as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS idempotency_keys (k TEXT PRIMARY KEY, response TEXT, status INTEGER, created_at INTEGER NOT NULL)")
        conn.execute("DELETE FROM idempotency_keys WHERE created_at < ?", (now - _IDEM_TTL,))
        try:
            conn.execute("INSERT INTO idempotency_keys (k, created_at) VALUES (?,?)", (k, now))
            return ("new", None)
        except sqlite3.IntegrityError:
            row = conn.execute("SELECT response, status, created_at FROM idempotency_keys WHERE k=?", (k,)).fetchone()
            if row and row["response"] is not None:
                return ("done", (row["status"], row["response"]))
            if row and now - row["created_at"] > _IDEM_STALE:
                conn.execute("UPDATE idempotency_keys SET created_at=? WHERE k=?", (now, k))
                return ("new", None)
            return ("busy", None)

def _idem_store(k, status, body):
    with get_db() as conn:
        conn.execute("UPDATE idempotency_keys SET response=?, status=? WHERE k=?", (body, status, k))

def _idem_release(k):
    with get_db() as conn:
        conn.execute("DELETE FROM idempotency_keys WHERE k=? AND response IS NULL", (k,))

@app.middleware("http")
async def _idempotency_middleware(request, call_next):
    key = request.headers.get("x-idempotency-key")
    if request.method != "POST" or not key or len(key) > 100:
        return await call_next(request)
    scope = hashlib.sha256(request.headers.get("x-init-data", "").encode()).hexdigest()[:24]
    k = f"{scope}:{request.url.path}:{key}"
    state, data = await run_in_threadpool(_idem_claim, k)
    if state == "busy":          # первый запрос ещё выполняется — ждём его результат до ~10с
        for _ in range(40):
            await asyncio.sleep(0.25)
            state, data = await run_in_threadpool(_idem_claim, k)
            if state != "busy":
                break
        else:
            return _JSONResponse({"detail": "Запрос ещё выполняется"}, status_code=409)
    if state == "done":
        status, body = data
        return _PlainResponse(content=body, status_code=status, media_type="application/json",
                              headers={"x-idempotent-replay": "1"})
    try:
        response = await call_next(request)
    except Exception:
        await run_in_threadpool(_idem_release, k)
        raise
    body = b"".join([chunk async for chunk in response.body_iterator])
    if response.status_code == 200:
        await run_in_threadpool(_idem_store, k, 200, body.decode("utf-8"))
    else:
        await run_in_threadpool(_idem_release, k)   # ошибка — повтор должен сработать заново
    return _PlainResponse(content=body, status_code=response.status_code, headers=dict(response.headers))

# ── CORS — разрешаем запросы с GitHub Pages ──────────────────────────────────
# По умолчанию — как раньше (любой источник; авторизация идёт заголовком, не cookie,
# поэтому это не дыра). Чтобы ограничить, задай в Railway → Variables
# CORS_ORIGINS=https://твой-ник.github.io (несколько — через запятую).
_error_sent = {}   # подпись ошибки -> когда сообщали (не чаще раза в час)


def _report_problem(title: str, detail: str = "") -> None:
    """Сообщение о сбое в Telegram (в тот же чат, куда идут бэкапы). Никогда не бросает."""
    try:
        if not (BOT_TOKEN and BACKUP_CHAT_ID):
            return
        for secret in (BOT_TOKEN, TELEGRAM_WEBHOOK_SECRET, ADMIN_PASSWORD):
            if secret:
                detail = detail.replace(secret, "***")
        now = time.time()
        signature = title + detail[:80]
        if now - _error_sent.get(signature, 0) < 3600 or len([t for t in _error_sent.values() if now - t < 3600]) >= 10:
            return
        _error_sent[signature] = now
        text = f"⚠️ {title}\n{detail[:600]}"
        threading.Thread(target=_send_telegram_message, args=(BACKUP_CHAT_ID, text), daemon=True).start()
    except Exception:
        pass


@app.middleware("http")
async def _errors_middleware(request, call_next):
    try:
        return await call_next(request)
    except Exception as e:
        traceback.print_exc()
        path = request.url.path
        if path.startswith("/telegram/webhook/"):
            path = "/telegram/webhook/…"
        _report_problem("Ошибка сервера", f"{request.method} {path}\n{type(e).__name__}: {e}")
        return _JSONResponse({"detail": "Внутренняя ошибка сервера"}, status_code=500)


_cors_origins = [o.strip().rstrip("/") for o in os.environ.get("CORS_ORIGINS", "").split(",") if o.strip()] or ["*"]
app.add_middleware(
    CORSMiddleware,
    allow_origins=_cors_origins,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Сжимает ответы больше 500 байт (gzip понимают все браузеры и fetch — распаковка
# происходит прозрачно, на стороне клиента ничего менять не нужно). Тексты вроде
# JSON со списком тренировок сжимаются в 15-25 раз, а на медленной мобильной
# сети или в Telegram WebView вес ответа — это то, что реально ощущается как
# "долго грузится", гораздо сильнее, чем время работы самого сервера.
app.add_middleware(GZipMiddleware, minimum_size=500)

BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
# Режим разработки (проверка подписи Telegram отключена, любой initData считается
# настоящим) включается ТОЛЬКО явно: DEV_MODE=1. Раньше он включался сам, если
# BOT_TOKEN пуст — потеря переменной на сервере открывала бы доступ под чужим id.
DEV_MODE = os.environ.get("DEV_MODE", "") == "1"
# Как долго initData считается свежим (защита от повторного использования утёкшего).
INITDATA_MAX_AGE = int(os.environ.get("INITDATA_MAX_AGE", str(7 * 24 * 3600)))
DB_PATH   = os.environ.get("DB_PATH", "gym.db")

# ── Бот больше не отдельный сервис на long polling — см. секцию "Telegram-бот
# (вебхук)" ниже. WEBAPP_URL — та же ссылка на GitHub Pages, что раньше была
# у отдельного bot.py. TELEGRAM_WEBHOOK_SECRET — случайная строка в пути
# вебхука, чтобы никто посторонний не мог слать сюда фейковые "обновления".
# PUBLIC_URL — публичный домен ЭТОГО бэкенда на Railway (тот же, что
# VITE_API_URL у фронтенда) — если задан, при старте сам регистрирует вебхук
# у Telegram; если не задан — вебхук нужно один раз включить вручную (см.
# инструкцию по деплою).
WEBAPP_URL              = os.environ.get("WEBAPP_URL", "")
TELEGRAM_WEBHOOK_SECRET = os.environ.get("TELEGRAM_WEBHOOK_SECRET", "")
PUBLIC_URL              = os.environ.get("PUBLIC_URL", "").rstrip("/")


# ── База данных ───────────────────────────────────────────────────────────────

class _ClosingConnection(sqlite3.Connection):
    """`with get_db() as conn:` в sqlite3 только коммитит, но не закрывает соединение.
    Здесь по выходу из with соединение ещё и закрывается — не копятся открытые файлы."""
    def __exit__(self, exc_type, exc, tb):
        try:
            return super().__exit__(exc_type, exc, tb)
        finally:
            self.close()


def get_db():
    conn = sqlite3.connect(DB_PATH, timeout=15, factory=_ClosingConnection)
    conn.row_factory = sqlite3.Row
    return conn


def ensure_profile_and_user(conn, uid, username=None, first_name=None):
    """
    Гарантирует, что у Telegram-пользователя есть запись в users и хотя бы
    один профиль. Если он новый — создаётся "Профиль 1" (основной, всё видно).
    Возвращает active_profile_id.
    """
    row = conn.execute("SELECT active_profile_id, username, first_name FROM users WHERE user_id=?", (uid,)).fetchone()

    if row:
        # пишем в БД только если имя/юзернейм реально изменились (раньше — на каждый запрос)
        if (username is not None or first_name is not None) and \
           (row["username"] != username or row["first_name"] != first_name):
            conn.execute(
                "UPDATE users SET username=?, first_name=? WHERE user_id=?",
                (username, first_name, uid)
            )
        if row["active_profile_id"]:
            return row["active_profile_id"]

    # нет активного профиля — ищем существующий или создаём "Профиль 1"
    existing = conn.execute(
        "SELECT id FROM profiles WHERE owner_id=? ORDER BY id LIMIT 1", (uid,)
    ).fetchone()
    if existing:
        pid = existing["id"]
    else:
        cur = conn.execute(
            "INSERT INTO profiles (owner_id, name, is_main, show_workouts, show_exercises, show_comments, show_measurements) "
            "VALUES (?,?,1,1,1,1,1)",
            (uid, "Профиль 1")
        )
        pid = cur.lastrowid

    if row:
        conn.execute("UPDATE users SET active_profile_id=? WHERE user_id=?", (pid, uid))
    else:
        code = secrets.token_hex(4)
        conn.execute(
            "INSERT INTO users (user_id, username, first_name, active_profile_id, invite_code) VALUES (?,?,?,?,?)",
            (uid, username, first_name, pid, code)
        )
    return pid


def migrate_legacy_data(conn):
    """
    Старые тренировки/замеры были привязаны только к user_id (без профилей).
    Создаём дефолтный профиль каждому такому владельцу и проставляем profile_id.
    Безопасно запускать многократно — трогает только строки с profile_id IS NULL.
    """
    owners = set()
    for r in conn.execute("SELECT DISTINCT user_id FROM workouts WHERE profile_id IS NULL").fetchall():
        owners.add(r["user_id"])
    for r in conn.execute("SELECT DISTINCT user_id FROM measurements WHERE profile_id IS NULL").fetchall():
        owners.add(r["user_id"])
    for uid in owners:
        pid = ensure_profile_and_user(conn, uid)
        conn.execute("UPDATE workouts SET profile_id=? WHERE user_id=? AND profile_id IS NULL", (pid, uid))
        conn.execute("UPDATE measurements SET profile_id=? WHERE user_id=? AND profile_id IS NULL", (pid, uid))


def init_db():
    with get_db() as conn:
        conn.executescript("""
            CREATE TABLE IF NOT EXISTS workouts (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id    TEXT NOT NULL,
                name       TEXT NOT NULL,
                date       TEXT NOT NULL,
                exercises  TEXT NOT NULL DEFAULT '[]'
            );
            CREATE TABLE IF NOT EXISTS measurements (
                id      INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id TEXT NOT NULL,
                name    TEXT NOT NULL,
                date    TEXT NOT NULL,
                data    TEXT NOT NULL DEFAULT '{}'
            );
            CREATE TABLE IF NOT EXISTS weigh_ins (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id    TEXT NOT NULL,
                profile_id INTEGER NOT NULL,
                date       TEXT NOT NULL,
                weight     REAL NOT NULL,
                UNIQUE (profile_id, date)
            );
            CREATE TABLE IF NOT EXISTS measure_layouts (
                profile_id INTEGER PRIMARY KEY,
                user_id    TEXT NOT NULL,
                layout     TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS custom_fields (
                profile_id INTEGER PRIMARY KEY,
                user_id    TEXT NOT NULL,
                fields     TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS templates (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id    TEXT NOT NULL,
                profile_id INTEGER NOT NULL,
                name       TEXT NOT NULL,
                exercises  TEXT NOT NULL DEFAULT '[]'
            );
            CREATE TABLE IF NOT EXISTS profiles (
                id             INTEGER PRIMARY KEY AUTOINCREMENT,
                owner_id       TEXT NOT NULL,
                name           TEXT NOT NULL,
                is_main        INTEGER NOT NULL DEFAULT 0,
                show_workouts  INTEGER NOT NULL DEFAULT 1,
                show_exercises INTEGER NOT NULL DEFAULT 1,
                show_comments  INTEGER NOT NULL DEFAULT 1,
                created_at     TEXT NOT NULL DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS users (
                user_id           TEXT PRIMARY KEY,
                username          TEXT,
                first_name        TEXT,
                active_profile_id INTEGER,
                invite_code       TEXT UNIQUE
            );
            CREATE TABLE IF NOT EXISTS friends (
                user_a     TEXT NOT NULL,
                user_b     TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT (datetime('now')),
                PRIMARY KEY (user_a, user_b)
            );
            CREATE TABLE IF NOT EXISTS friend_requests (
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                from_user_id TEXT NOT NULL,
                to_user_id   TEXT NOT NULL,
                status       TEXT NOT NULL DEFAULT 'pending',
                created_at   TEXT NOT NULL DEFAULT (datetime('now')),
                responded_at TEXT,
                UNIQUE(from_user_id, to_user_id)
            );
            CREATE TABLE IF NOT EXISTS news_posts (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                title      TEXT NOT NULL,
                body       TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS news_reads (
                user_id       TEXT NOT NULL,
                last_read_post_id INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (user_id)
            );
            CREATE TABLE IF NOT EXISTS post_likes (
                post_type  TEXT NOT NULL,
                post_id    INTEGER NOT NULL,
                user_id    TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT (datetime('now')),
                PRIMARY KEY (post_type, post_id, user_id)
            );
            CREATE TABLE IF NOT EXISTS post_comments (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                post_type  TEXT NOT NULL,
                post_id    INTEGER NOT NULL,
                user_id    TEXT NOT NULL,
                text       TEXT NOT NULL,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            CREATE TABLE IF NOT EXISTS exercise_notes (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                profile_id INTEGER NOT NULL,
                name_lc    TEXT NOT NULL,
                note       TEXT NOT NULL DEFAULT '',
                UNIQUE(profile_id, name_lc)
            );
            CREATE TABLE IF NOT EXISTS progressions (
                id               INTEGER PRIMARY KEY AUTOINCREMENT,
                profile_id       INTEGER NOT NULL,
                exercise_name    TEXT NOT NULL,
                exercise_name_lc TEXT NOT NULL,
                mode             TEXT NOT NULL DEFAULT 'calculated',
                status           TEXT NOT NULL DEFAULT 'active',

                exercise_type    TEXT,
                goal             TEXT,
                rep_unit         TEXT NOT NULL DEFAULT 'reps',
                rep_range_low    INTEGER,
                rep_range_high   INTEGER,
                frequency        INTEGER,
                sets_count       INTEGER,
                increment        REAL,

                start_weight     REAL,
                start_reps       INTEGER,
                start_rir        REAL,
                total_sessions   INTEGER,
                deload_enabled   INTEGER NOT NULL DEFAULT 0,

                current_weight   REAL,
                current_reps     INTEGER,
                current_reps_detail TEXT,
                unilateral       INTEGER NOT NULL DEFAULT 0,
                beginner_mode    INTEGER NOT NULL DEFAULT 0,
                amrap_every_weeks INTEGER,
                fail_streak      INTEGER NOT NULL DEFAULT 0,

                created_at       TEXT NOT NULL DEFAULT (datetime('now')),
                updated_at       TEXT NOT NULL DEFAULT (datetime('now'))
            );
            CREATE UNIQUE INDEX IF NOT EXISTS idx_progressions_active_unique
                ON progressions(profile_id, exercise_name_lc) WHERE status = 'active';
            CREATE TABLE IF NOT EXISTS progression_sessions (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                progression_id  INTEGER NOT NULL,
                session_index   INTEGER NOT NULL,
                role            TEXT,

                planned_weight  REAL NOT NULL,
                planned_reps    INTEGER NOT NULL,
                planned_sets    INTEGER NOT NULL,

                status          TEXT NOT NULL DEFAULT 'pending',
                workout_id      INTEGER,
                actual_weight   REAL,
                actual_reps     INTEGER,
                actual_sets     INTEGER,
                actual_rir      REAL,
                completed_at    TEXT,
                planned_detail  TEXT,
                actual_detail   TEXT,
                is_amrap        INTEGER NOT NULL DEFAULT 0,

                UNIQUE(progression_id, session_index)
            );
        """)
        # Миграция: добавляем profile_id в старые таблицы, если его ещё нет
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(progressions)").fetchall()]
        if "current_reps_detail" not in cols:
            conn.execute("ALTER TABLE progressions ADD COLUMN current_reps_detail TEXT")
        if "unilateral" not in cols:
            conn.execute("ALTER TABLE progressions ADD COLUMN unilateral INTEGER NOT NULL DEFAULT 0")
        if "beginner_mode" not in cols:
            conn.execute("ALTER TABLE progressions ADD COLUMN beginner_mode INTEGER NOT NULL DEFAULT 0")
        if "amrap_every_weeks" not in cols:
            conn.execute("ALTER TABLE progressions ADD COLUMN amrap_every_weeks INTEGER")
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(progression_sessions)").fetchall()]
        if "is_amrap" not in cols:
            conn.execute("ALTER TABLE progression_sessions ADD COLUMN is_amrap INTEGER NOT NULL DEFAULT 0")
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(workouts)").fetchall()]
        if "profile_id" not in cols:
            conn.execute("ALTER TABLE workouts ADD COLUMN profile_id INTEGER")
        # Длительность тренировки в секундах (NULL — не записана): с таймера в форме или вручную
        if "duration_sec" not in cols:
            conn.execute("ALTER TABLE workouts ADD COLUMN duration_sec INTEGER")
        # client_id — защита от дублей при повторном «Сохранить» (NULL у старых записей)
        for table in ("workouts", "measurements", "templates"):
            have = [r["name"] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()]
            if "client_id" not in have:
                conn.execute(f"ALTER TABLE {table} ADD COLUMN client_id TEXT")
            try:
                conn.execute(f"CREATE UNIQUE INDEX IF NOT EXISTS idx_{table}_client "
                             f"ON {table}(profile_id, client_id) WHERE client_id IS NOT NULL")
            except sqlite3.Error:
                pass
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(measurements)").fetchall()]
        if "profile_id" not in cols:
            conn.execute("ALTER TABLE measurements ADD COLUMN profile_id INTEGER")
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(profiles)").fetchall()]
        if "show_measurements" not in cols:
            conn.execute("ALTER TABLE profiles ADD COLUMN show_measurements INTEGER NOT NULL DEFAULT 1")
        # Внешность персонажа в блоке статистики (JSON с id-шниками из палитр фронтенда)
        # и выбор трёх упражнений для рекордов (JSON-массив из 3 названий/null).
        # NULL = "не выбирали" — фронтенд подставляет значения по умолчанию.
        if "avatar" not in cols:
            conn.execute("ALTER TABLE profiles ADD COLUMN avatar TEXT")
        if "stats_pins" not in cols:
            conn.execute("ALTER TABLE profiles ADD COLUMN stats_pins TEXT")
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(users)").fetchall()]
        if "is_premium" not in cols:
            conn.execute("ALTER TABLE users ADD COLUMN is_premium INTEGER NOT NULL DEFAULT 0")
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(progression_sessions)").fetchall()]
        if "planned_detail" not in cols:
            conn.execute("ALTER TABLE progression_sessions ADD COLUMN planned_detail TEXT")
        if "actual_detail" not in cols:
            conn.execute("ALTER TABLE progression_sessions ADD COLUMN actual_detail TEXT")

        # "Медленный режим" адаптивной скорости прогрессии: после любого провала подхода
        # прогрессия переходит на осторожную скорость (только ведущий/первый подход растёт,
        # остальные поочерёдно подтягиваются к его уровню, по одному подходу за сессию) и
        # остаётся в этом режиме, пока какой-то подход не покажет явный прирост сверх своего
        # плана ("чудо") — тогда прогрессия сразу возвращается к быстрой скорости (все подходы
        # растут вместе). См. adapt_actual_detail для полной логики.
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(progressions)").fetchall()]
        for col in ("is_slow_mode", "is_slow_mode_l", "is_slow_mode_r"):
            if col not in cols:
                conn.execute(f"ALTER TABLE progressions ADD COLUMN {col} INTEGER NOT NULL DEFAULT 0")

        # Независимые треки веса/повторов по сторонам (Л/П) для unilateral-прогрессий —
        # раньше был один общий вес на обе стороны (current_weight), теперь у каждой стороны
        # своё состояние, чтобы одна сторона не бутылочило прогресс другой.
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(progressions)").fetchall()]
        uni_cols_added = False
        for col, decl in [
            ("current_weightL", "REAL"), ("current_weightR", "REAL"),
            ("current_reps_detailL", "TEXT"), ("current_reps_detailR", "TEXT"),
            ("fail_streakL", "INTEGER NOT NULL DEFAULT 0"), ("fail_streakR", "INTEGER NOT NULL DEFAULT 0"),
            ("start_weightL", "REAL"), ("start_weightR", "REAL"),
            ("start_repsL", "INTEGER"), ("start_repsR", "INTEGER"),
        ]:
            if col not in cols:
                conn.execute(f"ALTER TABLE progressions ADD COLUMN {col} {decl}")
                uni_cols_added = True
        if uni_cols_added:
            # Разово переносим старые unilateral-прогрессии на новую модель: старый плоский
            # список повторов (пары "слабая,сильная" без анатомической привязки) раскладываем
            # по чётным/нечётным индексам на Л/П — точную историческую принадлежность стороне
            # восстановить нельзя (её и не сохраняли), поэтому это лучшее доступное приближение;
            # дальше обе стороны продолжат считаться независимо от этой точки (если для этой
            # прогрессии выбран режим "независимо" — см. unilateral_mode ниже).
            for row in conn.execute(
                "SELECT id, current_weight, current_reps_detail, current_reps, fail_streak, "
                "start_weight, start_reps, sets_count FROM progressions "
                "WHERE unilateral=1 AND current_weightL IS NULL"
            ).fetchall():
                sets_count = row["sets_count"] or 1
                if row["current_reps_detail"]:
                    flat = json.loads(row["current_reps_detail"])
                else:
                    flat = [row["current_reps"] or row["start_reps"] or 1] * (sets_count * 2)
                rl = flat[0::2][:sets_count] or [row["start_reps"] or 1] * sets_count
                rr = flat[1::2][:sets_count] or [row["start_reps"] or 1] * sets_count
                cw = row["current_weight"] or row["start_weight"]
                conn.execute(
                    "UPDATE progressions SET current_weightL=?, current_weightR=?, "
                    "current_reps_detailL=?, current_reps_detailR=?, fail_streakL=?, fail_streakR=?, "
                    "start_weightL=?, start_weightR=?, start_repsL=?, start_repsR=? WHERE id=?",
                    (cw, cw, json.dumps(rl), json.dumps(rr), row["fail_streak"], row["fail_streak"],
                     row["start_weight"], row["start_weight"], row["start_reps"], row["start_reps"], row["id"])
                )

        # Режим унилатеральной прогрессии: "independent" (стороны считаются полностью
        # раздельно, могут разойтись по весу) или "equalize" (общий вес на обе стороны — как
        # было до independent-режима, — подходит для бодибилдинга, где важна симметрия).
        # Существующим unilateral-прогрессиям на момент добавления этой колонки ставим
        # equalize — это ровно то, как они уже считались до сих пор, чтобы не менять их
        # поведение задним числом; новые прогрессии выбирают режим явно при создании.
        cols = [r["name"] for r in conn.execute("PRAGMA table_info(progressions)").fetchall()]
        if "unilateral_mode" not in cols:
            conn.execute("ALTER TABLE progressions ADD COLUMN unilateral_mode TEXT")
            conn.execute("UPDATE progressions SET unilateral_mode='equalize' WHERE unilateral=1 AND unilateral_mode IS NULL")

        migrate_legacy_data(conn)

        # Индексы под частые выборки (лента, лайки/комментарии, друзья, история).
        # IF NOT EXISTS — безопасно при каждом старте; ошибка одного индекса
        # (например, нет колонки в очень старой базе) не мешает запуску.
        for _ddl in (
            "CREATE INDEX IF NOT EXISTS idx_workouts_profile ON workouts(profile_id, id)",
            "CREATE INDEX IF NOT EXISTS idx_measurements_profile ON measurements(profile_id, id)",
            "CREATE INDEX IF NOT EXISTS idx_post_likes_post ON post_likes(post_type, post_id)",
            "CREATE INDEX IF NOT EXISTS idx_post_comments_post ON post_comments(post_type, post_id)",
            "CREATE INDEX IF NOT EXISTS idx_friends_a ON friends(user_a)",
            "CREATE INDEX IF NOT EXISTS idx_friends_b ON friends(user_b)",
            "CREATE INDEX IF NOT EXISTS idx_profiles_owner ON profiles(owner_id)",
        ):
            try:
                conn.execute(_ddl)
            except sqlite3.OperationalError:
                pass

    print("✅ База данных готова")

init_db()


# ── Проверка подписи Telegram ─────────────────────────────────────────────────

def parse_telegram_user(init_data: str) -> Optional[dict]:
    """
    Проверяет подпись initData от Telegram и возвращает данные пользователя
    {id, username, first_name}. Возвращает None если подпись неверна.
    """
    if not BOT_TOKEN:
        if not DEV_MODE:
            return None   # без токена и без явного DEV_MODE=1 никого не пускаем
        try:
            params = dict(urllib.parse.parse_qsl(init_data))
            user   = json.loads(params.get("user", "{}"))
            return {
                "id": str(user.get("id", "dev_user")),
                "username": user.get("username"),
                "first_name": user.get("first_name", "Тестер"),
            }
        except Exception:
            return {"id": "dev_user", "username": None, "first_name": "Тестер"}

    try:
        params     = dict(urllib.parse.parse_qsl(init_data, keep_blank_values=True))
        hash_value = params.pop("hash", "")
        data_check = "\n".join(f"{k}={v}" for k, v in sorted(params.items()))
        secret_key = hmac.new(b"WebAppData", BOT_TOKEN.encode(), hashlib.sha256).digest()
        computed   = hmac.new(secret_key, data_check.encode(), hashlib.sha256).hexdigest()

        if not hmac.compare_digest(computed, hash_value):
            return None

        auth_date = params.get("auth_date", "")
        if auth_date.isdigit() and time.time() - int(auth_date) > INITDATA_MAX_AGE:
            return None   # слишком старая подпись — приложение нужно открыть заново

        user = json.loads(params.get("user", "{}"))
        return {
            "id": str(user.get("id")),
            "username": user.get("username"),
            "first_name": user.get("first_name", "Пользователь"),
        }
    except Exception:
        return None


# ── Dependency: получить user_id из заголовка (и обновить его профиль/юзернейм) ──

# ── Автобэкап базы в Telegram ────────────────────────────────────────────────
# Раз в BACKUP_EVERY_DAYS дней (по умолчанию 7) бот присылает файл базы документом
# в личные сообщения владельца. Включается двумя переменными в Railway → Variables:
#   BACKUP_CHAT_ID    — твой числовой Telegram-id (бот должен быть запущен тобой: /start)
#   BACKUP_EVERY_DAYS — необязательно, как часто (по умолчанию 7)
# Сервер на Railway засыпает, поэтому отдельного «планировщика» нет: когда приложением
# пользуются, обычный запрос заодно проверяет, не пора ли делать бэкап, и если пора —
# отправляет его в фоне, не задерживая ответ. Присланный файл — обычная SQLite-база:
# её можно загрузить обратно через админку («Загрузить базу»).
BACKUP_CHAT_ID    = os.environ.get("BACKUP_CHAT_ID", "").strip()
try:
    BACKUP_EVERY_DAYS = float(os.environ.get("BACKUP_EVERY_DAYS", "7") or 7)
except ValueError:
    BACKUP_EVERY_DAYS = 7.0
TELEGRAM_API_BASE = os.environ.get("TELEGRAM_API_BASE", "https://api.telegram.org").rstrip("/")  # переопределяется только в тестах
_TG_FILE_LIMIT    = 49 * 1024 * 1024    # лимит Telegram на файл — 50 МБ
_BACKUP_STAMP     = DB_PATH + ".lastbackup"
_backup_lock      = threading.Lock()
_backup_state     = {"last_check": 0.0, "last_attempt": 0.0}


def _backup_last_ts() -> float:
    try:
        with open(_BACKUP_STAMP, "r", encoding="utf-8") as f:
            return float(f.read().strip())
    except Exception:
        return 0.0


def _backup_due(now: float = None) -> bool:
    now = time.time() if now is None else now
    return bool(BOT_TOKEN and BACKUP_CHAT_ID) and now - _backup_last_ts() >= BACKUP_EVERY_DAYS * 86400


def _make_db_snapshot(dest_path: str) -> None:
    """Согласованный снимок живой базы средствами SQLite (безопасно при параллельных записях)."""
    src_conn = sqlite3.connect(DB_PATH)
    dst_conn = sqlite3.connect(dest_path)
    try:
        src_conn.backup(dst_conn)
    finally:
        dst_conn.close()
        src_conn.close()


def _telegram_send_file(chat_id: str, filename: str, data: bytes, caption: str = "") -> None:
    boundary = secrets.token_hex(16)
    body = io.BytesIO()

    def w(part):
        body.write(part.encode("utf-8") if isinstance(part, str) else part)

    w(f"--{boundary}\r\n")
    w(f'Content-Disposition: form-data; name="chat_id"\r\n\r\n{chat_id}\r\n')
    if caption:
        w(f"--{boundary}\r\n")
        w(f'Content-Disposition: form-data; name="caption"\r\n\r\n{caption}\r\n')
    w(f"--{boundary}\r\n")
    w(f'Content-Disposition: form-data; name="document"; filename="{filename}"\r\n')
    w("Content-Type: application/octet-stream\r\n\r\n")
    w(data)
    w("\r\n")
    w(f"--{boundary}--\r\n")
    req = urllib.request.Request(
        f"{TELEGRAM_API_BASE}/bot{BOT_TOKEN}/sendDocument",
        data=body.getvalue(),
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as resp:
            result = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:      # Telegram отвечает JSON с описанием и при ошибках
        try:
            result = json.loads(e.read().decode("utf-8"))
        except Exception:
            raise RuntimeError(f"Telegram вернул HTTP {e.code}")
    if not result.get("ok"):
        raise RuntimeError(result.get("description", "Неизвестная ошибка Telegram API"))


def do_backup_to_telegram() -> str:
    """Снимок базы → документом в Telegram. Возвращает имя файла; при ошибке бросает исключение."""
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN не задан")
    if not BACKUP_CHAT_ID:
        raise RuntimeError("BACKUP_CHAT_ID не задан (Railway → Variables)")
    tmpdir = tempfile.mkdtemp(prefix="gymbackup-")
    try:
        snap = os.path.join(tmpdir, "gym.db")
        _make_db_snapshot(snap)
        with open(snap, "rb") as f:
            data = f.read()
        stamp = time.strftime("%Y-%m-%d_%H%M", time.gmtime())
        name = f"gym-{stamp}.db"
        caption = f"Бэкап базы · {stamp} UTC · {max(1, len(data) // 1024)} КБ"
        if len(data) > _TG_FILE_LIMIT:
            data = gzip.compress(data)
            name += ".gz"
            caption += " · сжат gzip: перед загрузкой в админку распакуй"
            if len(data) > _TG_FILE_LIMIT:
                raise RuntimeError("База слишком большая для отправки в Telegram даже после сжатия")
        _telegram_send_file(BACKUP_CHAT_ID, name, data, caption)
        with open(_BACKUP_STAMP, "w", encoding="utf-8") as f:
            f.write(str(time.time()))
        return name
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


def maybe_backup_async() -> None:
    """Дёшево вызывается из обычных запросов: если пора, запускает бэкап в фоне."""
    if not (BOT_TOKEN and BACKUP_CHAT_ID):
        return
    now = time.time()
    if now - _backup_state["last_check"] < 300:        # проверяем не чаще раза в 5 минут
        return
    _backup_state["last_check"] = now
    if not _backup_due(now) or now - _backup_state["last_attempt"] < 3600:   # после неудачи — не чаще раза в час
        return
    if not _backup_lock.acquire(blocking=False):
        return
    _backup_state["last_attempt"] = now

    def run():
        try:
            do_backup_to_telegram()
        except Exception as e:
            print(f"⚠️ Автобэкап не удался: {e}")
            _report_problem("Автобэкап не удался", str(e))
        finally:
            _backup_lock.release()

    threading.Thread(target=run, daemon=True).start()


def get_user_id(x_init_data: str = Header(...)) -> str:
    info = parse_telegram_user(x_init_data)
    if not info or not info.get("id"):
        raise HTTPException(status_code=401, detail="Invalid Telegram auth")
    uid = info["id"]
    with get_db() as conn:
        ensure_profile_and_user(conn, uid, info.get("username"), info.get("first_name"))
    try:
        maybe_backup_async()
    except Exception:
        pass   # бэкап никогда не должен ломать обычный запрос
    return uid


def get_active_profile_id(conn, uid: str) -> int:
    return ensure_profile_and_user(conn, uid)


def normalize_pair(a: str, b: str):
    return (a, b) if a < b else (b, a)


# ── Прогрессия: чистые расчётные функции ─────────────────────────────────────
# Никакого состояния и никаких обращений к БД — только математика. Специально
# отделены от роутов, чтобы их можно было прогнать на фейковых данных без
# поднятия сервера (см. tests в конце файла / отдельный тест-скрипт).
#
# Состояние прогрессии — не одно число повторов, а список повторов по каждому
# рабочему подходу (reps_detail), одной длины с sets_count. Вес один на всю
# сессию (кроме лёгкого дня — см. ниже, там тоже один вес, просто ниже цель
# по повторам). Причина: разные подходы "не сгорают" одинаково — если 3-й
# подход не дотянул, это не должно портить прогресс по 1-му и 2-му.

VARYING_TYPES = ("main_compound", "accessory_compound")  # у этих типов есть роли heavy/light
ROLE_TEMPLATES = {
    1: ["heavy"],
    2: ["heavy", "light"],
    3: ["heavy", "light", "heavy"],
    4: ["heavy", "light", "heavy", "light"],
}
LIGHT_REPS_OFFSET = 1  # лёгкий день: тот же вес, повторы — на 1 меньше цели тяжёлого дня, везде


def round_to_increment(weight: float, increment: float) -> float:
    if not increment:
        return weight
    return round(round(weight / increment) * increment, 3)


def role_template(exercise_type: str, frequency: int):
    if exercise_type in VARYING_TYPES:
        return ROLE_TEMPLATES.get(max(1, min(frequency or 1, 4)), ROLE_TEMPLATES[1])
    return [None]  # изоляция/произвольное — без вариации по дням, каждая сессия "как heavy"


def role_adjust_detail(role: str, anchor_weight: float, anchor_reps_detail: list):
    """Вес/повторы по подходам для light-сессии недели, от heavy-цели этой же недели (anchor)."""
    if role != "light":
        return anchor_weight, list(anchor_reps_detail)
    light_reps = [max(1, r - LIGHT_REPS_OFFSET) for r in anchor_reps_detail]
    return anchor_weight, light_reps



def normalize_range_detail(weight: float, reps_detail: list, low: int, high: int, increment: float):
    """Проекция текущей точки в новый диапазон повторов при ручном редактировании параметров
    прогрессии — просто зажимаем каждый подход в новые границы, без пересчёта веса."""
    return weight, [min(high, max(low, int(r))) for r in reps_detail]


def project_full_success(planned_reps_detail: list, actual_reps: list, high: int, prior_slow_mode: bool,
                          climb_step: int = 1):
    """
    Единая логика "что происходит с целью по повторам, когда сессия полностью выполнена"
    (все подходы >= своего плана, но не все ещё на потолке диапазона — Step UP уже
    отработан отдельно ДО вызова этой функции). Используется в двух местах: здесь же в
    adapt_actual_detail (по факту реально сыгранной сессии) и в generate_remaining_sessions
    для предпоказа ещё не сыгранных сессий (там actual_reps == planned_reps_detail, то есть
    гипотеза "сыграем ровно по плану") — оба места ДОЛЖНЫ использовать один и тот же код,
    иначе предпоказ будущих сессий разойдётся с тем, что реально произойдёт при точном
    попадании в план (см. историю бага).

    climb_step — на сколько повторов растёт цель за один шаг climb/catch-up/чудо (обычно 1;
    режим новичка теперь ускоряет НАБОР ПОВТОРОВ, а не скачок веса — см. историю бага и
    apply_progress_modifiers — поэтому вызывающий код передаёт 2, пока активен beginner_mode).

    Адаптивная скорость прогрессии — три случая:

    1) План был РОВНЫЙ (все подходы на одном уровне) — независимо от того, было прямое
       совпадение с планом или перевыполнение (см. историю бага: раньше "чудо" перехватывало
       такие случаи ДО проверки на uniform_plan и давало более слабый результат, чем обычная
       быстрая прогрессия дала бы на точном совпадении — план 7,7,7, факт 7,7,8 давал только
       8,7,7 вместо честных 8,8,8, то есть перевыполнение выглядело как ЗАМЕДЛЕНИЕ по
       сравнению с точным попаданием в план — так быть не должно, перевыполнение при ровном
       плане не может быть хуже точного попадания). ВСЕ подходы растут на climb_step вместе,
       slow_mode сбрасывается на False (перевыполнение — сильный сигнал, возвращает быструю
       скорость даже если до этого действовал медленный режим).

    2) План был НЕРОВНЫЙ (кто-то отстаёт от лидера, обычно из-за предыдущего catch-up) И
       есть "чудо" — какой-то подход показал результат СВЕРХ своего плана. Прогрессия сразу
       возвращается на быструю скорость (slow_mode сбрасывается). Новая цель ВСЕГДА
       переносится на ПЕРВЫЙ (ведущий) подход — он растёт на climb_step от своего СТАРОГО
       ПЛАНА (не от факта — чудо может случиться на любом подходе, а прогрессировать "с
       нагруженного", то есть уставшего, конца сессии нелогично), остальные подходы остаются
       на прежнем уровне плана. Например план 6,6,7 факт 6,6,9 -> новая цель 7,6,7 (не 9,9,9
       и не 6,6,10).

    3) План был НЕРОВНЫЙ и точное совпадение с планом (без "чуда") — осторожная скорость:
       подтягиваем ОДИН отстающий подход (по порядку) на climb_step к уровню ведущего, не
       выше него. slow_mode остаётся включённым — вернуться к быстрой скорости можно только
       через ровный план (случай 1) или "чудо" на неровном плане (случай 2).

    Возвращает (new_reps_detail, new_slow_mode).
    """
    n = len(planned_reps_detail)
    leader = planned_reps_detail[0]
    uniform_plan = all(p == leader for p in planned_reps_detail)

    if uniform_plan:
        return [min(high, p + climb_step) for p in planned_reps_detail], False

    overperformed = any(actual_reps[i] > planned_reps_detail[i] for i in range(n))
    if overperformed:
        new_reps = list(planned_reps_detail)
        new_reps[0] = min(high, planned_reps_detail[0] + climb_step)
        return new_reps, False

    new_reps = list(planned_reps_detail)
    for i in range(1, n):
        if new_reps[i] < leader:
            new_reps[i] = min(leader, new_reps[i] + climb_step)
            break
    return new_reps, True


def generate_remaining_sessions(exercise_type, frequency, low, high, increment, sets_count,
                                 total_sessions, from_index, anchor_weight, anchor_reps_detail,
                                 anchor_slow_mode: bool = False, achieved_weight=None, achieved_reps_detail=None,
                                 climb_step: int = 1):
    """
    Строит план сессий от from_index (включительно) до total_sessions, начиная с состояния
    (anchor_weight, anchor_reps_detail) — цель БЛИЖАЙШЕЙ ЕЩЁ НЕ СЫГРАННОЙ heavy/"стандартной"
    сессии, по подходам. Роль каждого индекса определяется его АБСОЛЮТНОЙ позицией в шаблоне
    (не сдвигается при перегенерации), поэтому пересчёт с середины недели не путает фазу
    heavy/light. Возвращает список кортежей
    (session_index, role, planned_weight, planned_reps_detail, planned_sets).

    climb_step — см. project_full_success/adapt_actual_detail: пока активен режим новичка,
    оптимистичный предпоказ будущих heavy-границ должен расти на 2 повтора за шаг, а не на 1
    (см. историю бага — раньше предпоказ всегда использовал climb_step=1 независимо от
    режима новичка, поэтому реальный лог "точно по плану" при активном режиме новичка
    внезапно скакал сильнее, чем показывал предпоказ до этого).

    achieved_weight/achieved_reps_detail — необязательная пара "старый план ПЕРВОГО (ведущего)
    подхода только что сыгранной heavy-сессии этой же недели" (см. историю бага — раньше сюда
    передавался ФАКТ, что давало light-дню бонус от чужого перевыполнения; теперь всегда
    старый план ведущего подхода, при точном совпадении с планом факт=план и разницы нет).
    Нужна из-за light-дня: light всегда считается от уровня heavy ЭТОЙ ЖЕ недели (по старому
    плану ведущего подхода, без учёта climb/catch-up/чуда — те уже применены к anchor, но
    anchor представляет ЦЕЛЬ СЛЕДУЮЩЕЙ heavy). Если from_index указывает на light-день (первая
    генерируемая сессия — не heavy), используем achieved для него и всех light-дней той же
    недели; anchor (с climb) вступает в силу начиная со следующей heavy-границы. Если
    achieved не передан (используется при создании/сбросе/новом цикле — там from_index сам
    всегда heavy, light-соседей "с прошлой недели" ещё физически не было), поведение как раньше.

    План на сессии, которые ещё не наступили, — ОПТИМИСТИЧНЫЙ предпоказ: на каждой heavy-границе
    считается гипотеза "а если сыграть точно по плану" — через ту же project_full_success, что и
    реальное логирование, поэтому предпоказ и то, что реально произойдёт при точном попадании в
    план, ВСЕГДА совпадают. Расхождение возможно только когда реальный факт отличается от плана —
    тогда после лога anchor пересчитывается по-настоящему и предпоказ сессий впереди строится уже
    от новой точки.
    """
    template = role_template(exercise_type, frequency)
    freq = len(template)
    first_phase = (from_index - 1) % freq
    if achieved_reps_detail is not None and first_phase != 0:
        # from_index стартует с light-дня той же недели, что и только что сыгранная heavy —
        # используем факт этой heavy, climb ещё не наступил.
        w, reps_detail, slow = achieved_weight, list(achieved_reps_detail), anchor_slow_mode
        pending_climb = True  # climb (переход к anchor) применится на первой же heavy-границе
    else:
        w, reps_detail, slow = anchor_weight, list(anchor_reps_detail), anchor_slow_mode
        pending_climb = False
    out = []
    for idx in range(from_index, total_sessions + 1):
        phase = (idx - 1) % freq
        if phase == 0:
            if pending_climb:
                # Первая heavy-граница после light-дней "переходного" периода — здесь
                # наконец вступает в силу anchor (climb уже посчитан заранее в adapt_actual_detail).
                w, reps_detail, slow = anchor_weight, list(anchor_reps_detail), anchor_slow_mode
                pending_climb = False
            elif idx > from_index:
                if all(r >= high for r in reps_detail):
                    w = round_to_increment(w + increment, increment)
                    reps_detail = [low] * len(reps_detail)
                    slow = False
                else:
                    reps_detail, slow = project_full_success(reps_detail, reps_detail, high, slow, climb_step)
        role = template[phase]
        if role in (None, "heavy"):
            out.append((idx, role, w, list(reps_detail), sets_count))
        else:
            aw, adetail = role_adjust_detail(role, w, reps_detail)
            out.append((idx, role, aw, adetail, sets_count))
    return out


def adapt_actual_detail(planned_weight, planned_reps_detail, actual_detail: list,
                         low, high, increment, prior_fail_streak: int, prior_slow_mode: bool = False,
                         climb_step: int = 1):
    """
    По факту одной heavy/"стандартной" сессии решает новую точку (anchor_weight,
    anchor_reps_detail), новый fail_streak и новый slow_mode (адаптивная скорость
    прогрессии — см. project_full_success).

    climb_step — см. project_full_success; при активном режиме новичка цель растёт на 2
    повтора за шаг вместо 1 (раньше режим новичка удваивал скачок ВЕСА на Step UP — это
    убрано, см. историю бага и apply_progress_modifiers, вес больше не удваивается).

    Step UP:   ВСЕ рабочие подходы достигли верха диапазона → вес +increment,
               повторы всех подходов — к низу нового диапазона, slow_mode сбрасывается
               (новый цикл диапазона начинается с чистого листа).
    Climb/catch-up: не на потолке, все подходы выполнили минимум свой план —
               см. project_full_success для точной логики (чудо/быстро/медленно).
    Hold:      хотя бы один подход не выполнил свой план — план держится на месте по
               всем подходам, ЗА ИСКЛЮЧЕНИЕМ последнего по порядку подхода: если
               не дотянул именно последний — его личная цель понижается прямо до
               факта. Это ЛЮБОЙ провал взводит slow_mode (следующий раз, даже если
               план снова станет ровным и будет выполнен точно, скорость останется
               осторожной — вернуться к быстрой можно только через явное перевыполнение).
    Step DOWN: 1-й подход не набрал СВОЙ ЗАПЛАНИРОВАННЫЙ минимум (не абсолютный
               low диапазона — план может стартовать и ниже low, пока разгоняется
               к нему) ДВАЖДЫ подряд на одном весе → -10%.
               Отслеживается только по первому подходу (обычно самому нагруженному
               в сессии) — общий вес один на всю сессию, поэтому нужен один сигнал,
               а не по подходу.
    """
    n = len(planned_reps_detail)
    if len(actual_detail) < n:
        # неполный объём — не оцениваем UP/DOWN, просто переносим факт по сделанным подходам,
        # план для недостающих подходов не трогаем; fail_streak сбрасываем (как и раньше)
        new_reps = list(planned_reps_detail)
        for i, s in enumerate(actual_detail):
            new_reps[i] = int(s["reps"])
        actual_weight = actual_detail[0]["weight"] if actual_detail else planned_weight
        return actual_weight, new_reps, 0, prior_slow_mode, False

    actual_weight = actual_detail[0]["weight"]
    actual_reps = [int(s["reps"]) for s in actual_detail[:n]]

    if actual_reps[0] < planned_reps_detail[0] and actual_weight == planned_weight:
        if prior_fail_streak >= 1:
            return round_to_increment(actual_weight * 0.9, increment), [low] * n, 0, True, False
        return planned_weight, planned_reps_detail, prior_fail_streak + 1, True, False

    if all(r >= high for r in actual_reps):
        return round_to_increment(actual_weight + increment, increment), [low] * n, 0, False, "stepup"

    if all(actual_reps[i] >= planned_reps_detail[i] for i in range(n)):
        new_reps, new_slow = project_full_success(planned_reps_detail, actual_reps, high, prior_slow_mode, climb_step)
        return actual_weight, new_reps, 0, new_slow, "success"

    # Hold — план держится на месте по всем подходам, кроме последнего при провале:
    # тот понижается прямо до факта (см. docstring выше). Любой провал взводит slow_mode.
    last = n - 1
    new_reps = list(planned_reps_detail)
    if actual_reps[last] < planned_reps_detail[last]:
        new_reps[last] = max(1, actual_reps[last])
    return actual_weight, new_reps, 0, True, "hold"



# ── Унилатеральный режим (независимые треки по сторонам) ────────────────────
# Раньше обе стороны делили один вес (current_weight) и только повторы считались раздельно
# на плоском списке 2*n через тот же движок одним проходом — из-за этого рост веса был
# бутылочным горлышком по слабой стороне: пока обе стороны не долетали до верха диапазона,
# вес не поднимался НИ для одной, а расхождение между сторонами воспринималось как то, что
# алгоритм "подгоняет" слабую сторону под сильную. По просьбе пользователя — теперь у каждой
# стороны полностью свой независимый прогон движка (свой вес, свои повторы, свой fail_streak);
# Л/П последовательно означают одну и ту же физическую сторону от сессии к сессии, без
# пересортировки по силе (в отличие от старого _pack_unilateral_detail/_unpack_unilateral_actual
# ниже, оставленных только для чтения/миграции старых прогрессий).

def _generate_uni_sessions(exercise_type, frequency, low, high, increment, sets_count,
                            total_sessions, from_index, wL, rL_detail, wR, rR_detail,
                            slowL: bool = False, slowR: bool = False,
                            achievedWL=None, achievedRL=None, achievedWR=None, achievedRR=None,
                            climb_step: int = 1):
    """Прогоняет generate_remaining_sessions дважды (по разу на сторону, каждый раз с обычным
    sets_count — без удвоения) и сшивает результат по индексу сессии в один plan на пару.
    achievedW*/achievedR* — то же самое "achieved" (старый план ведущего подхода только что
    сыгранной heavy, для правильного расчёта ближайшего light-дня), но раздельно на каждую
    сторону — см. generate_remaining_sessions. climb_step — см. generate_remaining_sessions,
    общий на обе стороны (beginner_mode — свойство всей прогрессии, не отдельной стороны)."""
    left = generate_remaining_sessions(exercise_type, frequency, low, high, increment,
                                        sets_count, total_sessions, from_index, wL, rL_detail, slowL,
                                        achievedWL, achievedRL, climb_step)
    right = generate_remaining_sessions(exercise_type, frequency, low, high, increment,
                                         sets_count, total_sessions, from_index, wR, rR_detail, slowR,
                                         achievedWR, achievedRR, climb_step)
    return [(idx, role, wl, rl, wr, rr, sc) for (idx, role, wl, rl, sc), (_, _, wr, rr, _) in zip(left, right)]


def _insert_uni_sessions(conn, progression_id: int, sessions, frequency=None, amrap_every_weeks=None):
    """sessions — см. _generate_uni_sessions. AMRAP с unilateral не совмещается (проверяется на
    создании), параметры оставлены для единообразия сигнатуры с _insert_sessions."""
    rows = []
    for idx, role, wl, rl, wr, rr, sets_count in sessions:
        detail = [
            {"weightL": wl, "repsL": rl[i], "weightR": wr, "repsR": rr[i], "bilateral": True}
            for i in range(sets_count)
        ]
        amrap = int(is_amrap_session(idx, frequency, amrap_every_weeks)) if amrap_every_weeks else 0
        rows.append((progression_id, idx, role, wl, rl[0], sets_count, json.dumps(detail, ensure_ascii=False), amrap))
    conn.executemany(
        "INSERT INTO progression_sessions (progression_id, session_index, role, planned_weight, planned_reps, planned_sets, planned_detail, is_amrap) "
        "VALUES (?,?,?,?,?,?,?,?)", rows
    )


def _unpack_uni_actual_side(actual_detail: list, side: str):
    """side: 'L' или 'R'. Список фактических подходов -> (вес, список повторов) для ОДНОЙ
    стороны, без пересортировки по силе — читаем Л/П как есть. Понимает и {weightL,repsL,...},
    и обычный {weight,reps} (сет залогирован без разделения — трактуем как "обе стороны сделали
    одинаково", это fallback смешанного режима, как и раньше)."""
    wk, rk = f"weight{side}", f"reps{side}"
    reps, weight = [], None
    for s in actual_detail:
        if s.get(rk) is not None:
            w, r = s.get(wk), s.get(rk)
        else:
            w, r = s.get("weight"), s.get("reps")
        if weight is None:
            weight = w
        reps.append(int(r or 0))
    return weight, reps


def _uni_mode(prog) -> str:
    """'equalize' (общий вес на обе стороны, как и до independent-режима — подходит для
    бодибилдинга, где важна симметрия) или 'independent' (полностью раздельные треки)."""
    return prog["unilateral_mode"] or "equalize"


def _split_planned_uni_detail(planned_detail: list, side: str):
    """planned_detail сессии (список {weightL,repsL,weightR,repsR}) -> список повторов по
    одной стороне, для сверки "своей цели" в adapt_actual_detail."""
    rk = f"reps{side}"
    return [int(d[rk]) for d in planned_detail]


def _pack_unilateral_detail(weight: float, reps_flat: list) -> list:
    """LEGACY — только для старого формата (общий вес на обе стороны), новые unilateral-
    прогрессии используют _insert_uni_sessions/_generate_uni_sessions выше.
    Плоский список длиной 2*n -> список подходов {weightL,repsL,weightR,repsR} для
    planned_detail/отображения (repsL — слабая сторона пары, repsR — сильная)."""
    return [
        {"weightL": weight, "repsL": reps_flat[2 * i], "weightR": weight, "repsR": reps_flat[2 * i + 1], "bilateral": True}
        for i in range(len(reps_flat) // 2)
    ]


def _unpack_unilateral_actual(actual_detail: list):
    """LEGACY — только для старого формата, новые unilateral-прогрессии используют
    _unpack_uni_actual_side выше (без пересортировки по силе).
    Список фактических подходов -> (вес, плоский список {"weight","reps"} длиной 2*к-во
    подходов, слабая сторона пары первой). Понимает и {weightL,repsL,weightR,repsR}, и обычный
    {weight,reps} — второй вариант (сет по факту залогирован как билатеральный) трактуется как
    "обе стороны сделали одинаково" — это и есть fallback смешанного режима."""
    flat, weight = [], None
    for s in actual_detail:
        if s.get("repsL") is not None:
            wl = s.get("weightL")
            rl, rr = int(s["repsL"]), int(s.get("repsR") if s.get("repsR") is not None else s["repsL"])
        else:
            wl = s.get("weight")
            rl = rr = int(s.get("reps") or 0)
        if weight is None:
            weight = wl
        lo, hi = (rl, rr) if rl <= rr else (rr, rl)
        flat.append({"weight": wl, "reps": lo})
        flat.append({"weight": wl, "reps": hi})
    return weight, flat


# ── RIR и режим новичка: тоже пост-обработка, а не изменение ядра ───────────
# Оба модификатора смотрят только на РЕЗУЛЬТАТ adapt_actual_detail (сработал Step Up
# или нет — определяется просто сравнением new_weight с planned_weight) и либо
# усиливают шаг, либо, в случае RIR=0, откатывают Step Up обратно к "держим потолок
# диапазона ещё раз". Hold и Step Down эти модификаторы не трогают вообще.

def apply_progress_modifiers(new_weight, new_reps_detail, planned_weight, low, high, increment,
                              rir, beginner_mode: bool, outcome="success"):
    """beginner_mode — активен до первого исхода, который не Step Up.

    RIR-модификатор отключён полностью (см. историю бага): он вмешивался почти в
    каждый обычный Hold — RIR>=3 (частое, совершенно нормальное значение при
    работе с не-предельным весом) промотировал обычное "+1 повтор" сразу до
    Step Up, а RIR<=0 снижал вес прямо на Hold, хотя человек мог просто честно
    выполнить план без единого признака провала. Симптом на практике: скачки
    веса на целый инкремент или необъяснимые снижения после сессий, где всё
    прошло по плану, — сильно раньше и чаще, чем должна расти прогрессия.
    Параметр rir оставлен в сигнатуре ради обратной совместимости вызовов и
    сохранности уже записанных значений actual_rir в БД, но здесь больше ни на
    что не влияет; RIR тестового подхода в мастере создания (расчёт стартового
    веса по формуле Эпли) — отдельная, чисто клиентская величина, эту функцию
    вообще не затрагивает. Отдельное поле "RIR" при задании стартовой точки
    (start_rir) было убрано с фронта по той же причине, по которой убрали RIR
    из логирования сессий: оно только записывалось в БД как метаданные для
    текстового превью и никогда не участвовало ни в одном расчёте — то есть
    визуально выглядело как настройка, но реально ни на что не влияло.

    Режим новичка БОЛЬШЕ НЕ удваивает скачок веса на Step UP (см. историю бага —
    пользователь счёл это слишком резким скачком, "50x5 -> сразу 55x5, минуя весь
    диапазон"). Вместо этого он ускоряет НАБОР ПОВТОРОВ между сессиями — climb_step=2
    вместо 1, см. project_full_success/adapt_actual_detail, куда это передаётся ДО
    вызова этой функции. Здесь вес больше не модифицируется вообще — функция оставлена
    как проходной no-op ради обратной совместимости мест вызова.

    outcome ("success" | "hold" | "stepup" | False) сюда передаётся, но не используется
    внутри — оставлен для обратной совместимости мест вызова, которые полагаются на
    него для другой цели (см. generate_remaining_sessions: значения "success"/"stepup"
    сигнализируют вызывающему коду, что достигнутый факт отличается от новой, уже
    climbed/catchup/miracle/выросшей-в-весе цели, и потому нужно передать achieved
    отдельно для ближайшего ещё не сыгранного light-дня той же недели).
    """
    return new_weight, new_reps_detail


# ── AMRAP-тест (идея Лайла Макдональда): периодическая объективная проверка ──
# Раз в N недель heavy-сессия становится тестовой: обычный план по подходам, но
# последний подход — в отказ (AMRAP). Вместо покошагового Step Up дальнейший
# рабочий вес пересчитывается от РЕАЛЬНОГО 1ПМ (форм. Эпли), а не от одного
# инкремента — так быстрее ловим случаи, когда обычная прогрессия отстаёт от
# реального роста силы (или, наоборот, забежала вперёд).
# Не совместим с unilateral в этой версии — сознательно, чтобы не плодить
# комбинаторику "AMRAP по каждой стороне" без реального запроса на неё.

AMRAP_BREAKTHROUGH_PCT = 0.08   # дельта факт/прогноз 1ПМ, после которой считаем это прорывом
AMRAP_SETBACK_PCT = -0.08       # и наоборот — заметной просадкой


def epley_1rm(weight: float, reps: int) -> float:
    return weight * (1 + reps / 30)


def is_amrap_session(session_index: int, frequency: int, amrap_every_weeks):
    """Каждая первая heavy-сессия недели (phase==0 в role_template — см. generate_remaining_sessions)
    считающейся недели становится AMRAP-тестом. None/0 — тест выключен."""
    if not amrap_every_weeks:
        return False
    freq = frequency or 1
    week = ((session_index - 1) // freq) + 1
    phase = (session_index - 1) % freq
    return phase == 0 and week % amrap_every_weeks == 0


def adapt_amrap(planned_weight, planned_reps, low, increment, actual_weight, actual_reps):
    """
    Последний (AMRAP, в отказ) подход теста -> новая рабочая точка (вес, повторы
    для новой цели ВСЕХ подходов сессии).

    Прогноз 1ПМ берётся от ТЕКУЩЕГО плана этой сессии (planned_weight на
    planned_reps) — то, сколько подход должен был показать по обычной
    прогрессии, если бы это был не тест, а рядовая heavy-сессия. Раньше прогноз
    брался от верха диапазона повторов (high) — из-за этого честное совпадение
    факта с текущим планом читалось как "просадка" (сравнение шло с гипотезой
    "а если бы ты сделал реповый максимум диапазона"), и обычный, ожидаемый
    результат теста почти всегда скатывался в нейтральную ветку, которая
    форсировала Step Up на целый инкремент, перепрыгивая остаток диапазона
    повторов вместо того, чтобы просто продолжить обычную прогрессию оттуда,
    где план сейчас реально находится.

    - Явный прорыв силы (факт заметно выше прогноза) — пересчитываем рабочий
      вес от факта на низ диапазона повторов, СРАЗУ отражая новый уровень силы.
    - Явная просадка (факт заметно ниже прогноза) — вес мягко снижается,
      повторы — на низ диапазона (осторожный рестарт).
    - Нейтральный исход (факт близко к прогнозу — ни то ни другое) — тест не
      считается решающим сигналом сам по себе: возвращаем None, вызывающий код
      в этом случае прогоняет сессию через обычную двойную прогрессию по
      подходам (adapt_actual_detail), как рядовую heavy-сессию, а не тест —
      план продолжает идти оттуда, где сейчас реально находится, а не
      форсированно прыгает на целый инкремент веса.

    Возвращает новый рабочий вес, либо None (нейтральный исход — см. выше).
    """
    predicted_1rm = epley_1rm(planned_weight, planned_reps)
    actual_1rm = epley_1rm(actual_weight, actual_reps)
    delta = (actual_1rm - predicted_1rm) / predicted_1rm if predicted_1rm else 0

    if delta >= AMRAP_BREAKTHROUGH_PCT:
        return round_to_increment(actual_1rm / (1 + low / 30), increment)
    if delta <= AMRAP_SETBACK_PCT:
        return round_to_increment(planned_weight * 0.95, increment)
    return None


# ── Модели ────────────────────────────────────────────────────────────────────

def _check_date(d):
    try:
        datetime.date.fromisoformat(d or "")
        if len(d) != 10:
            raise ValueError
    except ValueError:
        raise HTTPException(400, "Неверная дата")

def _check_exercises(exs, max_items=100, max_sets=100, max_json=400_000):
    """Грубые ограничения формы и размера: данные видят друзья в ленте — один испорченный
    или раздутый пост не должен тормозить чужие устройства."""
    if len(exs) > max_items:
        raise HTTPException(400, "Слишком много упражнений")
    for e in exs:
        if not isinstance(e, dict):
            raise HTTPException(400, "Неверный формат упражнения")
        sets = e.get("sets")
        if sets is not None and (not isinstance(sets, list) or len(sets) > max_sets):
            raise HTTPException(400, "Неверный формат подходов")
    if len(json.dumps(exs, ensure_ascii=False)) > max_json:
        raise HTTPException(413, "Слишком большой объём данных")

MAX_DURATION_SEC = 48 * 3600

def _check_duration(sec):
    if sec is not None and not (0 <= sec <= MAX_DURATION_SEC):
        raise HTTPException(400, "Неверная длительность")

def _row_dur(r):
    """duration_sec из строки БД; терпимо к базе без этой колонки (старый файл после восстановления)."""
    try:
        return r["duration_sec"]
    except (IndexError, KeyError):
        return None

def _fmt_duration_ru(sec) -> str:
    if sec is None:
        return ""
    h, m = divmod(int(sec) // 60, 60)
    return (f"{h} ч {m:02d} мин" if h else f"{m} мин") if (h or m) else "меньше минуты"

def _check_title(name, limit=200):
    if len(name or "") > limit:
        raise HTTPException(400, "Слишком длинное название")


class WorkoutIn(BaseModel):
    id:        int
    name:      str
    date:      str
    exercises: list
    duration_sec: Optional[int] = None   # длительность тренировки, сек; не передано — не менять
    client_id:  Optional[str] = None   # id записи, придуманный телефоном: повторное сохранение не плодит дубль
    profile_id: Optional[int] = None   # в какой профиль писать (досылка без связи); не передан — активный

class MeasurementIn(BaseModel):
    id:   int
    name: str
    date: str
    data: dict = {}
    client_id: Optional[str] = None

class WeighInIn(BaseModel):
    date:       str
    weight:     float
    replace_id: Optional[int] = None   # правка существующей записи (в т.ч. со сменой даты)

class TemplateIn(BaseModel):
    id:        int
    name:      str
    exercises: list   # [{name: str, sets_count: int, bilateral: bool}, ...]
    client_id: Optional[str] = None

class ProfileCreateIn(BaseModel):
    name: str

class ProfileUpdateIn(BaseModel):
    name:              Optional[str] = None
    is_main:           Optional[bool] = None
    show_workouts:     Optional[bool] = None
    show_exercises:    Optional[bool] = None
    show_comments:     Optional[bool] = None
    show_measurements: Optional[bool] = None
    avatar:            Optional[dict] = None   # {} = сбросить на вид по умолчанию
    stats_pins:        Optional[list] = None   # до 3 названий упражнений (или null)

class FriendUsernameIn(BaseModel):
    username: str

class FriendCodeIn(BaseModel):
    code: str

class FriendRequestActionIn(BaseModel):
    request_id: int

class NewsPostIn(BaseModel):
    title: str
    body: str

class CommentIn(BaseModel):
    text: str

class ExerciseNoteIn(BaseModel):
    name: str
    note: str = ""

class ExerciseNoteRenameIn(BaseModel):
    old_name: str
    new_name: str

class ManualSetIn(BaseModel):
    weight:  Optional[float] = None
    reps:    Optional[int] = None
    weightL: Optional[float] = None
    repsL:   Optional[int] = None
    weightR: Optional[float] = None
    repsR:   Optional[int] = None

class ManualSessionIn(BaseModel):
    sets: list[ManualSetIn]   # каждый подход — свой вес/повторы, без общего "на всю тренировку"

class ProgressionCreateIn(BaseModel):
    exercise_name:  str
    mode:           str                       # 'manual' | 'calculated'
    # calculated:
    exercise_type:  Optional[str] = None       # main_compound|accessory_compound|isolation|custom
    goal:           Optional[str] = None       # strength|hypertrophy|strength_hypertrophy
    rep_unit:       str = "reps"               # оставлено для обратной совместимости, всегда "reps"
    rep_range_low:  Optional[int] = None
    rep_range_high: Optional[int] = None
    frequency:      Optional[int] = None
    sets_count:     Optional[int] = None
    increment:      Optional[float] = None
    start_weight:   Optional[float] = None
    start_reps:     Optional[int] = None
    start_rir:      Optional[float] = None
    weeks:          Optional[int] = None       # длительность цикла в неделях (total_sessions = weeks*frequency)
    deload_enabled: bool = False
    unilateral:     bool = False               # раздельный учёт по сторонам
    unilateral_mode: str = "equalize"          # "equalize" (общий вес, подстройка слабой стороны под сильную)
                                                # | "independent" (полностью раздельные треки веса и повторов)
    beginner_mode:  bool = False                # удвоенный шаг Step Up, выключается сам после первого не-UP
    amrap_every_weeks: Optional[int] = None     # раз в N недель heavy-сессия становится AMRAP-тестом; несовместимо с unilateral
    # manual:
    manual_sessions: list[ManualSessionIn] = []

class ProgressionEditIn(BaseModel):
    goal:           Optional[str] = None
    rep_range_low:  Optional[int] = None
    rep_range_high: Optional[int] = None
    frequency:      Optional[int] = None
    sets_count:     Optional[int] = None
    increment:      Optional[float] = None
    deload_enabled: Optional[bool] = None
    amrap_every_weeks: Optional[int] = None

class ResetStartIn(BaseModel):
    start_weight:  float
    start_reps:    int
    beginner_mode: bool = False

class SessionLogIn(BaseModel):
    actual_weight: float
    actual_reps:   int
    actual_sets:   int
    actual_rir:    Optional[float] = None
    workout_id:    Optional[int] = None
    actual_detail: Optional[list[ManualSetIn]] = None   # подробный факт по каждому подходу (произвольный режим)

class NewCycleIn(BaseModel):
    weeks:          Optional[int] = None
    goal:           Optional[str] = None
    rep_range_low:  Optional[int] = None
    rep_range_high: Optional[int] = None
    frequency:      Optional[int] = None
    sets_count:     Optional[int] = None
    increment:      Optional[float] = None
    deload_enabled: Optional[bool] = None


# ── Роуты: тренировки ─────────────────────────────────────────────────────────

@app.get("/workouts")
def list_workouts(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        rows = conn.execute(
            "SELECT * FROM workouts WHERE profile_id=? ORDER BY id DESC", (pid,)
        ).fetchall()
    return [{"id":r["id"],"name":r["name"],"date":r["date"],"exercises":json.loads(r["exercises"]),
             "duration_sec":_row_dur(r)} for r in rows]


def _clean_client_id(cid):
    if cid is None:
        return None
    if not (0 < len(cid) <= 64):
        raise HTTPException(400, "Недопустимый идентификатор записи")
    return cid


def _id_by_client_id(conn, table, pid, cid):
    """table — только константы из кода, не пользовательский ввод."""
    if not cid:
        return None
    row = conn.execute(f"SELECT id FROM {table} WHERE profile_id=? AND client_id=?", (pid, cid)).fetchone()
    return row["id"] if row else None


@app.post("/workouts")
def save_workout(w: WorkoutIn, x_init_data: str = Header(...)):
    _check_date(w.date); _check_title(w.name); _check_exercises(w.exercises); _check_duration(w.duration_sec)
    cid = _clean_client_id(w.client_id)
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        if w.profile_id is not None and w.profile_id != pid:
            own = conn.execute("SELECT id FROM profiles WHERE id=? AND owner_id=?", (w.profile_id, uid)).fetchone()
            if not own:
                raise HTTPException(404, "Профиль не найден")
            pid = w.profile_id

        # «поле не передано» (старый фронтенд) ≠ «передано null»: в первом случае длительность не трогаем
        fields_set = getattr(w, "model_fields_set", None)
        if fields_set is None:
            fields_set = getattr(w, "__fields_set__", set())
        exercises = json.dumps(w.exercises, ensure_ascii=False)

        def update(row_id):
            conn.execute(
                "UPDATE workouts SET name=?, date=?, exercises=? WHERE profile_id=? AND id=?",
                (w.name, w.date, exercises, pid, row_id)
            )
            if "duration_sec" in fields_set:
                conn.execute("UPDATE workouts SET duration_sec=? WHERE profile_id=? AND id=?", (w.duration_sec, pid, row_id))
            return {"ok": True, "id": row_id}

        if w.id != -1:
            existing = conn.execute("SELECT id FROM workouts WHERE profile_id=? AND id=?", (pid, w.id)).fetchone()
            if existing:
                return update(w.id)
        same = _id_by_client_id(conn, "workouts", pid, cid)
        if same is not None:
            return update(same)
        try:
            cur = conn.execute(
                "INSERT INTO workouts (user_id, profile_id, name, date, exercises, duration_sec, client_id) VALUES (?,?,?,?,?,?,?)",
                (uid, pid, w.name, w.date, exercises, w.duration_sec, cid)
            )
        except sqlite3.IntegrityError:
            same = _id_by_client_id(conn, "workouts", pid, cid)
            if same is None:
                raise
            return update(same)
        return {"ok": True, "id": cur.lastrowid}


@app.delete("/workouts/{workout_id}")
def delete_workout(workout_id: int, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        conn.execute("DELETE FROM workouts WHERE profile_id=? AND id=?", (pid, workout_id))
    return {"ok": True}


# ── Роуты: шаблоны тренировок ─────────────────────────────────────────────────

@app.get("/templates")
def list_templates(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        rows = conn.execute(
            "SELECT * FROM templates WHERE profile_id=? ORDER BY id DESC", (pid,)
        ).fetchall()
    return [{"id":r["id"],"name":r["name"],"exercises":json.loads(r["exercises"])} for r in rows]


@app.post("/templates")
def save_template(t: TemplateIn, x_init_data: str = Header(...)):
    _check_title(t.name); _check_exercises(t.exercises)
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        if t.id != -1:
            existing = conn.execute(
                "SELECT id FROM templates WHERE profile_id=? AND id=?", (pid, t.id)
            ).fetchone()
        else:
            existing = None

        row_id = t.id if existing else _id_by_client_id(conn, "templates", pid, _clean_client_id(t.client_id))
        if row_id is not None:
            conn.execute(
                "UPDATE templates SET name=?, exercises=? WHERE profile_id=? AND id=?",
                (t.name, json.dumps(t.exercises, ensure_ascii=False), pid, row_id)
            )
            return {"ok": True, "id": row_id}
        else:
            cur = conn.execute(
                "INSERT INTO templates (user_id, profile_id, name, exercises, client_id) VALUES (?,?,?,?,?)",
                (uid, pid, t.name, json.dumps(t.exercises, ensure_ascii=False), _clean_client_id(t.client_id))
            )
            return {"ok": True, "id": cur.lastrowid}


@app.delete("/templates/{template_id}")
def delete_template(template_id: int, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        conn.execute("DELETE FROM templates WHERE profile_id=? AND id=?", (pid, template_id))
    return {"ok": True}


# ── Роуты: замеры ─────────────────────────────────────────────────────────────

@app.get("/measurements")
def list_measurements(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        rows = conn.execute(
            "SELECT * FROM measurements WHERE profile_id=? ORDER BY id DESC", (pid,)
        ).fetchall()
    result = []
    for r in rows:
        item = {"id":r["id"],"name":r["name"],"date":r["date"]}
        item.update(json.loads(r["data"]))
        result.append(item)
    return result


@app.post("/measurements")
def save_measurement(m: MeasurementIn, x_init_data: str = Header(...)):
    _check_date(m.date); _check_title(m.name)
    if len(json.dumps(m.dict(), ensure_ascii=False)) > 60_000:
        raise HTTPException(413, "Слишком большой объём данных")
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        if m.id != -1:
            existing = conn.execute(
                "SELECT id FROM measurements WHERE profile_id=? AND id=?", (pid, m.id)
            ).fetchone()
        else:
            existing = None

        data = dict(m.data)
        if "custom" in data:
            cleaned = _clean_custom_values(data["custom"])
            if cleaned:
                data["custom"] = cleaned
            else:
                data.pop("custom")
        data_json = json.dumps(data, ensure_ascii=False)
        row_id = m.id if existing else _id_by_client_id(conn, "measurements", pid, _clean_client_id(m.client_id))
        if row_id is not None:
            conn.execute(
                "UPDATE measurements SET name=?, date=?, data=? WHERE profile_id=? AND id=?",
                (m.name, m.date, data_json, pid, row_id)
            )
            return {"ok": True, "id": row_id}
        else:
            cur = conn.execute(
                "INSERT INTO measurements (user_id, profile_id, name, date, data, client_id) VALUES (?,?,?,?,?,?)",
                (uid, pid, m.name, m.date, data_json, _clean_client_id(m.client_id))
            )
            return {"ok": True, "id": cur.lastrowid}


# ── Роуты: взвешивания ────────────────────────────────────────────────────────
# Быстрые записи веса (блок «Текущий вес» на вкладке «Замеры»). Живут отдельно от
# замеров: не засоряют их список. Вес, вписанный внутрь замера, на график и в
# список взвешиваний попадает на стороне фронтенда — он берётся прямо из самих
# замеров, поэтому ничего не дублируется и не может разойтись (удалил замер —
# его вес пропал из графика). Одна запись на дату в профиле.

_WEIGH_IN_DDL = """
    CREATE TABLE IF NOT EXISTS weigh_ins (
        id         INTEGER PRIMARY KEY AUTOINCREMENT,
        user_id    TEXT NOT NULL,
        profile_id INTEGER NOT NULL,
        date       TEXT NOT NULL,
        weight     REAL NOT NULL,
        UNIQUE (profile_id, date)
    )
"""

_MEASURE_LAYOUT_DDL = """
    CREATE TABLE IF NOT EXISTS measure_layouts (
        profile_id INTEGER PRIMARY KEY,
        user_id    TEXT NOT NULL,
        layout     TEXT NOT NULL
    )
"""

_CUSTOM_FIELD_DDL = """
    CREATE TABLE IF NOT EXISTS custom_fields (
        profile_id INTEGER PRIMARY KEY,
        user_id    TEXT NOT NULL,
        fields     TEXT NOT NULL
    )
"""

def _ensure_weigh_ins(conn):
    # Админка умеет подменять файл базы «на лету» (загрузка старого gym.db), а
    # init_db при этом не перезапускается — страхуемся, чтобы старая база без
    # этих таблиц (взвешивания, раскладка показателей, свои поля замеров) не ломала
    # вкладку до перезапуска сервера.
    conn.execute(_WEIGH_IN_DDL)
    conn.execute(_MEASURE_LAYOUT_DDL)
    conn.execute(_CUSTOM_FIELD_DDL)

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

def _weigh_in_json(r):
    return {"id": r["id"], "date": r["date"], "weight": r["weight"]}


@app.get("/weigh-ins")
def list_weigh_ins(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        _ensure_weigh_ins(conn)
        pid = get_active_profile_id(conn, uid)
        rows = conn.execute(
            "SELECT id, date, weight FROM weigh_ins WHERE profile_id=? ORDER BY date DESC, id DESC", (pid,)
        ).fetchall()
    return [_weigh_in_json(r) for r in rows]


@app.post("/weigh-ins")
def save_weigh_in(body: WeighInIn, x_init_data: str = Header(...)):
    """Создаёт или обновляет взвешивание на дату (одна запись на дату). С replace_id
    сначала убирает правимую запись — так её можно перенести на другую дату одним
    запросом; если на новой дате уже есть запись, она заменяется."""
    if not _DATE_RE.match(body.date or ""):
        raise HTTPException(400, "Неверная дата")
    try:
        datetime.date.fromisoformat(body.date)
    except ValueError:
        raise HTTPException(400, "Неверная дата")
    w = round(body.weight, 2)
    if not (20 <= w <= 400):
        raise HTTPException(400, "Вес должен быть от 20 до 400 кг")
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        _ensure_weigh_ins(conn)
        pid = get_active_profile_id(conn, uid)
        if body.replace_id is not None:
            conn.execute("DELETE FROM weigh_ins WHERE profile_id=? AND id=?", (pid, body.replace_id))
        conn.execute(
            "INSERT INTO weigh_ins (user_id, profile_id, date, weight) VALUES (?,?,?,?) "
            "ON CONFLICT(profile_id, date) DO UPDATE SET weight=excluded.weight",
            (uid, pid, body.date, w)
        )
        row = conn.execute(
            "SELECT id, date, weight FROM weigh_ins WHERE profile_id=? AND date=?", (pid, body.date)
        ).fetchone()
    return _weigh_in_json(row)


@app.delete("/weigh-ins/{weigh_in_id}")
def delete_weigh_in(weigh_in_id: int, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        _ensure_weigh_ins(conn)
        pid = get_active_profile_id(conn, uid)
        conn.execute("DELETE FROM weigh_ins WHERE profile_id=? AND id=?", (pid, weigh_in_id))
    return {"ok": True}


# ── Свои поля замеров ──────────────────────────────────────────────────────────
# Человек может завести собственную метрику (пульс покоя, обхват запястья, ...).
# Значения лежат прямо в замере, в data["custom"] = [{name, unit, value}] — вместе с
# названием и единицей, поэтому друзьям, ленте и экспорту не нужен отдельный справочник,
# а удаление поля из формы не ломает историю. Справочник (custom_fields) нужен только
# форме нового замера: какие поля предлагать вписать. Поле опознаётся по названию без
# учёта регистра и лишних пробелов.

CUSTOM_FIELD_MAX = 12
CUSTOM_NAME_MAX = 40
CUSTOM_UNIT_MAX = 12

def _norm_name(s) -> str:
    return " ".join(str(s).split()).lower()

def _has_control(s: str) -> bool:
    return any(ord(ch) < 32 for ch in s)

def _is_custom_key(k) -> bool:
    """Ключ плитки для своего поля: «c:» + название в канонической (нормализованной) форме."""
    if not isinstance(k, str) or not k.startswith("c:"):
        return False
    n = k[2:]
    return 1 <= len(n) <= CUSTOM_NAME_MAX and n == _norm_name(n) and not _has_control(n)

def _clean_custom_values(raw):
    """Значения своих полей в замере: только список словарей с разумными name/unit и числовым
    value, без повторов. Всё остальное молча отбрасывается (в ленте и профиле друга это
    выводится как текст, так что мусор не должен туда попадать)."""
    out, seen = [], set()
    if not isinstance(raw, list):
        return out
    for e in raw:
        if not isinstance(e, dict):
            continue
        name = " ".join(str(e.get("name", "")).split())
        unit = str(e.get("unit", "") or "").strip()
        val = str(e.get("value", "")).strip().replace(",", ".")
        if not (1 <= len(name) <= CUSTOM_NAME_MAX) or _has_control(name) or len(unit) > CUSTOM_UNIT_MAX or _has_control(unit):
            continue
        try:
            f = float(val)
        except ValueError:
            continue
        if f != f or f in (float("inf"), float("-inf")) or len(val) > 20:
            continue
        k = _norm_name(name)
        if k in seen:
            continue
        seen.add(k)
        out.append({"name": name, "unit": unit, "value": val})
        if len(out) >= CUSTOM_FIELD_MAX:
            break
    return out

class CustomFieldIn(BaseModel):
    name: str
    unit: str = ""

class CustomFieldsIn(BaseModel):
    fields: List[CustomFieldIn] = []

def _clean_custom_fields(fields):
    out, seen = [], set()
    reserved = {_norm_name(l) for l in _MEASUREMENT_FIELD_LABELS.values()}
    for f in fields:
        name = " ".join(f.name.split())
        unit = f.unit.strip()
        if not (1 <= len(name) <= CUSTOM_NAME_MAX) or _has_control(name):
            raise HTTPException(400, f"Название — от 1 до {CUSTOM_NAME_MAX} символов")
        if len(unit) > CUSTOM_UNIT_MAX or _has_control(unit):
            raise HTTPException(400, f"Единица — до {CUSTOM_UNIT_MAX} символов")
        k = _norm_name(name)
        if k in reserved:
            raise HTTPException(400, "Такой показатель уже есть среди стандартных")
        if k in seen:
            raise HTTPException(400, "Поле с таким названием уже есть")
        seen.add(k)
        out.append({"name": name, "unit": unit})
    if len(out) > CUSTOM_FIELD_MAX:
        raise HTTPException(400, f"Не больше {CUSTOM_FIELD_MAX} своих полей")
    return out


@app.get("/custom-fields")
def get_custom_fields(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        _ensure_weigh_ins(conn)
        pid = get_active_profile_id(conn, uid)
        row = conn.execute("SELECT fields FROM custom_fields WHERE profile_id=?", (pid,)).fetchone()
    out = []
    if row:
        try:
            for f in json.loads(row["fields"]):
                if isinstance(f, dict) and isinstance(f.get("name"), str) and 1 <= len(f["name"]) <= CUSTOM_NAME_MAX:
                    out.append({"name": f["name"], "unit": str(f.get("unit", ""))[:CUSTOM_UNIT_MAX]})
        except Exception:
            out = []
    return {"fields": out[:CUSTOM_FIELD_MAX]}


@app.put("/custom-fields")
def put_custom_fields(body: CustomFieldsIn, x_init_data: str = Header(...)):
    fields = _clean_custom_fields(body.fields)
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        _ensure_weigh_ins(conn)
        pid = get_active_profile_id(conn, uid)
        conn.execute(
            "INSERT INTO custom_fields (profile_id, user_id, fields) VALUES (?,?,?) "
            "ON CONFLICT(profile_id) DO UPDATE SET fields=excluded.fields",
            (pid, uid, json.dumps(fields, ensure_ascii=False))
        )
    return {"fields": fields}


# ── Роуты: раскладка показателей на вкладке «Замеры» ───────────────────────────
# Какие параметры замеров (талия, грудь, ...) вынесены на главный экран вкладки как
# плитки, в каком порядке и в какой форме — «число» или «график», половина ширины
# или во всю. Хранится на профиль (у каждого профиля свой дневник). Вес сюда не
# входит: это отдельный главный блок.

MEASURE_LAYOUT_MAX_TILES = 6
_TILE_FORMS = ("value", "chart")
_TILE_SIZES = ("half", "full")

class MeasureTileIn(BaseModel):
    key:  str
    form: str = "value"
    size: str = "half"

class MeasureLayoutIn(BaseModel):
    tiles: List[MeasureTileIn] = []

def _clean_layout(tiles):
    """Проверка и нормализация раскладки: только известные параметры (кроме веса),
    без повторов, не больше MEASURE_LAYOUT_MAX_TILES, форма/размер из допустимых."""
    out, seen = [], set()
    for t in tiles:
        if t.key == "weight" or not (t.key in _MEASUREMENT_FIELD_LABELS or _is_custom_key(t.key)):
            raise HTTPException(400, f"Неизвестный параметр: {t.key}")
        if t.key in seen:
            raise HTTPException(400, "Параметр добавлен дважды")
        if t.form not in _TILE_FORMS or t.size not in _TILE_SIZES:
            raise HTTPException(400, "Неверная форма или размер плитки")
        seen.add(t.key)
        out.append({"key": t.key, "form": t.form, "size": t.size})
    if len(out) > MEASURE_LAYOUT_MAX_TILES:
        raise HTTPException(400, f"Не больше {MEASURE_LAYOUT_MAX_TILES} показателей")
    return out


def _read_layout_tiles(conn, pid):
    """Сохранённая раскладка профиля, очищенная от всего, что не проходит проверку
    (устаревшие/битые плитки тихо отпадают, а не ломают экран)."""
    row = conn.execute("SELECT layout FROM measure_layouts WHERE profile_id=?", (pid,)).fetchone()
    tiles = []
    if row:
        try:
            raw = json.loads(row["layout"])
            for t in raw.get("tiles", []):
                if (isinstance(t, dict) and t.get("key") != "weight"
                        and (t.get("key") in _MEASUREMENT_FIELD_LABELS or _is_custom_key(t.get("key")))
                        and t.get("form") in _TILE_FORMS and t.get("size") in _TILE_SIZES
                        and all(x["key"] != t["key"] for x in tiles)):
                    tiles.append({"key": t["key"], "form": t["form"], "size": t["size"]})
        except Exception:
            tiles = []
    return tiles[:MEASURE_LAYOUT_MAX_TILES]


@app.get("/measure-layout")
def get_measure_layout(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        _ensure_weigh_ins(conn)
        pid = get_active_profile_id(conn, uid)
        tiles = _read_layout_tiles(conn, pid)
    return {"tiles": tiles}


@app.put("/measure-layout")
def put_measure_layout(body: MeasureLayoutIn, x_init_data: str = Header(...)):
    tiles = _clean_layout(body.tiles)
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        _ensure_weigh_ins(conn)
        pid = get_active_profile_id(conn, uid)
        conn.execute(
            "INSERT INTO measure_layouts (profile_id, user_id, layout) VALUES (?,?,?) "
            "ON CONFLICT(profile_id) DO UPDATE SET layout=excluded.layout",
            (pid, uid, json.dumps({"tiles": tiles}, ensure_ascii=False))
        )
    return {"tiles": tiles}


@app.delete("/measurements/{measurement_id}")
def delete_measurement(measurement_id: int, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        conn.execute("DELETE FROM measurements WHERE profile_id=? AND id=?", (pid, measurement_id))
    return {"ok": True}


# ── Роуты: заметки к упражнениям ────────────────────────────────────────────
# Общее описание упражнения (техника, сетап и т.д.) — привязано к профилю и
# названию упражнения (без учёта регистра), не к конкретной тренировке.

@app.get("/exercise-notes")
def list_exercise_notes(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        rows = conn.execute(
            "SELECT name_lc, note FROM exercise_notes WHERE profile_id=?", (pid,)
        ).fetchall()
    return {r["name_lc"]: r["note"] for r in rows}


@app.put("/exercise-notes")
def save_exercise_note(body: ExerciseNoteIn, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    name_lc = body.name.strip().lower()
    if not name_lc:
        raise HTTPException(400, "Пустое название упражнения")
    note = body.note.strip()
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        if note:
            conn.execute(
                "INSERT OR REPLACE INTO exercise_notes (profile_id, name_lc, note) VALUES (?,?,?)",
                (pid, name_lc, note)
            )
        else:
            # Пустое описание — просто убираем запись, нет смысла её хранить
            conn.execute("DELETE FROM exercise_notes WHERE profile_id=? AND name_lc=?", (pid, name_lc))
    return {"ok": True}


@app.put("/exercise-notes/rename")
def rename_exercise_note(body: ExerciseNoteRenameIn, x_init_data: str = Header(...)):
    """Переносит заметку на новое имя при переименовании упражнения (см. commitRenameEx на фронте)."""
    uid = get_user_id(x_init_data)
    old_lc = body.old_name.strip().lower()
    new_lc = body.new_name.strip().lower()
    if not old_lc or not new_lc or old_lc == new_lc:
        return {"ok": True}
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        clash = conn.execute(
            "SELECT 1 FROM exercise_notes WHERE profile_id=? AND name_lc=?", (pid, new_lc)
        ).fetchone()
        if clash:
            # Под новым именем уже есть своя заметка — не перетираем её, старую просто убираем
            conn.execute("DELETE FROM exercise_notes WHERE profile_id=? AND name_lc=?", (pid, old_lc))
        else:
            conn.execute(
                "UPDATE exercise_notes SET name_lc=? WHERE profile_id=? AND name_lc=?",
                (new_lc, pid, old_lc)
            )
        # Прогрессии ищут совпадение тренировок по exercise_name_lc — без этого
        # переименование "отвязывает" прогрессию от будущих тренировок. Если под
        # новым именем уже есть своя активная прогрессия — конфликт частичного
        # уникального индекса; переименование заметки при этом всё равно должно
        # пройти, поэтому глушим только эту часть.
        try:
            conn.execute(
                "UPDATE progressions SET exercise_name=?, exercise_name_lc=? WHERE profile_id=? AND exercise_name_lc=?",
                (body.new_name.strip(), new_lc, pid, old_lc)
            )
        except sqlite3.IntegrityError:
            pass
    return {"ok": True}


def _renamed_exercises(raw, old_lc, new_name):
    """JSON списка упражнений с заменённым названием; None — менять нечего."""
    try:
        items = json.loads(raw)
    except (TypeError, ValueError):
        return None
    if not isinstance(items, list):
        return None
    changed = False
    for e in items:
        if isinstance(e, dict) and str(e.get("name") or "").strip().lower() == old_lc and e.get("name") != new_name:
            e["name"] = new_name
            changed = True
    return json.dumps(items, ensure_ascii=False) if changed else None


@app.post("/exercises/rename")
def rename_exercise(body: ExerciseNoteRenameIn, x_init_data: str = Header(...)):
    """Переименование (и объединение) упражнения одной операцией: тренировки, шаблоны,
    описание, прогрессии и закреплённые рекорды активного профиля. Либо всё, либо ничего."""
    uid = get_user_id(x_init_data)
    new_name = body.new_name.strip()
    old_lc = body.old_name.strip().lower()
    new_lc = new_name.lower()
    if not old_lc or not new_lc:
        raise HTTPException(400, "Пустое название упражнения")
    _check_title(new_name)
    counts = {}
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        for table in ("workouts", "templates"):
            counts[table] = 0
            for r in conn.execute(f"SELECT id, exercises FROM {table} WHERE profile_id=?", (pid,)).fetchall():
                changed = _renamed_exercises(r["exercises"], old_lc, new_name)
                if changed is not None:
                    conn.execute(f"UPDATE {table} SET exercises=? WHERE id=?", (changed, r["id"]))
                    counts[table] += 1

        def note_of(name_lc):
            row = conn.execute("SELECT note FROM exercise_notes WHERE profile_id=? AND name_lc=?", (pid, name_lc)).fetchone()
            return row["note"] if row else ""

        note = note_of(new_lc)
        if old_lc != new_lc:
            old_note = note_of(old_lc)
            if old_note:
                # при объединении сохраняем оба описания: сначала то, что уже было под новым именем
                if not note:
                    note = old_note
                elif old_note not in note:
                    note = note + "\n\n" + old_note
                conn.execute("INSERT OR REPLACE INTO exercise_notes (profile_id, name_lc, note) VALUES (?,?,?)", (pid, new_lc, note))
            conn.execute("DELETE FROM exercise_notes WHERE profile_id=? AND name_lc=?", (pid, old_lc))

        try:
            conn.execute(
                "UPDATE progressions SET exercise_name=?, exercise_name_lc=? WHERE profile_id=? AND exercise_name_lc=?",
                (new_name, new_lc, pid, old_lc)
            )
        except sqlite3.IntegrityError:
            pass   # под новым именем уже есть своя активная прогрессия — старую не трогаем

        pins = None
        row = conn.execute("SELECT stats_pins FROM profiles WHERE id=?", (pid,)).fetchone()
        stored = _json_or_none(row["stats_pins"]) if row else None
        if isinstance(stored, list):
            seen, pins = set(), []
            for x in stored:
                if isinstance(x, str) and x.strip().lower() == old_lc:
                    x = new_name
                key = x.strip().lower() if isinstance(x, str) else None
                if key is not None and key in seen:
                    x = None
                seen.add(key)
                pins.append(x)
            conn.execute("UPDATE profiles SET stats_pins=? WHERE id=?", (json.dumps(pins, ensure_ascii=False), pid))
    return {"ok": True, "note": note, "pins": pins, **counts}


# ── Внешность персонажа и рекорды: валидация и чтение ─────────────────────────
# Сервер намеренно НЕ знает список допустимых значений (палитры живут во
# фронтенде и будут расширяться): он лишь гарантирует, что в базу попадёт
# маленький безопасный JSON — короткие ключи, значения-идентификаторы
# ("blue", "s2", "wink") либо true/false. Всё остальное отсекается. Показ
# другим людям при этом безопасен: фронтенд рисует только те id, которые есть
# в его палитрах, а любые незнакомые значения заменяет на вид по умолчанию.

_AVATAR_KEY = re.compile(r"^[a-zA-Z][a-zA-Z0-9]{0,15}$")
_AVATAR_VAL = re.compile(r"^[a-z0-9_]{1,24}$")
_AVATAR_MAX_KEYS = 16
_PIN_MAX_LEN = 120


def _clean_avatar(a: dict):
    """Возвращает JSON-строку для БД либо None (пустой словарь = по умолчанию)."""
    if not a:
        return None
    if len(a) > _AVATAR_MAX_KEYS:
        raise HTTPException(400, "Слишком много параметров внешности")
    out = {}
    for k, v in a.items():
        if not isinstance(k, str) or not _AVATAR_KEY.match(k):
            raise HTTPException(400, "Недопустимый параметр внешности")
        if isinstance(v, bool):
            out[k] = v
        elif isinstance(v, str) and _AVATAR_VAL.match(v):
            out[k] = v
        else:
            raise HTTPException(400, "Недопустимое значение параметра внешности")
    return json.dumps(out, ensure_ascii=False)


def _clean_pins(p: list):
    """Ровно 3 слота: строка (название упражнения) либо None."""
    if len(p) > 3:
        raise HTTPException(400, "Можно выбрать не больше трёх упражнений")
    out = []
    for x in p:
        if x is None:
            out.append(None)
        elif isinstance(x, str):
            s = x.strip()
            if len(s) > _PIN_MAX_LEN:
                raise HTTPException(400, "Слишком длинное название упражнения")
            out.append(s or None)
        else:
            raise HTTPException(400, "Недопустимое значение в списке рекордов")
    while len(out) < 3:
        out.append(None)
    return json.dumps(out, ensure_ascii=False)


def _json_or_none(raw):
    """Читает JSON из колонки; битые/пустые данные дают None (= по умолчанию)."""
    if not raw:
        return None
    try:
        return json.loads(raw)
    except Exception:
        return None


# ── Роуты: профили ─────────────────────────────────────────────────────────────

@app.get("/profiles")
def list_profiles(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        active_id = get_active_profile_id(conn, uid)
        rows = conn.execute("SELECT * FROM profiles WHERE owner_id=? ORDER BY id", (uid,)).fetchall()
    return [{
        "id": r["id"], "name": r["name"], "is_main": bool(r["is_main"]),
        "show_workouts": bool(r["show_workouts"]), "show_exercises": bool(r["show_exercises"]),
        "show_comments": bool(r["show_comments"]), "show_measurements": bool(r["show_measurements"]),
        "is_active": r["id"] == active_id,
        "avatar": _json_or_none(r["avatar"]), "stats_pins": _json_or_none(r["stats_pins"]),
    } for r in rows]


@app.post("/profiles")
def create_profile(p: ProfileCreateIn, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    name = p.name.strip() or "Новый профиль"
    with get_db() as conn:
        cur = conn.execute(
            "INSERT INTO profiles (owner_id, name, is_main, show_workouts, show_exercises, show_comments, show_measurements) "
            "VALUES (?,?,0,1,1,1,1)",
            (uid, name)
        )
        return {"ok": True, "id": cur.lastrowid}


@app.put("/profiles/{profile_id}")
def update_profile(profile_id: int, p: ProfileUpdateIn, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        row = conn.execute("SELECT * FROM profiles WHERE id=? AND owner_id=?", (profile_id, uid)).fetchone()
        if not row:
            raise HTTPException(404, "Профиль не найден")

        fields, values = [], []
        if p.name is not None:
            fields.append("name=?"); values.append(p.name.strip() or row["name"])
        if p.show_workouts is not None:
            fields.append("show_workouts=?"); values.append(int(p.show_workouts))
        if p.show_exercises is not None:
            fields.append("show_exercises=?"); values.append(int(p.show_exercises))
        if p.show_comments is not None:
            fields.append("show_comments=?"); values.append(int(p.show_comments))
        if p.show_measurements is not None:
            fields.append("show_measurements=?"); values.append(int(p.show_measurements))
        if p.avatar is not None:
            fields.append("avatar=?"); values.append(_clean_avatar(p.avatar))
        if p.stats_pins is not None:
            fields.append("stats_pins=?"); values.append(_clean_pins(p.stats_pins))
        if p.is_main is not None:
            if p.is_main:
                conn.execute("UPDATE profiles SET is_main=0 WHERE owner_id=?", (uid,))
            fields.append("is_main=?"); values.append(int(p.is_main))

        if fields:
            values.extend([profile_id, uid])
            conn.execute(f"UPDATE profiles SET {', '.join(fields)} WHERE id=? AND owner_id=?", values)
    return {"ok": True}


@app.delete("/profiles/{profile_id}")
def delete_profile(profile_id: int, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        count = conn.execute("SELECT COUNT(*) c FROM profiles WHERE owner_id=?", (uid,)).fetchone()["c"]
        if count <= 1:
            raise HTTPException(400, "Нельзя удалить последний профиль")

        # ВАЖНО: сначала убеждаемся, что профиль принадлежит тому, кто удаляет, —
        # иначе по номеру можно было бы стереть данные чужого профиля
        if not conn.execute("SELECT 1 FROM profiles WHERE id=? AND owner_id=?", (profile_id, uid)).fetchone():
            raise HTTPException(404, "Профиль не найден")

        conn.execute("DELETE FROM workouts WHERE profile_id=?", (profile_id,))
        conn.execute("DELETE FROM measurements WHERE profile_id=?", (profile_id,))
        _ensure_weigh_ins(conn)
        conn.execute("DELETE FROM weigh_ins WHERE profile_id=?", (profile_id,))
        conn.execute("DELETE FROM measure_layouts WHERE profile_id=?", (profile_id,))
        conn.execute("DELETE FROM custom_fields WHERE profile_id=?", (profile_id,))
        conn.execute("DELETE FROM templates WHERE profile_id=?", (profile_id,))
        conn.execute("DELETE FROM exercise_notes WHERE profile_id=?", (profile_id,))
        conn.execute("DELETE FROM progression_sessions WHERE progression_id IN "
                     "(SELECT id FROM progressions WHERE profile_id=?)", (profile_id,))
        conn.execute("DELETE FROM progressions WHERE profile_id=?", (profile_id,))
        conn.execute("DELETE FROM profiles WHERE id=? AND owner_id=?", (profile_id, uid))

        active = conn.execute("SELECT active_profile_id FROM users WHERE user_id=?", (uid,)).fetchone()
        if active and active["active_profile_id"] == profile_id:
            fallback = conn.execute("SELECT id FROM profiles WHERE owner_id=? ORDER BY id LIMIT 1", (uid,)).fetchone()
            if fallback:
                conn.execute("UPDATE users SET active_profile_id=? WHERE user_id=?", (fallback["id"], uid))
    return {"ok": True}


@app.post("/profiles/{profile_id}/activate")
def activate_profile(profile_id: int, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        row = conn.execute("SELECT id FROM profiles WHERE id=? AND owner_id=?", (profile_id, uid)).fetchone()
        if not row:
            raise HTTPException(404, "Профиль не найден")
        conn.execute("UPDATE users SET active_profile_id=? WHERE user_id=?", (profile_id, uid))
    return {"ok": True}


# Те же подписи полей замеров, что и во фронтенде (App.jsx → MEASUREMENT_FIELDS),
# используются только для читаемого текстового экспорта.
_MEASUREMENT_FIELD_LABELS = {
    "weight": "Вес тела", "waist": "Талия", "chest": "Грудь", "shoulders": "Плечи",
    "armRight": "Правая рука", "armLeft": "Левая рука",
    "forearmRight": "Правое предплечье", "forearmLeft": "Левое предплечье",
    "glutes": "Ягодицы", "quadRight": "Правый квадрицепс", "quadLeft": "Левый квадрицепс",
    "calfRight": "Правая икра", "calfLeft": "Левая икра",
}


def _fmt_date_ru(iso: str) -> str:
    try:
        y, m, d = iso.split("-")
        return f"{d}.{m}.{y}"
    except Exception:
        return iso


def _fmt_set_line(s: dict):
    if s.get("bilateral"):
        wl, rl = s.get("weightL") or "—", s.get("repsL") or "—"
        wr, rr = s.get("weightR") or "—", s.get("repsR") or "—"
        if not any([s.get("weightL"), s.get("repsL"), s.get("weightR"), s.get("repsR")]):
            return None
        return f"Л {wl} кг × {rl}  ·  П {wr} кг × {rr}"
    w, r = s.get("weight"), s.get("reps")
    if not (w or r):
        return None
    return f"{w or '—'} кг × {r or '—'} повт"


def _fmt_progression_role(role):
    return {"heavy": "Тяжёлая", "light": "Лёгкая"}.get(role, "")


def _fmt_progression_session_line(s, rep_unit: str) -> str:
    s = dict(s)  # s может быть как sqlite3.Row (экспорт), так и обычным dict — Row не умеет .get()
    unit = "повт"
    role = f" ({_fmt_progression_role(s['role'])})" if s.get("role") else ""

    planned_detail = s.get("planned_detail")
    if isinstance(planned_detail, str):
        planned_detail = json.loads(planned_detail)
    if planned_detail:
        plan = "План: " + "; ".join(_fmt_set_line(d) or "—" for d in planned_detail) + role
    else:
        plan = f"План: {s['planned_weight']} кг × {s['planned_reps']} {unit} × {s['planned_sets']} подх{role}"

    if s["status"] == "done":
        actual_detail = s.get("actual_detail")
        if isinstance(actual_detail, str):
            actual_detail = json.loads(actual_detail)
        if actual_detail:
            fact = "Факт: " + "; ".join(_fmt_set_line(d) or "—" for d in actual_detail)
        else:
            fact = f"Факт: {s['actual_weight']} кг × {s['actual_reps']} {unit} × {s['actual_sets']} подх"
        return f"{plan}  →  {fact}"
    if s["status"] == "skipped":
        return f"{plan}  →  пропущена"
    return f"{plan}  →  ещё не выполнена"


def _build_progression_export(progression_rows_with_sessions) -> list:
    lines = []
    for prog, sessions in progression_rows_with_sessions:
        status = {"active": "активна", "completed": "завершена"}.get(prog["status"], prog["status"])
        mode = "произвольная" if prog["mode"] == "manual" else "расчётная"
        lines.append(f"• {prog['exercise_name']} — {mode}, {status}")
        if prog["mode"] == "calculated":
            goal_label = {"strength": "сила", "hypertrophy": "гипертрофия",
                          "strength_hypertrophy": "сила+гипертрофия"}.get(prog["goal"], prog["goal"] or "—")
            lines.append(f"  Цель: {goal_label}  ·  диапазон {prog['rep_range_low']}–{prog['rep_range_high']}  ·  шаг {prog['increment']} кг")
        for s in sessions:
            lines.append(f"  {s['session_index']}. {_fmt_progression_session_line(s, prog['rep_unit'] or 'reps')}")
        lines.append("")
    return lines



def _build_profile_export(profile_name: str, workout_rows, measurement_rows, exercise_notes: dict,
                           progression_rows_with_sessions=None, weigh_in_rows=None) -> str:
    lines = [
        f"ДНЕВНИК ТРЕНИРОВОК — {profile_name}",
        f"Экспорт от {datetime.datetime.now().strftime('%d.%m.%Y %H:%M')}",
        "",
        "=" * 40,
        f"ТРЕНИРОВКИ ({len(workout_rows)})",
        "=" * 40,
        "",
    ]

    # history_by_name: имя упражнения -> список (дата, [строки подходов], комментарий),
    # собирается за один проход по тренировкам — используется дальше для раздела УПРАЖНЕНИЯ
    history_by_name = {}
    for w in sorted(workout_rows, key=lambda r: (r["date"], r["id"])):
        exercises = json.loads(w["exercises"])
        dur = _row_dur(w)
        lines.append(f"{_fmt_date_ru(w['date'])} · {w['name']}" + (f" · {_fmt_duration_ru(dur)}" if dur is not None else ""))
        for i, ex in enumerate(exercises, 1):
            ex_name = (ex.get("name") or f"Упражнение {i}").strip()
            set_lines = [fs for fs in (_fmt_set_line(s) for s in ex.get("sets", [])) if fs]
            comment = (ex.get("comment") or "").strip()
            # время, затраченное на упражнение (по таймеру в форме), — если записано
            ex_dur = ex.get("dur_sec")
            dur_txt = f" · {_fmt_duration_ru(ex_dur)}" if isinstance(ex_dur, (int, float)) and not isinstance(ex_dur, bool) and ex_dur > 0 else ""
            lines.append(f"  {i}. {ex_name}{dur_txt}")
            for si, fs in enumerate(set_lines, 1):
                lines.append(f"     {si}) {fs}")
            if comment:
                lines.append(f"     Комментарий: {comment}")
            if ex_name:
                history_by_name.setdefault(ex_name, []).append((w["date"], set_lines, comment))
        lines += ["", "-" * 40, ""]

    lines += ["=" * 40, f"ЗАМЕРЫ ({len(measurement_rows)})", "=" * 40, ""]

    for m in sorted(measurement_rows, key=lambda r: (r["date"], r["id"])):
        data = json.loads(m["data"])
        lines.append(f"{_fmt_date_ru(m['date'])} · {m['name']}")
        filled = False
        for key, label in _MEASUREMENT_FIELD_LABELS.items():
            val = data.get(key)
            if val not in (None, ""):
                unit = "кг" if key == "weight" else "см"
                lines.append(f"  {label}: {val} {unit}")
                filled = True
        for c in _clean_custom_values(data.get("custom")):
            lines.append(f"  {c['name']}: {c['value']}" + (f" {c['unit']}" if c["unit"] else ""))
            filled = True
        comment = (data.get("comment") or "").strip()
        if not filled and not comment:
            lines.append("  (ничего не заполнено)")
        if comment:
            lines.append(f"  Комментарий: {comment}")
        lines.append("")

    # Быстрые взвешивания (блок «Текущий вес»). Вес из самих замеров выше уже есть.
    if weigh_in_rows:
        lines += ["=" * 40, f"ВЗВЕШИВАНИЯ ({len(weigh_in_rows)})", "=" * 40, ""]
        for r in sorted(weigh_in_rows, key=lambda r: (r["date"], r["id"])):
            wv = r["weight"]
            lines.append(f"{_fmt_date_ru(r['date'])} · {wv:g} кг")
        lines.append("")

    # Упражнения — список + описание техники + ПОЛНАЯ история по каждому (как в
    # приложении на вкладке «Упражнения»), а не просто перечисление названий.
    sorted_names = sorted(history_by_name.keys(), key=lambda s: s.lower())
    lines += ["=" * 40, f"УПРАЖНЕНИЯ ({len(sorted_names)})", "=" * 40, ""]
    for name in sorted_names:
        lines.append(f"• {name}")
        note = (exercise_notes.get(name.strip().lower()) or "").strip()
        if note:
            lines.append(f"  Описание: {note}")
        entries = sorted(history_by_name[name], key=lambda e: e[0])
        lines.append(f"  История ({len(entries)}):")
        for date, set_lines, comment in entries:
            body = "; ".join(set_lines) if set_lines else "(без данных)"
            lines.append(f"    {_fmt_date_ru(date)} — {body}")
            if comment:
                lines.append(f"      Комментарий: {comment}")
        lines.append("")

    if progression_rows_with_sessions:
        lines += ["=" * 40, f"ПРОГРЕССИИ ({len(progression_rows_with_sessions)})", "=" * 40, ""]
        lines += _build_progression_export(progression_rows_with_sessions)

    return "\n".join(lines)




# Отправка файла ботом прямо в чат — самый надёжный способ доставить файл
# пользователю внутри Telegram: сохранить/переслать документ из чата
# поддерживается на 100% всегда и везде (в отличие от WebApp.downloadFile,
# который на части версий iOS пока просто ничего не делает). BOT_TOKEN уже
# задан выше (используется и для проверки initData).


def _send_telegram_document(chat_id: str, filename: str, content: bytes, caption: str = "") -> None:
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN не задан на бэкенде (Railway → Variables)")
    boundary = secrets.token_hex(16)
    body = io.BytesIO()

    def w(part):
        body.write(part.encode("utf-8") if isinstance(part, str) else part)

    w(f"--{boundary}\r\n")
    w(f'Content-Disposition: form-data; name="chat_id"\r\n\r\n{chat_id}\r\n')
    if caption:
        w(f"--{boundary}\r\n")
        w(f'Content-Disposition: form-data; name="caption"\r\n\r\n{caption}\r\n')
    w(f"--{boundary}\r\n")
    w(f'Content-Disposition: form-data; name="document"; filename="{filename}"\r\n')
    w("Content-Type: text/plain; charset=utf-8\r\n\r\n")
    w(content)
    w("\r\n")
    w(f"--{boundary}--\r\n")

    req = urllib.request.Request(
        f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument",
        data=body.getvalue(),
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        result = json.loads(resp.read().decode("utf-8"))
    if not result.get("ok"):
        raise RuntimeError(result.get("description", "Неизвестная ошибка Telegram API"))


# ── Telegram-бот (вебхук) ────────────────────────────────────────────────────
# Раньше отдельный сервис bot.py на long polling: он сам, постоянно, каждые
# несколько секунд стучался к серверам Telegram ("есть что-то новое?"). Для
# Railway это непрерывный ИСХОДЯЩИЙ трафик, а "уход в сон" у Railway считается
# именно по отсутствию исходящего трафика — поэтому такой сервис никогда не
# засыпал, даже когда ботом реально никто не пользовался, и жёг деньги просто
# так. Вебхук устроен наоборот: Telegram сам присылает HTTP-запрос СЮДА, когда
# есть новое сообщение — между сообщениями никакого трафика нет вообще, и этот
# бэкенд спит между запросами так же, как и всегда (весь остальной код тут
# уже был к этому готов — своих исходящих фоновых соединений у него и не было).
# Вся логика — ровно то, что раньше делал bot.py: ответ на /start (и на
# /start с payload приглашения) с кнопкой открытия Mini App.

def _send_telegram_message(chat_id, text: str, reply_markup: dict = None) -> None:
    if not BOT_TOKEN:
        return
    payload = {"chat_id": chat_id, "text": text}
    if reply_markup:
        payload["reply_markup"] = reply_markup
    req = urllib.request.Request(
        f"{TELEGRAM_API_BASE}/bot{BOT_TOKEN}/sendMessage",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            resp.read()
    except Exception:
        pass  # ответ боту — не критичная операция, не должна ронять обработку вебхука


@app.post("/telegram/webhook/{secret}", include_in_schema=False)
async def telegram_webhook(secret: str, request: Request):
    # Секрет прямо в пути — простая защита от посторонних POST-запросов на
    # этот адрес (Telegram всегда шлёт его же, раз он задан при setWebhook).
    if not TELEGRAM_WEBHOOK_SECRET or secret != TELEGRAM_WEBHOOK_SECRET:
        raise HTTPException(404, "Not found")
    try:
        update = await request.json()
    except Exception:
        return {"ok": True}

    message = update.get("message") or {}
    text = (message.get("text") or "").strip()
    chat_id = (message.get("chat") or {}).get("id")
    if chat_id and text.startswith("/start"):
        parts = text.split(maxsplit=1)
        webapp_url = WEBAPP_URL
        reply_text = "Привет! Нажми кнопку чтобы открыть дневник тренировок 👇"
        if len(parts) > 1:
            invite_payload = parts[1].strip()
            sep = "&" if "?" in webapp_url else "?"
            webapp_url = f"{webapp_url}{sep}invite={invite_payload}"
            reply_text = "Тебя пригласили в дневник тренировок! Нажми кнопку — и вы автоматически станете друзьями 👇"
        reply_markup = {"inline_keyboard": [[{"text": "💪 Открыть дневник", "web_app": {"url": webapp_url}}]]}
        await run_in_threadpool(_send_telegram_message, chat_id, reply_text, reply_markup)

    # Telegram ждёт быстрый 200 OK на любое обновление, иначе будет повторять
    # доставку — отвечаем ok даже на сообщения, которые не /start.
    return {"ok": True}


@app.on_event("startup")
def _register_telegram_webhook():
    if not (BOT_TOKEN and PUBLIC_URL and TELEGRAM_WEBHOOK_SECRET):
        return  # не всё настроено — тихо пропускаем, вебхук можно включить и вручную (см. деплой)
    url = f"{PUBLIC_URL}/telegram/webhook/{TELEGRAM_WEBHOOK_SECRET}"
    req = urllib.request.Request(
        f"{TELEGRAM_API_BASE}/bot{BOT_TOKEN}/setWebhook?url={urllib.parse.quote(url, safe='')}",
        method="POST",
    )
    def register():
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                resp.read()
        except Exception:
            pass  # Telegram недоступен в момент старта — вебхук остаётся прежним

    # в фоне: сервер начинает отвечать сразу, не дожидаясь Telegram
    threading.Thread(target=register, daemon=True).start()


def _profile_export_data(profile_id: int, uid: str):
    with get_db() as conn:
        profile = conn.execute(
            "SELECT * FROM profiles WHERE id=? AND owner_id=?", (profile_id, uid)
        ).fetchone()
        if not profile:
            raise HTTPException(404, "Профиль не найден")
        workout_rows = conn.execute("SELECT * FROM workouts WHERE profile_id=?", (profile_id,)).fetchall()
        measurement_rows = conn.execute("SELECT * FROM measurements WHERE profile_id=?", (profile_id,)).fetchall()
        _ensure_weigh_ins(conn)
        weigh_in_rows = conn.execute("SELECT * FROM weigh_ins WHERE profile_id=?", (profile_id,)).fetchall()
        note_rows = conn.execute(
            "SELECT name_lc, note FROM exercise_notes WHERE profile_id=?", (profile_id,)
        ).fetchall()
        exercise_notes = {r["name_lc"]: r["note"] for r in note_rows}
        progression_rows = conn.execute(
            "SELECT * FROM progressions WHERE profile_id=? ORDER BY id", (profile_id,)
        ).fetchall()
        progressions_with_sessions = []
        for prog in progression_rows:
            sessions = conn.execute(
                "SELECT * FROM progression_sessions WHERE progression_id=? ORDER BY session_index", (prog["id"],)
            ).fetchall()
            progressions_with_sessions.append((prog, sessions))
    text = _build_profile_export(profile["name"], workout_rows, measurement_rows, exercise_notes,
                                  progressions_with_sessions, weigh_in_rows)
    return profile["name"], text


@app.post("/profiles/{profile_id}/export-to-chat")
def export_to_chat(profile_id: int, x_init_data: str = Header(...)):
    """Отправляет текстовый экспорт профиля документом в чат с ботом — надёжно
    работает на любой платформе, в отличие от скачивания файла внутри веб-вью."""
    uid = get_user_id(x_init_data)
    profile_name, text = _profile_export_data(profile_id, uid)
    filename = f"{profile_name}.txt"
    try:
        _send_telegram_document(uid, filename, text.encode("utf-8"), caption=f"Экспорт профиля «{profile_name}»")
    except Exception as e:
        raise HTTPException(502, f"Не удалось отправить файл в Telegram: {e}")
    return {"ok": True}


@app.get("/profiles/{profile_id}/export")
def export_profile(profile_id: int, x_init_data: str = Header(...)):
    """Текстовый экспорт профиля для скачивания напрямую из браузера (вне Telegram) —
    внутри Telegram на телефонах используется export-to-chat, см. выше."""
    uid = get_user_id(x_init_data)
    profile_name, text = _profile_export_data(profile_id, uid)
    ascii_name = "workout-export.txt"
    utf8_name = urllib.parse.quote(f"{profile_name}.txt")
    headers = {"Content-Disposition": f"attachment; filename=\"{ascii_name}\"; filename*=UTF-8''{utf8_name}"}
    return PlainTextResponse(text, media_type="text/plain; charset=utf-8", headers=headers)


# ── Роуты: друзья ──────────────────────────────────────────────────────────────

@app.get("/me/invite-link")
def get_invite_link(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        row = conn.execute("SELECT invite_code FROM users WHERE user_id=?", (uid,)).fetchone()
        code = row["invite_code"] if row else None
        if not code:
            code = secrets.token_hex(4)
            conn.execute("UPDATE users SET invite_code=? WHERE user_id=?", (code, uid))
    return {"code": code}


@app.get("/friends")
def list_friends(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        rows = conn.execute(
            "SELECT user_a, user_b FROM friends WHERE user_a=? OR user_b=?", (uid, uid)
        ).fetchall()
        friend_ids = [r["user_b"] if r["user_a"] == uid else r["user_a"] for r in rows]
        friends = []
        for fid in friend_ids:
            u = conn.execute(
                "SELECT user_id, username, first_name FROM users WHERE user_id=?", (fid,)
            ).fetchone()
            if u:
                friends.append({
                    "id": u["user_id"],
                    "username": u["username"],
                    "name": u["first_name"] or u["username"] or "Без имени",
                })
    return friends


@app.get("/friends/search")
def search_users(q: str = "", x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    query = q.strip().lstrip("@").lower()
    if not query:
        return []
    with get_db() as conn:
        rows = conn.execute(
            "SELECT user_id, username, first_name FROM users WHERE lower(username)=? AND user_id!=?",
            (query, uid)
        ).fetchall()
    return [{"id": r["user_id"], "username": r["username"], "name": r["first_name"] or r["username"]} for r in rows]


def _add_friends_instant(conn, uid: str, tid: str):
    """
    Мгновенное добавление в друзья без заявки — используется только для
    приглашения по персональной ссылке: сам факт того, что человек получил
    и открыл именно эту ссылку, уже подтверждает обе стороны (её сгенерировал
    и осознанно отправил владелец, её осознанно открыл получатель) — заявка
    с подтверждением тут не нужна, в отличие от добавления через поиск по
    юзернейму, где принимающая сторона видит впервые слышащее имя.
    Если уже висит встречная заявка (например, до этого искали друг друга по
    юзернейму) — она автоматически закрывается как принятая, чтобы не остался
    задублированный pending-запрос рядом с уже установленной дружбой.
    """
    a, b = normalize_pair(uid, tid)
    already = conn.execute("SELECT 1 FROM friends WHERE user_a=? AND user_b=?", (a, b)).fetchone()
    if already:
        return {"status": "already_friends"}
    conn.execute(
        "UPDATE friend_requests SET status='accepted', responded_at=datetime('now') "
        "WHERE status='pending' AND ((from_user_id=? AND to_user_id=?) OR (from_user_id=? AND to_user_id=?))",
        (uid, tid, tid, uid)
    )
    conn.execute("INSERT OR IGNORE INTO friends (user_a, user_b) VALUES (?,?)", (a, b))
    return {"status": "accepted"}


def _create_friend_request(conn, uid: str, tid: str):
    """
    Создаёт заявку в друзья uid → tid, либо — если tid уже отправил такую же
    заявку uid раньше (оба искали друг друга одновременно) — сразу принимает
    её и добавляет в friends, без дублирования запроса в обе стороны.
    Ничего не делает, если уже друзья или заявка уже висит в любую сторону.
    """
    a, b = normalize_pair(uid, tid)
    already = conn.execute("SELECT 1 FROM friends WHERE user_a=? AND user_b=?", (a, b)).fetchone()
    if already:
        return {"status": "already_friends"}

    reverse = conn.execute(
        "SELECT id FROM friend_requests WHERE from_user_id=? AND to_user_id=? AND status='pending'",
        (tid, uid)
    ).fetchone()
    if reverse:
        conn.execute("UPDATE friend_requests SET status='accepted', responded_at=datetime('now') WHERE id=?", (reverse["id"],))
        conn.execute("INSERT OR IGNORE INTO friends (user_a, user_b) VALUES (?,?)", (a, b))
        return {"status": "accepted"}

    existing = conn.execute(
        "SELECT id, status FROM friend_requests WHERE from_user_id=? AND to_user_id=?", (uid, tid)
    ).fetchone()
    if existing and existing["status"] == "pending":
        return {"status": "already_pending"}
    if existing:
        conn.execute(
            "UPDATE friend_requests SET status='pending', created_at=datetime('now'), responded_at=NULL WHERE id=?",
            (existing["id"],)
        )
    else:
        conn.execute("INSERT INTO friend_requests (from_user_id, to_user_id) VALUES (?,?)", (uid, tid))
    return {"status": "pending"}


@app.post("/friends/add-by-username")
def add_friend_by_username(body: FriendUsernameIn, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    uname = body.username.strip().lstrip("@").lower()
    with get_db() as conn:
        target = conn.execute("SELECT user_id FROM users WHERE lower(username)=?", (uname,)).fetchone()
        if not target:
            raise HTTPException(404, "Пользователь не найден. Возможно он ещё не открывал приложение.")
        tid = target["user_id"]
        if tid == uid:
            raise HTTPException(400, "Нельзя добавить себя")
        result = _create_friend_request(conn, uid, tid)
    return result


@app.post("/friends/add-by-code")
def add_friend_by_code(body: FriendCodeIn, x_init_data: str = Header(...)):
    # Добавление по персональной ссылке-приглашению — сразу в друзья, без
    # заявки на подтверждение (см. docstring _add_friends_instant).
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        target = conn.execute("SELECT user_id FROM users WHERE invite_code=?", (body.code.strip(),)).fetchone()
        if not target:
            raise HTTPException(404, "Ссылка недействительна")
        tid = target["user_id"]
        if tid == uid:
            return {"status": "already_friends"}
        result = _add_friends_instant(conn, uid, tid)
    return result


@app.get("/friends/requests")
def list_friend_requests(x_init_data: str = Header(...)):
    """Входящие заявки (ожидающие решения этого пользователя)."""
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        rows = conn.execute(
            "SELECT fr.id, fr.from_user_id, fr.created_at, u.username, u.first_name "
            "FROM friend_requests fr JOIN users u ON u.user_id = fr.from_user_id "
            "WHERE fr.to_user_id=? AND fr.status='pending' ORDER BY fr.created_at DESC",
            (uid,)
        ).fetchall()
    return [
        {
            "request_id": r["id"],
            "id": r["from_user_id"],
            "username": r["username"],
            "name": r["first_name"] or r["username"] or "Без имени",
            "created_at": r["created_at"],
        }
        for r in rows
    ]


@app.post("/friends/requests/accept")
def accept_friend_request(body: FriendRequestActionIn, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        req = conn.execute(
            "SELECT * FROM friend_requests WHERE id=? AND to_user_id=? AND status='pending'",
            (body.request_id, uid)
        ).fetchone()
        if not req:
            raise HTTPException(404, "Заявка не найдена")
        conn.execute("UPDATE friend_requests SET status='accepted', responded_at=datetime('now') WHERE id=?", (req["id"],))
        a, b = normalize_pair(uid, req["from_user_id"])
        conn.execute("INSERT OR IGNORE INTO friends (user_a, user_b) VALUES (?,?)", (a, b))
    return {"ok": True}


@app.post("/friends/requests/decline")
def decline_friend_request(body: FriendRequestActionIn, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        req = conn.execute(
            "SELECT id FROM friend_requests WHERE id=? AND to_user_id=? AND status='pending'",
            (body.request_id, uid)
        ).fetchone()
        if not req:
            raise HTTPException(404, "Заявка не найдена")
        conn.execute("UPDATE friend_requests SET status='declined', responded_at=datetime('now') WHERE id=?", (req["id"],))
    return {"ok": True}


@app.delete("/friends/{friend_id}")
def remove_friend(friend_id: str, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    a, b = normalize_pair(uid, friend_id)
    with get_db() as conn:
        conn.execute("DELETE FROM friends WHERE user_a=? AND user_b=?", (a, b))
    return {"ok": True}


@app.get("/friends/{friend_id}/profile")
def get_friend_profile(friend_id: str, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    a, b = normalize_pair(uid, friend_id)
    with get_db() as conn:
        is_friend = conn.execute(
            "SELECT 1 FROM friends WHERE user_a=? AND user_b=?", (a, b)
        ).fetchone()
        if not is_friend:
            raise HTTPException(403, "Это не ваш друг")

        user = conn.execute(
            "SELECT first_name, username FROM users WHERE user_id=?", (friend_id,)
        ).fetchone()
        name = (user["first_name"] if user else None) or (user["username"] if user else None) or "Пользователь"

        profile = conn.execute(
            "SELECT * FROM profiles WHERE owner_id=? AND is_main=1", (friend_id,)
        ).fetchone()

        if not profile:
            return {
                "name": name, "profile_name": None,
                "show_workouts": False, "show_exercises": False, "show_measurements": False,
                "workouts": [], "measurements": [],
                "weigh_ins": [], "measure_layout": {"tiles": []},
                "avatar": None, "stats_pins": None,
            }

        show_w = bool(profile["show_workouts"])
        show_e = bool(profile["show_exercises"])
        show_c = bool(profile["show_comments"])
        show_m = bool(profile["show_measurements"])

        workouts = []
        if show_w or show_e:
            rows = conn.execute(
                "SELECT * FROM workouts WHERE profile_id=? ORDER BY id DESC", (profile["id"],)
            ).fetchall()
            for r in rows:
                exs = json.loads(r["exercises"])
                if not show_c:
                    for ex in exs:
                        ex["comment"] = ""
                workouts.append({"id": r["id"], "name": r["name"], "date": r["date"], "exercises": exs, "duration_sec": _row_dur(r)})

        measurements = []
        weigh_ins = []
        layout_tiles = []
        if show_m:
            rows = conn.execute(
                "SELECT * FROM measurements WHERE profile_id=? ORDER BY id DESC", (profile["id"],)
            ).fetchall()
            for r in rows:
                item = {"id": r["id"], "name": r["name"], "date": r["date"]}
                item.update(json.loads(r["data"]))
                measurements.append(item)
            # Вес и графики — часть раздела «Замеры»: видны ровно тогда, когда друг его открыл.
            _ensure_weigh_ins(conn)
            weigh_ins = [_weigh_in_json(r) for r in conn.execute(
                "SELECT id, date, weight FROM weigh_ins WHERE profile_id=? ORDER BY date DESC, id DESC", (profile["id"],)
            ).fetchall()]
            layout_tiles = _read_layout_tiles(conn, profile["id"])

    return {
        "name": name,
        "profile_name": profile["name"],
        "show_workouts": show_w,
        "show_exercises": show_e,
        "show_measurements": show_m,
        "workouts": workouts,
        "measurements": measurements,
        "weigh_ins": weigh_ins,
        "measure_layout": {"tiles": layout_tiles},
        "avatar": _json_or_none(profile["avatar"]),
        "stats_pins": _json_or_none(profile["stats_pins"]),
    }


# ── Роуты: сообщество (новости, бейдж, лента, лайки/комментарии) ───────────────

# Разрешённый набор тегов для rich-текста новостей (жирный/курсив/подчёркнутый,
# списки, переносы строк/абзацы) — ровно то, что даёт панель форматирования в
# админке и что обычно прилетает при вставке скопированного форматированного
# текста (Telegram, Google Docs, Word и т.п.). Всё остальное (script, style,
# классы, инлайн-стили, атрибуты) вырезается, чтобы вставленный извне HTML не
# мог принести с собой постороннюю разметку или код.
_ALLOWED_NEWS_TAGS = {"b", "strong", "i", "em", "u", "ul", "ol", "li", "br", "div", "p"}


class _NewsHTMLSanitizer(html.parser.HTMLParser):
    """Оставляет только теги из _ALLOWED_NEWS_TAGS, без единого атрибута;
    весь текст экранируется заново — на выходе безопасный HTML-фрагмент,
    который можно вставлять в страницу через dangerouslySetInnerHTML.
    Содержимое <script>/<style> отбрасывается целиком, а не просто
    рассекречивается как обычный текст."""

    _SKIP_CONTENT_TAGS = {"script", "style"}

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.out = []
        self._skip_depth = 0

    def handle_starttag(self, tag, attrs):
        if tag in self._SKIP_CONTENT_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth:
            return
        if tag in _ALLOWED_NEWS_TAGS:
            self.out.append(f"<{tag}>")

    def handle_endtag(self, tag):
        if tag in self._SKIP_CONTENT_TAGS:
            self._skip_depth = max(0, self._skip_depth - 1)
            return
        if self._skip_depth:
            return
        if tag in _ALLOWED_NEWS_TAGS:
            self.out.append(f"</{tag}>")

    def handle_startendtag(self, tag, attrs):
        if self._skip_depth:
            return
        if tag == "br":
            self.out.append("<br>")

    def handle_data(self, data):
        if self._skip_depth:
            return
        self.out.append(html.escape(data))

    def get_html(self) -> str:
        return "".join(self.out)


def sanitize_news_html(raw: str) -> str:
    parser = _NewsHTMLSanitizer()
    parser.feed(raw or "")
    parser.close()
    return parser.get_html()


def _user_display(conn, uid: str) -> dict:
    u = conn.execute("SELECT username, first_name FROM users WHERE user_id=?", (uid,)).fetchone()
    if not u:
        return {"id": uid, "username": None, "name": "Пользователь"}
    return {"id": uid, "username": u["username"], "name": u["first_name"] or u["username"] or "Без имени"}


@app.get("/community/badge")
def community_badge(x_init_data: str = Header(...)):
    """Есть ли что-то новое во вкладке «Сообщество» — непрочитанные новости
    и/или неотвеченные заявки в друзья. Лёгкий запрос, дёргается чаще остальных."""
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        last_post = conn.execute("SELECT MAX(id) m FROM news_posts").fetchone()["m"] or 0
        read_row = conn.execute("SELECT last_read_post_id FROM news_reads WHERE user_id=?", (uid,)).fetchone()
        last_read = read_row["last_read_post_id"] if read_row else 0
        pending_requests = conn.execute(
            "SELECT COUNT(*) c FROM friend_requests WHERE to_user_id=? AND status='pending'", (uid,)
        ).fetchone()["c"]
    return {
        "unread_news": last_post > last_read,
        "pending_requests": pending_requests,
    }


@app.get("/news")
def list_news(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        # Сортировка по дате поста (created_at), а не по id — так админ может
        # проставить архивный пост задним числом, и он встанет на своё место
        # в хронологии, а не выпрыгнет наверх только из-за большего id.
        rows = conn.execute("SELECT * FROM news_posts ORDER BY created_at DESC, id DESC").fetchall()
        posts = [{"id": r["id"], "title": r["title"], "body": r["body"], "created_at": r["created_at"]} for r in rows]
        if posts:
            # "Прочитано" отмечается по максимальному id среди всех постов (а не
            # по первому в списке) — иначе архивный пост с датой в прошлом,
            # добавленный позже остальных, не попал бы в отметку прочитанного.
            max_id = max(p["id"] for p in posts)
            conn.execute(
                "INSERT INTO news_reads (user_id, last_read_post_id) VALUES (?,?) "
                "ON CONFLICT(user_id) DO UPDATE SET last_read_post_id=MAX(last_read_post_id, excluded.last_read_post_id)",
                (uid, max_id)
            )
    return posts


def _feed_rows(conn, table: str, profile_id: int, before: str, limit):
    """Строки ленты одного профиля в порядке sort_key (новые сверху). В страницу ленты
    попадает не больше `limit` постов, поэтому с каждого автора достаточно прочитать
    не больше `limit` свежих записей (старше курсора `before`) — а не всю историю."""
    key = "(date || 'T' || printf('%08d', id))"
    sql, args = f"SELECT * FROM {table} WHERE profile_id=?", [profile_id]
    if before:
        sql += f" AND {key} < ?"; args.append(before)
    sql += f" ORDER BY {key} DESC"
    if limit:
        sql += " LIMIT ?"; args.append(limit)
    return conn.execute(sql, args).fetchall()


def _feed_posts_for_owner(conn, owner_id: str, viewer_id: str, profile, is_self: bool = False,
                          before: str = "", limit: int = None) -> list:
    """Собирает посты ленты (тренировки+замеры) для одного профиля. Для
    друзей уважает его тумблеры видимости (show_workouts/show_exercises/
    show_comments/show_measurements) — так же, как get_friend_profile. Для
    собственного профиля (is_self=True) тумблеры игнорируются: они управляют
    тем, что видят другие, а не тем, что видит сам пользователь — свои посты
    в своей же ленте должны быть видны полностью независимо от этих настроек."""
    if not profile:
        return []
    show_w = is_self or bool(profile["show_workouts"])
    show_e = is_self or bool(profile["show_exercises"])
    show_c = is_self or bool(profile["show_comments"])
    show_m = is_self or bool(profile["show_measurements"])
    # Внешность персонажа автора — для аватарки в ленте. Хранится уже провалидированной
    # (см. _clean_avatar при сохранении профиля); None = «по умолчанию» (фронтенд
    # подставит вид по умолчанию). Только в постах ленты — у авторов комментариев не нужна.
    author = {**_user_display(conn, owner_id), "avatar": _json_or_none(profile["avatar"])}
    posts = []

    if show_w:
        rows = _feed_rows(conn, "workouts", profile["id"], before, limit)
        for r in rows:
            exs = json.loads(r["exercises"]) if show_e else []
            if not show_c:
                for ex in exs:
                    ex["comment"] = ""
            posts.append({
                "post_type": "workout", "post_id": r["id"],
                "date": r["date"], "sort_key": f"{r['date']}T{r['id']:08d}",
                "author": author, "title": r["name"], "exercises": exs,
                "duration_sec": _row_dur(r),
            })

    if show_m:
        rows = _feed_rows(conn, "measurements", profile["id"], before, limit)
        for r in rows:
            item = {"post_type": "measurement", "post_id": r["id"], "date": r["date"], "sort_key": f"{r['date']}T{r['id']:08d}", "author": author, "title": r["name"]}
            item.update(json.loads(r["data"]))
            posts.append(item)

    return posts


@app.get("/community/feed")
def community_feed(before: str = "", limit: int = 20, x_init_data: str = Header(...)):
    """
    Единая лента постов (тренировки+замеры) — свои и всех друзей, отсортированная
    по дате/id — новые сверху. Пагинация курсором sort_key (передать sort_key
    последнего полученного поста как `before`, чтобы получить следующую
    страницу). Собирается в Python: у большинства пользователей друзей мало,
    держать это одним SQL-джойном не даёт выигрыша и усложняет учёт тумблеров
    видимости (show_workouts/show_exercises/show_comments/show_measurements),
    которые уже читаются построчно в get_friend_profile — переиспользуем ту же логику.
    """
    limit = max(1, min(limit, 50))   # клиент не может запросить «всю ленту» одним махом
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        rows = conn.execute("SELECT user_a, user_b FROM friends WHERE user_a=? OR user_b=?", (uid, uid)).fetchall()
        friend_ids = [r["user_b"] if r["user_a"] == uid else r["user_a"] for r in rows]

        all_posts = []
        # Свои посты тоже входят в ленту — иначе не увидеть лайки/комментарии
        # к собственным тренировкам и замерам от друзей.
        my_profile = conn.execute("SELECT * FROM profiles WHERE owner_id=? AND is_main=1", (uid,)).fetchone()
        all_posts.extend(_feed_posts_for_owner(conn, uid, uid, my_profile, is_self=True, before=before, limit=limit))
        for fid in friend_ids:
            profile = conn.execute("SELECT * FROM profiles WHERE owner_id=? AND is_main=1", (fid,)).fetchone()
            all_posts.extend(_feed_posts_for_owner(conn, fid, uid, profile, before=before, limit=limit))

        all_posts.sort(key=lambda p: p["sort_key"], reverse=True)
        if before:
            all_posts = [p for p in all_posts if p["sort_key"] < before]
        page = all_posts[:limit]

        for p in page:
            likes = conn.execute(
                "SELECT user_id FROM post_likes WHERE post_type=? AND post_id=?", (p["post_type"], p["post_id"])
            ).fetchall()
            p["like_count"] = len(likes)
            p["liked_by_me"] = any(l["user_id"] == uid for l in likes)
            comments = conn.execute(
                "SELECT id, user_id, text, created_at FROM post_comments WHERE post_type=? AND post_id=? ORDER BY id",
                (p["post_type"], p["post_id"])
            ).fetchall()
            p["comments"] = [
                {"id": c["id"], "author": _user_display(conn, c["user_id"]), "text": c["text"], "created_at": c["created_at"]}
                for c in comments
            ]

    return {
        "posts": page,
        "next_before": page[-1]["sort_key"] if len(page) == limit else None,
    }


def _can_access_post(conn, uid, post_type, post_id) -> bool:
    """Можно ли пользователю взаимодействовать с постом: свой пост, либо пост
    основного профиля друга, который друг не скрыл тумблером (ровно то, что и видно в ленте)."""
    table = "workouts" if post_type == "workout" else "measurements"
    row = conn.execute(f"SELECT profile_id FROM {table} WHERE id=?", (post_id,)).fetchone()
    if not row or row["profile_id"] is None:
        return False
    prof = conn.execute("SELECT * FROM profiles WHERE id=?", (row["profile_id"],)).fetchone()
    if not prof:
        return False
    owner = prof["owner_id"]
    if owner == uid:
        return True
    if not prof["is_main"]:
        return False
    fr = conn.execute(
        "SELECT 1 FROM friends WHERE (user_a=? AND user_b=?) OR (user_a=? AND user_b=?)",
        (uid, owner, owner, uid)
    ).fetchone()
    if not fr:
        return False
    return bool(prof["show_workouts"] if post_type == "workout" else prof["show_measurements"])


MAX_COMMENT_LEN = 1000


@app.post("/community/{post_type}/{post_id}/like")
def toggle_like(post_type: str, post_id: int, x_init_data: str = Header(...)):
    if post_type not in ("workout", "measurement"):
        raise HTTPException(400, "Неверный тип поста")
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        if not _can_access_post(conn, uid, post_type, post_id):
            raise HTTPException(404, "Пост не найден")
        existing = conn.execute(
            "SELECT 1 FROM post_likes WHERE post_type=? AND post_id=? AND user_id=?", (post_type, post_id, uid)
        ).fetchone()
        if existing:
            conn.execute("DELETE FROM post_likes WHERE post_type=? AND post_id=? AND user_id=?", (post_type, post_id, uid))
            liked = False
        else:
            conn.execute("INSERT INTO post_likes (post_type, post_id, user_id) VALUES (?,?,?)", (post_type, post_id, uid))
            liked = True
        count = conn.execute(
            "SELECT COUNT(*) c FROM post_likes WHERE post_type=? AND post_id=?", (post_type, post_id)
        ).fetchone()["c"]
    return {"liked_by_me": liked, "like_count": count}


@app.post("/community/{post_type}/{post_id}/comments")
def add_comment(post_type: str, post_id: int, body: CommentIn, x_init_data: str = Header(...)):
    if post_type not in ("workout", "measurement"):
        raise HTTPException(400, "Неверный тип поста")
    text = body.text.strip()
    if not text:
        raise HTTPException(400, "Пустой комментарий")
    if len(text) > MAX_COMMENT_LEN:
        raise HTTPException(400, f"Комментарий длиннее {MAX_COMMENT_LEN} символов")
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        if not _can_access_post(conn, uid, post_type, post_id):
            raise HTTPException(404, "Пост не найден")
        cur = conn.execute(
            "INSERT INTO post_comments (post_type, post_id, user_id, text) VALUES (?,?,?,?)",
            (post_type, post_id, uid, text)
        )
        row = conn.execute("SELECT created_at FROM post_comments WHERE id=?", (cur.lastrowid,)).fetchone()
        author = _user_display(conn, uid)
    return {"id": cur.lastrowid, "author": author, "text": text, "created_at": row["created_at"]}


@app.delete("/community/comments/{comment_id}")
def delete_comment(comment_id: int, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        row = conn.execute("SELECT user_id FROM post_comments WHERE id=?", (comment_id,)).fetchone()
        if not row:
            raise HTTPException(404, "Комментарий не найден")
        if row["user_id"] != uid:
            raise HTTPException(403, "Можно удалить только свой комментарий")
        conn.execute("DELETE FROM post_comments WHERE id=?", (comment_id,))
    return {"ok": True}


# ── Роуты: прогрессия ────────────────────────────────────────────────────────
# Премиум-фича: доступ только тем, у кого users.is_premium=1 (выдаётся через
# /admin/premium). Расчётная логика — чистые функции выше (round_to_increment,
# climb, normalize_overflow, generate_remaining_sessions, adapt_actual),
# роуты только читают/пишут БД и вызывают их.

def _require_premium(conn, uid: str):
    row = conn.execute("SELECT is_premium FROM users WHERE user_id=?", (uid,)).fetchone()
    if not row or not row["is_premium"]:
        raise HTTPException(403, "Раздел «Прогрессия» доступен премиум-пользователям")


def _get_owned_progression(conn, pid: int, progression_id: int):
    row = conn.execute(
        "SELECT * FROM progressions WHERE id=? AND profile_id=?", (progression_id, pid)
    ).fetchone()
    if not row:
        raise HTTPException(404, "Прогрессия не найдена")
    return row


def _serialize_progression(row) -> dict:
    d = dict(row)
    d["deload_enabled"] = bool(d.get("deload_enabled"))
    d["unilateral"] = bool(d.get("unilateral"))
    d["beginner_mode"] = bool(d.get("beginner_mode"))
    if d.get("current_reps_detail"):
        d["current_reps_detail"] = json.loads(d["current_reps_detail"])
    if d.get("current_reps_detailL"):
        d["current_reps_detailL"] = json.loads(d["current_reps_detailL"])
    if d.get("current_reps_detailR"):
        d["current_reps_detailR"] = json.loads(d["current_reps_detailR"])
    return d


def _serialize_session(row) -> dict:
    d = dict(row)
    if d.get("planned_detail"):
        d["planned_detail"] = json.loads(d["planned_detail"])
    if d.get("actual_detail"):
        d["actual_detail"] = json.loads(d["actual_detail"])
    d["is_amrap"] = bool(d.get("is_amrap"))
    return d


TOPUP_THRESHOLD_WEEKS = 2   # доливаем горизонт, когда осталось меньше этого числа недель
TOPUP_EXTEND_WEEKS     = 4  # на сколько недель вперёд доливаем за раз


def _maybe_complete_or_topup(conn, progression_id: int):
    """Ручной режим — как раньше: закончились сессии -> цикл завершён.
    Расчётный режим сам никогда не завершается — вместо этого тихо доливает горизонт
    планирования, когда впереди осталось мало сессий. Завершить его теперь можно только
    явно, через /progressions/{id}/complete."""
    prog = conn.execute("SELECT * FROM progressions WHERE id=?", (progression_id,)).fetchone()
    if not prog or prog["status"] != "active":
        return
    left = conn.execute(
        "SELECT COUNT(*) c FROM progression_sessions WHERE progression_id=? AND status='pending'",
        (progression_id,)
    ).fetchone()["c"]
    if prog["mode"] == "manual":
        if left == 0:
            conn.execute("UPDATE progressions SET status='completed', updated_at=datetime('now') WHERE id=?", (progression_id,))
        return

    freq = prog["frequency"] or 1
    if left >= freq * TOPUP_THRESHOLD_WEEKS:
        return
    uni = bool(prog["unilateral"])
    new_total = prog["total_sessions"] + freq * TOPUP_EXTEND_WEEKS
    if not uni:
        eff_sets = prog["sets_count"] or 1
        detail = json.loads(prog["current_reps_detail"]) if prog["current_reps_detail"] else [prog["current_reps"]] * eff_sets
        sessions = generate_remaining_sessions(
            prog["exercise_type"], freq, prog["rep_range_low"], prog["rep_range_high"], prog["increment"],
            eff_sets, new_total, prog["total_sessions"] + 1, prog["current_weight"], detail,
            bool(prog["is_slow_mode"]), climb_step=2 if prog["beginner_mode"] else 1
        )
        _insert_sessions(conn, progression_id, sessions, unilateral=False, display_sets_count=prog["sets_count"],
                          frequency=freq, amrap_every_weeks=prog["amrap_every_weeks"])
    elif _uni_mode(prog) == "equalize":
        eff_sets = (prog["sets_count"] or 1) * 2
        detail = json.loads(prog["current_reps_detail"]) if prog["current_reps_detail"] else [prog["current_reps"]] * eff_sets
        sessions = generate_remaining_sessions(
            prog["exercise_type"], freq, prog["rep_range_low"], prog["rep_range_high"], prog["increment"],
            eff_sets, new_total, prog["total_sessions"] + 1, prog["current_weight"], detail,
            bool(prog["is_slow_mode"]), climb_step=2 if prog["beginner_mode"] else 1
        )
        _insert_sessions(conn, progression_id, sessions, unilateral=True, display_sets_count=prog["sets_count"],
                          frequency=freq, amrap_every_weeks=prog["amrap_every_weeks"])
    else:
        sets_count = prog["sets_count"] or 1
        rL = json.loads(prog["current_reps_detailL"]) if prog["current_reps_detailL"] else [prog["start_reps"] or 1] * sets_count
        rR = json.loads(prog["current_reps_detailR"]) if prog["current_reps_detailR"] else [prog["start_reps"] or 1] * sets_count
        sessions = _generate_uni_sessions(
            prog["exercise_type"], freq, prog["rep_range_low"], prog["rep_range_high"], prog["increment"],
            sets_count, new_total, prog["total_sessions"] + 1,
            prog["current_weightL"], rL, prog["current_weightR"], rR,
            bool(prog["is_slow_mode_l"]), bool(prog["is_slow_mode_r"]),
            climb_step=2 if prog["beginner_mode"] else 1
        )
        _insert_uni_sessions(conn, progression_id, sessions, frequency=freq, amrap_every_weeks=prog["amrap_every_weeks"])
    conn.execute("UPDATE progressions SET total_sessions=? WHERE id=?", (new_total, progression_id))


def _insert_sessions(conn, progression_id: int, sessions, unilateral: bool = False, display_sets_count=None,
                      frequency=None, amrap_every_weeks=None):
    """sessions: список (session_index, role, planned_weight, planned_reps_detail, planned_sets).
    Для unilateral=True planned_reps_detail — уже "плоский" список длиной 2*display_sets_count
    (см. модуль про унилатеральный режим выше), display_sets_count — истинное число физических
    подходов (для колонки planned_sets, которая не должна задваиваться). frequency+amrap_every_weeks —
    если передан amrap_every_weeks, размечаем подходящие сессии как AMRAP-тест."""
    rows = []
    for idx, role, w, reps_detail, sets_count in sessions:
        if unilateral:
            detail = _pack_unilateral_detail(w, reps_detail)
            planned_sets = display_sets_count if display_sets_count is not None else sets_count
        else:
            detail = [{"weight": w, "reps": r} for r in reps_detail]
            planned_sets = sets_count
        amrap = int(is_amrap_session(idx, frequency, amrap_every_weeks)) if amrap_every_weeks else 0
        rows.append((progression_id, idx, role, w, reps_detail[0], planned_sets,
                     json.dumps(detail, ensure_ascii=False), amrap))
    conn.executemany(
        "INSERT INTO progression_sessions (progression_id, session_index, role, planned_weight, planned_reps, planned_sets, planned_detail, is_amrap) "
        "VALUES (?,?,?,?,?,?,?,?)", rows
    )


def _insert_manual_sessions(conn, progression_id: int, manual_sessions: list):
    """Каждая сессия — список подходов {weight,reps}, свой на каждый подход (не общий на тренировку)."""
    rows = []
    for idx, sess in enumerate(manual_sessions, 1):
        detail = [{"weight": s.weight, "reps": s.reps} for s in sess.sets]
        rows.append((progression_id, idx, detail[0]["weight"], detail[0]["reps"], len(detail),
                     json.dumps(detail, ensure_ascii=False)))
    conn.executemany(
        "INSERT INTO progression_sessions (progression_id, session_index, planned_weight, planned_reps, planned_sets, planned_detail) "
        "VALUES (?,?,?,?,?,?)", rows
    )


@app.get("/me/premium")
def get_my_premium(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        row = conn.execute("SELECT is_premium FROM users WHERE user_id=?", (uid,)).fetchone()
    return {"is_premium": bool(row and row["is_premium"])}


@app.get("/progressions")
def list_progressions(x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)
        rows = conn.execute(
            "SELECT * FROM progressions WHERE profile_id=? ORDER BY id DESC", (pid,)
        ).fetchall()
        result = []
        for r in rows:
            d = _serialize_progression(r)
            counts = conn.execute(
                "SELECT COUNT(*) total, SUM(CASE WHEN status='done' THEN 1 ELSE 0 END) done "
                "FROM progression_sessions WHERE progression_id=?", (r["id"],)
            ).fetchone()
            d["sessions_total"] = counts["total"]
            d["sessions_done"] = counts["done"] or 0
            nxt = conn.execute(
                "SELECT * FROM progression_sessions WHERE progression_id=? AND status='pending' "
                "ORDER BY session_index LIMIT 1", (r["id"],)
            ).fetchone()
            d["next_session"] = _serialize_session(nxt) if nxt else None
            result.append(d)
    return result


@app.post("/progressions")
def create_progression(body: ProgressionCreateIn, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    name = body.exercise_name.strip()
    name_lc = name.lower()
    if not name:
        raise HTTPException(400, "Пустое название упражнения")

    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)

        if body.mode == "manual":
            if not body.manual_sessions:
                raise HTTPException(400, "Нужна хотя бы одна сессия плана")
            for i, sess in enumerate(body.manual_sessions, 1):
                if not sess.sets:
                    raise HTTPException(400, f"Тренировка {i}: нужен хотя бы один подход")
            total_sessions = len(body.manual_sessions)
            try:
                cur = conn.execute(
                    "INSERT INTO progressions (profile_id, exercise_name, exercise_name_lc, mode, status, total_sessions) "
                    "VALUES (?,?,?,'manual','active',?)",
                    (pid, name, name_lc, total_sessions)
                )
            except sqlite3.IntegrityError:
                raise HTTPException(409, "У этого упражнения уже есть активная прогрессия")
            new_id = cur.lastrowid
            _insert_manual_sessions(conn, new_id, body.manual_sessions)
            return {"ok": True, "id": new_id}

        # calculated
        required = [body.exercise_type, body.goal, body.rep_range_low, body.rep_range_high,
                    body.frequency, body.sets_count, body.increment, body.start_weight,
                    body.start_reps, body.weeks]
        if any(v is None for v in required):
            raise HTTPException(400, "Не заполнены все обязательные поля расчётной прогрессии")
        if body.rep_range_high <= body.rep_range_low:
            raise HTTPException(400, "Верх диапазона повторов должен быть больше низа")
        if body.increment <= 0 or body.sets_count < 1 or body.weeks < 1 or body.frequency < 1:
            raise HTTPException(400, "Некорректные числовые параметры")
        if body.exercise_type in VARYING_TYPES and body.frequency not in (1, 2, 3, 4):
            raise HTTPException(400, "Для этого типа упражнения частота — от 1 до 4 раз в неделю")
        if body.unilateral and body.amrap_every_weeks:
            raise HTTPException(400, "AMRAP-тест пока не поддерживается для унилатеральных прогрессий")

        total_sessions = body.weeks * body.frequency
        start_reps_detail = [body.start_reps] * body.sets_count
        uni_mode = body.unilateral_mode if body.unilateral_mode in ("equalize", "independent") else "equalize"
        eff_sets_equalize = body.sets_count * 2  # только для equalize: общий вес, плоский список на обе стороны
        start_reps_detail_equalize = [body.start_reps] * eff_sets_equalize
        try:
            cur = conn.execute(
                "INSERT INTO progressions (profile_id, exercise_name, exercise_name_lc, mode, status, "
                "exercise_type, goal, rep_unit, rep_range_low, rep_range_high, frequency, sets_count, "
                "increment, start_weight, start_reps, start_rir, total_sessions, deload_enabled, unilateral, "
                "unilateral_mode, beginner_mode, amrap_every_weeks, current_weight, current_reps, current_reps_detail, "
                "current_weightL, current_weightR, current_reps_detailL, current_reps_detailR, "
                "start_weightL, start_weightR, start_repsL, start_repsR) "
                "VALUES (?,?,?,'calculated','active',?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (pid, name, name_lc, body.exercise_type, body.goal, body.rep_unit,
                 body.rep_range_low, body.rep_range_high, body.frequency, body.sets_count,
                 body.increment, body.start_weight, body.start_reps, None,
                 total_sessions, int(body.deload_enabled), int(body.unilateral),
                 uni_mode if body.unilateral else None, int(body.beginner_mode),
                 body.amrap_every_weeks, body.start_weight, body.start_reps,
                 json.dumps(start_reps_detail_equalize if (body.unilateral and uni_mode == "equalize") else start_reps_detail),
                 body.start_weight, body.start_weight, json.dumps(start_reps_detail), json.dumps(start_reps_detail),
                 body.start_weight, body.start_weight, body.start_reps, body.start_reps)
            )
        except sqlite3.IntegrityError:
            raise HTTPException(409, "У этого упражнения уже есть активная прогрессия")
        new_id = cur.lastrowid

        if not body.unilateral:
            sessions = generate_remaining_sessions(
                body.exercise_type, body.frequency, body.rep_range_low, body.rep_range_high,
                body.increment, body.sets_count, total_sessions, 1, body.start_weight, start_reps_detail,
                climb_step=2 if body.beginner_mode else 1
            )
            _insert_sessions(conn, new_id, sessions, unilateral=False, display_sets_count=body.sets_count,
                              frequency=body.frequency, amrap_every_weeks=body.amrap_every_weeks)
        elif uni_mode == "equalize":
            # Общий вес на обе стороны — раздельно считаются только повторы (см. _pack_unilateral_detail),
            # слабая сторона подтягивается к сильной, а не наоборот; подходит для бодибилдинга,
            # где важна симметрия, а не максимум силы каждой стороны по отдельности.
            sessions = generate_remaining_sessions(
                body.exercise_type, body.frequency, body.rep_range_low, body.rep_range_high,
                body.increment, eff_sets_equalize, total_sessions, 1, body.start_weight, start_reps_detail_equalize,
                climb_step=2 if body.beginner_mode else 1
            )
            _insert_sessions(conn, new_id, sessions, unilateral=True, display_sets_count=body.sets_count,
                              frequency=body.frequency, amrap_every_weeks=body.amrap_every_weeks)
        else:
            # Обе стороны стартуют из одной точки (см. текст на экране создания), но дальше
            # каждая считается полностью независимо — свой вес, свои повторы.
            sessions = _generate_uni_sessions(
                body.exercise_type, body.frequency, body.rep_range_low, body.rep_range_high,
                body.increment, body.sets_count, total_sessions, 1,
                body.start_weight, start_reps_detail, body.start_weight, list(start_reps_detail),
                climb_step=2 if body.beginner_mode else 1
            )
            _insert_uni_sessions(conn, new_id, sessions, frequency=body.frequency,
                                  amrap_every_weeks=body.amrap_every_weeks)
        return {"ok": True, "id": new_id}


@app.get("/progressions/{progression_id}")
def get_progression(progression_id: int, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)
        prog = _get_owned_progression(conn, pid, progression_id)
        sessions = conn.execute(
            "SELECT * FROM progression_sessions WHERE progression_id=? ORDER BY session_index",
            (progression_id,)
        ).fetchall()
    d = _serialize_progression(prog)
    d["sessions"] = [_serialize_session(s) for s in sessions]
    return d


@app.put("/progressions/{progression_id}")
def edit_progression(progression_id: int, body: ProgressionEditIn, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)
        prog = _get_owned_progression(conn, pid, progression_id)
        if prog["mode"] != "calculated" or prog["status"] != "active":
            raise HTTPException(400, "Редактировать можно только активную расчётную прогрессию")

        goal          = body.goal if body.goal is not None else prog["goal"]
        low           = body.rep_range_low if body.rep_range_low is not None else prog["rep_range_low"]
        high          = body.rep_range_high if body.rep_range_high is not None else prog["rep_range_high"]
        frequency     = body.frequency if body.frequency is not None else prog["frequency"]
        sets_count    = body.sets_count if body.sets_count is not None else prog["sets_count"]
        increment     = body.increment if body.increment is not None else prog["increment"]
        deload        = body.deload_enabled if body.deload_enabled is not None else bool(prog["deload_enabled"])
        amrap_weeks   = body.amrap_every_weeks if body.amrap_every_weeks is not None else prog["amrap_every_weeks"]
        if high <= low:
            raise HTTPException(400, "Верх диапазона повторов должен быть больше низа")
        if prog["unilateral"] and amrap_weeks:
            raise HTTPException(400, "AMRAP-тест пока не поддерживается для унилатеральных прогрессий")

        conn.execute(
            "UPDATE progressions SET goal=?, rep_range_low=?, rep_range_high=?, frequency=?, sets_count=?, "
            "increment=?, deload_enabled=?, amrap_every_weeks=?, updated_at=datetime('now') WHERE id=?",
            (goal, low, high, frequency, sets_count, increment, int(deload), amrap_weeks, progression_id)
        )

        nxt = conn.execute(
            "SELECT MIN(session_index) i FROM progression_sessions WHERE progression_id=? AND status='pending'",
            (progression_id,)
        ).fetchone()["i"]
        if nxt is not None:
            conn.execute(
                "DELETE FROM progression_sessions WHERE progression_id=? AND status='pending'", (progression_id,)
            )
            if not prog["unilateral"]:
                cw = prog["current_weight"]
                detail = json.loads(prog["current_reps_detail"]) if prog["current_reps_detail"] else [prog["current_reps"] or low] * (prog["sets_count"] or 1)
                cw, detail = normalize_range_detail(cw, detail, low, high, increment)
                if len(detail) < sets_count:
                    detail = detail + [detail[-1]] * (sets_count - len(detail))
                elif len(detail) > sets_count:
                    detail = detail[:sets_count]
                conn.execute(
                    "UPDATE progressions SET current_weight=?, current_reps=?, current_reps_detail=? WHERE id=?",
                    (cw, detail[0], json.dumps(detail), progression_id)
                )
                sessions = generate_remaining_sessions(
                    prog["exercise_type"], frequency, low, high, increment, sets_count,
                    prog["total_sessions"], nxt, cw, detail, bool(prog["is_slow_mode"]),
                    climb_step=2 if prog["beginner_mode"] else 1
                )
                _insert_sessions(conn, progression_id, sessions, unilateral=False, display_sets_count=sets_count,
                                  frequency=frequency, amrap_every_weeks=amrap_weeks)
            elif _uni_mode(prog) == "equalize":
                eff_sets = sets_count * 2
                cw = prog["current_weight"]
                detail = json.loads(prog["current_reps_detail"]) if prog["current_reps_detail"] else [prog["current_reps"] or low] * ((prog["sets_count"] or 1) * 2)
                cw, detail = normalize_range_detail(cw, detail, low, high, increment)
                if len(detail) < eff_sets:
                    detail = detail + [detail[-1]] * (eff_sets - len(detail))
                elif len(detail) > eff_sets:
                    detail = detail[:eff_sets]
                conn.execute(
                    "UPDATE progressions SET current_weight=?, current_reps=?, current_reps_detail=? WHERE id=?",
                    (cw, detail[0], json.dumps(detail), progression_id)
                )
                sessions = generate_remaining_sessions(
                    prog["exercise_type"], frequency, low, high, increment, eff_sets,
                    prog["total_sessions"], nxt, cw, detail, bool(prog["is_slow_mode"]),
                    climb_step=2 if prog["beginner_mode"] else 1
                )
                _insert_sessions(conn, progression_id, sessions, unilateral=True, display_sets_count=sets_count,
                                  frequency=frequency, amrap_every_weeks=amrap_weeks)
            else:
                rL = json.loads(prog["current_reps_detailL"]) if prog["current_reps_detailL"] else [low] * (prog["sets_count"] or 1)
                rR = json.loads(prog["current_reps_detailR"]) if prog["current_reps_detailR"] else [low] * (prog["sets_count"] or 1)
                cwL, rL = normalize_range_detail(prog["current_weightL"], rL, low, high, increment)
                cwR, rR = normalize_range_detail(prog["current_weightR"], rR, low, high, increment)
                if len(rL) < sets_count: rL = rL + [rL[-1]] * (sets_count - len(rL))
                elif len(rL) > sets_count: rL = rL[:sets_count]
                if len(rR) < sets_count: rR = rR + [rR[-1]] * (sets_count - len(rR))
                elif len(rR) > sets_count: rR = rR[:sets_count]
                conn.execute(
                    "UPDATE progressions SET current_weightL=?, current_weightR=?, "
                    "current_reps_detailL=?, current_reps_detailR=? WHERE id=?",
                    (cwL, cwR, json.dumps(rL), json.dumps(rR), progression_id)
                )
                sessions = _generate_uni_sessions(
                    prog["exercise_type"], frequency, low, high, increment, sets_count,
                    prog["total_sessions"], nxt, cwL, rL, cwR, rR,
                    bool(prog["is_slow_mode_l"]), bool(prog["is_slow_mode_r"]),
                    climb_step=2 if prog["beginner_mode"] else 1
                )
                _insert_uni_sessions(conn, progression_id, sessions, frequency=frequency, amrap_every_weeks=amrap_weeks)
    return {"ok": True}


@app.delete("/progressions/{progression_id}")
def delete_progression(progression_id: int, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)
        _get_owned_progression(conn, pid, progression_id)
        conn.execute("DELETE FROM progression_sessions WHERE progression_id=?", (progression_id,))
        conn.execute("DELETE FROM progressions WHERE id=?", (progression_id,))
    return {"ok": True}


@app.post("/progressions/{progression_id}/sessions/{session_id}/log")
def log_progression_session(progression_id: int, session_id: int, body: SessionLogIn, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)
        prog = _get_owned_progression(conn, pid, progression_id)
        session = conn.execute(
            "SELECT * FROM progression_sessions WHERE id=? AND progression_id=?", (session_id, progression_id)
        ).fetchone()
        if not session:
            raise HTTPException(404, "Сессия не найдена")
        if session["status"] != "pending":
            raise HTTPException(400, "Эта сессия уже отыграна или пропущена")

        uni = bool(prog["unilateral"])
        if body.actual_detail and uni:
            # для отображения факта пользователю сохраняем в исходной Л/П форме, а не
            # в "рассортированной по слабой/сильной стороне" — та нужна только для расчёта
            stored_detail = [
                {"weightL": s.weightL if s.weightL is not None else s.weight,
                 "repsL": s.repsL if s.repsL is not None else s.reps,
                 "weightR": s.weightR if s.weightR is not None else s.weight,
                 "repsR": s.repsR if s.repsR is not None else s.reps,
                 "bilateral": True}
                for s in body.actual_detail
            ]
        else:
            stored_detail = [{"weight": s.weight, "reps": s.reps} for s in body.actual_detail] if body.actual_detail else None

        conn.execute(
            "UPDATE progression_sessions SET status='done', actual_weight=?, actual_reps=?, actual_sets=?, "
            "actual_rir=?, workout_id=?, actual_detail=?, completed_at=datetime('now') WHERE id=?",
            (body.actual_weight, body.actual_reps, body.actual_sets, body.actual_rir, body.workout_id,
             json.dumps(stored_detail, ensure_ascii=False) if stored_detail else None,
             session_id)
        )

        if prog["mode"] == "calculated" and session["role"] in (None, "heavy"):
            was_beginner = bool(prog["beginner_mode"])
            if uni and _uni_mode(prog) == "independent":
                pd = json.loads(session["planned_detail"]) if session["planned_detail"] else None
                sets_count = prog["sets_count"] or 1
                if pd:
                    plannedL = _split_planned_uni_detail(pd, "L")
                    plannedR = _split_planned_uni_detail(pd, "R")
                    plannedWL, plannedWR = pd[0]["weightL"], pd[0]["weightR"]
                else:
                    plannedL = plannedR = [session["planned_reps"]] * sets_count
                    plannedWL = plannedWR = session["planned_weight"]

                if body.actual_detail:
                    actual_records = [{"weight": s.weight, "reps": s.reps, "weightL": s.weightL,
                                        "repsL": s.repsL, "weightR": s.weightR, "repsR": s.repsR}
                                       for s in body.actual_detail]
                else:
                    # фолбэк без детализации по подходам — считаем обе стороны равными
                    actual_records = [{"weight": body.actual_weight, "reps": body.actual_reps}] * (body.actual_sets or 1)
                wL, actualRepsL = _unpack_uni_actual_side(actual_records, "L")
                wR, actualRepsR = _unpack_uni_actual_side(actual_records, "R")
                actual_detailL = [{"weight": wL, "reps": r} for r in actualRepsL]
                actual_detailR = [{"weight": wR, "reps": r} for r in actualRepsR]

                climb_step = 2 if was_beginner else 1
                new_wL, new_rL, new_failL, new_slowL, hold_L = adapt_actual_detail(
                    plannedWL, plannedL, actual_detailL,
                    prog["rep_range_low"], prog["rep_range_high"], prog["increment"], prog["fail_streakL"],
                    bool(prog["is_slow_mode_l"]), climb_step
                )
                new_wR, new_rR, new_failR, new_slowR, hold_R = adapt_actual_detail(
                    plannedWR, plannedR, actual_detailR,
                    prog["rep_range_low"], prog["rep_range_high"], prog["increment"], prog["fail_streakR"],
                    bool(prog["is_slow_mode_r"]), climb_step
                )
                # Режим новичка живёт, пока обе стороны показывают идеальный результат:
                # честный climb/miracle без буксования (success и не slow_mode) или настоящий
                # Step Up (вес физически вырос). Первый же неидеальный исход на ЛЮБОЙ
                # стороне (Hold, catch-up при уже включённом медленном режиме, Step Down) —
                # выключает режим новичка навсегда для всей прогрессии.
                clean_L = (new_wL > plannedWL) or (hold_L == "success" and not new_slowL)
                clean_R = (new_wR > plannedWR) or (hold_R == "success" and not new_slowR)
                still_beginner = was_beginner and clean_L and clean_R
                conn.execute(
                    "UPDATE progressions SET current_weightL=?, current_weightR=?, "
                    "current_reps_detailL=?, current_reps_detailR=?, fail_streakL=?, fail_streakR=?, "
                    "is_slow_mode_l=?, is_slow_mode_r=?, "
                    "beginner_mode=?, updated_at=datetime('now') WHERE id=?",
                    (new_wL, new_wR, json.dumps(new_rL), json.dumps(new_rR), new_failL, new_failR,
                     int(new_slowL), int(new_slowR), int(still_beginner), progression_id)
                )
                conn.execute(
                    "DELETE FROM progression_sessions WHERE progression_id=? AND status='pending' AND session_index>?",
                    (progression_id, session["session_index"])
                )
                if session["session_index"] < prog["total_sessions"]:
                    # achieved теперь ВСЕГДА старый план ведущего подхода (не факт!) — см. историю
                    # бага: раньше сюда передавался факт, из-за чего лёгкий день этой же недели
                    # получал "бонус" от любого перевыполнения heavy-сессии (план 5,5,5 факт 5,5,6
                    # давал light [4,4,5] вместо правильных [4,4,4]). При точном совпадении план==факт,
                    # разницы нет; передаётся и на "stepup" — так лёгкий день остаётся на СТАРОМ
                    # весе/повторах, а Step UP вступает в силу только с следующей heavy-границы.
                    achievedWL, achievedRL = (plannedWL, plannedL) if hold_L in ("success", "stepup") else (None, None)
                    achievedWR, achievedRR = (plannedWR, plannedR) if hold_R in ("success", "stepup") else (None, None)
                    sessions = _generate_uni_sessions(
                        prog["exercise_type"], prog["frequency"], prog["rep_range_low"], prog["rep_range_high"],
                        prog["increment"], sets_count, prog["total_sessions"],
                        session["session_index"] + 1, new_wL, new_rL, new_wR, new_rR,
                        new_slowL, new_slowR, achievedWL, achievedRL, achievedWR, achievedRR,
                        2 if still_beginner else 1
                    )
                    _insert_uni_sessions(conn, progression_id, sessions, frequency=prog["frequency"],
                                          amrap_every_weeks=prog["amrap_every_weeks"])
            elif uni:
                # equalize: общий вес на обе стороны, раздельно считаются только повторы —
                # см. _pack_unilateral_detail/_unpack_unilateral_actual. Слабая сторона
                # подтягивается к сильной за счёт того, что решение по весу принимается по
                # ВСЕМ 2*n подходам сразу (см. adapt_actual_detail) — вес не поднимется,
                # пока обе стороны не доберутся до верха диапазона.
                eff_sets = (prog["sets_count"] or 1) * 2
                if session["planned_detail"]:
                    pd = json.loads(session["planned_detail"])
                    planned_reps_detail = [x for d in pd for x in (d["repsL"], d["repsR"])]
                else:
                    planned_reps_detail = [session["planned_reps"]] * eff_sets

                if body.actual_detail:
                    actual_records = [{"weight": s.weight, "reps": s.reps, "weightL": s.weightL,
                                        "repsL": s.repsL, "weightR": s.weightR, "repsR": s.repsR}
                                       for s in body.actual_detail]
                    _, actual_detail = _unpack_unilateral_actual(actual_records)
                else:
                    # фолбэк без детализации по подходам — считаем обе стороны равными
                    actual_detail = [{"weight": body.actual_weight, "reps": body.actual_reps}] * (body.actual_sets or 1)
                    actual_detail = actual_detail * 2

                climb_step = 2 if was_beginner else 1
                new_w, new_r, new_fail, new_slow, hold = adapt_actual_detail(
                    session["planned_weight"], planned_reps_detail, actual_detail,
                    prog["rep_range_low"], prog["rep_range_high"], prog["increment"], prog["fail_streak"],
                    bool(prog["is_slow_mode"]), climb_step
                )
                still_beginner = was_beginner and (new_w > session["planned_weight"] or (hold == "success" and not new_slow))
                conn.execute(
                    "UPDATE progressions SET current_weight=?, current_reps=?, current_reps_detail=?, "
                    "fail_streak=?, is_slow_mode=?, beginner_mode=?, updated_at=datetime('now') WHERE id=?",
                    (new_w, new_r[0], json.dumps(new_r), new_fail, int(new_slow), int(still_beginner), progression_id)
                )
                conn.execute(
                    "DELETE FROM progression_sessions WHERE progression_id=? AND status='pending' AND session_index>?",
                    (progression_id, session["session_index"])
                )
                if session["session_index"] < prog["total_sessions"]:
                    # achieved теперь старый план ведущего подхода (см. комментарий выше) — берём
                    # planned_reps_detail (то, что было до сессии), не actual_detail (факт).
                    achieved_w, achieved_r = (session["planned_weight"], planned_reps_detail) if hold in ("success", "stepup") else (None, None)
                    sessions = generate_remaining_sessions(
                        prog["exercise_type"], prog["frequency"], prog["rep_range_low"], prog["rep_range_high"],
                        prog["increment"], eff_sets, prog["total_sessions"],
                        session["session_index"] + 1, new_w, new_r, new_slow, achieved_w, achieved_r,
                        2 if still_beginner else 1
                    )
                    _insert_sessions(conn, progression_id, sessions, unilateral=True, display_sets_count=prog["sets_count"],
                                      frequency=prog["frequency"], amrap_every_weeks=prog["amrap_every_weeks"])
            else:
                eff_sets = prog["sets_count"]
                if session["planned_detail"]:
                    pd = json.loads(session["planned_detail"])
                    planned_reps_detail = [d["reps"] for d in pd]
                else:
                    planned_reps_detail = [session["planned_reps"]] * eff_sets

                if body.actual_detail:
                    actual_detail = [{"weight": s.weight, "reps": s.reps} for s in body.actual_detail]
                else:
                    # фолбэк на случай, если фронт не прислал детализацию по подходам —
                    # раскладываем агрегат на нужное число подходов одним и тем же значением
                    actual_detail = [{"weight": body.actual_weight, "reps": body.actual_reps}] * (body.actual_sets or 1)

                amrap_result = None
                if session["is_amrap"] and body.actual_detail:
                    last = body.actual_detail[-1]
                    amrap_result = adapt_amrap(
                        session["planned_weight"], session["planned_reps"], prog["rep_range_low"],
                        prog["increment"], last.weight, last.reps
                    )

                if amrap_result is not None:
                    # Явный прорыв или явная просадка — тест дал решающий сигнал,
                    # пересчитываем рабочую точку от него напрямую; сбрасываем slow_mode —
                    # это фактически новая точка отсчёта.
                    new_w = amrap_result
                    new_r = [prog["rep_range_low"]] * eff_sets
                    new_fail = 0
                    new_slow = False
                    hold = False
                    # AMRAP-тест — отдельный решающий тест: явный прорыв (вес физически
                    # вырос) трактуется как Step Up и оставляет режим новичка включённым;
                    # просадка (вес не вырос) — неидеальный исход, выключает его.
                    still_beginner = was_beginner and new_w > session["planned_weight"]
                else:
                    # Нейтральный исход AMRAP-теста (или это вообще не AMRAP-сессия) —
                    # обычная двойная прогрессия по подходам, как для рядовой сессии.
                    climb_step = 2 if was_beginner else 1
                    new_w, new_r, new_fail, new_slow, hold = adapt_actual_detail(
                        session["planned_weight"], planned_reps_detail, actual_detail,
                        prog["rep_range_low"], prog["rep_range_high"], prog["increment"], prog["fail_streak"],
                        bool(prog["is_slow_mode"]), climb_step
                    )
                    # режим новичка живёт до первого исхода, который не Step Up (после модификаторов)
                    # режим новичка живёт, пока результат идеален: честный climb/miracle
                    # без буксования (success и не slow_mode) или настоящий Step Up (вес
                    # физически вырос) — первый же неидеальный исход выключает его навсегда.
                    still_beginner = was_beginner and (new_w > session["planned_weight"] or (hold == "success" and not new_slow))
                conn.execute(
                    "UPDATE progressions SET current_weight=?, current_reps=?, current_reps_detail=?, "
                    "fail_streak=?, is_slow_mode=?, beginner_mode=?, updated_at=datetime('now') WHERE id=?",
                    (new_w, new_r[0], json.dumps(new_r), new_fail, int(new_slow), int(still_beginner), progression_id)
                )
                conn.execute(
                    "DELETE FROM progression_sessions WHERE progression_id=? AND status='pending' AND session_index>?",
                    (progression_id, session["session_index"])
                )
                if session["session_index"] < prog["total_sessions"]:
                    # achieved и на "stepup" (обычный Step UP — откладываем его до следующей
                    # heavy-границы, ближайший light остаётся на старом весе). AMRAP-прорыв/
                    # просадка (hold=False здесь) — намеренно НЕ передаёт achieved: это особый
                    # случай, амраповский пересчёт веса вступает в силу сразу же, в т.ч. для
                    # ближайшего light-дня (см. историю уточнений с пользователем). achieved —
                    # старый план ведущего подхода (planned_reps_detail), не факт — см. комментарий
                    # в equalize-блоке выше (иначе light получает бонус от чужого перевыполнения).
                    achieved_w, achieved_r = (session["planned_weight"], planned_reps_detail) if hold in ("success", "stepup") else (None, None)
                    sessions = generate_remaining_sessions(
                        prog["exercise_type"], prog["frequency"], prog["rep_range_low"], prog["rep_range_high"],
                        prog["increment"], eff_sets, prog["total_sessions"],
                        session["session_index"] + 1, new_w, new_r, new_slow, achieved_w, achieved_r,
                        2 if still_beginner else 1
                    )
                    _insert_sessions(conn, progression_id, sessions, unilateral=False, display_sets_count=prog["sets_count"],
                                      frequency=prog["frequency"], amrap_every_weeks=prog["amrap_every_weeks"])

        _maybe_complete_or_topup(conn, progression_id)

        updated = _get_owned_progression(conn, pid, progression_id)
        sessions_rows = conn.execute(
            "SELECT * FROM progression_sessions WHERE progression_id=? ORDER BY session_index", (progression_id,)
        ).fetchall()
    d = _serialize_progression(updated)
    d["sessions"] = [_serialize_session(s) for s in sessions_rows]
    return d


@app.post("/progressions/{progression_id}/sessions/{session_id}/skip")
def skip_progression_session(progression_id: int, session_id: int, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)
        _get_owned_progression(conn, pid, progression_id)
        session = conn.execute(
            "SELECT * FROM progression_sessions WHERE id=? AND progression_id=?", (session_id, progression_id)
        ).fetchone()
        if not session or session["status"] != "pending":
            raise HTTPException(400, "Сессию нельзя пропустить")
        conn.execute("UPDATE progression_sessions SET status='skipped' WHERE id=?", (session_id,))
        _maybe_complete_or_topup(conn, progression_id)
    return {"ok": True}


@app.post("/progressions/{progression_id}/undo-last")
def undo_last_log(progression_id: int, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)
        prog = _get_owned_progression(conn, pid, progression_id)
        sessions = conn.execute(
            "SELECT * FROM progression_sessions WHERE progression_id=? ORDER BY session_index", (progression_id,)
        ).fetchall()
        done = [s for s in sessions if s["status"] == "done"]
        if not done:
            raise HTTPException(400, "Нечего отменять — ни одной отыгранной сессии")
        target = max(done, key=lambda s: s["session_index"])

        conn.execute(
            "UPDATE progression_sessions SET status='pending', actual_weight=NULL, actual_reps=NULL, "
            "actual_sets=NULL, actual_rir=NULL, workout_id=NULL, completed_at=NULL WHERE id=?", (target["id"],)
        )

        if prog["mode"] == "calculated" and target["role"] in (None, "heavy"):
            # переигрываем историю до target, чтобы честно восстановить текущее состояние
            uni = bool(prog["unilateral"])
            if uni and _uni_mode(prog) == "independent":
                sets_count = prog["sets_count"] or 1
                wL, wR = prog["start_weightL"], prog["start_weightR"]
                rL, rR = [prog["start_repsL"]] * sets_count, [prog["start_repsR"]] * sets_count
                failL, failR = 0, 0
                slowL, slowR = False, False
                # Точную историческую траекторию beginner_mode по сессиям мы не храним — берём
                # текущее значение как допущение для всего replay (как и раньше, до разделения
                # по сторонам); неточность возможна только в редком случае отмены именно той
                # сессии, которая сама выключила режим новичка.
                beginner = bool(prog["beginner_mode"])
                achievedWL = achievedRL = achievedWR = achievedRR = None
                for s in sessions:
                    if s["session_index"] >= target["session_index"]:
                        break
                    if s["status"] == "done" and s["role"] in (None, "heavy"):
                        pd = json.loads(s["planned_detail"]) if s["planned_detail"] else None
                        if pd:
                            plannedL = _split_planned_uni_detail(pd, "L")
                            plannedR = _split_planned_uni_detail(pd, "R")
                            plannedWL_t, plannedWR_t = pd[0]["weightL"], pd[0]["weightR"]
                        else:
                            plannedL = plannedR = [s["planned_reps"]] * sets_count
                            plannedWL_t = plannedWR_t = s["planned_weight"]
                        if s["actual_detail"]:
                            stored = json.loads(s["actual_detail"])
                        else:
                            stored = [{"weight": s["actual_weight"], "reps": s["actual_reps"]}] * (s["actual_sets"] or 1)
                        wl_val, actualRepsL = _unpack_uni_actual_side(stored, "L")
                        wr_val, actualRepsR = _unpack_uni_actual_side(stored, "R")
                        actual_detailL = [{"weight": wl_val, "reps": r} for r in actualRepsL]
                        actual_detailR = [{"weight": wr_val, "reps": r} for r in actualRepsR]

                        climb_step = 2 if beginner else 1
                        wL, rL, failL, slowL, holdL = adapt_actual_detail(
                            plannedWL_t, plannedL, actual_detailL,
                            prog["rep_range_low"], prog["rep_range_high"], prog["increment"], failL, slowL, climb_step
                        )
                        wR, rR, failR, slowR, holdR = adapt_actual_detail(
                            plannedWR_t, plannedR, actual_detailR,
                            prog["rep_range_low"], prog["rep_range_high"], prog["increment"], failR, slowR, climb_step
                        )
                        # см. still_beginner в live-логировании — та же формула: остаётся
                        # включённым, пока обе стороны идеальны (climb/miracle без буксования
                        # или настоящий Step Up), выключается навсегда при первом отклонении.
                        clean_L = (wL > plannedWL_t) or (holdL == "success" and not slowL)
                        clean_R = (wR > plannedWR_t) or (holdR == "success" and not slowR)
                        beginner = beginner and clean_L and clean_R
                        # achieved — старый план ведущего подхода (не факт), см. комментарий
                        # в live-логировании выше; передаётся и на "stepup".
                        achievedWL, achievedRL = (plannedWL_t, plannedL) if holdL in ("success", "stepup") else (None, None)
                        achievedWR, achievedRR = (plannedWR_t, plannedR) if holdR in ("success", "stepup") else (None, None)
                conn.execute(
                    "UPDATE progressions SET current_weightL=?, current_weightR=?, "
                    "current_reps_detailL=?, current_reps_detailR=?, fail_streakL=?, fail_streakR=?, "
                    "is_slow_mode_l=?, is_slow_mode_r=?, "
                    "beginner_mode=?, status='active', updated_at=datetime('now') WHERE id=?",
                    (wL, wR, json.dumps(rL), json.dumps(rR), failL, failR, int(slowL), int(slowR),
                     int(beginner), progression_id)
                )
                conn.execute(
                    "DELETE FROM progression_sessions WHERE progression_id=? AND status='pending' AND session_index>=?",
                    (progression_id, target["session_index"])
                )
                new_sessions = _generate_uni_sessions(
                    prog["exercise_type"], prog["frequency"], prog["rep_range_low"], prog["rep_range_high"],
                    prog["increment"], sets_count, prog["total_sessions"], target["session_index"], wL, rL, wR, rR,
                    slowL, slowR, achievedWL, achievedRL, achievedWR, achievedRR,
                    climb_step=2 if beginner else 1
                )
                _insert_uni_sessions(conn, progression_id, new_sessions, frequency=prog["frequency"],
                                      amrap_every_weeks=prog["amrap_every_weeks"])
            elif uni:
                # equalize: та же логика, что и раньше (до independent-режима) — общий вес,
                # плоский список повторов вдвое длиннее (см. _pack_unilateral_detail/_unpack_unilateral_actual).
                eff_sets = (prog["sets_count"] or 1) * 2
                w = prog["start_weight"]
                r = [prog["start_reps"]] * eff_sets
                fail = 0
                slow = False
                beginner = bool(prog["beginner_mode"])
                achieved_w, achieved_r = None, None
                for s in sessions:
                    if s["session_index"] >= target["session_index"]:
                        break
                    if s["status"] == "done" and s["role"] in (None, "heavy"):
                        if s["planned_detail"]:
                            pd = json.loads(s["planned_detail"])
                            planned_reps_detail = [x for d in pd for x in (d["repsL"], d["repsR"])]
                        else:
                            planned_reps_detail = [s["planned_reps"]] * eff_sets
                        if s["actual_detail"]:
                            stored = json.loads(s["actual_detail"])
                            _, actual_detail = _unpack_unilateral_actual(stored)
                        else:
                            actual_detail = [{"weight": s["actual_weight"], "reps": s["actual_reps"]}] * (s["actual_sets"] or 1)
                            actual_detail = actual_detail * 2
                        planned_w_at_the_time = s["planned_weight"]
                        climb_step = 2 if beginner else 1
                        w, r, fail, slow, hold = adapt_actual_detail(
                            planned_w_at_the_time, planned_reps_detail, actual_detail,
                            prog["rep_range_low"], prog["rep_range_high"], prog["increment"], fail, slow, climb_step
                        )
                        beginner = beginner and (w > planned_w_at_the_time or (hold == "success" and not slow))
                        # achieved — старый план ведущего подхода (planned_reps_detail[0]),
                        # см. комментарий в live-логировании выше; передаётся и на "stepup".
                        achieved_w, achieved_r = (planned_w_at_the_time, planned_reps_detail) if hold in ("success", "stepup") else (None, None)
                conn.execute(
                    "UPDATE progressions SET current_weight=?, current_reps=?, current_reps_detail=?, fail_streak=?, "
                    "is_slow_mode=?, beginner_mode=?, status='active', updated_at=datetime('now') WHERE id=?",
                    (w, r[0], json.dumps(r), fail, int(slow), int(beginner), progression_id)
                )
                conn.execute(
                    "DELETE FROM progression_sessions WHERE progression_id=? AND status='pending' AND session_index>=?",
                    (progression_id, target["session_index"])
                )
                new_sessions = generate_remaining_sessions(
                    prog["exercise_type"], prog["frequency"], prog["rep_range_low"], prog["rep_range_high"],
                    prog["increment"], eff_sets, prog["total_sessions"], target["session_index"], w, r, slow,
                    achieved_w, achieved_r, climb_step=2 if beginner else 1
                )
                _insert_sessions(conn, progression_id, new_sessions, unilateral=True, display_sets_count=prog["sets_count"],
                                  frequency=prog["frequency"], amrap_every_weeks=prog["amrap_every_weeks"])
            else:
                eff_sets = prog["sets_count"]
                w = prog["start_weight"]
                r = [prog["start_reps"]] * eff_sets
                fail = 0
                slow = False
                beginner = bool(prog["beginner_mode"])
                achieved_w, achieved_r = None, None
                for s in sessions:
                    if s["session_index"] >= target["session_index"]:
                        break
                    if s["status"] == "done" and s["role"] in (None, "heavy"):
                        if s["planned_detail"]:
                            pd = json.loads(s["planned_detail"])
                            planned_reps_detail = [d["reps"] for d in pd]
                        else:
                            planned_reps_detail = [s["planned_reps"]] * eff_sets
                        if s["actual_detail"]:
                            actual_detail = json.loads(s["actual_detail"])
                        else:
                            actual_detail = [{"weight": s["actual_weight"], "reps": s["actual_reps"]}] * (s["actual_sets"] or 1)
                        planned_w_at_the_time = s["planned_weight"]
                        amrap_result = None
                        if s["is_amrap"] and actual_detail:
                            last = actual_detail[-1]
                            amrap_result = adapt_amrap(planned_w_at_the_time, s["planned_reps"], prog["rep_range_low"],
                                            prog["increment"], last["weight"], last["reps"])
                        if amrap_result is not None:
                            w = amrap_result
                            r = [prog["rep_range_low"]] * eff_sets
                            fail = 0
                            slow = False
                            hold = False
                        else:
                            climb_step = 2 if beginner else 1
                            w, r, fail, slow, hold = adapt_actual_detail(
                                planned_w_at_the_time, planned_reps_detail, actual_detail,
                                prog["rep_range_low"], prog["rep_range_high"], prog["increment"], fail, slow, climb_step
                            )
                        beginner = beginner and (w > planned_w_at_the_time or (hold == "success" and not slow))
                        # achieved — старый план ведущего подхода; AMRAP-пересчёт (hold=False
                        # здесь) намеренно НЕ передаёт achieved — см. комментарий в live-логировании.
                        achieved_w, achieved_r = (planned_w_at_the_time, planned_reps_detail) if hold in ("success", "stepup") else (None, None)
                conn.execute(
                    "UPDATE progressions SET current_weight=?, current_reps=?, current_reps_detail=?, fail_streak=?, "
                    "is_slow_mode=?, beginner_mode=?, status='active', updated_at=datetime('now') WHERE id=?",
                    (w, r[0], json.dumps(r), fail, int(slow), int(beginner), progression_id)
                )
                conn.execute(
                    "DELETE FROM progression_sessions WHERE progression_id=? AND status='pending' AND session_index>=?",
                    (progression_id, target["session_index"])
                )
                new_sessions = generate_remaining_sessions(
                    prog["exercise_type"], prog["frequency"], prog["rep_range_low"], prog["rep_range_high"],
                    prog["increment"], eff_sets, prog["total_sessions"], target["session_index"], w, r, slow,
                    achieved_w, achieved_r, climb_step=2 if beginner else 1
                )
                _insert_sessions(conn, progression_id, new_sessions, unilateral=False, display_sets_count=prog["sets_count"],
                                  frequency=prog["frequency"], amrap_every_weeks=prog["amrap_every_weeks"])
        else:
            conn.execute("UPDATE progressions SET status='active' WHERE id=? AND status='completed'", (progression_id,))
    return {"ok": True}


@app.post("/progressions/{progression_id}/new-cycle")
def new_progression_cycle(progression_id: int, body: NewCycleIn, x_init_data: str = Header(...)):
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)
        prog = _get_owned_progression(conn, pid, progression_id)
        if prog["mode"] != "calculated" or prog["status"] != "completed":
            raise HTTPException(400, "Новый цикл можно начать только для завершённой расчётной прогрессии")

        goal        = body.goal or prog["goal"]
        low         = body.rep_range_low if body.rep_range_low is not None else prog["rep_range_low"]
        high        = body.rep_range_high if body.rep_range_high is not None else prog["rep_range_high"]
        frequency   = body.frequency if body.frequency is not None else prog["frequency"]
        sets_count  = body.sets_count if body.sets_count is not None else prog["sets_count"]
        increment   = body.increment if body.increment is not None else prog["increment"]
        deload      = body.deload_enabled if body.deload_enabled is not None else bool(prog["deload_enabled"])
        weeks       = body.weeks if body.weeks is not None else max(1, (prog["total_sessions"] or frequency) // (prog["frequency"] or 1))
        total_sessions = weeks * frequency
        uni = bool(prog["unilateral"])
        uni_mode = _uni_mode(prog) if uni else None

        if not uni:
            eff_sets = sets_count
            start_w = prog["current_weight"]
            start_r_detail = json.loads(prog["current_reps_detail"]) if prog["current_reps_detail"] else [prog["current_reps"]] * (prog["sets_count"] or 1)
            if len(start_r_detail) < eff_sets:
                start_r_detail = start_r_detail + [start_r_detail[-1]] * (eff_sets - len(start_r_detail))
            elif len(start_r_detail) > eff_sets:
                start_r_detail = start_r_detail[:eff_sets]

            try:
                cur = conn.execute(
                    "INSERT INTO progressions (profile_id, exercise_name, exercise_name_lc, mode, status, "
                    "exercise_type, goal, rep_unit, rep_range_low, rep_range_high, frequency, sets_count, "
                    "increment, start_weight, start_reps, total_sessions, deload_enabled, unilateral, amrap_every_weeks, "
                    "current_weight, current_reps, current_reps_detail) "
                    "VALUES (?,?,?,'calculated','active',?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (pid, prog["exercise_name"], prog["exercise_name_lc"], prog["exercise_type"], goal, prog["rep_unit"],
                     low, high, frequency, sets_count, increment, start_w, start_r_detail[0], total_sessions, int(deload),
                     int(uni), prog["amrap_every_weeks"], start_w, start_r_detail[0], json.dumps(start_r_detail))
                )
            except sqlite3.IntegrityError:
                raise HTTPException(409, "У этого упражнения уже есть активная прогрессия")
            new_id = cur.lastrowid
            sessions = generate_remaining_sessions(
                prog["exercise_type"], frequency, low, high, increment, eff_sets, total_sessions, 1, start_w, start_r_detail,
                climb_step=2 if prog["beginner_mode"] else 1
            )
            _insert_sessions(conn, new_id, sessions, unilateral=False, display_sets_count=sets_count,
                              frequency=frequency, amrap_every_weeks=prog["amrap_every_weeks"])
        elif uni_mode == "equalize":
            eff_sets = sets_count * 2
            start_w = prog["current_weight"]
            start_r_detail = json.loads(prog["current_reps_detail"]) if prog["current_reps_detail"] else [prog["current_reps"]] * ((prog["sets_count"] or 1) * 2)
            if len(start_r_detail) < eff_sets:
                start_r_detail = start_r_detail + [start_r_detail[-1]] * (eff_sets - len(start_r_detail))
            elif len(start_r_detail) > eff_sets:
                start_r_detail = start_r_detail[:eff_sets]

            try:
                cur = conn.execute(
                    "INSERT INTO progressions (profile_id, exercise_name, exercise_name_lc, mode, status, "
                    "exercise_type, goal, rep_unit, rep_range_low, rep_range_high, frequency, sets_count, "
                    "increment, start_weight, start_reps, total_sessions, deload_enabled, unilateral, unilateral_mode, amrap_every_weeks, "
                    "current_weight, current_reps, current_reps_detail) "
                    "VALUES (?,?,?,'calculated','active',?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (pid, prog["exercise_name"], prog["exercise_name_lc"], prog["exercise_type"], goal, prog["rep_unit"],
                     low, high, frequency, sets_count, increment, start_w, start_r_detail[0], total_sessions, int(deload),
                     int(uni), "equalize", prog["amrap_every_weeks"], start_w, start_r_detail[0], json.dumps(start_r_detail))
                )
            except sqlite3.IntegrityError:
                raise HTTPException(409, "У этого упражнения уже есть активная прогрессия")
            new_id = cur.lastrowid
            sessions = generate_remaining_sessions(
                prog["exercise_type"], frequency, low, high, increment, eff_sets, total_sessions, 1, start_w, start_r_detail,
                climb_step=2 if prog["beginner_mode"] else 1
            )
            _insert_sessions(conn, new_id, sessions, unilateral=True, display_sets_count=sets_count,
                              frequency=frequency, amrap_every_weeks=prog["amrap_every_weeks"])
        else:
            rL = json.loads(prog["current_reps_detailL"]) if prog["current_reps_detailL"] else [prog["start_repsL"] or 1] * (prog["sets_count"] or 1)
            rR = json.loads(prog["current_reps_detailR"]) if prog["current_reps_detailR"] else [prog["start_repsR"] or 1] * (prog["sets_count"] or 1)
            if len(rL) < sets_count: rL = rL + [rL[-1]] * (sets_count - len(rL))
            elif len(rL) > sets_count: rL = rL[:sets_count]
            if len(rR) < sets_count: rR = rR + [rR[-1]] * (sets_count - len(rR))
            elif len(rR) > sets_count: rR = rR[:sets_count]
            start_wL, start_wR = prog["current_weightL"], prog["current_weightR"]

            try:
                cur = conn.execute(
                    "INSERT INTO progressions (profile_id, exercise_name, exercise_name_lc, mode, status, "
                    "exercise_type, goal, rep_unit, rep_range_low, rep_range_high, frequency, sets_count, "
                    "increment, start_weight, start_reps, total_sessions, deload_enabled, unilateral, unilateral_mode, amrap_every_weeks, "
                    "current_weight, current_reps, current_reps_detail, "
                    "current_weightL, current_weightR, current_reps_detailL, current_reps_detailR, "
                    "start_weightL, start_weightR, start_repsL, start_repsR) "
                    "VALUES (?,?,?,'calculated','active',?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (pid, prog["exercise_name"], prog["exercise_name_lc"], prog["exercise_type"], goal, prog["rep_unit"],
                     low, high, frequency, sets_count, increment, start_wL, rL[0], total_sessions, int(deload),
                     int(uni), "independent", prog["amrap_every_weeks"], start_wL, rL[0], json.dumps(rL),
                     start_wL, start_wR, json.dumps(rL), json.dumps(rR),
                     start_wL, start_wR, rL[0], rR[0])
                )
            except sqlite3.IntegrityError:
                raise HTTPException(409, "У этого упражнения уже есть активная прогрессия")
            new_id = cur.lastrowid
            sessions = _generate_uni_sessions(
                prog["exercise_type"], frequency, low, high, increment, sets_count, total_sessions, 1,
                start_wL, rL, start_wR, rR, climb_step=2 if prog["beginner_mode"] else 1
            )
            _insert_uni_sessions(conn, new_id, sessions, frequency=frequency, amrap_every_weeks=prog["amrap_every_weeks"])
    return {"ok": True, "id": new_id}


@app.post("/progressions/{progression_id}/reset-start")
def reset_progression_start(progression_id: int, body: ResetStartIn, x_init_data: str = Header(...)):
    """Сбросить текущую точку прогрессии (вес/повторы) без потери истории — для случаев
    вроде "переоценил силы со старта" или "возвращаюсь после перерыва"."""
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)
        prog = _get_owned_progression(conn, pid, progression_id)
        if prog["mode"] != "calculated" or prog["status"] != "active":
            raise HTTPException(400, "Сбросить старт можно только для активной расчётной прогрессии")
        uni = bool(prog["unilateral"])
        if uni and _uni_mode(prog) == "equalize":
            eff_sets = (prog["sets_count"] or 1) * 2
            new_detail = [body.start_reps] * eff_sets
            conn.execute(
                "UPDATE progressions SET current_weight=?, current_reps=?, current_reps_detail=?, fail_streak=0, "
                "is_slow_mode=0, beginner_mode=?, updated_at=datetime('now') WHERE id=?",
                (body.start_weight, body.start_reps, json.dumps(new_detail), int(body.beginner_mode), progression_id)
            )
            nxt = conn.execute(
                "SELECT MIN(session_index) i FROM progression_sessions WHERE progression_id=? AND status='pending'",
                (progression_id,)
            ).fetchone()["i"]
            if nxt is not None:
                conn.execute("DELETE FROM progression_sessions WHERE progression_id=? AND status='pending'", (progression_id,))
                sessions = generate_remaining_sessions(
                    prog["exercise_type"], prog["frequency"], prog["rep_range_low"], prog["rep_range_high"],
                    prog["increment"], eff_sets, prog["total_sessions"], nxt, body.start_weight, new_detail,
                    climb_step=2 if body.beginner_mode else 1
                )
                _insert_sessions(conn, progression_id, sessions, unilateral=True, display_sets_count=prog["sets_count"],
                                  frequency=prog["frequency"], amrap_every_weeks=prog["amrap_every_weeks"])
        elif uni:
            sets_count = prog["sets_count"] or 1
            new_detail = [body.start_reps] * sets_count
            conn.execute(
                "UPDATE progressions SET current_weightL=?, current_weightR=?, "
                "current_reps_detailL=?, current_reps_detailR=?, fail_streakL=0, fail_streakR=0, "
                "is_slow_mode_l=0, is_slow_mode_r=0, "
                "beginner_mode=?, updated_at=datetime('now') WHERE id=?",
                (body.start_weight, body.start_weight, json.dumps(new_detail), json.dumps(new_detail),
                 int(body.beginner_mode), progression_id)
            )
            nxt = conn.execute(
                "SELECT MIN(session_index) i FROM progression_sessions WHERE progression_id=? AND status='pending'",
                (progression_id,)
            ).fetchone()["i"]
            if nxt is not None:
                conn.execute("DELETE FROM progression_sessions WHERE progression_id=? AND status='pending'", (progression_id,))
                sessions = _generate_uni_sessions(
                    prog["exercise_type"], prog["frequency"], prog["rep_range_low"], prog["rep_range_high"],
                    prog["increment"], sets_count, prog["total_sessions"], nxt,
                    body.start_weight, new_detail, body.start_weight, list(new_detail),
                    climb_step=2 if body.beginner_mode else 1
                )
                _insert_uni_sessions(conn, progression_id, sessions, frequency=prog["frequency"],
                                      amrap_every_weeks=prog["amrap_every_weeks"])
        else:
            eff_sets = prog["sets_count"] or 1
            new_detail = [body.start_reps] * eff_sets
            conn.execute(
                "UPDATE progressions SET current_weight=?, current_reps=?, current_reps_detail=?, fail_streak=0, "
                "is_slow_mode=0, beginner_mode=?, updated_at=datetime('now') WHERE id=?",
                (body.start_weight, body.start_reps, json.dumps(new_detail), int(body.beginner_mode), progression_id)
            )
            nxt = conn.execute(
                "SELECT MIN(session_index) i FROM progression_sessions WHERE progression_id=? AND status='pending'",
                (progression_id,)
            ).fetchone()["i"]
            if nxt is not None:
                conn.execute("DELETE FROM progression_sessions WHERE progression_id=? AND status='pending'", (progression_id,))
                sessions = generate_remaining_sessions(
                    prog["exercise_type"], prog["frequency"], prog["rep_range_low"], prog["rep_range_high"],
                    prog["increment"], eff_sets, prog["total_sessions"], nxt, body.start_weight, new_detail,
                    climb_step=2 if body.beginner_mode else 1
                )
                _insert_sessions(conn, progression_id, sessions, unilateral=False, display_sets_count=prog["sets_count"],
                                  frequency=prog["frequency"], amrap_every_weeks=prog["amrap_every_weeks"])
    return {"ok": True}


@app.post("/progressions/{progression_id}/flag-amrap")
def flag_amrap_session(progression_id: int, x_init_data: str = Header(...)):
    """Пометить ближайшую pending heavy-сессию как AMRAP-тест вручную, вне периодического
    расписания — "хочу проверить силу прямо сейчас"."""
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)
        prog = _get_owned_progression(conn, pid, progression_id)
        if prog["mode"] != "calculated" or prog["status"] != "active":
            raise HTTPException(400, "AMRAP-тест доступен только для активной расчётной прогрессии")
        if prog["unilateral"]:
            raise HTTPException(400, "AMRAP-тест пока не поддерживается для унилатеральных прогрессий")
        nxt = conn.execute(
            "SELECT id FROM progression_sessions WHERE progression_id=? AND status='pending' "
            "AND (role='heavy' OR role IS NULL) ORDER BY session_index LIMIT 1",
            (progression_id,)
        ).fetchone()
        if not nxt:
            raise HTTPException(400, "Нет ближайшей heavy-сессии, которую можно пометить")
        conn.execute("UPDATE progression_sessions SET is_amrap=1 WHERE id=?", (nxt["id"],))
    return {"ok": True}


@app.post("/progressions/{progression_id}/complete")
def complete_progression(progression_id: int, x_init_data: str = Header(...)):
    """Расчётные прогрессии больше не завершаются сами (см. _maybe_complete_or_topup) —
    завершение теперь только явное действие пользователя."""
    uid = get_user_id(x_init_data)
    with get_db() as conn:
        pid = get_active_profile_id(conn, uid)
        _require_premium(conn, uid)
        prog = _get_owned_progression(conn, pid, progression_id)
        if prog["status"] != "active":
            raise HTTPException(400, "Прогрессия уже не активна")
        conn.execute("UPDATE progressions SET status='completed', updated_at=datetime('now') WHERE id=?", (progression_id,))
    return {"ok": True}


@app.get("/")
def root():
    return {"status": "ok", "service": "gym-diary-api"}


# ── Админка ─────────────────────────────────────────────────────────────────
# Встроенная в тот же FastAPI-процесс админка для прямого управления базой:
# просмотр и редактирование любых таблиц, произвольные SQL-запросы, скачивание
# и загрузка файла базы целиком. Защищена паролем через Basic Auth.
#
# Специально не используются внешние инструменты (sqlite-web/Adminer и т.п.)
# и почти никаких новых зависимостей (кроме python-multipart для загрузки
# файла) — весь код живёт в этом же main.py. Поэтому переезд с Railway на
# VPS/другой хостинг не требует ничего, кроме переноса переменных окружения
# (BOT_TOKEN, DB_PATH, ADMIN_PASSWORD) и самого файла базы.
#
# ВАЖНО: задай ADMIN_PASSWORD в Railway → Variables (длинный случайный пароль).
# Без него админка целиком отключена (см. verify_admin ниже).

ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "")
_admin_security = HTTPBasic()


def verify_admin(credentials: HTTPBasicCredentials = Depends(_admin_security)):
    if not ADMIN_PASSWORD:
        raise HTTPException(500, "ADMIN_PASSWORD не задан на сервере (Railway → Variables)")
    if not secrets.compare_digest(credentials.password, ADMIN_PASSWORD):
        raise HTTPException(401, "Неверный пароль", headers={"WWW-Authenticate": "Basic"})
    return True


ADMIN_PAGE_SIZE = 50

ADMIN_CSS = """
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{background:#0A0A0A;color:#FFF;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;font-size:15px;padding:24px;max-width:1100px;margin:0 auto}
a{color:#FFF;text-decoration:none}
h1{font-size:20px;font-weight:700;margin-bottom:20px;letter-spacing:-.02em}
h2{font-size:15px;font-weight:600;margin:24px 0 12px;color:#AAA}
.nav{display:flex;gap:16px;margin-bottom:24px;border-bottom:1px solid #2A2A2A;padding-bottom:14px;font-size:13px}
.nav a{color:#888}
.nav a:hover{color:#FFF}
table{width:100%;border-collapse:collapse;margin-bottom:16px;font-size:13px}
th,td{border:1px solid #2A2A2A;padding:8px 10px;text-align:left;vertical-align:top;max-width:280px;overflow-wrap:break-word}
th{color:#888;font-weight:600;background:#111}
tr:hover td{background:#0F0F0F}
.card{border:1px solid #2A2A2A;padding:14px 16px;margin-bottom:10px;background:#111}
.btn{display:inline-block;padding:9px 14px;border:1px solid #FFF;background:transparent;color:#FFF;font-size:13px;font-weight:600;cursor:pointer;font-family:inherit}
.btn:hover{background:#FFF;color:#000}
.btn.danger{border-color:#FF4444;color:#FF4444}
.btn.danger:hover{background:#FF4444;color:#FFF}
.btn.ghost{border-color:#333;color:#888}
.btn.ghost:hover{border-color:#888;color:#FFF}
input,textarea{width:100%;background:#111;border:1px solid #2A2A2A;color:#FFF;font-size:13px;padding:9px 10px;font-family:inherit;margin-bottom:10px}
label{display:block;font-size:11px;letter-spacing:.06em;text-transform:uppercase;color:#666;margin-bottom:4px}
.field{margin-bottom:14px}
.warn{border:1px solid #4A3A1A;background:#161208;color:#E0A030;padding:10px 12px;font-size:13px;margin-bottom:16px}
.err{border:1px solid #4A1A1A;background:#160808;color:#FF6B6B;padding:10px 12px;font-size:13px;margin-bottom:16px}
.ok{border:1px solid #1A4A2A;background:#081608;color:#5FD088;padding:10px 12px;font-size:13px;margin-bottom:16px}
.pager{display:flex;gap:10px;align-items:center;margin-bottom:16px;font-size:13px;color:#888}
.actions{display:flex;gap:6px}
.actions form{display:inline}
.rte-toolbar{display:flex;gap:6px;margin-bottom:6px}
.rte-btn{padding:6px 10px;border:1px solid #2A2A2A;background:#111;color:#CCC;font-size:12px;cursor:pointer;font-family:inherit}
.rte-btn:hover{border-color:#666;color:#FFF}
.rte-editor{min-height:120px;background:#111;border:1px solid #2A2A2A;color:#FFF;font-size:13px;padding:9px 10px;margin-bottom:10px;line-height:1.5}
.rte-editor:focus{outline:none;border-color:#666}
.rte-editor ul,.rte-editor ol{padding-left:22px;margin:6px 0}
.news-preview{color:#AAA;font-size:13px;line-height:1.5}
.news-preview ul,.news-preview ol{padding-left:20px;margin:4px 0}
</style>
"""


def admin_page(title: str, body: str) -> HTMLResponse:
    nav = (
        '<div class="nav">'
        '<a href="/admin">Дашборд</a>'
        '<a href="/admin/premium">Премиум</a>'
        '<a href="/admin/news">Новости</a>'
        '<a href="/admin/sql">SQL-запрос</a>'
        '<a href="/admin/db/download">Скачать базу</a>'
        '<a href="/admin/backup">Бэкап в Telegram</a>'
        '<a href="/admin/db/upload">Загрузить базу</a>'
        "</div>"
    )
    return HTMLResponse(
        f"<html><head><meta charset='utf-8'><title>{html.escape(title)}</title>{ADMIN_CSS}</head>"
        f"<body><h1>{html.escape(title)}</h1>{nav}{body}</body></html>"
    )


def _valid_table(conn, table: str) -> bool:
    return bool(conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone())


def _table_names(conn):
    return [r["name"] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()]


def _table_columns(conn, table: str):
    # table уже проверен через _valid_table перед вызовом — подстановка в PRAGMA безопасна
    return [r["name"] for r in conn.execute(f'PRAGMA table_info("{table}")').fetchall()]


@app.get("/admin", response_class=HTMLResponse, include_in_schema=False)
def admin_dashboard(_: bool = Depends(verify_admin)):
    with get_db() as conn:
        tables = _table_names(conn)
        cards = ""
        for t in tables:
            count = conn.execute(f'SELECT COUNT(*) c FROM "{t}"').fetchone()["c"]
            cards += (
                f'<div class="card"><a href="/admin/table/{t}"><strong>{html.escape(t)}</strong></a>'
                f" — {count} записей</div>"
            )
    return admin_page("Админка · gym-diary", f"<h2>Таблицы</h2>{cards}")


@app.get("/admin/premium", response_class=HTMLResponse, include_in_schema=False)
def admin_premium_page(_: bool = Depends(verify_admin)):
    with get_db() as conn:
        users = conn.execute(
            "SELECT user_id, username, first_name, is_premium FROM users ORDER BY first_name, username"
        ).fetchall()

    rows_html = ""
    for u in users:
        label = html.escape(u["first_name"] or u["username"] or u["user_id"])
        uname = f" (@{html.escape(u['username'])})" if u["username"] else ""
        checked = "checked" if u["is_premium"] else ""
        rows_html += (
            f'<label style="display:flex;align-items:center;gap:10px;padding:8px 0;border-bottom:1px solid #1A1A1A;'
            f'text-transform:none;font-size:14px;color:#FFF">'
            f'<input type="checkbox" name="premium" value="{html.escape(u["user_id"])}" {checked} '
            f'style="width:auto;margin:0">{label}{uname}'
            f"</label>"
        )

    body = (
        '<div class="card">'
        '<form method="post" action="/admin/premium/bulk" style="display:flex;gap:8px">'
        '<button class="btn" name="action" value="enable_all" type="submit">Включить всем</button>'
        '<button class="btn ghost" name="action" value="disable_all" type="submit">Выключить всем</button>'
        "</form></div>"
        '<form method="post" action="/admin/premium">'
        f"{rows_html}"
        '<div style="height:14px"></div>'
        '<button class="btn" type="submit">Сохранить</button></form>'
    )
    return admin_page("Премиум-пользователи", body)


@app.post("/admin/premium", response_class=HTMLResponse, include_in_schema=False)
async def admin_premium_save(request: Request, _: bool = Depends(verify_admin)):
    form = await request.form()
    checked_ids = set(form.getlist("premium"))
    with get_db() as conn:
        all_ids = [r["user_id"] for r in conn.execute("SELECT user_id FROM users").fetchall()]
        for uid in all_ids:
            conn.execute(
                "UPDATE users SET is_premium=? WHERE user_id=?",
                (1 if uid in checked_ids else 0, uid)
            )
    return RedirectResponse("/admin/premium", status_code=303)


@app.post("/admin/premium/bulk", response_class=HTMLResponse, include_in_schema=False)
async def admin_premium_bulk(request: Request, _: bool = Depends(verify_admin)):
    form = await request.form()
    action = form.get("action")
    with get_db() as conn:
        if action == "enable_all":
            conn.execute("UPDATE users SET is_premium=1")
        elif action == "disable_all":
            conn.execute("UPDATE users SET is_premium=0")
    return RedirectResponse("/admin/premium", status_code=303)


def _rich_text_editor_html(field_id: str, initial_html: str = "") -> str:
    """
    Панель форматирования (Жирный/Курсив/Подчёркнутый/Список) + редактируемая
    область поверх обычного document.execCommand — простое, без сторонних
    библиотек, решение, которого достаточно для новостных постов. Вставка
    скопированного форматированного текста (жирный из Telegram/Word/Google
    Docs и т.п.) сохраняет форматирование, потому что contenteditable честно
    принимает HTML из буфера обмена — в отличие от обычной <textarea>, которая
    всегда превращает вставку в голый текст.
    Итоговый HTML редактора уходит в скрытое поле {field_id} прямо перед
    отправкой формы (submit-обработчик ниже) — сервер получает готовый HTML,
    а не markdown, и прогоняет его через sanitize_news_html перед записью в БД.
    """
    return f'''
<div class="rte-toolbar">
  <button type="button" class="rte-btn" data-cmd="bold"><b>Ж</b></button>
  <button type="button" class="rte-btn" data-cmd="italic"><i>К</i></button>
  <button type="button" class="rte-btn" data-cmd="underline"><u>Ч</u></button>
  <button type="button" class="rte-btn" data-cmd="insertUnorderedList">• Список</button>
</div>
<div id="{field_id}_editor" class="rte-editor" contenteditable="true">{initial_html}</div>
<input type="hidden" name="body" id="{field_id}">
<script>
(function(){{
  var editor = document.getElementById("{field_id}_editor");
  var hidden = document.getElementById("{field_id}");
  var toolbar = editor.previousElementSibling;
  toolbar.querySelectorAll(".rte-btn").forEach(function(btn){{
    btn.addEventListener("click", function(){{
      editor.focus();
      document.execCommand(btn.dataset.cmd, false, null);
    }});
  }});
  editor.closest("form").addEventListener("submit", function(){{
    hidden.value = editor.innerHTML;
  }});
}})();
</script>
'''


@app.get("/admin/news", response_class=HTMLResponse, include_in_schema=False)
def admin_news_page(_: bool = Depends(verify_admin)):
    with get_db() as conn:
        posts = conn.execute("SELECT * FROM news_posts ORDER BY created_at DESC, id DESC").fetchall()

    rows_html = ""
    for p in posts:
        rows_html += (
            '<div class="card">'
            f'<div style="font-weight:600;margin-bottom:6px">{html.escape(p["title"])}</div>'
            f'<div class="news-preview">{p["body"]}</div>'
            f'<div style="color:#555;font-size:12px;margin:8px 0 10px">{html.escape(p["created_at"])}</div>'
            '<div style="display:flex;gap:8px">'
            f'<a href="/admin/news/{p["id"]}/edit"><button class="btn ghost" type="button">Редактировать</button></a>'
            '<form method="post" action="/admin/news/delete" onsubmit="return confirm(\'Удалить пост?\')">'
            f'<input type="hidden" name="id" value="{p["id"]}">'
            '<button class="btn danger" type="submit">Удалить</button></form>'
            '</div>'
            '</div>'
        )

    # По умолчанию — текущий момент, в формате datetime-local (YYYY-MM-DDTHH:MM).
    now_local = datetime.datetime.now().strftime("%Y-%m-%dT%H:%M")
    body = (
        '<div class="card">'
        '<form method="post" action="/admin/news">'
        '<div class="field"><label>Заголовок</label><input name="title" required></div>'
        '<div class="field"><label>Текст</label>'
        f'{_rich_text_editor_html("body_new")}'
        '</div>'
        f'<div class="field"><label>Дата публикации</label><input type="datetime-local" name="published_at" value="{now_local}" required>'
        '<div style="color:#555;font-size:12px;margin-top:4px">Можно поставить дату в прошлом, чтобы опубликовать пост архивом — он встанет на своё место по хронологии.</div></div>'
        '<button class="btn" type="submit">Опубликовать</button>'
        '</form></div>'
        '<h2>Опубликованные посты</h2>'
        f'{rows_html or "<p style=\'color:#555\'>Пока нет постов</p>"}'
    )
    return admin_page("Новости и обновления", body)


@app.get("/admin/news/{post_id}/edit", response_class=HTMLResponse, include_in_schema=False)
def admin_news_edit_page(post_id: int, _: bool = Depends(verify_admin)):
    with get_db() as conn:
        p = conn.execute("SELECT * FROM news_posts WHERE id=?", (post_id,)).fetchone()
    if not p:
        raise HTTPException(404, "Пост не найден")

    # created_at хранится как "YYYY-MM-DD HH:MM:SS" — datetime-local хочет "YYYY-MM-DDTHH:MM".
    try:
        dt_value = p["created_at"].replace(" ", "T")[:16]
    except Exception:
        dt_value = datetime.datetime.now().strftime("%Y-%m-%dT%H:%M")

    body = (
        '<div class="card">'
        f'<form method="post" action="/admin/news/{p["id"]}/edit">'
        f'<div class="field"><label>Заголовок</label><input name="title" value="{html.escape(p["title"])}" required></div>'
        '<div class="field"><label>Текст</label>'
        f'{_rich_text_editor_html("body_edit", p["body"])}'
        '</div>'
        f'<div class="field"><label>Дата публикации</label><input type="datetime-local" name="published_at" value="{dt_value}" required></div>'
        '<button class="btn" type="submit">Сохранить</button>'
        '</form></div>'
        '<a href="/admin/news"><button class="btn ghost" type="button">Назад к списку</button></a>'
    )
    return admin_page("Редактирование новости", body)


@app.post("/admin/news", response_class=HTMLResponse, include_in_schema=False)
async def admin_news_create(request: Request, _: bool = Depends(verify_admin)):
    form = await request.form()
    title = (form.get("title") or "").strip()
    raw_html = form.get("body") or ""
    clean_html = sanitize_news_html(raw_html)
    # После санитизации у пустого редактора остаётся пустая обёртка типа
    # "<div><br></div>" — текстового содержимого там ноль, проверяем именно
    # его, а не сырую HTML-строку (которая непуста даже без единого символа).
    has_text = bool(re.sub(r"<[^>]+>", "", clean_html).strip())
    published_at = (form.get("published_at") or "").strip()
    if title and has_text:
        # datetime-local отдаёт "YYYY-MM-DDTHH:MM" — приводим к тому же формату,
        # что и datetime('now') в SQLite ("YYYY-MM-DD HH:MM:SS"), чтобы сортировка
        # строкой (ORDER BY created_at) работала корректно вперемешку со старыми записями.
        created_at = published_at.replace("T", " ") + ":00" if published_at else None
        with get_db() as conn:
            if created_at:
                conn.execute("INSERT INTO news_posts (title, body, created_at) VALUES (?,?,?)", (title, clean_html, created_at))
            else:
                conn.execute("INSERT INTO news_posts (title, body) VALUES (?,?)", (title, clean_html))
    return RedirectResponse("/admin/news", status_code=303)


@app.post("/admin/news/{post_id}/edit", response_class=HTMLResponse, include_in_schema=False)
async def admin_news_update(post_id: int, request: Request, _: bool = Depends(verify_admin)):
    form = await request.form()
    title = (form.get("title") or "").strip()
    raw_html = form.get("body") or ""
    clean_html = sanitize_news_html(raw_html)
    has_text = bool(re.sub(r"<[^>]+>", "", clean_html).strip())
    published_at = (form.get("published_at") or "").strip()
    if title and has_text and published_at:
        created_at = published_at.replace("T", " ") + ":00"
        with get_db() as conn:
            conn.execute(
                "UPDATE news_posts SET title=?, body=?, created_at=? WHERE id=?",
                (title, clean_html, created_at, post_id)
            )
    return RedirectResponse("/admin/news", status_code=303)


@app.post("/admin/news/delete", response_class=HTMLResponse, include_in_schema=False)
async def admin_news_delete(request: Request, _: bool = Depends(verify_admin)):
    form = await request.form()
    post_id = form.get("id")
    if post_id:
        with get_db() as conn:
            conn.execute("DELETE FROM news_posts WHERE id=?", (post_id,))
    return RedirectResponse("/admin/news", status_code=303)


@app.get("/admin/table/{table}", response_class=HTMLResponse, include_in_schema=False)
def admin_table_view(table: str, page: int = 1, _: bool = Depends(verify_admin)):
    with get_db() as conn:
        if not _valid_table(conn, table):
            raise HTTPException(404, "Таблицы не существует")
        cols = _table_columns(conn, table)
        total = conn.execute(f'SELECT COUNT(*) c FROM "{table}"').fetchone()["c"]
        page = max(page, 1)
        offset = (page - 1) * ADMIN_PAGE_SIZE
        rows = conn.execute(
            f'SELECT rowid AS _rowid, * FROM "{table}" ORDER BY rowid DESC LIMIT ? OFFSET ?',
            (ADMIN_PAGE_SIZE, offset)
        ).fetchall()

    thead = "".join(f"<th>{html.escape(c)}</th>" for c in cols) + "<th></th>"
    trs = ""
    for r in rows:
        tds = "".join(
            f"<td>{html.escape(str(r[c])) if r[c] is not None else ''}</td>" for c in cols
        )
        rid = r["_rowid"]
        actions = (
            '<div class="actions">'
            f'<a class="btn ghost" href="/admin/table/{table}/edit/{rid}">Изм.</a>'
            f'<form method="post" action="/admin/table/{table}/delete/{rid}" '
            f"onsubmit=\"return confirm('Удалить запись?')\">"
            '<button class="btn danger" type="submit">Удалить</button></form>'
            "</div>"
        )
        trs += f"<tr>{tds}<td>{actions}</td></tr>"

    pages = max((total - 1) // ADMIN_PAGE_SIZE + 1, 1)
    pager = f'<div class="pager"><span>Стр. {page} из {pages} · {total} записей</span>'
    if page > 1:
        pager += f'<a class="btn ghost" href="?page={page-1}">← Назад</a>'
    if page < pages:
        pager += f'<a class="btn ghost" href="?page={page+1}">Вперёд →</a>'
    pager += "</div>"

    body = (
        f'<a class="btn" href="/admin/table/{table}/new">+ Новая запись</a>'
        f'<div style="height:16px"></div>{pager}'
        f"<table><thead><tr>{thead}</tr></thead><tbody>{trs}</tbody></table>{pager}"
    )
    return admin_page(f"Таблица: {table}", body)


@app.get("/admin/table/{table}/new", response_class=HTMLResponse, include_in_schema=False)
def admin_row_new_form(table: str, _: bool = Depends(verify_admin)):
    with get_db() as conn:
        if not _valid_table(conn, table):
            raise HTTPException(404, "Таблицы не существует")
        cols = _table_columns(conn, table)

    fields = "".join(
        f'<div class="field"><label>{html.escape(c)}</label><input name="{html.escape(c)}"></div>'
        for c in cols
    )
    body = (
        f'<form method="post" action="/admin/table/{table}/new">{fields}'
        '<button class="btn" type="submit">Создать</button> '
        f'<a class="btn ghost" href="/admin/table/{table}">Отмена</a></form>'
        '<div style="height:12px"></div>'
        '<p style="color:#555;font-size:12px">Пустые поля не отправляются — так автоинкрементные id остаются пустыми и подставляются сами.</p>'
    )
    return admin_page(f"Новая запись · {table}", body)


@app.post("/admin/table/{table}/new", response_class=HTMLResponse, include_in_schema=False)
async def admin_row_new_submit(table: str, request: Request, _: bool = Depends(verify_admin)):
    form = await request.form()
    with get_db() as conn:
        if not _valid_table(conn, table):
            raise HTTPException(404, "Таблицы не существует")
        cols = _table_columns(conn, table)
        cols_present = [c for c in cols if (form.get(c) or "") != ""] or cols
        col_list = ", ".join(f'"{c}"' for c in cols_present)
        placeholders = ", ".join("?" for _ in cols_present)
        values = [form.get(c, "") for c in cols_present]
        try:
            conn.execute(f'INSERT INTO "{table}" ({col_list}) VALUES ({placeholders})', values)
        except sqlite3.Error as e:
            return admin_page(f"Новая запись · {table}", f'<div class="err">Ошибка: {html.escape(str(e))}</div>'
                               f'<a class="btn ghost" href="/admin/table/{table}/new">Назад</a>')
    return RedirectResponse(f"/admin/table/{table}", status_code=303)


@app.get("/admin/table/{table}/edit/{rowid}", response_class=HTMLResponse, include_in_schema=False)
def admin_row_edit_form(table: str, rowid: int, _: bool = Depends(verify_admin)):
    with get_db() as conn:
        if not _valid_table(conn, table):
            raise HTTPException(404, "Таблицы не существует")
        cols = _table_columns(conn, table)
        row = conn.execute(f'SELECT rowid AS _rowid, * FROM "{table}" WHERE rowid=?', (rowid,)).fetchone()
        if not row:
            raise HTTPException(404, "Запись не найдена")

    fields = ""
    for c in cols:
        val = row[c] if row[c] is not None else ""
        sval = html.escape(str(val))
        if isinstance(val, str) and len(val) > 60:
            fields += f'<div class="field"><label>{html.escape(c)}</label><textarea name="{html.escape(c)}" rows="4">{sval}</textarea></div>'
        else:
            fields += f'<div class="field"><label>{html.escape(c)}</label><input name="{html.escape(c)}" value="{sval}"></div>'

    body = (
        f'<form method="post" action="/admin/table/{table}/edit/{rowid}">{fields}'
        '<button class="btn" type="submit">Сохранить</button> '
        f'<a class="btn ghost" href="/admin/table/{table}">Отмена</a></form>'
    )
    return admin_page(f"Изменить запись · {table}", body)


@app.post("/admin/table/{table}/edit/{rowid}", response_class=HTMLResponse, include_in_schema=False)
async def admin_row_edit_submit(table: str, rowid: int, request: Request, _: bool = Depends(verify_admin)):
    form = await request.form()
    with get_db() as conn:
        if not _valid_table(conn, table):
            raise HTTPException(404, "Таблицы не существует")
        cols = _table_columns(conn, table)
        set_clause = ", ".join(f'"{c}"=?' for c in cols)
        values = [form.get(c, "") for c in cols] + [rowid]
        try:
            conn.execute(f'UPDATE "{table}" SET {set_clause} WHERE rowid=?', values)
        except sqlite3.Error as e:
            return admin_page(f"Изменить запись · {table}", f'<div class="err">Ошибка: {html.escape(str(e))}</div>'
                               f'<a class="btn ghost" href="/admin/table/{table}/edit/{rowid}">Назад</a>')
    return RedirectResponse(f"/admin/table/{table}", status_code=303)


@app.post("/admin/table/{table}/delete/{rowid}", include_in_schema=False)
def admin_row_delete(table: str, rowid: int, _: bool = Depends(verify_admin)):
    with get_db() as conn:
        if not _valid_table(conn, table):
            raise HTTPException(404, "Таблицы не существует")
        conn.execute(f'DELETE FROM "{table}" WHERE rowid=?', (rowid,))
    return RedirectResponse(f"/admin/table/{table}", status_code=303)


ADMIN_SQL_WARNING = (
    '<div class="warn">Выполняется прямо на базе. Изменяющие запросы '
    "(UPDATE/DELETE/INSERT) применяются сразу и без подтверждения — будь аккуратен, "
    "особенно без WHERE.</div>"
)


@app.get("/admin/sql", response_class=HTMLResponse, include_in_schema=False)
def admin_sql_form(_: bool = Depends(verify_admin)):
    body = (
        ADMIN_SQL_WARNING
        + '<form method="post" action="/admin/sql">'
        + '<textarea name="query" rows="6" placeholder="SELECT * FROM workouts LIMIT 20"></textarea>'
        + '<button class="btn" type="submit">Выполнить</button></form>'
    )
    return admin_page("SQL-запрос", body)


@app.post("/admin/sql", response_class=HTMLResponse, include_in_schema=False)
async def admin_sql_run(request: Request, _: bool = Depends(verify_admin)):
    form = await request.form()
    query = (form.get("query") or "").strip()
    result_html = ""
    if query:
        try:
            with get_db() as conn:
                cur = conn.execute(query)
                if cur.description:
                    rows = cur.fetchall()
                    cols = [d[0] for d in cur.description]
                    thead = "".join(f"<th>{html.escape(c)}</th>" for c in cols)
                    trs = "".join(
                        "<tr>" + "".join(
                            f"<td>{html.escape(str(v)) if v is not None else ''}</td>" for v in r
                        ) + "</tr>"
                        for r in rows
                    )
                    result_html = (
                        f'<div class="ok">{len(rows)} строк</div>'
                        f"<table><thead><tr>{thead}</tr></thead><tbody>{trs}</tbody></table>"
                    )
                else:
                    result_html = f'<div class="ok">Выполнено. Изменено строк: {cur.rowcount}</div>'
        except Exception as e:
            result_html = f'<div class="err">Ошибка: {html.escape(str(e))}</div>'

    body = (
        ADMIN_SQL_WARNING
        + f'<form method="post" action="/admin/sql"><textarea name="query" rows="6">{html.escape(query)}</textarea>'
        + '<button class="btn" type="submit">Выполнить</button></form>'
        + f'<div style="height:16px"></div>{result_html}'
    )
    return admin_page("SQL-запрос", body)


def _backup_status_html() -> str:
    ts = _backup_last_ts()
    last = (time.strftime("%Y-%m-%d %H:%M UTC", time.gmtime(ts)) if ts else "ещё не было")
    rows = [
        ("BOT_TOKEN", "задан" if BOT_TOKEN else "НЕ ЗАДАН"),
        ("BACKUP_CHAT_ID", "задан" if BACKUP_CHAT_ID else "НЕ ЗАДАН (Railway → Variables)"),
        ("Как часто", f"раз в {BACKUP_EVERY_DAYS:g} дн."),
        ("Последний бэкап", last),
    ]
    return "<table>" + "".join(f"<tr><td>{html.escape(a)}</td><td>{html.escape(b)}</td></tr>" for a, b in rows) + "</table>"


@app.get("/admin/backup", response_class=HTMLResponse, include_in_schema=False)
def admin_backup_page(_: bool = Depends(verify_admin)):
    return admin_page("Бэкап в Telegram", _backup_status_html() + (
        '<p>Бот пришлёт файл базы документом в личные сообщения. Автоматически это происходит само, '
        'когда приложением пользуются и с прошлого бэкапа прошло достаточно времени. '
        'Если Telegram пишет «bot can\'t initiate conversation» — открой бота и нажми /start.</p>'
        '<form method="post" action="/admin/backup/now"><button type="submit">Отправить бэкап сейчас</button></form>'))


@app.post("/admin/backup/now", response_class=HTMLResponse, include_in_schema=False)
def admin_backup_now(_: bool = Depends(verify_admin)):
    if not _backup_lock.acquire(blocking=False):
        return admin_page("Бэкап в Telegram", "<p>Бэкап уже выполняется — подожди минуту.</p>" + _backup_status_html())
    try:
        name = do_backup_to_telegram()
        msg = f"<p>✅ Отправлено: {html.escape(name)}</p>"
    except Exception as e:
        msg = f"<p>❌ Не удалось: {html.escape(str(e))}</p>"
    finally:
        _backup_lock.release()
    return admin_page("Бэкап в Telegram", msg + _backup_status_html())


@app.get("/admin/db/download", include_in_schema=False)
def admin_db_download(_: bool = Depends(verify_admin)):
    if not os.path.exists(DB_PATH):
        raise HTTPException(404, "Файл базы не найден")
    with get_db() as conn:
        conn.execute("PRAGMA wal_checkpoint(FULL)")
    return FileResponse(DB_PATH, filename="gym.db", media_type="application/octet-stream")


@app.get("/admin/db/upload", response_class=HTMLResponse, include_in_schema=False)
def admin_db_upload_form(_: bool = Depends(verify_admin)):
    body = (
        '<div class="warn">Загрузка полностью заменит текущую базу данных новым файлом. '
        "Старая версия автоматически сохранится рядом (файл с суффиксом .bak-&lt;время&gt;), "
        "если понадобится откатиться.</div>"
        '<form method="post" action="/admin/db/upload" enctype="multipart/form-data">'
        '<input type="file" name="file" accept=".db,.sqlite,.sqlite3" required>'
        '<button class="btn danger" type="submit">Заменить базу</button></form>'
    )
    return admin_page("Загрузить базу", body)


_KEEP_DB_COPIES = 3


def _replace_database(content: bytes) -> str:
    """Проверяет присланную базу во временном файле и только потом заменяет рабочую.
    ValueError — файл не годится (рабочая база не тронута). Возвращает путь копии старой базы."""
    folder = os.path.dirname(os.path.abspath(DB_PATH))
    fd, tmp = tempfile.mkstemp(prefix="upload-", suffix=".db", dir=folder)
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(content)
        try:
            src = sqlite3.connect(tmp)
            try:
                if src.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
                    raise ValueError("Файл базы повреждён.")
                tables = {r[0] for r in src.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            finally:
                src.close()
        except sqlite3.DatabaseError:
            raise ValueError("Файл базы повреждён или загружен не целиком.")
        if "workouts" not in tables:
            raise ValueError("Это не база дневника: в ней нет таблицы тренировок.")

        backup_path = f"{DB_PATH}.bak-{int(time.time())}"
        if os.path.exists(DB_PATH):
            try:
                _make_db_snapshot(backup_path)
            except sqlite3.DatabaseError:        # рабочая база сама повреждена — сохраняем как есть
                shutil.copy(DB_PATH, backup_path)
        src, dst = sqlite3.connect(tmp), sqlite3.connect(DB_PATH, timeout=15)
        try:
            src.backup(dst)                      # одна транзакция: либо вся новая база, либо старая
        except sqlite3.DatabaseError:
            os.replace(tmp, DB_PATH)             # рабочую базу открыть нельзя — подменяем файл целиком
        finally:
            src.close()
            dst.close()

        prefix = os.path.basename(DB_PATH) + ".bak-"
        copies = sorted((n for n in os.listdir(folder) if n.startswith(prefix)), reverse=True)
        for name in copies[_KEEP_DB_COPIES:]:
            try:
                os.remove(os.path.join(folder, name))
            except OSError:
                pass
        return backup_path
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


@app.post("/admin/db/upload", response_class=HTMLResponse, include_in_schema=False)
async def admin_db_upload_submit(file: UploadFile = File(...), _: bool = Depends(verify_admin)):
    content = await file.read()
    if content[:16] != b"SQLite format 3\x00":
        return admin_page(
            "Загрузить базу",
            '<div class="err">Файл не похож на базу SQLite — ничего не изменено.</div>'
            '<a class="btn ghost" href="/admin/db/upload">Назад</a>',
        )

    try:
        backup_path = await run_in_threadpool(_replace_database, content)
    except ValueError as e:
        return admin_page(
            "Загрузить базу",
            f'<div class="err">{html.escape(str(e))} Текущая база не изменена.</div>'
            '<a class="btn ghost" href="/admin/db/upload">Назад</a>',
        )
    try:
        init_db()   # догоняем схему: загруженная база могла быть сделана более старой версией
    except Exception as e:
        print(f"⚠️ Миграции после замены базы: {e}")
        _report_problem("Миграции после замены базы не прошли", str(e))

    body = (
        f'<div class="ok">База заменена. Резервная копия старой версии: {html.escape(backup_path)}</div>'
        '<a class="btn" href="/admin">К дашборду</a>'
    )
    return admin_page("Готово", body)


# ── Всё для открытия приложения одним запросом ───────────────────────────────

@app.get("/bootstrap")
def bootstrap(have: str = "", x_init_data: str = Header(...)):
    """Заменяет 11 запросов при открытии. История тренировок — самая тяжёлая часть:
    клиент присылает в have отпечаток той, что у него сохранена, и если история не
    изменилась, вместо неё приходит null. Отпечаток считается по самим данным, поэтому
    любые изменения (в том числе из админки) замечаются сами."""
    workouts = list_workouts(x_init_data)
    rev = hashlib.sha256(json.dumps(workouts, ensure_ascii=False, sort_keys=True).encode("utf-8")).hexdigest()[:20]
    premium = get_my_premium(x_init_data)
    return {
        "workouts": None if have == rev else workouts,
        "workouts_rev": rev,
        "measurements": list_measurements(x_init_data),
        "profiles": list_profiles(x_init_data),
        "friends": list_friends(x_init_data),
        "templates": list_templates(x_init_data),
        "weigh_ins": list_weigh_ins(x_init_data),
        "measure_layout": get_measure_layout(x_init_data),
        "custom_fields": get_custom_fields(x_init_data),
        "badge": community_badge(x_init_data),
        "premium": premium,
        "progressions": list_progressions(x_init_data) if premium.get("is_premium") else [],
    }
