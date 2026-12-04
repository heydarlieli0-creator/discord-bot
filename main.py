from __future__ import annotations

import psycopg2
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool
from contextlib import contextmanager
import asyncio
import atexit
import os
import random
import threading
import json
import time
import io
import urllib.request
from PIL import Image, ImageDraw, ImageFont, ImageFilter, ImageOps
from flask import Flask
import discord
from discord import app_commands
from groq import Groq

# Flask ile 7/24 aktif tutma
app = Flask('')

@app.route('/')
def home():
   return "Bot aktif ve çalışıyor!"

def run_web():
   app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))

def keep_alive():
   if os.environ.get("DISABLE_WEB_SERVER", "").strip().lower() in {"1", "true", "yes", "on"}:
       return None
   t = threading.Thread(target=run_web, daemon=True)
   t.start()
   return t

# API Anahtarları
GROQ_API_KEY = os.environ.get("GROQ_API_KEY")
DISCORD_TOKEN = os.environ.get("Discord_Token") or os.environ.get("DISCORD_TOKEN")
SEVIYE_KANAL_ID = os.environ.get("SEVIYE_KANAL_ID", "1533423499505307698")

if not DISCORD_TOKEN:
   print("❌ HATA: Discord Token bulunamadı!")
if not GROQ_API_KEY:
   print("⚠️ UYARI: GROQ_API_KEY bulunamadı. /ask komutu çalışmaz.")

groq_client = Groq(api_key=GROQ_API_KEY) if GROQ_API_KEY else None

intents = discord.Intents.default()
intents.message_content = True
intents.messages = True
intents.guild_messages = True
intents.dm_messages = True
intents.voice_states = True
intents.guilds = True
intents.members = True

client = discord.Client(intents=intents)
tree = app_commands.CommandTree(client)

# discord.Client, commands.Bot'tan farklı olarak .listen/.add_listener sunmaz.
# Birden fazla modülün aynı olayı dinleyebilmesi için güvenli listener katmanı.
_client_event_listeners = {}
_client_event_dispatchers = set()

async def _run_client_listener(callback, event_name, *args, **kwargs):
    try:
        await callback(*args, **kwargs)
    except Exception:
        import traceback
        print(f"[EVENT LISTENER ERROR] {event_name} / {callback.__name__}")
        traceback.print_exc()

def _client_listen(event_name=None):
    def decorator(callback):
        name = event_name or callback.__name__
        _client_event_listeners.setdefault(name, []).append(callback)
        if name not in _client_event_dispatchers:
            previous = getattr(client, name, None)

            async def dispatcher(*args, **kwargs):
                if previous is not None:
                    try:
                        await previous(*args, **kwargs)
                    except Exception:
                        import traceback
                        print(f"[BASE EVENT ERROR] {name}")
                        traceback.print_exc()
                for listener in tuple(_client_event_listeners.get(name, ())):
                    asyncio.create_task(_run_client_listener(listener, name, *args, **kwargs))

            dispatcher.__name__ = name
            client.event(dispatcher)
            _client_event_dispatchers.add(name)
        return callback
    return decorator

aktif_oyunlar = {}

LEVEL_DEBUG = os.environ.get('LEVEL_DEBUG', 'false').strip().lower() in {'1','true','yes','on'}
level_runtime_stats = {'events': 0, 'saved': 0, 'errors': 0, 'last_user': None, 'last_guild': None}

# ================= SEVİYE SİSTEMİ =================
SEVIYE_DOSYASI = "seviyeler.json"
BASLANGIC_SEVIYE_XP = 300
SEVIYE_XP_ARTISI = 300


# ================= SEVİYE SİSTEMİ (PostgreSQL) =================
DATABASE_URL = os.environ.get("DATABASE_URL")
DB_SSLMODE = os.environ.get("DB_SSLMODE", "require")
DB_MIN_CONN = max(1, int(os.environ.get("DB_MIN_CONN", "1")))
DB_MAX_CONN = max(DB_MIN_CONN, int(os.environ.get("DB_MAX_CONN", "8")))

_db_pool = None
_db_pool_lock = threading.Lock()
_db_init_lock = threading.Lock()
_db_conn_semaphore = threading.BoundedSemaphore(DB_MAX_CONN)
_db_initialized = False


def _database_url_kontrol():
   if not DATABASE_URL:
       raise RuntimeError(
           "DATABASE_URL tanımlı değil. PostgreSQL bağlantı adresini environment değişkenine ekle."
       )


def get_db_pool():
   """Thread-safe PostgreSQL connection pool'u lazy olarak oluşturur."""
   global _db_pool
   _database_url_kontrol()

   if _db_pool is None:
       with _db_pool_lock:
           if _db_pool is None:
               _db_pool = ThreadedConnectionPool(
                   DB_MIN_CONN,
                   DB_MAX_CONN,
                   dsn=DATABASE_URL,
                   sslmode=DB_SSLMODE,
                   connect_timeout=10,
                   application_name="discord-seviye-botu",
               )
   return _db_pool


def get_db_connection():
   """Pool doluysa kısa süre bekler; anlık yoğunlukta XP kaybını önler."""
   if not _db_conn_semaphore.acquire(timeout=10):
       raise TimeoutError("PostgreSQL connection pool 10 saniye içinde boşalmadı")
   try:
       return get_db_pool().getconn()
   except Exception:
       _db_conn_semaphore.release()
       raise


def release_db_connection(conn, close=False):
   try:
       if conn is not None and _db_pool is not None:
           _db_pool.putconn(conn, close=close or bool(conn.closed))
   finally:
       _db_conn_semaphore.release()


@contextmanager
def db_cursor(dict_cursor=False):
   """Bağlantıyı pool'dan alır; commit/rollback ve iade işlemini garanti eder."""
   conn = None
   cur = None
   broken = False
   try:
       conn = get_db_connection()
       cur = conn.cursor(cursor_factory=RealDictCursor if dict_cursor else None)
       yield conn, cur
       conn.commit()
   except Exception as e:
       broken = isinstance(e, (psycopg2.OperationalError, psycopg2.InterfaceError))
       if conn is not None:
           try:
               conn.rollback()
           except Exception:
               broken = True
       raise
   finally:
       if cur is not None:
           try:
               cur.close()
           except Exception:
               pass
       if conn is not None:
           release_db_connection(conn, close=broken)


def close_db_pool():
   global _db_pool
   with _db_pool_lock:
       if _db_pool is not None:
           try:
               _db_pool.closeall()
           finally:
               _db_pool = None


atexit.register(close_db_pool)


def init_db():
   """Seviye tablosunu oluşturur ve eski user_id-only şemayı güvenle migrate eder."""
   global _db_initialized
   if _db_initialized:
       return True

   with _db_init_lock:
       if _db_initialized:
           return True

       with db_cursor() as (_, cur):
           cur.execute("SELECT 1")
           cur.execute("""
               CREATE TABLE IF NOT EXISTS seviyeler (
                   guild_id TEXT NOT NULL,
                   user_id TEXT NOT NULL,
                   xp INTEGER NOT NULL DEFAULT 0,
                   seviye INTEGER NOT NULL DEFAULT 1,
                   sonraki_seviye_xp INTEGER NOT NULL DEFAULT 300,
                   mesaj_sayisi INTEGER NOT NULL DEFAULT 0,
                   son_daily DOUBLE PRECISION NOT NULL DEFAULT 0,
                   ses_suresi BIGINT NOT NULL DEFAULT 0,
                   ses_baslangic DOUBLE PRECISION NOT NULL DEFAULT 0,
                   PRIMARY KEY (guild_id, user_id)
               )
           """)

           # Eski sürümde guild_id yoktu ve PRIMARY KEY yalnız user_id idi.
           cur.execute("ALTER TABLE seviyeler ADD COLUMN IF NOT EXISTS guild_id TEXT")
           cur.execute("UPDATE seviyeler SET guild_id='0' WHERE guild_id IS NULL OR guild_id='' ")
           cur.execute("ALTER TABLE seviyeler ALTER COLUMN guild_id SET NOT NULL")

           # Eski PK yapısını yalnız gerekiyorsa composite PK'ye dönüştür.
           cur.execute("""
               SELECT c.conname, pg_get_constraintdef(c.oid) AS definition
               FROM pg_constraint c
               JOIN pg_class t ON t.oid = c.conrelid
               JOIN pg_namespace n ON n.oid = t.relnamespace
               WHERE t.relname = 'seviyeler'
                 AND n.nspname = current_schema()
                 AND c.contype = 'p'
               LIMIT 1
           """)
           pk = cur.fetchone()
           definition = pk[1] if pk else None
           if definition != 'PRIMARY KEY (guild_id, user_id)':
               if pk:
                   # Constraint adı PostgreSQL tarafından üretildiği için identifier olarak quote edilir.
                   safe_pk_name = str(pk[0]).replace('"', '""')
                   cur.execute(f'ALTER TABLE seviyeler DROP CONSTRAINT "{safe_pk_name}"')
               cur.execute("ALTER TABLE seviyeler ADD PRIMARY KEY (guild_id, user_id)")

           cur.execute(
               "CREATE INDEX IF NOT EXISTS idx_seviyeler_guild_rank "
               "ON seviyeler (guild_id, seviye DESC, xp DESC)"
           )

           # Ekonomi kolonları
           cur.execute("""
               ALTER TABLE seviyeler 
               ADD COLUMN IF NOT EXISTS para BIGINT NOT NULL DEFAULT 0,
               ADD COLUMN IF NOT EXISTS son_daily_para DOUBLE PRECISION NOT NULL DEFAULT 0,
               ADD COLUMN IF NOT EXISTS son_work DOUBLE PRECISION NOT NULL DEFAULT 0
           """)

           # Ses istatistikleri
           cur.execute("""
               ALTER TABLE seviyeler
               ADD COLUMN IF NOT EXISTS ses_suresi BIGINT NOT NULL DEFAULT 0,
               ADD COLUMN IF NOT EXISTS ses_baslangic DOUBLE PRECISION NOT NULL DEFAULT 0
           """)

           # Envanter kolonu
           cur.execute("""
               ALTER TABLE seviyeler 
               ADD COLUMN IF NOT EXISTS envanter JSONB NOT NULL DEFAULT '{}'::jsonb
           """)

           # Futbol karti temasi
           cur.execute("""
               ALTER TABLE seviyeler
               ADD COLUMN IF NOT EXISTS kart_tema_url TEXT NOT NULL DEFAULT ''
           """)

           cur.execute("""
               ALTER TABLE seviyeler
               ADD COLUMN IF NOT EXISTS kart_tema_data BYTEA
           """)

       _db_initialized = True
       print(f"✅ Database tablosu hazır - pool={DB_MIN_CONN}-{DB_MAX_CONN} - guild-scoped=true")
       return True

def _kullanici_satiri_kilitle(cur, guild_id, user_id):
   """Kullanıcı satırını transaction içinde FOR UPDATE ile kilitler."""
   gid = str(guild_id)
   uid = str(user_id)

   cur.execute(
       "SELECT * FROM seviyeler WHERE guild_id=%s AND user_id=%s FOR UPDATE",
       (gid, uid),
   )
   row = cur.fetchone()
   if row is not None:
       return dict(row)

   # Eski sürümden kalan global kaydı ilk gerçek sunucuda kaybetmeden devral.
   cur.execute(
       "SELECT * FROM seviyeler WHERE guild_id='0' AND user_id=%s FOR UPDATE",
       (uid,),
   )
   legacy = cur.fetchone()
   if legacy is not None:
       cur.execute(
           "UPDATE seviyeler SET guild_id=%s WHERE guild_id='0' AND user_id=%s RETURNING *",
           (gid, uid),
       )
       return dict(cur.fetchone())

   cur.execute("""
       INSERT INTO seviyeler (
           guild_id, user_id, xp, seviye, sonraki_seviye_xp, mesaj_sayisi, son_daily
       ) VALUES (%s, %s, 0, 1, %s, 0, 0)
       ON CONFLICT (guild_id, user_id) DO NOTHING
   """, (gid, uid, BASLANGIC_SEVIYE_XP))
   cur.execute(
       "SELECT * FROM seviyeler WHERE guild_id=%s AND user_id=%s FOR UPDATE",
       (gid, uid),
   )
   row = cur.fetchone()
   if row is None:
       raise RuntimeError("Seviye kullanıcı satırı oluşturulamadı")
   return dict(row)


def kullanici_verisi_al(guild_id, user_id):
   """Kullanıcı verisini getirir. DB hatasında sahte 0 XP döndürmez."""
   try:
       if not _db_initialized:
           init_db()
       with db_cursor(dict_cursor=True) as (_, cur):
           return _kullanici_satiri_kilitle(cur, guild_id, user_id)
   except Exception as e:
       print(f"❌ kullanici_verisi_al hatası: {type(e).__name__}: {e}")
       raise


def seviye_verisi_kaydet(guild_id, user_id, veri):
   """Uyumluluk amaçlı güvenli UPSERT. Başarısız kayıt sessizce yutulmaz."""
   if not _db_initialized:
       init_db()
   gid = str(guild_id)
   uid = str(user_id)
   try:
       with db_cursor() as (_, cur):
           cur.execute("""
               INSERT INTO seviyeler (
                   guild_id, user_id, xp, seviye, sonraki_seviye_xp, mesaj_sayisi, son_daily
               ) VALUES (%s, %s, %s, %s, %s, %s, %s)
               ON CONFLICT (guild_id, user_id) DO UPDATE SET
                   xp = EXCLUDED.xp,
                   seviye = EXCLUDED.seviye,
                   sonraki_seviye_xp = EXCLUDED.sonraki_seviye_xp,
                   mesaj_sayisi = EXCLUDED.mesaj_sayisi,
                   son_daily = EXCLUDED.son_daily
           """, (
               gid,
               uid,
               int(veri["xp"]),
               int(veri["seviye"]),
               int(veri["sonraki_seviye_xp"]),
               int(veri["mesaj_sayisi"]),
               float(veri.get("son_daily", 0)),
           ))
       return True
   except Exception as e:
       print(f"❌ seviye_verisi_kaydet hatası: {type(e).__name__}: {e}")
       raise


def seviye_xp_ekle(guild_id, user_id, xp_miktari, mesaj_artisi=0, son_daily=None):
   """XP artışını tek transaction içinde atomik olarak uygular."""
   if not _db_initialized:
       init_db()
   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       onceki_seviye = int(veri["seviye"])

       veri["xp"] = int(veri["xp"]) + int(xp_miktari)
       veri["mesaj_sayisi"] = int(veri["mesaj_sayisi"]) + int(mesaj_artisi)
       if son_daily is not None:
           veri["son_daily"] = float(son_daily)

       while veri["xp"] >= veri["sonraki_seviye_xp"]:
           veri["xp"] -= veri["sonraki_seviye_xp"]
           veri["seviye"] += 1
           veri["sonraki_seviye_xp"] += SEVIYE_XP_ARTISI

       cur.execute("""
           UPDATE seviyeler
           SET xp=%s, seviye=%s, sonraki_seviye_xp=%s, mesaj_sayisi=%s, son_daily=%s
           WHERE guild_id=%s AND user_id=%s
           RETURNING *
       """, (
           int(veri["xp"]),
           int(veri["seviye"]),
           int(veri["sonraki_seviye_xp"]),
           int(veri["mesaj_sayisi"]),
           float(veri.get("son_daily", 0)),
           str(guild_id),
           str(user_id),
       ))
       guncel = dict(cur.fetchone())
       return guncel, onceki_seviye


def gunluk_xp_al(guild_id, user_id):
   """Daily cooldown kontrolünü ve XP kaydını aynı transaction içinde yapar."""
   if not _db_initialized:
       init_db()
   simdi = time.time()
   bekleme_suresi = 24 * 60 * 60

   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       son_daily = float(veri.get("son_daily", 0) or 0)
       fark = simdi - son_daily

       if fark < bekleme_suresi:
           return False, veri, int(bekleme_suresi - fark), 0, int(veri["seviye"])

       kazanilan_xp = random.randint(350, 750)
       onceki_seviye = int(veri["seviye"])
       veri["xp"] = int(veri["xp"]) + kazanilan_xp
       veri["son_daily"] = simdi

       while veri["xp"] >= veri["sonraki_seviye_xp"]:
           veri["xp"] -= veri["sonraki_seviye_xp"]
           veri["seviye"] += 1
           veri["sonraki_seviye_xp"] += SEVIYE_XP_ARTISI

       cur.execute("""
           UPDATE seviyeler
           SET xp=%s, seviye=%s, sonraki_seviye_xp=%s, mesaj_sayisi=%s, son_daily=%s
           WHERE guild_id=%s AND user_id=%s
           RETURNING *
       """, (
           int(veri["xp"]),
           int(veri["seviye"]),
           int(veri["sonraki_seviye_xp"]),
           int(veri["mesaj_sayisi"]),
           float(veri["son_daily"]),
           str(guild_id),
           str(user_id),
       ))
       guncel = dict(cur.fetchone())
       return True, guncel, 0, kazanilan_xp, onceki_seviye


def tum_seviye_verilerini_al(guild_id):
   """Yalnız ilgili Discord sunucusunun sıralamasını getirir."""
   try:
       if not _db_initialized:
           init_db()
       with db_cursor(dict_cursor=True) as (_, cur):
           cur.execute(
               "SELECT * FROM seviyeler WHERE guild_id=%s ORDER BY seviye DESC, xp DESC",
               (str(guild_id),),
           )
           rows = cur.fetchall()
           return {row["user_id"]: dict(row) for row in rows}
   except Exception as e:
       print(f"❌ tum_seviye_verilerini_al hatası: {type(e).__name__}: {e}")
       raise

def toplam_xp_hesapla(veri):
   seviye = veri["seviye"]
   return 300 * (seviye - 1) * seviye // 2 + veri["xp"]



# ================= SES ISTATISTIKLERI =================

def ses_oturumu_baslat(guild_id, user_id):
   """Kullanici ses kanalina girdiginde oturumu baslatir."""
   if not _db_initialized:
       init_db()
   simdi = time.time()
   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       if float(veri.get("ses_baslangic", 0) or 0) <= 0:
           cur.execute(
               "UPDATE seviyeler SET ses_baslangic=%s "
               "WHERE guild_id=%s AND user_id=%s",
               (simdi, str(guild_id), str(user_id)),
           )


def ses_oturumu_bitir(guild_id, user_id):
   """Kullanici ses kanalindan ciktiginda aktif sureyi toplam sureye ekler."""
   if not _db_initialized:
       init_db()
   simdi = time.time()
   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       baslangic = float(veri.get("ses_baslangic", 0) or 0)
       toplam = int(veri.get("ses_suresi", 0) or 0)

       if baslangic > 0:
           toplam += max(0, int(simdi - baslangic))

       cur.execute(
           "UPDATE seviyeler SET ses_suresi=%s, ses_baslangic=0 "
           "WHERE guild_id=%s AND user_id=%s",
           (toplam, str(guild_id), str(user_id)),
       )
       return toplam


def ses_istatistigi_al(guild_id, user_id):
   """Toplam ses suresini, aktif oturum dahil, saniye olarak dondurur."""
   if not _db_initialized:
       init_db()
   simdi = time.time()
   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       toplam = int(veri.get("ses_suresi", 0) or 0)
       baslangic = float(veri.get("ses_baslangic", 0) or 0)

       if baslangic > 0:
           toplam += max(0, int(simdi - baslangic))

       return toplam, baslangic > 0


def saniyeyi_formatla(saniye):
   saniye = max(0, int(saniye))
   gun, kalan = divmod(saniye, 86400)
   saat, kalan = divmod(kalan, 3600)
   dakika, saniye = divmod(kalan, 60)

   parcalar = []
   if gun:
       parcalar.append(f"{gun} gun")
   if saat:
       parcalar.append(f"{saat} saat")
   if dakika:
       parcalar.append(f"{dakika} dakika")
   if saniye or not parcalar:
       parcalar.append(f"{saniye} saniye")
   return " ".join(parcalar)


def tum_ses_istatistiklerini_al(guild_id):
   """Sunucudaki ses istatistiklerini getirir."""
   if not _db_initialized:
       init_db()
   simdi = time.time()
   with db_cursor(dict_cursor=True) as (_, cur):
       cur.execute(
           "SELECT user_id, ses_suresi, ses_baslangic "
           "FROM seviyeler WHERE guild_id=%s",
           (str(guild_id),),
       )
       sonuc = {}
       for row in cur.fetchall():
           toplam = int(row["ses_suresi"] or 0)
           baslangic = float(row["ses_baslangic"] or 0)
           if baslangic > 0:
               toplam += max(0, int(simdi - baslangic))
           sonuc[str(row["user_id"])] = toplam
       return sonuc


# ================= FUTBOL KARTI =================

KART_GENISLIK = 700
KART_YUKSEKLIK = 980
KART_TEMA_MAX_BYTE = 2 * 1024 * 1024  # DB'ye yazmadan once sikistir


def kart_tema_verisi_al(guild_id, user_id):
    """Kullanicinin kayitli kart tema baytlarini dondurur."""
    if not _db_initialized:
        init_db()
    with db_cursor(dict_cursor=True) as (_, cur):
        veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
        data = veri.get("kart_tema_data")
        if data is None:
            return None
        if isinstance(data, memoryview):
            return data.tobytes()
        return bytes(data) if data else None


def kart_tema_kaydet(guild_id, user_id, tema_bytes):
    """Tema fotografini BYTEA olarak kaydeder. None gelirse siler."""
    if not _db_initialized:
        init_db()
    with db_cursor(dict_cursor=True) as (_, cur):
        _kullanici_satiri_kilitle(cur, guild_id, user_id)
        if tema_bytes:
            # Boyutu kontrol et / sikistir
            tema_bytes = _kart_tema_sikistir(tema_bytes)
            payload = psycopg2.Binary(tema_bytes)
        else:
            payload = None
        cur.execute(
            "UPDATE seviyeler SET kart_tema_data=%s, kart_tema_url='' "
            "WHERE guild_id=%s AND user_id=%s",
            (payload, str(guild_id), str(user_id)),
        )


def _kart_tema_sikistir(raw_bytes):
    """Buyuk temalari PNG olarak makul boyuta indirger."""
    try:
        img = Image.open(io.BytesIO(raw_bytes)).convert("RGB")
        img = ImageOps.fit(img, (KART_GENISLIK, KART_YUKSEKLIK), method=Image.LANCZOS)
        buf = io.BytesIO()
        img.save(buf, format="JPEG", quality=85, optimize=True)
        data = buf.getvalue()
        if len(data) > KART_TEMA_MAX_BYTE:
            buf = io.BytesIO()
            img.save(buf, format="JPEG", quality=70, optimize=True)
            data = buf.getvalue()
        return data
    except Exception as e:
        print(f"Tema sikistirilamadi, orijinal kullanilacak: {type(e).__name__}: {e}")
        if len(raw_bytes) > KART_TEMA_MAX_BYTE:
            raise ValueError("Fotograf cok buyuk, 2 MB altina dusurulemedi.")
        return raw_bytes


def futbol_reyting_hesapla(veri, ses_suresi):
    """Seviye + mesaj + ses suresinden 40-99 arasi OVR reyting."""
    seviye = int(veri.get("seviye", 1) or 1)
    mesaj = int(veri.get("mesaj_sayisi", 0) or 0)
    ses_dakika = max(0, int(ses_suresi)) // 60
    reyting = 40
    reyting += min(20, seviye * 2)          # seviye katkisi
    reyting += min(20, mesaj // 50)         # mesaj katkisi
    reyting += min(19, ses_dakika // 120)   # ses katkisi (~2 saat = +1)
    return max(40, min(99, int(reyting)))


def _kart_font(size, bold=False):
    adaylar = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
        "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
        "/usr/share/fonts/truetype/liberation2/LiberationSans-Bold.ttf" if bold else "/usr/share/fonts/truetype/liberation2/LiberationSans-Regular.ttf",
        "C:/Windows/Fonts/arialbd.ttf" if bold else "C:/Windows/Fonts/arial.ttf",
    ]
    for yol in adaylar:
        try:
            if os.path.exists(yol):
                return ImageFont.truetype(yol, size)
        except Exception:
            continue
    return ImageFont.load_default()


def _kart_resim_indir(url):
    if not url:
        return None
    try:
        import ssl
        ctx = ssl.create_default_context()
        # Bazi hostlarda cert zinciri sorun cikarabiliyor
        try:
            ctx.check_hostname = True
        except Exception:
            pass
        req = urllib.request.Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0 (compatible; DiscordBot/2.0)",
                "Accept": "image/png,image/jpeg,image/webp,*/*",
            },
        )
        with urllib.request.urlopen(req, timeout=15, context=ctx) as response:
            data = response.read()
        return Image.open(io.BytesIO(data)).convert("RGBA")
    except Exception as e:
        print(f"Kart avatar indirilemedi: {type(e).__name__}: {e}")
        return None


def _kart_resim_bytes_ac(data):
    if not data:
        return None
    try:
        if isinstance(data, memoryview):
            data = data.tobytes()
        return Image.open(io.BytesIO(bytes(data))).convert("RGBA")
    except Exception as e:
        print(f"Kart tema acilamadi: {type(e).__name__}: {e}")
        return None


def _kart_arkaplan_hazirla(tema):
    """Tema yoksa koyu varsayilan arka plan; varsa fit + hafif karartma."""
    if tema is None:
        base = Image.new("RGBA", (KART_GENISLIK, KART_YUKSEKLIK), (18, 20, 28, 255))
        # ustte hafif gradient hissi
        overlay = Image.new("RGBA", (KART_GENISLIK, KART_YUKSEKLIK), (0, 0, 0, 0))
        od = ImageDraw.Draw(overlay)
        for i in range(120):
            alpha = int(90 * (1 - i / 120))
            od.rectangle((0, i * 2, KART_GENISLIK, i * 2 + 2), fill=(40, 50, 70, alpha))
        base = Image.alpha_composite(base, overlay)
        return base

    tema = tema.convert("RGB")
    try:
        resample = Image.Resampling.LANCZOS
    except AttributeError:
        resample = Image.LANCZOS
    tema = ImageOps.fit(tema, (KART_GENISLIK, KART_YUKSEKLIK), method=resample)
    try:
        tema = tema.filter(ImageFilter.GaussianBlur(0.6))
    except Exception:
        pass
    tema = tema.convert("RGBA")
    dark = Image.new("RGBA", tema.size, (8, 10, 16, 130))
    return Image.alpha_composite(tema, dark)


def _yuvarlak_avatar(base, avatar, xy, size):
    if avatar is None:
        # placeholder daire
        draw = ImageDraw.Draw(base)
        x, y = xy
        draw.ellipse((x, y, x + size, y + size), fill=(40, 44, 55, 255), outline=(255, 255, 255, 200), width=4)
        return
    try:
        resample = Image.Resampling.LANCZOS
    except AttributeError:
        resample = Image.LANCZOS
    avatar = ImageOps.fit(avatar.convert("RGBA"), (size, size), method=resample)
    maske = Image.new("L", (size, size), 0)
    ImageDraw.Draw(maske).ellipse((0, 0, size - 1, size - 1), fill=255)
    base.paste(avatar, xy, maske)
    draw = ImageDraw.Draw(base)
    x, y = xy
    draw.ellipse((x - 4, y - 4, x + size + 4, y + size + 4), outline=(255, 255, 255, 230), width=4)


def futbol_karti_olustur(display_name, avatar_url, veri, ses_suresi, tema_resmi=None):
    """Futbol oyuncu karti PNG uretir (BytesIO).
    discord.Member thread'e verilmez; isim ve avatar URL string olarak gelir.
    """
    base = _kart_arkaplan_hazirla(tema_resmi)
    draw = ImageDraw.Draw(base)

    # Dis cerceve
    try:
        draw.rounded_rectangle(
            (16, 16, KART_GENISLIK - 16, KART_YUKSEKLIK - 16),
            radius=40,
            outline=(255, 255, 255, 210),
            width=5,
            fill=(10, 12, 18, 70),
        )
        draw.rounded_rectangle(
            (32, 32, KART_GENISLIK - 32, KART_YUKSEKLIK - 32),
            radius=30,
            outline=(255, 196, 70, 180),
            width=2,
        )
    except Exception:
        draw.rectangle((16, 16, KART_GENISLIK - 16, KART_YUKSEKLIK - 16), outline=(255, 255, 255, 210), width=5)
        draw.rectangle((32, 32, KART_GENISLIK - 32, KART_YUKSEKLIK - 32), outline=(255, 196, 70, 180), width=2)

    reyting = futbol_reyting_hesapla(veri, ses_suresi)
    mesaj = int(veri.get("mesaj_sayisi", 0) or 0)
    seviye = int(veri.get("seviye", 1) or 1)
    xp = int(veri.get("xp", 0) or 0)
    sonraki = int(veri.get("sonraki_seviye_xp", 300) or 300)

    avatar = _kart_resim_indir(avatar_url) if avatar_url else None
    _yuvarlak_avatar(base, avatar, (62, 90), 190)

    # OVR
    draw.text((520, 70), str(reyting), font=_kart_font(96, True), fill=(255, 215, 92), anchor="mm")
    draw.text((520, 145), "OVR", font=_kart_font(26, True), fill=(255, 255, 255), anchor="mm")

    isim = (display_name or "Oyuncu")[:22]
    draw.text((62, 310), isim, font=_kart_font(38, True), fill=(255, 255, 255))
    draw.text((62, 355), "COMMUNITY PLAYER", font=_kart_font(18, True), fill=(255, 215, 92))

    ses_text = saniyeyi_formatla(ses_suresi)
    kutular = [
        ("LEVEL", str(seviye)),
        ("MESSAGES", f"{mesaj:,}"),
        ("VOICE", ses_text),
        ("XP", f"{xp:,} / {sonraki:,}"),
    ]
    y = 430
    for baslik, deger in kutular:
        try:
            draw.rounded_rectangle(
                (62, y, KART_GENISLIK - 62, y + 88),
                radius=18,
                fill=(0, 0, 0, 120),
                outline=(255, 255, 255, 70),
                width=2,
            )
        except Exception:
            draw.rectangle((62, y, KART_GENISLIK - 62, y + 88), fill=(0, 0, 0, 120), outline=(255, 255, 255, 70), width=2)
        draw.text((88, y + 44), baslik, font=_kart_font(20, True), fill=(200, 208, 220), anchor="lm")
        font_size = 26 if baslik == "VOICE" else 32
        draw.text((KART_GENISLIK - 88, y + 44), deger, font=_kart_font(font_size, True), fill=(255, 255, 255), anchor="rm")
        y += 100

    draw.line((62, 870, KART_GENISLIK - 62, 870), fill=(255, 215, 92, 160), width=2)
    draw.text((62, 900), "SWENAX FC", font=_kart_font(22, True), fill=(255, 215, 92))
    draw.text((KART_GENISLIK - 62, 900), "PLAYER CARD", font=_kart_font(20, True), fill=(220, 225, 235), anchor="ra")

    output = io.BytesIO()
    base.convert("RGB").save(output, format="PNG", optimize=True)
    output.seek(0)
    return output



# ================= EKONOMİ SİSTEMİ =================

WORK_JOBS = [
   {"id": "kurye", "name": "Kurye", "min": 180, "max": 420, "emoji": "📦"},
   {"id": "garson", "name": "Garson", "min": 150, "max": 350, "emoji": "🍽️"},
   {"id": "yazilimci", "name": "Yazılımcı", "min": 250, "max": 600, "emoji": "💻"},
   {"id": "temizlikci", "name": "Temizlikçi", "min": 120, "max": 280, "emoji": "🧹"},
   {"id": "streamer", "name": "Streamer", "min": 100, "max": 700, "emoji": "🎥"},
   {"id": "taksici", "name": "Taksici", "min": 200, "max": 450, "emoji": "🚕"},
   {"id": "asci", "name": "Aşçı", "min": 170, "max": 380, "emoji": "👨‍🍳"},
   {"id": "bekci", "name": "Bekçi", "min": 140, "max": 300, "emoji": "🛡️"},
]

def ekonomi_verisi_al(guild_id, user_id):
   if not _db_initialized:
       init_db()
   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       if "para" not in veri:
           veri["para"] = 0
       if "son_daily_para" not in veri:
           veri["son_daily_para"] = 0
       if "son_work" not in veri:
           veri["son_work"] = 0
       return veri


def para_ekle(guild_id, user_id, miktar):
   if not _db_initialized:
       init_db()
   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       yeni_para = max(0, int(veri.get("para", 0)) + int(miktar))
       cur.execute(
           "UPDATE seviyeler SET para=%s WHERE guild_id=%s AND user_id=%s RETURNING para",
           (yeni_para, str(guild_id), str(user_id))
       )
       return int(cur.fetchone()["para"])


def daily_para_al(guild_id, user_id):
   if not _db_initialized:
       init_db()
   simdi = time.time()
   bekleme = 24 * 60 * 60

   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       son = float(veri.get("son_daily_para", 0) or 0)
       fark = simdi - son

       if fark < bekleme:
           return False, int(bekleme - fark), 0, int(veri.get("para", 0))

       kazanilan = random.randint(400, 900)
       yeni_para = int(veri.get("para", 0)) + kazanilan

       cur.execute("""
           UPDATE seviyeler 
           SET para=%s, son_daily_para=%s 
           WHERE guild_id=%s AND user_id=%s
           RETURNING para
       """, (yeni_para, simdi, str(guild_id), str(user_id)))
       
       return True, 0, kazanilan, int(cur.fetchone()["para"])


def work_yap(guild_id, user_id, job_id):
   if not _db_initialized:
       init_db()
   simdi = time.time()
   bekleme = 8 * 60  # 8 dakika

   job = next((j for j in WORK_JOBS if j["id"] == job_id), None)
   if not job:
       return False, "Geçersiz meslek.", 0, 0

   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       son = float(veri.get("son_work", 0) or 0)
       fark = simdi - son

       if fark < bekleme:
           return False, int(bekleme - fark), 0, int(veri.get("para", 0))

       kazanilan = random.randint(job["min"], job["max"])
       yeni_para = int(veri.get("para", 0)) + kazanilan

       cur.execute("""
           UPDATE seviyeler 
           SET para=%s, son_work=%s 
           WHERE guild_id=%s AND user_id=%s
           RETURNING para
       """, (yeni_para, simdi, str(guild_id), str(user_id)))

       return True, job, kazanilan, int(cur.fetchone()["para"])


# ================= MARKET + ENVANTER =================

MARKET_ITEMS = {
   "xp_boost": {
       "name": "XP Boost (1 Saat)",
       "price": 2500,
       "emoji": "⚡",
       "description": "1 saat boyunca %50 daha fazla XP kazanırsın.",
       "type": "boost"
   },
   "para_boost": {
       "name": "Para Boost (1 Saat)",
       "price": 3000,
       "emoji": "💰",
       "description": "1 saat boyunca work'ten %50 daha fazla para kazanırsın.",
       "type": "boost"
   },
   "sansli_kutu": {
       "name": "Şanslı Kutu",
       "price": 1500,
       "emoji": "🎁",
       "description": "Açınca rastgele para veya item çıkar.",
       "type": "consumable"
   },
   "koruma": {
       "name": "Soygun Koruması",
       "price": 2000,
       "emoji": "🛡️",
       "description": "1 soyguna karşı koruma sağlar.",
       "type": "consumable"
   },
   "vip_rol": {
       "name": "VIP Rolü (30 Gün)",
       "price": 15000,
       "emoji": "👑",
       "description": "30 gün boyunca özel VIP rolü alırsın.",
       "type": "role"
   }
}


def envanter_al(guild_id, user_id):
   if not _db_initialized:
       init_db()
   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       envanter = veri.get("envanter") or {}
       if isinstance(envanter, str):
           envanter = json.loads(envanter)
       return envanter


def item_ekle(guild_id, user_id, item_id, miktar=1):
   if not _db_initialized:
       init_db()
   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       envanter = veri.get("envanter") or {}
       if isinstance(envanter, str):
           envanter = json.loads(envanter)

       envanter[item_id] = envanter.get(item_id, 0) + miktar

       cur.execute(
           "UPDATE seviyeler SET envanter=%s WHERE guild_id=%s AND user_id=%s",
           (json.dumps(envanter), str(guild_id), str(user_id))
       )
       return envanter


def item_sil(guild_id, user_id, item_id, miktar=1):
   if not _db_initialized:
       init_db()
   with db_cursor(dict_cursor=True) as (_, cur):
       veri = _kullanici_satiri_kilitle(cur, guild_id, user_id)
       envanter = veri.get("envanter") or {}
       if isinstance(envanter, str):
           envanter = json.loads(envanter)

       mevcut = envanter.get(item_id, 0)
       if mevcut < miktar:
           return False, envanter

       envanter[item_id] = mevcut - miktar
       if envanter[item_id] <= 0:
           del envanter[item_id]

       cur.execute(
           "UPDATE seviyeler SET envanter=%s WHERE guild_id=%s AND user_id=%s",
           (json.dumps(envanter), str(guild_id), str(user_id))
       )
       return True, envanter


async def seviye_mesaj_kanali_al(varsayilan_kanal):
   if SEVIYE_KANAL_ID:
       try:
           kanal_id = int(SEVIYE_KANAL_ID)
       except ValueError:
           print(f"SEVIYE_KANAL_ID geçerli bir sayı değil: {SEVIYE_KANAL_ID}")
           return varsayilan_kanal

       kanal = client.get_channel(kanal_id)
       if kanal is not None:
           return kanal

       try:
           kanal = await client.fetch_channel(kanal_id)
           return kanal
       except discord.NotFound:
           print(f"SEVIYE_KANAL_ID ({SEVIYE_KANAL_ID}) ile eşleşen bir kanal yok.")
       except discord.Forbidden:
           print(f"SEVIYE_KANAL_ID ({SEVIYE_KANAL_ID}) kanalını görme izni yok!")
       except Exception as e:
           print(f"SEVIYE_KANAL_ID kanal çekilemedi: {e}")

   return varsayilan_kanal


async def seviye_rolu_ver(member, yeni_seviye):
   if yeni_seviye % 5 != 0:
       return None

   guild = member.guild
   rol_adi = f"Level {yeni_seviye}"
   rol = discord.utils.get(guild.roles, name=rol_adi)

   if rol is None:
       try:
           rol = await guild.create_role(name=rol_adi, reason="Seviye ödülü rolü")
       except discord.Forbidden:
           print("Rol oluşturma izni yok! Bot'a 'Rolleri Yönet' izni ver.")
           return None
       except Exception as e:
           print(f"Rol oluşturma hatası: {e}")
           return None

   try:
       await member.add_roles(rol, reason="Seviye atladı")
   except discord.Forbidden:
       print("Rol verme izni yok! Bot rolünü rol hiyerarşisinde yukarı taşı.")
       return None
   except Exception as e:
       print(f"Rol verme hatası: {e}")
       return None

   onceki_seviye = yeni_seviye - 5
   if onceki_seviye > 0:
       onceki_rol = discord.utils.get(guild.roles, name=f"Level {onceki_seviye}")
       if onceki_rol and onceki_rol in member.roles:
           try:
               await member.remove_roles(onceki_rol, reason="Yeni seviye rolüyle değiştirildi")
           except Exception as e:
               print(f"Eski rol kaldırma hatası: {e}")

   return rol


def seviye_atlama_embed(member, yeni_seviye, kazanilan_rol=None):
   sonraki_rol_seviye = ((yeni_seviye // 5) + 1) * 5

   if kazanilan_rol:
       rol_satiri = f"You just advanced to **level {yeni_seviye}** and earned {kazanilan_rol.mention} role!"
   else:
       rol_satiri = f"You just advanced to **level {yeni_seviye}**!"

   embed = discord.Embed(
       title=f"{member.display_name} level up!",
       description=(
           f"{rol_satiri}\n"
           f"You'll earn a role when you reach **level {sonraki_rol_seviye}**."
       ),
       color=0x57F287
   )
   embed.set_thumbnail(url=member.display_avatar.url)
   embed.set_footer(text="Seviye Sistemi", icon_url=member.display_avatar.url)
   return embed

TRIVIA_SORULARI = [
   # ==================== ANİME (280 soru) ====================
   # Buraya senin orijinal TRIVIA_SORULARI listeni koy
]


@client.event
async def on_ready():
   print(f"✅ Logged in as {client.user} (ID: {client.user.id})")
   try:
       await asyncio.to_thread(init_db)
       def _db_startup_health():
           with db_cursor(dict_cursor=True) as (_, cur):
               cur.execute("SELECT COUNT(*) AS n FROM seviyeler")
               return int(cur.fetchone()['n'])
       level_rows = await asyncio.to_thread(_db_startup_health)
       print(
           f"✅ Seviye listener aktif - guild_messages={intents.guild_messages} "
           f"- message_content={intents.message_content} - dbRows={level_rows}"
       )
   except Exception as e:
       print(f"❌ Database başlatılamadı: {type(e).__name__}: {e}")
       print("⚠️ Seviye sistemi DB düzelene kadar kayıt yapamaz; diğer bot özellikleri çalışmaya devam eder.")
   # Bot yeniden basladiginda o anda seste olan uyeler icin yeni oturum ac.
   try:
       for guild in client.guilds:
           for kanal in guild.voice_channels:
               for member in kanal.members:
                   if not member.bot:
                       await asyncio.to_thread(
                           ses_oturumu_baslat, guild.id, member.id
                       )
   except Exception as e:
       print(f"Ses oturumlari baslatilamadi: {type(e).__name__}: {e}")

   print("Bot hazır!")
   try:
       synced = await tree.sync()
       print(f"Komutlar sync edildi: {len(synced)} adet")
   except Exception as e:
       print(f"Sync hatası (önemsiz olabilir): {e}")


@client.event
async def on_message(message):
   if message.author.bot or message.guild is None:
       return

   level_runtime_stats['events'] += 1
   level_runtime_stats['last_user'] = str(message.author.id)
   level_runtime_stats['last_guild'] = str(message.guild.id)

   icerik = message.content.strip()
   guild_id = message.guild.id
   user_id = message.author.id
   if LEVEL_DEBUG:
       print(
           f"📩 XP event alındı - guild={guild_id} - user={user_id} "
           f"- contentLen={len(message.content or '')}"
       )

   if icerik.lower() == "!köledailyxp":
       try:
           uygun, veri, kalan, kazanilan_xp, onceki_seviye = await asyncio.to_thread(
               gunluk_xp_al, guild_id, user_id
           )

           if not uygun:
               saat = kalan // 3600
               dakika = (kalan % 3600) // 60
               await message.channel.send(
                   f"⏳ {message.author.mention}, günlük ödülünü zaten aldın! "
                   f"Tekrar almak için **{saat} saat {dakika} dakika** beklemen gerekiyor."
               )
               return

           await message.channel.send(
               f"🎁 {message.author.mention}, günlük ödülünü aldın: **+{kazanilan_xp} XP**!"
           )

           if int(veri["seviye"]) > onceki_seviye:
               kazanilan_rol = await seviye_rolu_ver(message.author, int(veri["seviye"]))
               embed = seviye_atlama_embed(message.author, int(veri["seviye"]), kazanilan_rol)
               hedef_kanal = await seviye_mesaj_kanali_al(message.channel)
               await hedef_kanal.send(embed=embed)
       except Exception as e:
           print(f"❌ !köledailyxp DB/seviye hatası: {type(e).__name__}: {e}")
           await message.channel.send(
               "❌ Seviye veritabanına şu anda ulaşılamıyor. XP kaybı olmaması için ödül uygulanmadı."
           )
       return

   if icerik.startswith("!"):
       return

   try:
       veri, onceki_seviye = await asyncio.to_thread(
           seviye_xp_ekle, guild_id, user_id, 5, 1
       )
       level_runtime_stats['saved'] += 1
       if LEVEL_DEBUG:
           print(
               f"✅ XP kaydedildi - guild={guild_id} - user={user_id} "
               f"- xp={veri['xp']} - level={veri['seviye']} - messages={veri['mesaj_sayisi']}"
           )

       if int(veri["seviye"]) > onceki_seviye:
           kazanilan_rol = await seviye_rolu_ver(message.author, int(veri["seviye"]))
           embed = seviye_atlama_embed(message.author, int(veri["seviye"]), kazanilan_rol)
           hedef_kanal = await seviye_mesaj_kanali_al(message.channel)
           await hedef_kanal.send(embed=embed)
   except Exception as e:
       level_runtime_stats['errors'] += 1
       print(f"❌ Seviye sistemi DB hatası: {type(e).__name__}: {e}")



@client.event
async def on_voice_state_update(member, before, after):
   """Ses kanali giris/cikislarini takip eder."""
   if member.bot or member.guild is None:
       return

   try:
       # Kanal degismediyse (mute/deaf vb.) sureyi degistirme.
       if before.channel is None and after.channel is not None:
           await asyncio.to_thread(
               ses_oturumu_baslat, member.guild.id, member.id
           )
       elif before.channel is not None and after.channel is None:
           await asyncio.to_thread(
               ses_oturumu_bitir, member.guild.id, member.id
           )
       elif before.channel is not None and after.channel is not None:
           # Bir ses kanalindan digerine geciste oturum devam eder.
           pass
   except Exception as e:
       print(f"Ses istatistigi hatasi: {type(e).__name__}: {e}")


@tree.command(name="dbdurum", description="Seviye veritabanı ve mesaj dinleyicisinin durumunu gösterir.")
async def dbdurum(interaction: discord.Interaction):
   await interaction.response.defer(ephemeral=True)
   try:
       if interaction.guild_id is None:
           await interaction.followup.send("Bu komut yalnızca sunucuda kullanılabilir.", ephemeral=True)
           return

       def _health():
           if not _db_initialized:
               init_db()
           with db_cursor(dict_cursor=True) as (_, cur):
               cur.execute("SELECT COUNT(*) AS n FROM seviyeler WHERE guild_id=%s", (str(interaction.guild_id),))
               return int(cur.fetchone()['n'])

       row_count = await asyncio.to_thread(_health)
       await interaction.followup.send(
           "✅ **Seviye sistemi durumu**\n"
           f"- PostgreSQL: **bağlı**\n"
           f"- Bu sunucudaki kayıt: **{row_count}**\n"
           f"- Mesaj event'i: **{level_runtime_stats['events']}**\n"
           f"- Başarılı XP kaydı: **{level_runtime_stats['saved']}**\n"
           f"- XP kayıt hatası: **{level_runtime_stats['errors']}**\n"
           f"- Mesaj intent: **{intents.guild_messages}**\n"
           f"- Message Content: **{intents.message_content}**",
           ephemeral=True,
       )
   except Exception as e:
       await interaction.followup.send(
           f"❌ PostgreSQL testi başarısız: `{type(e).__name__}: {e}`",
           ephemeral=True,
       )


@tree.error
async def on_app_command_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
   print(f"Komut hatası: {error}")
   try:
       if interaction.response.is_done():
           await interaction.followup.send("Bir hata oluştu, lütfen tekrar dene.", ephemeral=True)
       else:
           await interaction.response.send_message("Bir hata oluştu, lütfen tekrar dene.", ephemeral=True)
   except:
       pass


# ================= GELISTIRILMIS YAPAY ZEKA SORU SISTEMI =================
# Discord slash komutundaki metin alanlari platform tarafindan sinirlidir.
# Uzun metinler icin .txt/.md/.py/.json dosyasi eklenebilir.
ASK_MODEL = os.environ.get("GROQ_MODEL", "openai/gpt-oss-20b")
ASK_MAX_TEXT = 100_000
ASK_HISTORY_TURNS = 8
_ask_history = {}
_ask_locks = {}
_ask_system_prompt = (
    "Sen bu Discord sunucusunun yardimci yapay zeka asistanisin. "
    "Turkce veya kullanicinin kullandigi dilde cevap ver. "
    "Net, dogru, saygili ve guvenli ol. Bilmedigin bilgiyi uydurma; "
    "belirsizligi acikca belirt. Kod sorularinda calisir ornek ve gerekli "
    "aciklamayi ver. Discord mesaj sinirina uygun bolunebilecek cevaplar yaz."
)

def _ask_parcalara_bol(metin, limit=1900):
    """Metni kelime/satir sinirlarini mumkun oldugunca koruyarak boler."""
    metin = str(metin or "").strip()
    if not metin:
        return ["Model bos cevap dondurdu."]
    parcalar = []
    while len(metin) > limit:
        kesim = metin.rfind("\n", 0, limit)
        if kesim < limit // 2:
            kesim = metin.rfind(" ", 0, limit)
        if kesim < limit // 2:
            kesim = limit
        parcalar.append(metin[:kesim].rstrip())
        metin = metin[kesim:].lstrip()
    if metin:
        parcalar.append(metin)
    return parcalar

async def _ask_groq_istegi(messages, max_tokens=4096):
    if not groq_client:
        raise RuntimeError("GROQ_API_KEY ayarlanmamis. Render/GitHub ortam degiskenlerine ekle.")
    def _istek():
        return groq_client.chat.completions.create(
            model=ASK_MODEL,
            messages=messages,
            temperature=0.65,
            max_tokens=max_tokens,
        )
    return await asyncio.to_thread(_istek)


async def _ask_groq_uzun_cevap(messages, max_devam=7):
    """Model cevabi token limitinde kesilirse yeni isteklerle kaldigi yerden devam eder."""
    tum_cevaplar = []
    istek_mesajlari = list(messages)
    for tur in range(max_devam + 1):
        sonuc = await _ask_groq_istegi(istek_mesajlari, max_tokens=4096)
        secim = sonuc.choices[0]
        parca = (secim.message.content or "").strip()
        if parca:
            tum_cevaplar.append(parca)
        bitis = getattr(secim, "finish_reason", None)
        # Normal bitis: stop. "length" ise model token sinirinda durmustur.
        if bitis != "length" or tur >= max_devam:
            break
        istek_mesajlari = istek_mesajlari + [
            {"role": "assistant", "content": parca},
            {"role": "user", "content": (
                "Onceki cevabin token sinirina ulasti ve yarim kaldi. "
                "Ayni cevaba kaldigin yerden devam et. Onceki kisimlari tekrar etme, "
                "ozeti kisaltma veya 'devam etmemi ister misin' diye sorma. "
                "Basliklari, madde isaretlerini ve kod bloklarini mumkun oldugunca koru."
            )}
        ]
    return "\n\n".join(tum_cevaplar).strip() or "Model bos cevap dondurdu."


async def _ask_embed_gonder(interaction, metin, baslik="Yapay zeka cevabi"):
    """Uzun cevabi mavi kenarli Discord embed'leri halinde parcalayarak gonderir."""
    parcalar = _ask_parcalara_bol(metin, 3900)
    for index, parca in enumerate(parcalar):
        embed = discord.Embed(
            title=f"{baslik} ({index + 1}/{len(parcalar)})" if len(parcalar) > 1 else baslik,
            description=parca,
            color=discord.Color.blurple()
        )
        await interaction.followup.send(
            embed=embed,
            allowed_mentions=discord.AllowedMentions.none()
        )

@tree.command(name="ask", description="Yapay zekaya soru sor. Uzun metin icin dosya ekle.")
@app_commands.describe(
    soru="Kisa sorun (en fazla 4000 karakter); uzun metin icin dosya ekle",
    dosya="Istege bagli .txt, .md, .py veya .json dosyasi"
)
async def ask(interaction: discord.Interaction, soru: str = None,
              dosya: discord.Attachment = None):
    await interaction.response.defer(thinking=True)
    try:
        icerik = (soru or "").strip()
        if len(icerik) > 4000:
            await interaction.followup.send(
                "Slash komutundaki soru alani en fazla 4000 karakter. Daha uzun soruyu .txt/.md/.py/.json dosyasi olarak ekle.",
                ephemeral=True
            )
            return
        if dosya:
            uzanti = os.path.splitext(dosya.filename.lower())[1]
            if uzanti not in {".txt", ".md", ".py", ".json", ".csv", ".log"}:
                await interaction.followup.send(
                    "Desteklenen dosyalar: .txt, .md, .py, .json, .csv ve .log.",
                    ephemeral=True
                )
                return
            if dosya.size > ASK_MAX_TEXT:
                await interaction.followup.send("Dosya en fazla 100 KB olabilir.", ephemeral=True)
                return
            ham = await dosya.read()
            try:
                dosya_metni = ham.decode("utf-8-sig")
            except UnicodeDecodeError:
                dosya_metni = ham.decode("utf-8", errors="replace")
            icerik = (icerik + "\n\nEkli dosya (" + dosya.filename + "):\n" + dosya_metni).strip()

        if not icerik:
            await interaction.followup.send(
                "Bir soru yaz veya incelenecek bir metin dosyasi ekle.",
                ephemeral=True
            )
            return
        if len(icerik) > ASK_MAX_TEXT:
            await interaction.followup.send(
                "Soru ve dosyanin toplam metni 100.000 karakteri gecemez.",
                ephemeral=True
            )
            return

        anahtar = (interaction.guild_id or 0, interaction.user.id)
        kilit = _ask_locks.setdefault(anahtar, asyncio.Lock())
        async with kilit:
            onceki = _ask_history.get(anahtar, [])
            mesajlar = [{"role": "system", "content": _ask_system_prompt}]
            mesajlar.extend(onceki[-(ASK_HISTORY_TURNS * 2):])
            mesajlar.append({"role": "user", "content": icerik})
            cevap = await _ask_groq_uzun_cevap(mesajlar)
            if not cevap.strip():
                cevap = "Bu istege bos cevap geldi. Soruyu farkli sekilde yazmayi dene."

            # Yalniz basarili konusmalar hafizada tutulur; RAM'de gecicidir.
            yeni_gecmis = onceki[-(ASK_HISTORY_TURNS * 2):] + [
                {"role": "user", "content": icerik},
                {"role": "assistant", "content": cevap[:16000]},
            ]
            _ask_history[anahtar] = yeni_gecmis

        bolumler = _ask_parcalara_bol(cevap)
        for index, parca in enumerate(bolumler):
            baslik = f"**Yapay zeka cevabi ({index + 1}/{len(bolumler)})**\n" if len(bolumler) > 1 else ""
            await interaction.followup.send(
                baslik + parca,
                allowed_mentions=discord.AllowedMentions.none()
            )
    except Exception as e:
        print(f"/ask hatasi: {type(e).__name__}: {e}")
        await interaction.followup.send(
            "Yapay zeka istegi tamamlanamadi. API anahtarini, model adini ve Groq limitlerini kontrol et. "
            f"Hata turu: `{type(e).__name__}`",
            ephemeral=True
        )

@tree.command(name="asktemizle", description="Yapay zeka ile olan soru-cevap gecmisini temizler.")
async def asktemizle(interaction: discord.Interaction):
    anahtar = (interaction.guild_id or 0, interaction.user.id)
    _ask_history.pop(anahtar, None)
    await interaction.response.send_message(
        "Bu sunucudaki soru-cevap gecmisin temizlendi.",
        ephemeral=True
    )

@tree.command(name="seviye", description="Seviyeni, XP'ni ve mesaj sayını gösterir.")
@app_commands.describe(kullanici="Seviyesini görmek istediğin kişi (boş bırakırsan kendini gösterir)")
async def seviye(interaction: discord.Interaction, kullanici: discord.Member = None):
   await interaction.response.defer()
   try:
       if interaction.guild_id is None:
           await interaction.followup.send("Bu komut yalnızca bir sunucuda kullanılabilir.")
           return
       hedef = kullanici or interaction.user
       veri = await asyncio.to_thread(kullanici_verisi_al, interaction.guild_id, hedef.id)
       metin = (
           f"📊 **{hedef.display_name}** için istatistikler\n\n"
           f"⭐ Seviye: **{veri['seviye']}**\n"
           f"✨ XP: **{veri['xp']} / {veri['sonraki_seviye_xp']}**\n"
           f"💬 Mesaj sayısı: **{veri['mesaj_sayisi']}**"
       )
       await interaction.followup.send(metin)
   except Exception as e:
       print(f"/seviye hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")



@tree.command(name="kart", description="Futbol istatistik kartını gösterir.")
@app_commands.describe(kullanici="Kartını görmek istediğin kişi")
async def kart(interaction: discord.Interaction, kullanici: discord.Member = None):
    await interaction.response.defer()
    try:
        if interaction.guild_id is None:
            await interaction.followup.send("Bu komut yalnızca bir sunucuda kullanılabilir.")
            return

        hedef = kullanici or interaction.user
        display_name = hedef.display_name or hedef.name or "Oyuncu"

        # Avatar URL'ini event loop tarafında al (thread-safe degil Member)
        avatar_url = None
        try:
            avatar_url = str(hedef.display_avatar.replace(size=256, static_format="png"))
        except Exception:
            try:
                avatar_url = str(hedef.display_avatar.url)
            except Exception as e:
                print(f"Avatar URL alinamadi: {e}")

        veri = await asyncio.to_thread(kullanici_verisi_al, interaction.guild_id, hedef.id)
        ses_suresi, _ = await asyncio.to_thread(ses_istatistigi_al, interaction.guild_id, hedef.id)
        tema_data = await asyncio.to_thread(kart_tema_verisi_al, interaction.guild_id, hedef.id)
        tema = await asyncio.to_thread(_kart_resim_bytes_ac, tema_data) if tema_data else None

        # Saf verilerle render (Member thread'e gitmez)
        kart_resmi = await asyncio.to_thread(
            futbol_karti_olustur, display_name, avatar_url, veri, ses_suresi, tema
        )

        await interaction.followup.send(
            content=f"⚽ **{display_name}** futbol kartı",
            file=discord.File(kart_resmi, filename="futbol-karti.png"),
        )
    except Exception as e:
        print(f"/kart hatası: {type(e).__name__}: {e}")
        import traceback
        traceback.print_exc()
        await interaction.followup.send(
            f"Futbol kartı oluşturulurken hata: `{type(e).__name__}: {e}`"
        )


@tree.command(name="karttema", description="Futbol kartı arka plan fotoğrafını ayarlar.")
@app_commands.describe(foto="Kartın arka planında kullanılacak fotoğraf")
async def karttema(interaction: discord.Interaction, foto: discord.Attachment):
    await interaction.response.defer(ephemeral=True)
    try:
        if interaction.guild_id is None:
            await interaction.followup.send("Bu komut yalnızca bir sunucuda kullanılabilir.", ephemeral=True)
            return

        izinli = {"image/png", "image/jpeg", "image/jpg", "image/webp", "image/gif"}
        ctype = (foto.content_type or "").lower()
        if ctype not in izinli and not (foto.filename or "").lower().endswith((".png", ".jpg", ".jpeg", ".webp", ".gif")):
            await interaction.followup.send("Lütfen PNG, JPG, WEBP veya GIF bir fotoğraf yükle.", ephemeral=True)
            return

        if foto.size and foto.size > 8 * 1024 * 1024:
            await interaction.followup.send("Fotoğraf 8 MB'dan küçük olmalı.", ephemeral=True)
            return

        tema_bytes = await foto.read()
        if not tema_bytes:
            await interaction.followup.send("Fotoğraf okunamadı. Lütfen tekrar yükle.", ephemeral=True)
            return

        await asyncio.to_thread(kart_tema_kaydet, interaction.guild_id, interaction.user.id, tema_bytes)
        await interaction.followup.send(
            "✅ Kart teman kalıcı olarak kaydedildi. Artık **/kart** yazdığında bu fotoğraf arka plan olacak.",
            ephemeral=True,
        )
    except ValueError as e:
        await interaction.followup.send(f"❌ {e}", ephemeral=True)
    except Exception as e:
        print(f"/karttema hatası: {type(e).__name__}: {e}")
        await interaction.followup.send("Kart teması kaydedilirken bir hata oluştu.", ephemeral=True)


@tree.command(name="karttemasil", description="Kayıtlı futbol kartı temasını kaldırır.")
async def karttemasil(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    try:
        if interaction.guild_id is None:
            await interaction.followup.send("Bu komut yalnızca bir sunucuda kullanılabilir.", ephemeral=True)
            return
        await asyncio.to_thread(kart_tema_kaydet, interaction.guild_id, interaction.user.id, None)
        await interaction.followup.send("✅ Kart teması kaldırıldı. Varsayılan tema kullanılacak.", ephemeral=True)
    except Exception as e:
        print(f"/karttemasil hatası: {type(e).__name__}: {e}")
        await interaction.followup.send("Kart teması kaldırılırken bir hata oluştu.", ephemeral=True)


@tree.command(name="ses", description="Ses kanalinda ne kadar kaldigini gosterir.")
@app_commands.describe(kullanici="Ses suresini gormek istedigin kisi")
async def ses(interaction: discord.Interaction, kullanici: discord.Member = None):
   await interaction.response.defer()
   try:
       if interaction.guild_id is None:
           await interaction.followup.send(
               "Bu komut yalnizca bir sunucuda kullanilabilir."
           )
           return

       hedef = kullanici or interaction.user
       toplam_sure, aktif = await asyncio.to_thread(
           ses_istatistigi_al, interaction.guild_id, hedef.id
       )

       durum = "🟢 Su anda ses kanalinda." if aktif else "⚪ Su anda seste degil."
       metin = (
           f"🔊 **{hedef.display_name} ses istatistikleri**\n\n"
           f"⏱️ Toplam ses suresi: **{saniyeyi_formatla(toplam_sure)}**\n"
           f"{durum}"
       )
       await interaction.followup.send(metin)
   except Exception as e:
       print(f"/ses hatasi: {e}")
       await interaction.followup.send("Ses istatistigi alinirken bir hata olustu.")


@tree.command(name="sesiralama", description="Sunucudaki ses suresi siralamasini gosterir.")
async def sesiralama(interaction: discord.Interaction):
   await interaction.response.defer()
   try:
       if interaction.guild_id is None:
           await interaction.followup.send(
               "Bu komut yalnizca bir sunucuda kullanilabilir."
           )
           return

       ses_verileri = await asyncio.to_thread(
           tum_ses_istatistiklerini_al, interaction.guild_id
       )
       siralanmis = sorted(
           ses_verileri.items(),
           key=lambda item: item[1],
           reverse=True,
       )[:10]

       if not siralanmis:
           await interaction.followup.send("Henuz ses istatistigi bulunmuyor.")
           return

       madalyalar = ["🥇", "🥈", "🥉"]
       satirlar = []
       for i, (uid, toplam_sure) in enumerate(siralanmis):
           sira_simge = madalyalar[i] if i < 3 else f"**{i + 1}.**"
           satirlar.append(
               f"{sira_simge} <@{uid}> - **{saniyeyi_formatla(toplam_sure)}**"
           )

       metin = "🔊 **SES SIRALAMASI** 🔊\n\n" + "\n".join(satirlar)
       await interaction.followup.send(metin)
   except Exception as e:
       print(f"/sesiralama hatasi: {e}")
       await interaction.followup.send("Ses siralamasi alinirken bir hata olustu.")


@tree.command(name="sıralama", description="Seviye sıralama tablosunu gösterir (ilk 10 kişi).")
async def siralama(interaction: discord.Interaction):
   await interaction.response.defer()
   try:
       if interaction.guild_id is None:
           await interaction.followup.send("Bu komut yalnızca bir sunucuda kullanılabilir.")
           return
       seviye_verileri = await asyncio.to_thread(tum_seviye_verilerini_al, interaction.guild_id)
       if not seviye_verileri:
           await interaction.followup.send("Henüz kimse XP kazanmamış.")
           return 

       siralanmis = sorted(
           seviye_verileri.items(),
           key=lambda item: toplam_xp_hesapla(item[1]),
           reverse=True,
       )[:10]

       madalyalar = ["🥇", "🥈", "🥉"]
       satirlar = []
       for i, (uid, veri) in enumerate(siralanmis):
           sira_simge = madalyalar[i] if i < 3 else f"**{i + 1}.**"
           satirlar.append(
               f"{sira_simge} <@{uid}> - Seviye **{veri['seviye']}** "
               f"({veri['xp']}/{veri['sonraki_seviye_xp']} XP, {veri['mesaj_sayisi']} mesaj)"
           )

       metin = "🏆 **SIRALAMA TABLOSU** 🏆\n\n" + "\n".join(satirlar)
       await interaction.followup.send(metin)
   except Exception as e:
       print(f"/sıralama hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="tkm", description="Bot ile Taş, Kağıt, Makas oynarsın.")
@app_commands.choices(secim=[
   app_commands.Choice(name="Taş", value="taş"),
   app_commands.Choice(name="Kağıt", value="kağıt"),
   app_commands.Choice(name="Makas", value="makas")
])
async def tkm(interaction: discord.Interaction, secim: app_commands.Choice[str]):
   await interaction.response.defer()
   try:
       bot_secimi = random.choice(["taş", "kağıt", "makas"])
       kullanici_secimi = secim.value

       if kullanici_secimi == bot_secimi:
           sonuc = "🤝 **Berabere.**"
       elif ((kullanici_secimi == "taş" and bot_secimi == "makas") or
             (kullanici_secimi == "kağıt" and bot_secimi == "taş") or
             (kullanici_secimi == "makas" and bot_secimi == "kağıt")):
           sonuc = "🎉 **Tebrikler, kazandınız!**"
       else:
           sonuc = "😢 **Kaybettiniz.**"

       await interaction.followup.send(f"Seçiminiz: **{kullanici_secimi}**\nBotun seçimi: **{bot_secimi}**\n\n{sonuc}")
   except Exception as e:
       print(f"/tkm hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="tahmin", description="1-100 arası tutulan sayıyı tahmin etme oyunu.")
@app_commands.describe(sayi="1-100 arası bir sayı girin")
async def tahmin(interaction: discord.Interaction, sayi: int):
   await interaction.response.defer()
   try:
       user_id = interaction.user.id
       if user_id not in aktif_oyunlar:
           aktif_oyunlar[user_id] = random.randint(1, 100)

       gizli = aktif_oyunlar[user_id]
       if sayi == gizli:
           del aktif_oyunlar[user_id]
           await interaction.followup.send(f"🎉 **Tebrikler!** Doğru sayı **{gizli}** idi.")
       elif sayi < gizli:
           await interaction.followup.send("⬆️ Daha **büyük** bir sayı deneyin.")
       else:
           await interaction.followup.send("⬇️ Daha **küçük** bir sayı deneyin.")
   except Exception as e:
       print(f"/tahmin hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="slot", description="Slot makinesini çevirip şansınızı denersiniz.")
async def slot(interaction: discord.Interaction):
   await interaction.response.defer()
   try:
       semboller = ["🍒", "🍋", "🍊", "🍇", "💎", "7️⃣"]
       c1 = random.choice(semboller)
       c2 = random.choice(semboller)
       c3 = random.choice(semboller)

       sonuc_metni = f"🎰 **[ {c1} | {c2} | {c3} ]** 🎰\n\n"
       if c1 == c2 == c3:
           sonuc_metni += "🎉 **Büyük ikramiye! Üçlü eşleşti, kazandınız!**"
       elif c1 == c2 or c2 == c3 or c1 == c3:
           sonuc_metni += "👍 **İkili eşleşti! Fena değil.**"
       else:
           sonuc_metni += "😢 **Kaybettiniz, şansınızı tekrar deneyin.**"

       await interaction.followup.send(sonuc_metni)
   except Exception as e:
       print(f"/slot hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


class BilgiYarismasiView(discord.ui.View):
   def __init__(self, dogru_cevap, secenekler):
       super().__init__(timeout=30)
       self.dogru_cevap = dogru_cevap
       self.secenekler_listesi = secenekler

   @discord.ui.button(label="A", style=discord.ButtonStyle.blurple)
   async def secenek_a(self, interaction: discord.Interaction, button: discord.ui.Button):
       await self.kontrol(interaction, button.label)

   @discord.ui.button(label="B", style=discord.ButtonStyle.blurple)
   async def secenek_b(self, interaction: discord.Interaction, button: discord.ui.Button):
       await self.kontrol(interaction, button.label)

   @discord.ui.button(label="C", style=discord.ButtonStyle.blurple)
   async def secenek_c(self, interaction: discord.Interaction, button: discord.ui.Button):
       await self.kontrol(interaction, button.label)

   @discord.ui.button(label="D", style=discord.ButtonStyle.blurple)
   async def secenek_d(self, interaction: discord.Interaction, button: discord.ui.Button):
       await self.kontrol(interaction, button.label)

   async def kontrol(self, interaction: discord.Interaction, secilen_harf):
       try:
           harf_index = {"A": 0, "B": 1, "C": 2, "D": 3}
           secilen_metin = self.secenekler_listesi[harf_index[secilen_harf]]

           if secilen_metin == self.dogru_cevap:
               await interaction.response.send_message(
                   f"✅ **Tebrikler {interaction.user.name}, doğru cevap!** (`{self.dogru_cevap}`)",
                   ephemeral=False
               )
           else:
               await interaction.response.send_message(
                   f"❌ **Yanlış cevap!** Doğru cevap: **{self.dogru_cevap}** olmalıydı.",
                   ephemeral=True
               )

           for child in self.children:
               child.disabled = True
           await interaction.message.edit(view=self)
       except Exception as e:
           print(f"View hatası: {e}")
           try:
               await interaction.response.send_message("Bir hata oluştu.", ephemeral=True)
           except:
               pass


@tree.command(name="bilgi-yarismasi", description="Butonlu genel kültür bilgi yarışması başlatır.")
async def bilgi_yarismasi(interaction: discord.Interaction):
   await interaction.response.defer()
   try:
       veri = random.choice(TRIVIA_SORULARI)
       dogru = veri["dogru"]
       secenekler = list(veri["secenekler"])
       random.shuffle(secenekler)

       view = BilgiYarismasiView(dogru, secenekler)

       metin = (
           f"🧠 **BİLGİ YARIŞMASI**\n\n"
           f"❓ **Soru:** {veri['soru']}\n\n"
           f"A) {secenekler[0]}\n"
           f"B) {secenekler[1]}\n"
           f"C) {secenekler[2]}\n"
           f"D) {secenekler[3]}\n\n"
           f"*Aşağıdaki butonlardan doğru şıkkı seç!*"
       )
       await interaction.followup.send(metin, view=view)
   except Exception as e:
       print(f"/bilgi-yarismasi hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="kasa-ac", description="Gizli bir kasa açarak içinden ne çıkacağını görürsün.")
async def kasa_ac(interaction: discord.Interaction):
   await interaction.response.defer()
   try:
       oduller = [
           "Boş çıktı! 💨",
           "10 Altın kazandın! 🪙",
           "Efsanevi Kılıç çıktı! ⚔️",
           "Lanetli Taş çıktı, puanın silindi! 💀",
           "100 Elmas kazandın! 💎",
           "Küçük bir iksir buldun! 🧪"
       ]
       cikan = random.choice(oduller)
       await interaction.followup.send(f"📦 **Kasa açılıyor...**\n\nİçinden çıkan: **{cikan}**")
   except Exception as e:
       print(f"/kasa-ac hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="zardüellosu", description="Bot ile zar düellosu yaparsınız (Büyük atan kazanır).")
async def zardüellosu(interaction: discord.Interaction):
   await interaction.response.defer()
   try:
       oyuncu_zar = random.randint(1, 6)
       bot_zar = random.randint(1, 6)

       metin = f"🎲 Senin attığın zar: **{oyuncu_zar}**\n🎲 Benim attığım zar: **{bot_zar}**\n\n"
       if oyuncu_zar > bot_zar:
           metin += "🎉 **Düelloyu kazandın!**"
       elif oyuncu_zar < bot_zar:
           metin += "😢 **Düelloyu kaybettin!**"
       else:
           metin += "🤝 **Zarlar eşit, berabere!**"

       await interaction.followup.send(metin)
   except Exception as e:
       print(f"/zardüellosu hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="yazitura", description="Klasik yazı tura atma oyunu.")
@app_commands.choices(secim=[
   app_commands.Choice(name="Yazı", value="yazı"),
   app_commands.Choice(name="Tura", value="tura")
])
async def yazitura(interaction: discord.Interaction, secim: app_commands.Choice[str]):
   await interaction.response.defer()
   try:
       sonuc = random.choice(["yazı", "tura"])
       kullanici_secimi = secim.value

       if kullanici_secimi == sonuc:
           durum = f"✅ Para **{sonuc.upper()}** geldi! Kazandınız!"
       else:
           durum = f"❌ Para **{sonuc.upper()}** geldi! Kaybettiniz."

       await interaction.followup.send(durum)
   except Exception as e:
       print(f"/yazitura hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


# ================= EKONOMİ KOMUTLARI =================

class WorkView(discord.ui.View):
   def __init__(self, user_id: int):
       super().__init__(timeout=60)
       self.user_id = user_id

       options = [
           discord.SelectOption(
               label=job["name"],
               value=job["id"],
               emoji=job["emoji"],
               description=f"{job['min']} - {job['max']} 💰"
           ) for job in WORK_JOBS
       ]
       self.select = discord.ui.Select(placeholder="Meslek seç...", options=options)
       self.select.callback = self.job_secildi
       self.add_item(self.select)

   async def job_secildi(self, interaction: discord.Interaction):
       if interaction.user.id != self.user_id:
           await interaction.response.send_message("Bu menü sana ait değil!", ephemeral=True)
           return

       job_id = self.select.values[0]
       await interaction.response.defer()

       try:
           basarili, data, kazanilan, yeni_para = await asyncio.to_thread(
               work_yap, interaction.guild_id, interaction.user.id, job_id
           )

           if not basarili:
               if isinstance(data, int):
                   dakika = data // 60
                   saniye = data % 60
                   await interaction.followup.send(
                       f"⏳ Daha **{dakika} dakika {saniye} saniye** beklemelisin.",
                       ephemeral=True
                   )
               else:
                   await interaction.followup.send(f"❌ {data}", ephemeral=True)
               return

           job = data
           embed = discord.Embed(
               title=f"{job['emoji']} {job['name']} olarak çalıştın!",
               description=f"**+{kazanilan} 💰** kazandın.\nYeni bakiyen: **{yeni_para} 💰**",
               color=0x57F287
           )
           await interaction.followup.send(embed=embed)

           for item in self.children:
               item.disabled = True
           await interaction.message.edit(view=self)

       except Exception as e:
           print(f"/work hatası: {e}")
           await interaction.followup.send("Bir hata oluştu.", ephemeral=True)


@tree.command(name="bal", description="Paranı veya başkasının parasını gösterir.")
@app_commands.describe(kullanici="Bakmak istediğin kişi (boş bırakırsan kendini gösterir)")
async def bal(interaction: discord.Interaction, kullanici: discord.Member = None):
   await interaction.response.defer()
   try:
       if interaction.guild_id is None:
           await interaction.followup.send("Bu komut sadece sunucuda kullanılabilir.")
           return

       hedef = kullanici or interaction.user
       veri = await asyncio.to_thread(ekonomi_verisi_al, interaction.guild_id, hedef.id)
       para = int(veri.get("para", 0))

       embed = discord.Embed(
           title=f"💰 {hedef.display_name} bakiyesi",
           description=f"**{para} 💰**",
           color=0xFEE75C
       )
       await interaction.followup.send(embed=embed)
   except Exception as e:
       print(f"/bal hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="daily", description="Günlük para ödülünü alırsın.")
async def daily(interaction: discord.Interaction):
   await interaction.response.defer()
   try:
       if interaction.guild_id is None:
           await interaction.followup.send("Bu komut sadece sunucuda kullanılabilir.")
           return

       basarili, kalan, kazanilan, yeni_para = await asyncio.to_thread(
           daily_para_al, interaction.guild_id, interaction.user.id
       )

       if not basarili:
           saat = kalan // 3600
           dakika = (kalan % 3600) // 60
           await interaction.followup.send(
               f"⏳ Günlük ödülünü zaten aldın!\nTekrar almak için **{saat} saat {dakika} dakika** beklemelisin."
           )
           return

       embed = discord.Embed(
           title="🎁 Günlük Ödül",
           description=f"**+{kazanilan} 💰** kazandın!\nYeni bakiyen: **{yeni_para} 💰**",
           color=0x57F287
       )
       await interaction.followup.send(embed=embed)
   except Exception as e:
       print(f"/daily hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="work", description="Meslek seçip çalışarak para kazanırsın.")
async def work(interaction: discord.Interaction):
   await interaction.response.defer()
   try:
       if interaction.guild_id is None:
           await interaction.followup.send("Bu komut sadece sunucuda kullanılabilir.")
           return

       veri = await asyncio.to_thread(ekonomi_verisi_al, interaction.guild_id, interaction.user.id)
       son = float(veri.get("son_work", 0) or 0)
       kalan = (8 * 60) - (time.time() - son)

       if kalan > 0:
           dakika = int(kalan) // 60
           saniye = int(kalan) % 60
           await interaction.followup.send(
               f"⏳ Daha **{dakika} dakika {saniye} saniye** beklemelisin.",
               ephemeral=True
           )
           return

       view = WorkView(interaction.user.id)
       embed = discord.Embed(
           title="🛠️ Meslek Seç",
           description="Aşağıdan çalışmak istediğin mesleği seç:",
           color=0x5865F2
       )
       await interaction.followup.send(embed=embed, view=view)
   except Exception as e:
       print(f"/work hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="pay", description="Başka birine para gönderirsin.")
@app_commands.describe(kullanici="Para göndereceğin kişi", miktar="Göndermek istediğin miktar")
async def pay(interaction: discord.Interaction, kullanici: discord.Member, miktar: int):
   await interaction.response.defer()
   try:
       if interaction.guild_id is None:
           await interaction.followup.send("Bu komut sadece sunucuda kullanılabilir.")
           return

       if kullanici.id == interaction.user.id:
           await interaction.followup.send("Kendine para gönderemezsin.")
           return
       if miktar <= 0:
           await interaction.followup.send("Miktar 0'dan büyük olmalı.")
           return

       gonderen = await asyncio.to_thread(ekonomi_verisi_al, interaction.guild_id, interaction.user.id)
       if int(gonderen.get("para", 0)) < miktar:
           await interaction.followup.send("Yeterli paran yok.")
           return

       await asyncio.to_thread(para_ekle, interaction.guild_id, interaction.user.id, -miktar)
       await asyncio.to_thread(para_ekle, interaction.guild_id, kullanici.id, miktar)

       embed = discord.Embed(
           title="💸 Para Gönderildi",
           description=f"{interaction.user.mention} → {kullanici.mention}\n**{miktar} 💰** gönderildi.",
           color=0x57F287
       )
       await interaction.followup.send(embed=embed)
   except Exception as e:
       print(f"/pay hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="zenginler", description="Sunucudaki en zengin 10 kişiyi gösterir.")
async def zenginler(interaction: discord.Interaction):
   await interaction.response.defer()
   try:
       if interaction.guild_id is None:
           await interaction.followup.send("Bu komut sadece sunucuda kullanılabilir.")
           return

       def _get_top():
           if not _db_initialized:
               init_db()
           with db_cursor(dict_cursor=True) as (_, cur):
               cur.execute("""
                   SELECT user_id, para FROM seviyeler 
                   WHERE guild_id=%s 
                   ORDER BY para DESC 
                   LIMIT 10
               """, (str(interaction.guild_id),))
               return cur.fetchall()

       rows = await asyncio.to_thread(_get_top)
       if not rows:
           await interaction.followup.send("Henüz kimse para kazanmamış.")
           return

       madalyalar = ["🥇", "🥈", "🥉"]
       satirlar = []
       for i, row in enumerate(rows):
           sira = madalyalar[i] if i < 3 else f"**{i+1}.**"
           satirlar.append(f"{sira} <@{row['user_id']}> - **{row['para']} 💰**")

       embed = discord.Embed(
           title="💰 En Zenginler",
           description="\n".join(satirlar),
           color=0xFEE75C
       )
       await interaction.followup.send(embed=embed)
   except Exception as e:
       print(f"/zenginler hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


# ================= MARKET KOMUTLARI =================

class MarketView(discord.ui.View):
   def __init__(self, user_id: int):
       super().__init__(timeout=60)
       self.user_id = user_id

       options = []
       for item_id, item in MARKET_ITEMS.items():
           options.append(
               discord.SelectOption(
                   label=f"{item['name']} - {item['price']} 💰",
                   value=item_id,
                   emoji=item["emoji"],
                   description=item["description"][:50]
               )
           )

       self.select = discord.ui.Select(placeholder="Satın almak istediğin ürünü seç...", options=options)
       self.select.callback = self.urun_secildi
       self.add_item(self.select)

   async def urun_secildi(self, interaction: discord.Interaction):
       if interaction.user.id != self.user_id:
           await interaction.response.send_message("Bu menü sana ait değil!", ephemeral=True)
           return

       item_id = self.select.values[0]
       item = MARKET_ITEMS[item_id]

       await interaction.response.defer()

       try:
           veri = await asyncio.to_thread(ekonomi_verisi_al, interaction.guild_id, interaction.user.id)
           para = int(veri.get("para", 0))

           if para < item["price"]:
               await interaction.followup.send(f"❌ Yeterli paran yok! Gerekli: **{item['price']} 💰**", ephemeral=True)
               return

           await asyncio.to_thread(para_ekle, interaction.guild_id, interaction.user.id, -item["price"])
           await asyncio.to_thread(item_ekle, interaction.guild_id, interaction.user.id, item_id)

           embed = discord.Embed(
               title="✅ Satın Alma Başarılı",
               description=f"{item['emoji']} **{item['name']}** envanterine eklendi!\nÖdenen: **{item['price']} 💰**",
               color=0x57F287
           )
           await interaction.followup.send(embed=embed)

       except Exception as e:
           print(f"/market hatası: {e}")
           await interaction.followup.send("Bir hata oluştu.", ephemeral=True)


@tree.command(name="market", description="Marketten ürün satın alırsın.")
async def market(interaction: discord.Interaction):
   await interaction.response.defer()
   try:
       if interaction.guild_id is None:
           await interaction.followup.send("Bu komut sadece sunucuda kullanılabilir.")
           return

       embed = discord.Embed(
           title="🛒 Market",
           description="Aşağıdan satın almak istediğin ürünü seç:",
           color=0x5865F2
       )

       for item_id, item in MARKET_ITEMS.items():
           embed.add_field(
               name=f"{item['emoji']} {item['name']}",
               value=f"**{item['price']} 💰**\n{item['description']}",
               inline=False
           )

       view = MarketView(interaction.user.id)
       await interaction.followup.send(embed=embed, view=view)

   except Exception as e:
       print(f"/market hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="envanter", description="Envanterini gösterir.")
async def envanter(interaction: discord.Interaction):
   await interaction.response.defer()
   try:
       if interaction.guild_id is None:
           await interaction.followup.send("Bu komut sadece sunucuda kullanılabilir.")
           return

       envanter_data = await asyncio.to_thread(envanter_al, interaction.guild_id, interaction.user.id)

       if not envanter_data:
           await interaction.followup.send("Envanterin boş.")
           return

       embed = discord.Embed(
           title=f"🎒 {interaction.user.display_name} Envanteri",
           color=0xFEE75C
       )

       for item_id, miktar in envanter_data.items():
           item = MARKET_ITEMS.get(item_id)
           if item:
               embed.add_field(
                   name=f"{item['emoji']} {item['name']}",
                   value=f"Adet: **{miktar}**",
                   inline=True
               )
           else:
               embed.add_field(name=item_id, value=f"Adet: **{miktar}**", inline=True)

       await interaction.followup.send(embed=embed)

   except Exception as e:
       print(f"/envanter hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.")


@tree.command(name="help", description="Botun tüm komutlarını ve ne işe yaradıklarını gösterir.")
async def help_komutu(interaction: discord.Interaction):
   await interaction.response.defer(ephemeral=True)
   try:
       embed = discord.Embed(
           title="📋 Komut Listesi",
           description="Botun sahip olduğu tüm komutlar ve açıklamaları aşağıdadır.",
           color=0x5865F2
       )

       embed.add_field(
           name="⭐ Seviye Sistemi",
           value=(
               "**/seviye [kullanıcı]** - Seviyeni, XP'ni ve mesaj sayını gösterir.\n"
               "**/sıralama** - Sunucudaki ilk 10 kişinin seviye sıralamasını gösterir.\n"
               "**/ses [kullanıcı]** - Toplam ses süresini gösterir.\n"
               "**/sesiralama** - Sunucudaki ses süresi sıralamasını gösterir.\n"
               "**/kart [kullanıcı]** - Futbol kartini, reytingini ve istatistiklerini gosterir.\n"
               "**/karttema [foto]** - Kartinin arka plan fotografini ayarlar.\n"
               "**/karttemasil** - Kayitli kart temasini kaldirir.\n"
               "**!köledailyxp** - Günlük XP ödülünü toplar (24 saatte bir).\n"
               "**/dbdurum** - Seviye veritabanının ve mesaj dinleyicisinin durumunu gösterir."
           ),
           inline=False
       )

       embed.add_field(
           name="💰 Ekonomi",
           value=(
               "**/bal [kullanıcı]** - Paranı gösterir.\n"
               "**/daily** - Günlük para ödülünü alırsın.\n"
               "**/work** - Meslek seçip çalışarak para kazanırsın.\n"
               "**/pay** - Başkasına para gönderirsin.\n"
               "**/zenginler** - En zengin 10 kişiyi gösterir.\n"
               "**/market** - Marketten ürün satın alırsın.\n"
               "**/envanter** - Envanterini gösterir."
           ),
           inline=False
       )

       embed.add_field(
           name="🎮 Oyunlar",
           value=(
               "**/tkm** - Bot ile Taş, Kağıt, Makas oynarsın.\n"
               "**/tahmin [sayı]** - 1-100 arası tutulan sayıyı tahmin etme oyunu.\n"
               "**/slot** - Slot makinesini çevirip şansını denersin.\n"
               "**/bilgi-yarismasi** - Butonlu genel kültür bilgi yarışması başlatır.\n"
               "**/kasa-ac** - Gizli bir kasa açarak içinden ne çıkacağını görürsün.\n"
               "**/zardüellosu** - Bot ile zar düellosu yaparsın (büyük atan kazanır).\n"
               "**/yazitura** - Klasik yazı tura atma oyunu."
           ),
           inline=False
       )

       embed.add_field(
           name="🤖 Yapay Zeka",
           value="**/ask [soru]** - Yapay zekaya soru sorarsın.",
           inline=False
       )

       embed.set_footer(text="Sadece sen görebilirsin.")
       await interaction.followup.send(embed=embed, ephemeral=True)
   except Exception as e:
       print(f"/help hatası: {e}")
       await interaction.followup.send("Bir hata oluştu.", ephemeral=True)
      # ================= ÇEKİLİŞ SİSTEMİ =================
from datetime import datetime, timedelta, timezone

aktif_cekilisler = {}  # message_id -> dict
_cekilis_lock = asyncio.Lock()


def _sure_formatla(saniye: int) -> str:
    saniye = max(0, int(saniye))
    gun, kalan = divmod(saniye, 86400)
    saat, kalan = divmod(kalan, 3600)
    dakika, saniye = divmod(kalan, 60)
    parcalar = []
    if gun:
        parcalar.append(f"{gun}g")
    if saat:
        parcalar.append(f"{saat}s")
    if dakika:
        parcalar.append(f"{dakika}d")
    if saniye or not parcalar:
        parcalar.append(f"{saniye}sn")
    return " ".join(parcalar)


class CekilisKatilView(discord.ui.View):
    def __init__(self, message_id=None):
        super().__init__(timeout=None)
        self.message_id = message_id

    @discord.ui.button(
        label="🎉 Katıl",
        style=discord.ButtonStyle.success,
        custom_id="cekilis:katil",
    )
    async def katil(self, interaction: discord.Interaction, button: discord.ui.Button):
        mid = interaction.message.id if interaction.message else self.message_id
        if mid is None or mid not in aktif_cekilisler:
            await interaction.response.send_message(
                "Bu çekiliş artık aktif değil.", ephemeral=True
            )
            return

        cekilis = aktif_cekilisler[mid]
        if cekilis.get("bitti"):
            await interaction.response.send_message(
                "Bu çekiliş sona ermiş.", ephemeral=True
            )
            return

        uid = interaction.user.id
        if uid in cekilis["katilimcilar"]:
            cekilis["katilimcilar"].discard(uid)
            await interaction.response.send_message(
                "❌ Çekilişten çıktın.", ephemeral=True
            )
        else:
            cekilis["katilimcilar"].add(uid)
            await interaction.response.send_message(
                "✅ Çekilişe katıldın! Bol şans 🍀", ephemeral=True
            )

        try:
            if interaction.message and interaction.message.embeds:
                yeni = interaction.message.embeds[0].copy()
                for i, field in enumerate(yeni.fields):
                    if field.name == "👥 Katılımcı":
                        yeni.set_field_at(
                            i,
                            name="👥 Katılımcı",
                            value=str(len(cekilis["katilimcilar"])),
                            inline=True,
                        )
                        break
                await interaction.message.edit(embed=yeni, view=self)
        except Exception as e:
            print(f"Çekiliş embed güncelleme: {e}")


class CekilisListeView(discord.ui.View):
    def __init__(self, embeds, author_id):
        super().__init__(timeout=120)
        self.embeds = embeds
        self.author_id = author_id
        self.page = 0
        self._guncelle_butonlar()

    def _guncelle_butonlar(self):
        self.prev_btn.disabled = self.page <= 0
        self.next_btn.disabled = self.page >= len(self.embeds) - 1
        self.page_btn.label = f"{self.page + 1}/{len(self.embeds)}"

    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if interaction.user.id != self.author_id:
            await interaction.response.send_message(
                "Bu menü sana ait değil.", ephemeral=True
            )
            return False
        return True

    @discord.ui.button(label="◀", style=discord.ButtonStyle.secondary)
    async def prev_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = max(0, self.page - 1)
        self._guncelle_butonlar()
        await interaction.response.edit_message(embed=self.embeds[self.page], view=self)

    @discord.ui.button(label="1/1", style=discord.ButtonStyle.primary, disabled=True)
    async def page_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        await interaction.response.defer()

    @discord.ui.button(label="▶", style=discord.ButtonStyle.secondary)
    async def next_btn(self, interaction: discord.Interaction, button: discord.ui.Button):
        self.page = min(len(self.embeds) - 1, self.page + 1)
        self._guncelle_butonlar()
        await interaction.response.edit_message(embed=self.embeds[self.page], view=self)


async def _cekilis_bitir(message_id: int, erken: bool = False):
    async with _cekilis_lock:
        cekilis = aktif_cekilisler.get(message_id)
        if not cekilis or cekilis.get("bitti"):
            return
        cekilis["bitti"] = True

    katilimcilar = list(cekilis["katilimcilar"])
    kazanan_sayisi = min(cekilis["kazanan_sayisi"], len(katilimcilar))
    kazananlar = random.sample(katilimcilar, kazanan_sayisi) if kazanan_sayisi > 0 else []

    kanal = client.get_channel(cekilis["kanal_id"])
    if kanal is None:
        try:
            kanal = await client.fetch_channel(cekilis["kanal_id"])
        except Exception:
            kanal = None

    mesaj = None
    if kanal:
        try:
            mesaj = await kanal.fetch_message(message_id)
        except Exception:
            mesaj = None

    if kazananlar:
        mentionlar = ", ".join(f"<@{uid}>" for uid in kazananlar)
        sonuc_metin = f"🎉 **Kazananlar:** {mentionlar}"
    else:
        sonuc_metin = "😢 Kimse katılmadığı için kazanan yok."
        mentionlar = ""

    durum = "erken bitirildi" if erken else "süresi doldu"

    embed = discord.Embed(
        title="🎊 Çekiliş Sona Erdi!",
        description=(
            f"**Ödül:** {cekilis['odul']}\n"
            f"**Durum:** {durum}\n\n"
            f"{sonuc_metin}"
        ),
        color=0xED4245,
    )
    embed.add_field(name="👥 Toplam Katılımcı", value=str(len(katilimcilar)), inline=True)
    embed.add_field(name="🏆 Kazanan Sayısı", value=str(kazanan_sayisi), inline=True)
    embed.set_footer(text=f"Çekiliş ID: {message_id}")

    view = CekilisKatilView(message_id)
    for item in view.children:
        item.disabled = True

    if mesaj:
        try:
            await mesaj.edit(embed=embed, view=view)
        except Exception as e:
            print(f"Çekiliş mesaj güncelleme: {e}")
            if kanal:
                await kanal.send(embed=embed)
    elif kanal:
        await kanal.send(embed=embed)

    if kanal and kazananlar:
        await kanal.send(
            f"🎊 Tebrikler {mentionlar}! **{cekilis['odul']}** ödülünü kazandınız!"
        )

    aktif_cekilisler.pop(message_id, None)


async def _cekilis_zamanlayici(message_id: int, bitis_ts: float):
    kalan = bitis_ts - time.time()
    if kalan > 0:
        await asyncio.sleep(kalan)
    await _cekilis_bitir(message_id, erken=False)


@tree.command(name="cekilis", description="Yeni bir çekiliş başlatır.")
@app_commands.describe(
    odul="Verilecek ödül",
    sure_dakika="Kaç dakika sürecek (1-10080)",
    kazanan="Kaç kişi kazanacak (1-20)",
)
async def cekilis(
    interaction: discord.Interaction,
    odul: str,
    sure_dakika: app_commands.Range[int, 1, 10080] = 60,
    kazanan: app_commands.Range[int, 1, 20] = 1,
):
    await interaction.response.defer()
    try:
        if interaction.guild_id is None:
            await interaction.followup.send("Bu komut yalnızca sunucuda kullanılabilir.")
            return

        if len(odul) > 200:
            await interaction.followup.send("Ödül metni 200 karakterden kısa olmalı.")
            return

        bitis_ts = time.time() + (sure_dakika * 60)
        bitis_dt = datetime.now(timezone.utc) + timedelta(minutes=sure_dakika)
        bitis_str = discord.utils.format_dt(bitis_dt, "R")

        embed = discord.Embed(
            title="🎉 ÇEKİLİŞ BAŞLADI!",
            description=(
                f"**Ödül:** {odul}\n"
                f"**Kazanan sayısı:** {kazanan}\n"
                f"**Bitiş:** {bitis_str}\n\n"
                f"Katılmak için aşağıdaki **🎉 Katıl** butonuna bas!"
            ),
            color=0x57F287,
        )
        embed.add_field(name="👥 Katılımcı", value="0", inline=True)
        embed.add_field(name="⏱️ Süre", value=_sure_formatla(sure_dakika * 60), inline=True)
        embed.set_footer(text=f"Başlatan: {interaction.user.display_name}")

        view = CekilisKatilView()
        mesaj = await interaction.followup.send(embed=embed, view=view, wait=True)

        view.message_id = mesaj.id
        # Bot restart sonrası buton çalışsın
        try:
            client.add_view(view, message_id=mesaj.id)
        except Exception:
            pass

        aktif_cekilisler[mesaj.id] = {
            "odul": odul,
            "kazanan_sayisi": kazanan,
            "katilimcilar": set(),
            "bitis_ts": bitis_ts,
            "kanal_id": interaction.channel_id,
            "guild_id": interaction.guild_id,
            "baslatan": interaction.user.id,
            "bitti": False,
            "message_id": mesaj.id,
        }

        asyncio.create_task(_cekilis_zamanlayici(mesaj.id, bitis_ts))

    except Exception as e:
        print(f"/cekilis hatası: {type(e).__name__}: {e}")
        import traceback
        traceback.print_exc()
        await interaction.followup.send(
            f"Çekiliş başlatılırken hata: `{type(e).__name__}: {e}`"
        )


@tree.command(name="cekilisbitir", description="Aktif bir çekilişi erken bitirir.")
@app_commands.describe(mesaj_id="Bitirmek istediğin çekiliş mesajının ID'si")
async def cekilisbitir(interaction: discord.Interaction, mesaj_id: str):
    await interaction.response.defer(ephemeral=True)
    try:
        try:
            mid = int(mesaj_id.strip())
        except ValueError:
            await interaction.followup.send("Geçersiz mesaj ID.", ephemeral=True)
            return

        if mid not in aktif_cekilisler or aktif_cekilisler[mid].get("bitti"):
            await interaction.followup.send(
                "Bu ID ile aktif bir çekiliş bulunamadı.", ephemeral=True
            )
            return

        await _cekilis_bitir(mid, erken=True)
        await interaction.followup.send("✅ Çekiliş erken bitirildi.", ephemeral=True)
    except Exception as e:
        print(f"/cekilisbitir hatası: {e}")
        await interaction.followup.send(f"Hata: `{e}`", ephemeral=True)


@tree.command(name="cekilisler", description="Aktif çekilişleri sayfalı olarak listeler.")
async def cekilisler(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    try:
        if interaction.guild_id is None:
            await interaction.followup.send(
                "Bu komut yalnızca sunucuda kullanılabilir.", ephemeral=True
            )
            return

        aktifler = [
            (mid, data)
            for mid, data in aktif_cekilisler.items()
            if not data.get("bitti") and data.get("guild_id") == interaction.guild_id
        ]

        if not aktifler:
            await interaction.followup.send("Şu an aktif çekiliş yok.", ephemeral=True)
            return

        embeds = []
        for i, (mid, data) in enumerate(aktifler, 1):
            kalan = max(0, int(data["bitis_ts"] - time.time()))
            embed = discord.Embed(
                title=f"🎉 Aktif Çekiliş ({i}/{len(aktifler)})",
                description=f"**Ödül:** {data['odul']}",
                color=0x5865F2,
            )
            embed.add_field(
                name="👥 Katılımcı", value=str(len(data["katilimcilar"])), inline=True
            )
            embed.add_field(
                name="🏆 Kazanan", value=str(data["kazanan_sayisi"]), inline=True
            )
            embed.add_field(
                name="⏱️ Kalan süre", value=_sure_formatla(kalan), inline=True
            )
            embed.add_field(name="🆔 Mesaj ID", value=f"`{mid}`", inline=False)
            embed.set_footer(text="Erken bitirmek için /cekilisbitir kullan")
            embeds.append(embed)

        if len(embeds) == 1:
            await interaction.followup.send(embed=embeds[0], ephemeral=True)
        else:
            view = CekilisListeView(embeds, interaction.user.id)
            await interaction.followup.send(
                embed=embeds[0], view=view, ephemeral=True
            )
    except Exception as e:
        print(f"/cekilisler hatası: {e}")
        await interaction.followup.send(f"Hata: `{e}`", ephemeral=True)
       

# ================= EKSTRA SUNUCU VE EGLENCE KOMUTLARI =================

@tree.command(name="ping", description="Botun gecikmesini ve Discord API pingini gosterir.")
async def ping(interaction: discord.Interaction):
    gecikme = round(client.latency * 1000)
    await interaction.response.send_message(
        f"🏓 Pong! Bot gecikmesi: **{gecikme} ms**",
        ephemeral=True
    )

@tree.command(name="avatar", description="Bir kullanicinin profil fotografini buyuk boyutta gosterir.")
@app_commands.describe(kullanici="Fotografini gormek istedigin kisi")
async def avatar(interaction: discord.Interaction, kullanici: discord.Member = None):
    kisi = kullanici or interaction.user
    embed = discord.Embed(title=f"{kisi.display_name} - Avatar", color=discord.Color.blurple())
    embed.set_image(url=kisi.display_avatar.url)
    embed.add_field(name="PNG", value=f"[Ac]({kisi.display_avatar.with_format('png').url})")
    await interaction.response.send_message(embed=embed)

@tree.command(name="kullanici", description="Kullanici hakkinda temel bilgileri gosterir.")
@app_commands.describe(kullanici="Bilgilerini gormek istedigin kisi")
async def kullanici(interaction: discord.Interaction, kullanici: discord.Member = None):
    kisi = kullanici or interaction.user
    embed = discord.Embed(title=f"👤 {kisi}", color=discord.Color.blurple())
    embed.set_thumbnail(url=kisi.display_avatar.url)
    embed.add_field(name="Kullanici ID", value=f"`{kisi.id}`", inline=True)
    embed.add_field(name="Hesap olusturma", value=discord.utils.format_dt(kisi.created_at, "D"), inline=True)
    if isinstance(kisi, discord.Member):
        embed.add_field(name="Sunucuya katilma", value=discord.utils.format_dt(kisi.joined_at, "R") if kisi.joined_at else "Bilinmiyor", inline=True)
        roller = [r.mention for r in kisi.roles if r.name != "@everyone"]
        embed.add_field(name=f"Roller ({len(roller)})", value=", ".join(roller[:15]) or "Rol yok", inline=False)
        embed.add_field(name="En ust rol", value=kisi.top_role.mention, inline=True)
    await interaction.response.send_message(embed=embed)

@tree.command(name="sunucu", description="Sunucunun istatistiklerini ve temel bilgilerini gosterir.")
async def sunucu(interaction: discord.Interaction):
    guild = interaction.guild
    if guild is None:
        await interaction.response.send_message("Bu komut sunucu icinde kullanilabilir.", ephemeral=True)
        return
    embed = discord.Embed(title=f"🏠 {guild.name}", color=discord.Color.blurple())
    if guild.icon:
        embed.set_thumbnail(url=guild.icon.url)
    embed.add_field(name="Sunucu ID", value=f"`{guild.id}`", inline=True)
    embed.add_field(name="Uyeler", value=str(guild.member_count or 0), inline=True)
    embed.add_field(name="Roller", value=str(len(guild.roles)), inline=True)
    embed.add_field(name="Metin kanallari", value=str(len(guild.text_channels)), inline=True)
    embed.add_field(name="Ses kanallari", value=str(len(guild.voice_channels)), inline=True)
    embed.add_field(name="Olusturulma", value=discord.utils.format_dt(guild.created_at, "D"), inline=True)
    embed.add_field(name="Sahip", value=f"<@{guild.owner_id}>", inline=True)
    await interaction.response.send_message(embed=embed)

@tree.command(name="kanalbilgi", description="Bulundugun kanal hakkinda bilgi verir.")
async def kanalbilgi(interaction: discord.Interaction):
    kanal = interaction.channel
    embed = discord.Embed(title=f"📌 {getattr(kanal, 'name', 'Kanal')}", color=discord.Color.blurple())
    embed.add_field(name="Kanal ID", value=f"`{kanal.id}`", inline=True)
    embed.add_field(name="Tur", value=str(getattr(kanal, "type", "Bilinmiyor")), inline=True)
    if hasattr(kanal, "created_at"):
        embed.add_field(name="Olusturulma", value=discord.utils.format_dt(kanal.created_at, "D"), inline=True)
    await interaction.response.send_message(embed=embed, ephemeral=True)

@tree.command(name="rolbilgi", description="Bir rolun bilgilerini gosterir.")
@app_commands.describe(rol="Bilgilerini gormek istedigin rol")
async def rolbilgi(interaction: discord.Interaction, rol: discord.Role):
    embed = discord.Embed(title=f"🎭 {rol.name}", color=rol.color)
    embed.add_field(name="Rol ID", value=f"`{rol.id}`", inline=True)
    embed.add_field(name="Uye sayisi", value=str(len(rol.members)), inline=True)
    embed.add_field(name="Olusturulma", value=discord.utils.format_dt(rol.created_at, "D"), inline=True)
    embed.add_field(name="Mention", value=rol.mention, inline=True)
    embed.add_field(name="Renk", value=str(rol.color), inline=True)
    embed.add_field(name="Entegrasyon rolu", value="Evet" if rol.managed else "Hayir", inline=True)
    await interaction.response.send_message(embed=embed)

@tree.command(name="zar", description="Belirttigin aralikta rastgele sayi atar.")
@app_commands.describe(minimum="En kucuk sayi", maksimum="En buyuk sayi")
async def zar(interaction: discord.Interaction,
              minimum: app_commands.Range[int, 1, 1_000_000] = 1,
              maksimum: app_commands.Range[int, 1, 1_000_000] = 6):
    if minimum > maksimum:
        await interaction.response.send_message("Minimum, maksimumdan buyuk olamaz.", ephemeral=True)
        return
    sonuc = random.randint(minimum, maksimum)
    await interaction.response.send_message(f"🎲 {interaction.user.mention} zar atti: **{sonuc}**")

@tree.command(name="yazitura2", description="Yazi veya tura sonucunu rastgele belirler.")
async def yazitura2(interaction: discord.Interaction):
    await interaction.response.send_message(f"🪙 Sonuc: **{random.choice(['Yazi', 'Tura'])}**")

@tree.command(name="sec", description="Verdigin seceneklerden birini rastgele secer.")
@app_commands.describe(secenekler="Secenekleri virgul ile ayir (orn: pizza, burger, makarna)")
async def sec(interaction: discord.Interaction, secenekler: str):
    liste = [x.strip() for x in secenekler.split(",") if x.strip()]
    if len(liste) < 2:
        await interaction.response.send_message("En az iki secenek yazmalisin.", ephemeral=True)
        return
    if len(liste) > 25:
        await interaction.response.send_message("En fazla 25 secenek girebilirsin.", ephemeral=True)
        return
    await interaction.response.send_message(f"🎯 Secimim: **{random.choice(liste)}**")

class AnketView(discord.ui.View):
    def __init__(self, soru, secenekler, sahibi_id):
        super().__init__(timeout=86400)
        self.soru = soru
        self.secenekler = secenekler
        self.sahibi_id = sahibi_id
        self.oylar = {}
        self.mesaj = None
        for i, secenek in enumerate(secenekler):
            btn = discord.ui.Button(
                label=secenek[:80],
                style=discord.ButtonStyle.primary,
                custom_id=f"anket_{id(self)}_{i}"
            )
            async def callback(interaction, index=i):
                self.oylar[interaction.user.id] = index
                await interaction.response.edit_message(embed=self.embed_olustur(), view=self)
            btn.callback = callback
            self.add_item(btn)

    def embed_olustur(self):
        embed = discord.Embed(title=f"📊 {self.soru}", color=discord.Color.blurple())
        toplam = len(self.oylar)
        for i, secenek in enumerate(self.secenekler):
            sayi = sum(1 for oy in self.oylar.values() if oy == i)
            oran = (sayi / toplam * 100) if toplam else 0
            cubuk = "🟦" * int(oran // 10) + "⬜" * (10 - int(oran // 10))
            embed.add_field(name=secenek, value=f"{cubuk} **{sayi} oy** ({oran:.1f}%)", inline=False)
        embed.set_footer(text=f"Toplam {toplam} oy • Butona tekrar basarak oyun degistirebilirsin")
        return embed

@tree.command(name="anket", description="Butonlarla oylanabilen bir anket olusturur.")
@app_commands.describe(soru="Anket sorusu", secenekler="Secenekleri | karakteriyle ayir")
async def anket(interaction: discord.Interaction, soru: str, secenekler: str):
    liste = [x.strip() for x in secenekler.split("|") if x.strip()]
    if len(soru) > 220 or len(liste) < 2 or len(liste) > 5 or any(len(x) > 80 for x in liste):
        await interaction.response.send_message(
            "Soru en fazla 220 karakter; 2-5 secenek ve her secenek en fazla 80 karakter olmali.",
            ephemeral=True
        )
        return
    view = AnketView(soru, liste, interaction.user.id)
    await interaction.response.send_message(embed=view.embed_olustur(), view=view)

@tree.command(name="hatirlat", description="Belirttigin sure sonra sana hatirlatma gonderir.")
@app_commands.describe(dakika="Hatirlatma suresi (1-10080 dakika)", mesaj="Hatirlatma metni")
async def hatirlat(interaction: discord.Interaction,
                   dakika: app_commands.Range[int, 1, 10080], mesaj: str):
    if len(mesaj) > 1000:
        await interaction.response.send_message("Hatirlatma metni 1000 karakteri gecemez.", ephemeral=True)
        return
    await interaction.response.send_message(
        f"⏰ {dakika} dakika sonra hatirlatacagim. Bot yeniden baslatilirsa bu hatirlatma kaybolur.",
        ephemeral=True
    )
    async def zamanla():
        await asyncio.sleep(dakika * 60)
        try:
            await interaction.user.send(f"⏰ Hatirlatma: {mesaj}")
        except discord.Forbidden:
            kanal = interaction.channel
            if kanal:
                await kanal.send(f"{interaction.user.mention} ⏰ Hatirlatma: {mesaj}",
                                 allowed_mentions=discord.AllowedMentions(users=True))
    asyncio.create_task(zamanla())

def _guvenli_hesapla(ifade):
    """Yalnizca temel aritmetik AST dugumlerine izin verir; eval kullanmaz."""
    import ast
    import operator
    islemler = {
        ast.Add: operator.add, ast.Sub: operator.sub, ast.Mult: operator.mul,
        ast.Div: operator.truediv, ast.FloorDiv: operator.floordiv,
        ast.Mod: operator.mod, ast.Pow: operator.pow,
        ast.USub: operator.neg, ast.UAdd: operator.pos,
    }
    def hesap(node):
        if isinstance(node, ast.Expression):
            return hesap(node.body)
        if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)):
            return node.value
        if isinstance(node, ast.BinOp) and type(node.op) in islemler:
            sol, sag = hesap(node.left), hesap(node.right)
            if isinstance(node.op, ast.Pow) and abs(sag) > 10:
                raise ValueError("Us en fazla 10 olabilir.")
            sonuc = islemler[type(node.op)](sol, sag)
            if abs(sonuc) > 10**15:
                raise ValueError("Sonuc cok buyuk.")
            return sonuc
        if isinstance(node, ast.UnaryOp) and type(node.op) in islemler:
            return islemler[type(node.op)](hesap(node.operand))
        raise ValueError("Yalnizca sayilar ve + - * / // % ** parantezleri kullanilabilir.")
    if len(ifade) > 100:
        raise ValueError("Islem en fazla 100 karakter olabilir.")
    return hesap(ast.parse(ifade, mode="eval"))

@tree.command(name="hesapla", description="Guvenli matematik islemi yapar.")
@app_commands.describe(islem="Ornek: (25 * 4) / 2 + 10")
async def hesapla(interaction: discord.Interaction, islem: str):
    try:
        sonuc = _guvenli_hesapla(islem)
        await interaction.response.send_message(f"🧮 `{islem}` = **{sonuc:,}**")
    except Exception as e:
        await interaction.response.send_message(f"Islem yapilamadi: {e}", ephemeral=True)

@tree.command(name="metinbilgi", description="Bir metnin karakter, kelime ve satir sayisini hesaplar.")
@app_commands.describe(metin="Analiz edilecek metin")
async def metinbilgi(interaction: discord.Interaction, metin: str):
    kelimeler = len(metin.split())
    satirlar = len(metin.splitlines()) or 1
    embed = discord.Embed(title="📝 Metin istatistikleri", color=discord.Color.blurple())
    embed.add_field(name="Karakter", value=f"{len(metin):,}", inline=True)
    embed.add_field(name="Kelime", value=f"{kelimeler:,}", inline=True)
    embed.add_field(name="Satir", value=f"{satirlar:,}", inline=True)
    await interaction.response.send_message(embed=embed, ephemeral=True)

@tree.command(name="yardimdetay", description="Bot komutlarini kategorilere gore listeler.")
async def yardimdetay(interaction: discord.Interaction):
    komutlar = sorted(tree.get_commands(), key=lambda c: c.name)
    gruplar = {
        "Profil ve istatistik": ["/seviye", "/sıralama", "/kart", "/ses", "/sesiralama", "/avatar", "/kullanici", "/sunucu"],
        "Ekonomi ve oyun": ["/bal", "/daily", "/work", "/pay", "/zenginler", "/market", "/envanter", "/slot", "/tkm", "/tahmin"],
        "Yapay zeka": ["/ask", "/asktemizle"],
        "Eglence ve araclar": ["/zar", "/sec", "/anket", "/hatirlat", "/hesapla", "/metinbilgi"],
        "Cekilis": ["/cekilis", "/cekilisler", "/cekilisbitir"],
        "Genel": ["/ping", "/kanalbilgi", "/rolbilgi", "/help"],
    }
    embed = discord.Embed(title="📚 Komut rehberi", color=discord.Color.blurple())
    for baslik, liste in gruplar.items():
        embed.add_field(name=baslik, value=" • ".join(liste), inline=False)
    embed.set_footer(text=f"Kayitli slash komut sayisi: {len(komutlar)}")
    await interaction.response.send_message(embed=embed, ephemeral=True)


import hashlib


# =====================================================================
# GENISLETILMIS KOMUT PAKETI
# Not: Discord slash komut secenekleri kendi platform limitlerine tabidir.
# Uzun metin gereken komutlarda dosya yukleme secenegi kullanilir.
# =====================================================================

import re
import math
from datetime import datetime, timezone, timedelta

DISCORD_MESAJ_LIMITI = 1900

async def uzun_mesaj_gonder(interaction, metin, *, ephemeral=False, baslik=None):
    """Discord 2000 karakter sinirina takilmadan uzun metni birden cok mesaja yollar."""
    metin = str(metin or "").strip() or "Gonderilecek metin bos."
    parcalar = _ask_parcalara_bol(metin, DISCORD_MESAJ_LIMITI)
    for i, parca in enumerate(parcalar):
        etiket = f"**{baslik} ({i+1}/{len(parcalar)})**\n" if baslik and len(parcalar) > 1 else (f"**{baslik}**\n" if baslik else "")
        if i == 0 and not interaction.response.is_done():
            await interaction.response.send_message(
                etiket + parca, ephemeral=ephemeral,
                allowed_mentions=discord.AllowedMentions.none()
            )
        else:
            await interaction.followup.send(
                etiket + parca, ephemeral=ephemeral,
                allowed_mentions=discord.AllowedMentions.none()
            )

def _dosya_metni_oku(attachment, max_bytes=150_000):
    """Bu fonksiyon async komutlardan await attachment.read() sonrasinda kullanilmaz."""
    return None

async def _ek_dosya_metni(attachment, izinli=None, max_bytes=150_000):
    if attachment is None:
        return ""
    if attachment.size > max_bytes:
        raise ValueError(f"Dosya en fazla {max_bytes // 1000} KB olabilir.")
    ext = os.path.splitext(attachment.filename.lower())[1]
    izinli = izinli or {".txt", ".md", ".py", ".json", ".csv", ".log"}
    if ext not in izinli:
        raise ValueError("Desteklenmeyen dosya uzantisi.")
    raw = await attachment.read()
    return raw.decode("utf-8-sig", errors="replace")

async def _ai_tek_istek(interaction, talimat, metin, baslik="Yapay zeka"):
    await interaction.response.defer(thinking=True)
    try:
        if not groq_client:
            await interaction.followup.send("GROQ_API_KEY ortam degiskeni ayarlanmamis.", ephemeral=True)
            return
        if len(metin) > ASK_MAX_TEXT:
            await interaction.followup.send("Metin 100.000 karakter sinirini asiyor.", ephemeral=True)
            return
        result = await _ask_groq_uzun_cevap([
            {"role": "system", "content": _ask_system_prompt + "\n" + talimat},
            {"role": "user", "content": metin}
        ])
        await _ask_embed_gonder(interaction, result, baslik=baslik)
    except Exception as exc:
        print(f"AI komutu hatasi: {type(exc).__name__}: {exc}")
        await interaction.followup.send(
            f"AI istegi tamamlanamadi ({type(exc).__name__}). API/model limitlerini kontrol et.",
            ephemeral=True
        )

@tree.command(name="ozet", description="Uzun bir metni veya yuklenen dosyayi ozetler.")
@app_commands.describe(metin="Ozetlenecek metin (kisa)", dosya="Uzun metin icin TXT/MD/PDF olmayan metin dosyasi")
async def ozet(interaction: discord.Interaction, metin: str = None, dosya: discord.Attachment = None):
    try:
        icerik = (metin or "").strip()
        if dosya:
            icerik += "\n\n" + await _ek_dosya_metni(dosya)
        if not icerik:
            await interaction.response.send_message("Metin yaz veya dosya ekle.", ephemeral=True)
            return
        await _ai_tek_istek(interaction, "Asagidaki metni ana fikirleri, onemli ayrintilari ve sonucu koruyarak Turkce ozetle.", icerik, "Ozet")
    except Exception as exc:
        await interaction.response.send_message(str(exc), ephemeral=True)

@tree.command(name="cevir", description="Metni istedigin dile cevirir; uzun metin icin dosya ekle.")
@app_commands.describe(hedef_dil="Ornek: Ingilizce, Azerbaycanca, Almanca", metin="Cevrilecek kisa metin", dosya="Uzun metin dosyasi")
async def cevir(interaction: discord.Interaction, hedef_dil: str, metin: str = None, dosya: discord.Attachment = None):
    try:
        icerik = (metin or "").strip()
        if dosya:
            icerik += "\n\n" + await _ek_dosya_metni(dosya)
        if not icerik:
            await interaction.response.send_message("Metin veya dosya gerekli.", ephemeral=True)
            return
        await _ai_tek_istek(interaction, f"Asagidaki metni anlamini ve tonunu koruyarak {hedef_dil} diline cevir. Aciklama ekleme.", icerik, "Ceviri")
    except Exception as exc:
        await interaction.response.send_message(str(exc), ephemeral=True)

@tree.command(name="kodincele", description="Kod dosyasini analiz eder, hata ve iyilestirme onerileri verir.")
@app_commands.describe(dosya="PY/JS/TS/JSON/TXT kod dosyasi", soru="Ozellikle incelememi istedigin konu")
async def kodincele(interaction: discord.Interaction, dosya: discord.Attachment, soru: str = "Genel kod incelemesi yap"):
    try:
        metin = await _ek_dosya_metni(dosya, {".py", ".js", ".ts", ".json", ".txt", ".java", ".html", ".css"}, 200_000)
        await _ai_tek_istek(interaction, "Bir yazilim muhendisi gibi kodu incele. Kritik hatalari, guvenlik risklerini ve duzeltme onerilerini sirala. Kodun tamamini gereksiz yere yeniden yazma. Kullanici istegi: " + soru, metin, "Kod incelemesi")
    except Exception as exc:
        await interaction.response.send_message(str(exc), ephemeral=True)

@tree.command(name="sorucevap", description="Yapay zekaya tek seferlik soru sorar; gecmis tutmaz.")
@app_commands.describe(soru="Sorun")
async def sorucevap(interaction: discord.Interaction, soru: str):
    await _ai_tek_istek(interaction, "Kullanici sorusunu dogrudan ve anlasilir bicimde cevapla.", soru, "Cevap")

@tree.command(name="rastgele", description="Belirtilen aralikta rastgele tam sayi uretir.")
async def rastgele(interaction: discord.Interaction,
                   minimum: app_commands.Range[int, -1_000_000_000, 1_000_000_000],
                   maksimum: app_commands.Range[int, -1_000_000_000, 1_000_000_000]):
    if minimum > maksimum:
        await interaction.response.send_message("Minimum maksimumdan buyuk olamaz.", ephemeral=True)
        return
    await interaction.response.send_message(f"🎲 Sonuc: **{random.randint(minimum, maksimum)}**")

@tree.command(name="yuzde", description="Bir sayinin yuzdesini hesaplar.")
async def yuzde(interaction: discord.Interaction, sayi: float, oran: float):
    if not math.isfinite(sayi) or not math.isfinite(oran) or abs(sayi) > 1e15 or abs(oran) > 1e6:
        await interaction.response.send_message("Gecerli ve makul sayilar gir.", ephemeral=True)
        return
    await interaction.response.send_message(f"🧮 {sayi:g} sayisinin %{oran:g}'i: **{sayi * oran / 100:g}**")

@tree.command(name="birim", description="Yaygin uzunluk, agirlik ve sicaklik birimlerini donusturur.")
@app_commands.describe(deger="Donusturulecek deger", kaynak="m, km, cm, mm, kg, g, lb, c, f", hedef="Donusum hedefi")
async def birim(interaction: discord.Interaction, deger: float, kaynak: str, hedef: str):
    kaynak, hedef = kaynak.lower().strip(), hedef.lower().strip()
    gruplar = {
        "uzunluk": {"m": 1, "km": 1000, "cm": .01, "mm": .001, "mi": 1609.344, "ft": .3048},
        "agirlik": {"kg": 1, "g": .001, "mg": .000001, "lb": .45359237},
    }
    sonuc = None
    for grup in gruplar.values():
        if kaynak in grup and hedef in grup:
            sonuc = deger * grup[kaynak] / grup[hedef]
            break
    if kaynak == "c" and hedef == "f":
        sonuc = deger * 9 / 5 + 32
    elif kaynak == "f" and hedef == "c":
        sonuc = (deger - 32) * 5 / 9
    if sonuc is None or not math.isfinite(deger):
        await interaction.response.send_message("Bu birim donusumu desteklenmiyor.", ephemeral=True)
        return
    await interaction.response.send_message(f"📐 **{deger:g} {kaynak} = {sonuc:.6g} {hedef}**")

@tree.command(name="metinara", description="Sunucuda erisebildigin son mesajlarda kelime arar.")
@app_commands.describe(aranan="Aranacak kelime veya ifade", adet="Taranacak mesaj sayisi (1-100)")
async def metinara(interaction: discord.Interaction, aranan: str,
                   adet: app_commands.Range[int, 1, 100] = 50):
    if not interaction.channel or not hasattr(interaction.channel, "history"):
        await interaction.response.send_message("Bu kanalda arama yapilamiyor.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True, thinking=True)
    bulunan = []
    try:
        async for msg in interaction.channel.history(limit=adet):
            if aranan.casefold() in msg.content.casefold():
                temiz = msg.content.replace("```", "` ` `")
                bulunan.append(f"• {msg.author.display_name}: {temiz[:180]} ([mesaj]({msg.jump_url}))")
                if len(bulunan) >= 10:
                    break
        await interaction.followup.send(
            ("Bulunan mesajlar:\n" + "\n".join(bulunan)) if bulunan else "Eslesen mesaj bulunamadi.",
            ephemeral=True, allowed_mentions=discord.AllowedMentions.none()
        )
    except discord.Forbidden:
        await interaction.followup.send("Mesaj gecmisini okuma iznim yok.", ephemeral=True)

@tree.command(name="kanallar", description="Sunucudaki metin ve ses kanallarini listeler.")
async def kanallar(interaction: discord.Interaction):
    if not interaction.guild:
        await interaction.response.send_message("Sunucuda kullanilabilir.", ephemeral=True)
        return
    metinler = [f"#{c.name}" for c in interaction.guild.text_channels]
    sesler = [f"🔊 {c.name}" for c in interaction.guild.voice_channels]
    cikti = "**Metin kanallari**\n" + (", ".join(metinler) or "Yok")
    cikti += "\n\n**Ses kanallari**\n" + (", ".join(sesler) or "Yok")
    await uzun_mesaj_gonder(interaction, cikti, ephemeral=True, baslik="Kanal listesi")

@tree.command(name="roller", description="Sunucudaki rolleri listeler.")
async def roller(interaction: discord.Interaction):
    if not interaction.guild:
        await interaction.response.send_message("Sunucuda kullanilabilir.", ephemeral=True)
        return
    liste = [f"{r.mention} — {len(r.members)} uye" for r in reversed(interaction.guild.roles) if r.name != "@everyone"]
    await uzun_mesaj_gonder(interaction, "\n".join(liste) or "Rol bulunamadi.", ephemeral=True, baslik="Sunucu rolleri")

@tree.command(name="emojiler", description="Sunucunun ozel emojilerini listeler.")
async def emojiler(interaction: discord.Interaction):
    if not interaction.guild:
        await interaction.response.send_message("Sunucuda kullanilabilir.", ephemeral=True)
        return
    liste = [f"{e} `:{e.name}:`" for e in interaction.guild.emojis]
    await uzun_mesaj_gonder(interaction, "\n".join(liste) or "Ozel emoji yok.", ephemeral=True, baslik="Sunucu emojileri")

@tree.command(name="uyesayisi", description="Sunucunun uye ve durum sayilarini gosterir.")
async def uyesayisi(interaction: discord.Interaction):
    g = interaction.guild
    if not g:
        await interaction.response.send_message("Sunucuda kullanilabilir.", ephemeral=True)
        return
    online = sum(1 for m in g.members if m.status != discord.Status.offline)
    botlar = sum(1 for m in g.members if m.bot)
    embed = discord.Embed(title=f"👥 {g.name} uye istatistikleri", color=discord.Color.blurple())
    embed.add_field(name="Toplam uye", value=str(g.member_count or len(g.members)))
    embed.add_field(name="Bot", value=str(botlar))
    embed.add_field(name="Cevrimici (cache)", value=str(online))
    embed.set_footer(text="Cevrimici sayisi Discord onbellek verisidir.")
    await interaction.response.send_message(embed=embed)

@tree.command(name="profil", description="Kendi veya secilen kullanicinin temel profilini gosterir.")
async def profil(interaction: discord.Interaction, kullanici: discord.Member = None):
    m = kullanici or interaction.user
    e = discord.Embed(title=f"✨ {m.display_name}", color=discord.Color.blurple())
    e.set_thumbnail(url=m.display_avatar.url)
    e.description = f"{m.mention}\nHesap: {discord.utils.format_dt(m.created_at, 'R')}"
    if isinstance(m, discord.Member):
        e.add_field(name="Sunucuya katilis", value=discord.utils.format_dt(m.joined_at, "R") if m.joined_at else "Bilinmiyor")
        e.add_field(name="En ust rol", value=m.top_role.mention)
        e.add_field(name="Rol sayisi", value=str(max(0, len(m.roles)-1)))
    await interaction.response.send_message(embed=e)

@tree.command(name="ship", description="Iki kullanici arasinda eglenceli uyum puani uretir.")
async def ship(interaction: discord.Interaction, kisi1: discord.Member, kisi2: discord.Member):
    seed = f"{min(kisi1.id,kisi2.id)}:{max(kisi1.id,kisi2.id)}:{interaction.guild_id}"
    puan = int(hashlib.sha256(seed.encode()).hexdigest()[:8], 16) % 101
    cubuk = "💗" * (puan // 10) + "🤍" * (10 - puan // 10)
    await interaction.response.send_message(f"💞 {kisi1.mention} × {kisi2.mention}\n{cubuk}\n**Eglence puani: %{puan}**")

@tree.command(name="gununsozu", description="Rastgele kisa bir motivasyon sozu gosterir.")
async def gununsozu(interaction: discord.Interaction):
    sozler = [
        "Kucuk adimlar da ilerlemedir.",
        "Merak etmek ogrenmenin baslangicidir.",
        "Bugun ogrendigin bir sey yarin isine yarayabilir.",
        "Duzenli emek, zamanla buyuk sonuclar getirir.",
        "Hata yapmak, gelisme surecinin bir parcasidir.",
        "Baslamak, mukemmel zamani beklemekten iyidir."
    ]
    await interaction.response.send_message(f"💡 {random.choice(sozler)}")

@tree.command(name="kullaniciid", description="Kullanici veya rol ID bilgisini gosterir.")
async def kullaniciid(interaction: discord.Interaction, kullanici: discord.User = None):
    kisi = kullanici or interaction.user
    await interaction.response.send_message(f"`{kisi.id}`", ephemeral=True)

@tree.command(name="zaman", description="UTC ve sunucu saatini gosterir.")
async def zaman(interaction: discord.Interaction):
    now = datetime.now(timezone.utc)
    await interaction.response.send_message(
        f"🕒 UTC: **{now.strftime('%d.%m.%Y %H:%M:%S')}**\n"
        f"Unix: `{int(now.timestamp())}`\nDiscord: <t:{int(now.timestamp())}:F>"
    )

@tree.command(name="geri_sayim", description="Belirttigin saniyeden geri sayim baslatir.")
async def geri_sayim(interaction: discord.Interaction, saniye: app_commands.Range[int, 3, 60]):
    await interaction.response.send_message(f"⏳ Geri sayim basladi: **{saniye} saniye**")
    for kalan in range(saniye-1, 0, -1):
        await asyncio.sleep(1)
        if kalan in {10, 5, 3, 2, 1}:
            try:
                await interaction.edit_original_response(content=f"⏳ **{kalan}** saniye kaldi!")
            except discord.HTTPException:
                break
    try:
        await interaction.edit_original_response(content="🔔 Sure doldu!")
    except discord.HTTPException:
        pass

@tree.command(name="yazi", description="Metni bot araciligiyla gonderir (mentionler kapali).")
@app_commands.describe(metin="Gonderilecek metin (uzun metin dosya olarak yuklenebilir)")
async def yazi(interaction: discord.Interaction, metin: str):
    if not interaction.user.guild_permissions.manage_messages:
        await interaction.response.send_message("Bu komut icin Mesajlari Yonet izni gerekli.", ephemeral=True)
        return
    await uzun_mesaj_gonder(interaction, metin, baslik="Mesaj")

@tree.command(name="oner", description="Bot gelistirmesi icin onerini gelistirici kanalina iletir.")
@app_commands.describe(oneri="Onerin")
async def oner(interaction: discord.Interaction, oneri: str):
    hedef_id = os.environ.get("SUGGESTION_CHANNEL_ID")
    if not hedef_id:
        await interaction.response.send_message("SUGGESTION_CHANNEL_ID ayarlanmamis. Sunucu yoneticisi kanal ID'sini eklemeli.", ephemeral=True)
        return
    kanal = interaction.client.get_channel(int(hedef_id))
    if kanal is None:
        try:
            kanal = await interaction.client.fetch_channel(int(hedef_id))
        except Exception:
            kanal = None
    if kanal is None or not hasattr(kanal, "send"):
        await interaction.response.send_message("Oneri kanali bulunamadi.", ephemeral=True)
        return
    embed = discord.Embed(title="💡 Yeni onerı", description=oneri[:4000], color=discord.Color.gold())
    embed.set_footer(text=f"Gonderen: {interaction.user} • ID: {interaction.user.id}")
    msg = await kanal.send(embed=embed, allowed_mentions=discord.AllowedMentions.none())
    for emoji in ("👍", "👎"):
        try:
            await msg.add_reaction(emoji)
        except discord.HTTPException:
            pass
    await interaction.response.send_message("Onerin iletildi, tesekkurler!", ephemeral=True)

@tree.command(name="yazisay", description="Bir metindeki kelime ve karakter sayisini hesaplar.")
async def yazisay(interaction: discord.Interaction, metin: str):
    await interaction.response.send_message(
        f"Karakter: **{len(metin)}**\nKelime: **{len(metin.split())}**\nSatir: **{len(metin.splitlines()) or 1}**",
        ephemeral=True
    )

@tree.command(name="terscevir", description="Metni tersten yazar.")
async def terscevir(interaction: discord.Interaction, metin: str):
    await uzun_mesaj_gonder(interaction, metin[::-1], ephemeral=True, baslik="Ters metin")

@tree.command(name="buyukharf", description="Metni buyuk harfe donusturur.")
async def buyukharf(interaction: discord.Interaction, metin: str):
    await uzun_mesaj_gonder(interaction, metin.upper(), ephemeral=True)

@tree.command(name="kucukharf", description="Metni kucuk harfe donusturur.")
async def kucukharf(interaction: discord.Interaction, metin: str):
    await uzun_mesaj_gonder(interaction, metin.lower(), ephemeral=True)

@tree.command(name="emojiara", description="Unicode emoji adiyla ilgili hizli arama yapar.")
async def emojiara(interaction: discord.Interaction, kelime: str):
    havuz = {
        "mutlu": "😀 😁 😄 😊 🙂 🥳",
        "uzgun": "😔 😢 🙁 😞",
        "kalp": "❤️ 🧡 💛 💚 💙 💜 🖤 🤍",
        "oyun": "🎮 🕹️ 🏆 🎲",
        "hayvan": "🐶 🐱 🐼 🦊 🐸 🐵",
        "yemek": "🍕 🍔 🍟 🍓 🍰 🍩",
        "hava": "☀️ 🌤️ 🌧️ ⛈️ ❄️ 🌈",
        "spor": "⚽ 🏀 🏐 🎾 🏓 🏆"
    }
    eslesen = [v for k,v in havuz.items() if kelime.casefold() in k or k in kelime.casefold()]
    await interaction.response.send_message(eslesen[0] if eslesen else "Eslesen emoji kategorisi yok.", ephemeral=True)



# ============================================================
# TEK DOSYA BIRLESTIRME: MODUL KAYNAKLARI
# Tum ozellik modulleri asagida dogrudan bu dosyaya gomulmustur.
# ============================================================


# ===== INLINE: achievement_features.py =====
"""Persistent achievements, activity profiles and daily rewards.
Uses the existing PostgreSQL context manager passed by main.py.
"""
import asyncio
from datetime import datetime, timezone, date, timedelta
import discord
from discord import app_commands

_SCHEMA_READY = False

ACHIEVEMENTS = {
    "first_message": ("İlk Adım", "İlk mesaj aktivitesi kaydedildi.", "💬"),
    "chat_100": ("Sohbet Ustası", "100 mesajlık aktiviteye ulaştın.", "🗣️"),
    "chat_1000": ("Sohbet Efsanesi", "1000 mesajlık aktiviteye ulaştın.", "📣"),
    "voice_60": ("Sesli Misafir", "60 dakika ses aktivitesi.", "🎧"),
    "voice_600": ("Sesli Müdavim", "600 dakika ses aktivitesi.", "🎙️"),
    "daily_7": ("İstikrarlı", "7 günlük giriş serisi.", "🔥"),
    "daily_30": ("Alışkanlık", "30 günlük giriş serisi.", "🏅"),
    "rep_10": ("Sevilen Üye", "10 itibar puanı.", "⭐"),
    "rep_100": ("Topluluk Yıldızı", "100 itibar puanı.", "🌟"),
    "level_10": ("Yükselen", "10. seviyeye ulaştın.", "🚀"),
}

def _schema(db):
    global _SCHEMA_READY
    if _SCHEMA_READY:
        return
    with db() as (_, cur):
        cur.execute("""CREATE TABLE IF NOT EXISTS member_activity(
            guild_id TEXT NOT NULL,user_id TEXT NOT NULL,
            messages BIGINT NOT NULL DEFAULT 0,
            voice_minutes BIGINT NOT NULL DEFAULT 0,
            reputation BIGINT NOT NULL DEFAULT 0,
            daily_streak INTEGER NOT NULL DEFAULT 0,
            last_daily DATE,
            daily_balance BIGINT NOT NULL DEFAULT 0,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY(guild_id,user_id))""")
        cur.execute("""CREATE TABLE IF NOT EXISTS member_achievements(
            guild_id TEXT NOT NULL,user_id TEXT NOT NULL,
            achievement_key TEXT NOT NULL,unlocked_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY(guild_id,user_id,achievement_key))""")
        cur.execute("""CREATE TABLE IF NOT EXISTS activity_daily(
            guild_id TEXT NOT NULL,user_id TEXT NOT NULL,activity_date DATE NOT NULL,
            messages INTEGER NOT NULL DEFAULT 0,voice_minutes INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(guild_id,user_id,activity_date))""")
        cur.execute("CREATE INDEX IF NOT EXISTS idx_activity_rank ON member_activity(guild_id,messages DESC,voice_minutes DESC)")
    _SCHEMA_READY = True

def _ensure(db,g,u):
    _schema(db)
    with db() as (_,cur):
        cur.execute("INSERT INTO member_activity(guild_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(str(g),str(u)))

def _profile(db,g,u):
    _ensure(db,g,u)
    with db() as (_,cur):
        cur.execute("""SELECT messages,voice_minutes,reputation,daily_streak,
            last_daily,daily_balance,updated_at FROM member_activity
            WHERE guild_id=%s AND user_id=%s""",(str(g),str(u)))
        row=cur.fetchone()
        cur.execute("""SELECT achievement_key,unlocked_at FROM member_achievements
            WHERE guild_id=%s AND user_id=%s ORDER BY unlocked_at DESC""",(str(g),str(u)))
        badges=cur.fetchall()
        return row,badges

def _award(db,g,u,amount):
    _ensure(db,g,u)
    with db() as (_,cur):
        cur.execute("""UPDATE member_activity SET reputation=GREATEST(0,reputation+%s),
            updated_at=NOW() WHERE guild_id=%s AND user_id=%s RETURNING reputation""",
            (int(amount),str(g),str(u)))
        return int(cur.fetchone()[0])

def _daily(db,g,u):
    _ensure(db,g,u)
    today=date.today()
    with db() as (_,cur):
        cur.execute("SELECT last_daily,daily_streak,daily_balance FROM member_activity WHERE guild_id=%s AND user_id=%s FOR UPDATE",(str(g),str(u)))
        last,streak,balance=cur.fetchone()
        if last==today:return None
        streak=(int(streak)+1) if last==today-timedelta(days=1) else 1
        reward=min(100+streak*5,300)
        cur.execute("""UPDATE member_activity SET last_daily=%s,daily_streak=%s,
            daily_balance=daily_balance+%s,updated_at=NOW()
            WHERE guild_id=%s AND user_id=%s RETURNING daily_balance""",
            (today,streak,reward,str(g),str(u)))
        return reward,streak,int(cur.fetchone()[0])

def _rank(db,g,limit=10):
    _schema(db)
    with db() as (_,cur):
        cur.execute("""SELECT user_id,messages,voice_minutes,reputation,daily_streak
            FROM member_activity WHERE guild_id=%s
            ORDER BY reputation DESC,messages DESC,voice_minutes DESC LIMIT %s""",
            (str(g),int(limit)))
        return cur.fetchall()

def _unlock(db,g,u,key):
    if key not in ACHIEVEMENTS:return False
    _schema(db)
    with db() as (_,cur):
        cur.execute("""INSERT INTO member_achievements(guild_id,user_id,achievement_key)
            VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING achievement_key""",
            (str(g),str(u),key))
        return cur.fetchone() is not None

def _record_message(db,g,u):
    _ensure(db,g,u)
    today=date.today()
    with db() as (_,cur):
        cur.execute("""UPDATE member_activity SET messages=messages+1,updated_at=NOW()
            WHERE guild_id=%s AND user_id=%s RETURNING messages""",(str(g),str(u)))
        total=int(cur.fetchone()[0])
        cur.execute("""INSERT INTO activity_daily(guild_id,user_id,activity_date,messages)
            VALUES(%s,%s,%s,1) ON CONFLICT(guild_id,user_id,activity_date)
            DO UPDATE SET messages=activity_daily.messages+1""",(str(g),str(u),today))
    if total==1:_unlock(db,g,u,"first_message")
    if total>=100:_unlock(db,g,u,"chat_100")
    if total>=1000:_unlock(db,g,u,"chat_1000")

def _record_voice(db,g,u,minutes):
    _ensure(db,g,u)
    with db() as (_,cur):
        cur.execute("""UPDATE member_activity SET voice_minutes=voice_minutes+%s,updated_at=NOW()
            WHERE guild_id=%s AND user_id=%s RETURNING voice_minutes""",(int(minutes),str(g),str(u)))
        total=int(cur.fetchone()[0])
        cur.execute("""INSERT INTO activity_daily(guild_id,user_id,activity_date,voice_minutes)
            VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id,user_id,activity_date)
            DO UPDATE SET voice_minutes=activity_daily.voice_minutes+EXCLUDED.voice_minutes""",
            (str(g),str(u),date.today(),int(minutes)))
    if total>=60:_unlock(db,g,u,"voice_60")
    if total>=600:_unlock(db,g,u,"voice_600")

def _badge_progress(db,g,u):
    row,_=_profile(db,g,u)
    messages,voice,rep,streak=row[0],row[1],row[2],row[3]
    checks=[]
    for key,threshold,current in (
        ("chat_100",100,messages),("chat_1000",1000,messages),
        ("voice_60",60,voice),("voice_600",600,voice),
        ("rep_10",10,rep),("rep_100",100,rep),
        ("daily_7",7,streak),("daily_30",30,streak)):
        checks.append((key,int(current)>=threshold,int(current),threshold))
    return checks

def _refresh_thresholds(db,g,u):
    row,_=_profile(db,g,u)
    checks={"chat_100":row[0]>=100,"chat_1000":row[0]>=1000,
            "voice_60":row[1]>=60,"voice_600":row[1]>=600,
            "rep_10":row[2]>=10,"rep_100":row[2]>=100,
            "daily_7":row[3]>=7,"daily_30":row[3]>=30}
    unlocked=[]
    for key,yes in checks.items():
        if yes and _unlock(db,g,u,key):unlocked.append(key)
    return unlocked

def register_achievement_commands(tree,client,db):
    async def guard(it):
        if it.guild is None:
            await it.response.send_message("Bu komut sunucuda kullanılabilir.",ephemeral=True)
            return False
        try:
            await asyncio.to_thread(_schema,db)
            return True
        except Exception as exc:
            print("Achievement DB:",type(exc).__name__,str(exc))
            await it.response.send_message("İstatistik veritabanına erişilemedi.",ephemeral=True)
            return False

    @tree.command(name="basarimlar",description="Açtığın rozetleri ve başarımları görüntüle.")
    async def achievements(it:discord.Interaction,uye:discord.Member=None):
        if not await guard(it):return
        target=uye or it.user
        row,badges=await asyncio.to_thread(_profile,db,it.guild.id,target.id)
        em=discord.Embed(title=f"🏆 {target.display_name} · Başarımlar",color=discord.Color.gold())
        if not badges:
            em.description="Henüz rozet açılmamış. Aktif oldukça yeni rozetler kazanırsın."
        else:
            lines=[]
            for key,_ in badges[:20]:
                title,desc,emoji=ACHIEVEMENTS.get(key,(key,"Başarım","🏅"))
                lines.append(f"{emoji} **{title}** — {desc}")
            em.description="\n".join(lines)
        em.set_thumbnail(url=target.display_avatar.url)
        await it.response.send_message(embed=em)

    @tree.command(name="aktiviteprofil",description="Mesaj, ses, itibar ve seri istatistiklerini göster.")
    async def activityprofile(it:discord.Interaction,uye:discord.Member=None):
        if not await guard(it):return
        target=uye or it.user
        row,badges=await asyncio.to_thread(_profile,db,it.guild.id,target.id)
        em=discord.Embed(title=f"📈 {target.display_name} · Aktivite",color=discord.Color.blurple())
        em.set_thumbnail(url=target.display_avatar.url)
        em.add_field(name="Mesaj",value=f"{row[0]:,}",inline=True)
        em.add_field(name="Ses",value=f"{row[1]:,} dakika",inline=True)
        em.add_field(name="İtibar",value=f"{row[2]:,}",inline=True)
        em.add_field(name="Giriş serisi",value=f"{row[3]} gün",inline=True)
        em.add_field(name="Rozet",value=str(len(badges)),inline=True)
        em.add_field(name="Günlük puan",value=f"{row[5]:,}",inline=True)
        await it.response.send_message(embed=em)

    @tree.command(name="gunlukodul",description="Her gün giriş yaparak günlük puan kazan.")
    async def daily_reward(it:discord.Interaction):
        if not await guard(it):return
        result=await asyncio.to_thread(_daily,db,it.guild.id,it.user.id)
        if result is None:
            await it.response.send_message("Bugünkü ödülünü zaten aldın. Yarın tekrar gel!",ephemeral=True)
            return
        reward,streak,balance=result
        await asyncio.to_thread(_refresh_thresholds,db,it.guild.id,it.user.id)
        await it.response.send_message(f"🎁 **+{reward} puan** kazandın! Seri: **{streak} gün** · Bakiye: **{balance}**",ephemeral=True)

    @tree.command(name="itibarver",description="Bir üyeye günlük topluluk itibarı ver.")
    async def give_rep(it:discord.Interaction,uye:discord.Member):
        if not await guard(it):return
        if uye.bot or uye.id==it.user.id:
            await it.response.send_message("Kendine veya botlara itibar veremezsin.",ephemeral=True);return
        today=date.today()
        def do():
            _schema(db)
            with db() as (_,cur):
                cur.execute("""CREATE TABLE IF NOT EXISTS reputation_gifts(
                    guild_id TEXT,sender_id TEXT,target_id TEXT,gift_date DATE,
                    PRIMARY KEY(guild_id,sender_id,gift_date))""")
                cur.execute("""INSERT INTO reputation_gifts(guild_id,sender_id,target_id,gift_date)
                    VALUES(%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING target_id""",
                    (str(it.guild.id),str(it.user.id),str(uye.id),today))
                if not cur.fetchone():return False,None
                cur.execute("""INSERT INTO member_activity(guild_id,user_id,reputation)
                    VALUES(%s,%s,1) ON CONFLICT(guild_id,user_id)
                    DO UPDATE SET reputation=member_activity.reputation+1,updated_at=NOW()
                    RETURNING reputation""",(str(it.guild.id),str(uye.id)))
                return True,int(cur.fetchone()[0])
        ok,total=await asyncio.to_thread(do)
        if not ok:
            await it.response.send_message("Bugün zaten itibar verdin.",ephemeral=True);return
        await asyncio.to_thread(_refresh_thresholds,db,it.guild.id,uye.id)
        await it.response.send_message(f"⭐ {uye.mention} üyesine itibar verdin. Yeni puan: **{total}**")

    @tree.command(name="basarimsiralama",description="Sunucunun itibar ve başarı sıralamasını göster.")
    async def achievement_rank(it:discord.Interaction):
        if not await guard(it):return
        rows=await asyncio.to_thread(_rank,db,it.guild.id,10)
        if not rows:
            await it.response.send_message("Henüz aktivite verisi yok.",ephemeral=True);return
        lines=[]
        for index,r in enumerate(rows,1):
            member=it.guild.get_member(int(r[0]))
            name=member.display_name if member else f"Üye {r[0]}"
            lines.append(f"**{index}.** {name} — ⭐ {r[3]} · 💬 {r[1]} · 🎧 {r[2]} dk")
        em=discord.Embed(title="🏆 Topluluk sıralaması",description="\n".join(lines),color=discord.Color.gold())
        await it.response.send_message(embed=em)

    @tree.command(name="basarimilerleme",description="Henüz açmadığın rozetlerin ilerlemesini gör.")
    async def achievement_progress(it:discord.Interaction):
        if not await guard(it):return
        await asyncio.to_thread(_refresh_thresholds,db,it.guild.id,it.user.id)
        row,_=await asyncio.to_thread(_profile,db,it.guild.id,it.user.id)
        checks=await asyncio.to_thread(_badge_progress,db,it.guild.id,it.user.id)
        lines=[]
        for key,done,current,goal in checks:
            title,_,emoji=ACHIEVEMENTS[key]
            percent=min(100,int(current*100/goal))
            lines.append(f"{emoji} **{title}** — {current}/{goal} (%{percent}) {'✅' if done else '▫️'}")
        await it.response.send_message("\n".join(lines),ephemeral=True)

    @tree.command(name="gunlukaktivite",description="Son 7 günün kişisel aktivite özetini göster.")
    async def weekly_activity(it:discord.Interaction):
        if not await guard(it):return
        def read():
            _schema(db)
            with db() as (_,cur):
                cur.execute("""SELECT activity_date,messages,voice_minutes FROM activity_daily
                    WHERE guild_id=%s AND user_id=%s AND activity_date>=%s
                    ORDER BY activity_date DESC""",(str(it.guild.id),str(it.user.id),date.today()-timedelta(days=6)))
                return cur.fetchall()
        rows=await asyncio.to_thread(read)
        days={r[0]:(r[1],r[2]) for r in rows}
        lines=[]
        for offset in range(6,-1,-1):
            d=date.today()-timedelta(days=offset);m,v=days.get(d,(0,0))
            lines.append(f"**{d.strftime('%d.%m')}** — 💬 {m} mesaj · 🎧 {v} dk")
        await it.response.send_message("\n".join(lines),ephemeral=True)

    async def on_message(message):
        if message.guild is None or message.author.bot:return
        try:
            await asyncio.to_thread(_record_message,db,message.guild.id,message.author.id)
        except Exception as exc:
            print("Activity message event:",type(exc).__name__,str(exc))

    # discord.Client sinifinda add_listener() metodu yoktur (bu metod commands.Bot'a aittir).
    # Var olan on_message olayini koruyup aktivite kaydini ayni olay akisina ekle.
    _previous_on_message = getattr(client, "on_message", None)
    if _previous_on_message is None:
        client.event(on_message)
    else:
        async def _combined_on_message(message):
            try:
                await _previous_on_message(message)
            finally:
                await on_message(message)
        client.event(_combined_on_message)
    return True


# ===== INLINE: analytics_extensions.py =====
"""Additional analytics commands attached to the existing statistics group."""
import discord
def register_analytics_extensions(tree,client,db_cursor):
    group=tree.get_command("istatistik")
    if group is None: raise RuntimeError("istatistik grubu bulunamadı")
    @group.command(name="haftalik",description="Son yedi günün günlük mesaj grafiğini göster.")
    async def weekly(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT day,message_count FROM si_message_daily WHERE guild_id=%s AND user_id=%s AND day>=CURRENT_DATE-6 ORDER BY day",(interaction.guild_id,target.id))
            rows=cur.fetchall()
        values={day:count for day,count in rows}
        from datetime import date,timedelta
        days=[date.today()-timedelta(days=offset) for offset in range(6,-1,-1)]
        maximum=max([values.get(day,0) for day in days]+[1])
        lines=[]
        for day in days:
            count=values.get(day,0); bar="█"*round(count/maximum*12)
            lines.append(f"{day:%d.%m} {bar or '—'} {count}")
        embed=discord.Embed(title=f"📊 {target.display_name} haftalık aktivite",description="\n".join(lines),color=discord.Color.blurple())
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ekonomi",description="Sunucunun ekonomi dağılımını göster.")
    async def economy(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COALESCE(SUM(coins),0),COALESCE(AVG(coins),0),COALESCE(MAX(coins),0) FROM hub_wallets WHERE guild_id=%s",(interaction.guild_id,))
            users,total,average,maximum=cur.fetchone()
        embed=discord.Embed(title="💰 Ekonomi raporu",color=discord.Color.gold())
        embed.add_field(name="Cüzdan",value=str(users))
        embed.add_field(name="Toplam jeton",value=f"{total:,}".replace(",","."))
        embed.add_field(name="Ortalama",value=f"{average:,.1f}".replace(",","." ))
        embed.add_field(name="En yüksek bakiye",value=f"{maximum:,}".replace(",","."))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="itibar",description="Sunucunun itibar dağılımını göster.")
    async def reputation(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COALESCE(SUM(points),0),COALESCE(AVG(points),0) FROM rep_points WHERE guild_id=%s",(interaction.guild_id,))
            users,total,average=cur.fetchone()
        await interaction.response.send_message(f"🌟 İtibar raporu\nÜye: {users}\nToplam puan: {total}\nOrtalama: {average:.1f}",ephemeral=True)
    return True


# ===== INLINE: app_error_handler.py =====
"""Centralized application command error responses."""
import logging
import discord
from discord import app_commands
logger=logging.getLogger("discord_bot.commands")
def register_app_error_handler(tree):
    async def on_error(interaction,error):
        original=getattr(error,"original",error)
        if isinstance(error,app_commands.MissingPermissions):
            message="Bu komutu kullanmak için gerekli sunucu iznine sahip değilsin."
        elif isinstance(error,app_commands.BotMissingPermissions):
            message="Botun bu işlem için gerekli izni yok."
        elif isinstance(error,app_commands.CommandOnCooldown):
            message=f"Komut beklemede. {error.retry_after:.1f} saniye sonra tekrar dene."
        elif isinstance(error,app_commands.TransformerError):
            message="Girdiğin değerlerden biri geçerli biçimde değil."
        elif isinstance(error,app_commands.CheckFailure):
            message="Bu komutu kullanma koşullarını karşılamıyorsun."
        else:
            message="Komut çalıştırılırken beklenmeyen bir hata oluştu."
            logger.exception("Application command error",exc_info=original)
        try:
            if interaction.response.is_done():
                await interaction.followup.send(message,ephemeral=True)
            else:
                await interaction.response.send_message(message,ephemeral=True)
        except (discord.HTTPException,discord.InteractionResponded):
            logger.warning("Could not send command error response")
    tree.on_error=on_error
    return on_error


# ===== INLINE: archive_extensions.py =====
"""Extra personal archive utilities."""
import discord
def register_archive_extensions(tree,client,db_cursor):
    group=tree.get_command("arsivim")
    if group is None: raise RuntimeError("arsivim grubu bulunamadı")
    @group.command(name="arama",description="Arşivinde başlığa göre bağlantı ara.")
    async def search_links(interaction:discord.Interaction,kelime:str):
        term="%"+kelime.strip().replace("%","").replace("_","")[:60]+"%"
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,label,url FROM mc_bookmarks WHERE guild_id=%s AND user_id=%s AND label ILIKE %s ORDER BY id DESC LIMIT 10",(interaction.guild_id or 0,interaction.user.id,term))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen bağlantı yok.",ephemeral=True)
        await interaction.response.send_message("\n".join(f"#{i} {label}\n<{url}>" for i,label,url in rows),ephemeral=True)
    @group.command(name="kisayol_sil",description="Kayıtlı bir metin kısayolunu sil.")
    async def delete_shortcut(interaction:discord.Interaction,kisayol:str):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM mc_snippets WHERE guild_id=%s AND user_id=%s AND shortcut=%s RETURNING id",(interaction.guild_id or 0,interaction.user.id,kisayol.lower()))
            row=cur.fetchone()
        await interaction.response.send_message("Kısayol silindi." if row else "Kısayol bulunamadı.",ephemeral=True)
    return True


# ===== INLINE: automation_engine.py =====
"""Configurable non-moderation event automations."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ae_rules(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,event_name TEXT NOT NULL,action TEXT NOT NULL,channel_id BIGINT,role_id BIGINT,message TEXT NOT NULL DEFAULT '',enabled BOOLEAN NOT NULL DEFAULT TRUE,created_by BIGINT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS ae_rules_event ON ae_rules(guild_id,event_name,enabled);
CREATE TABLE IF NOT EXISTS ae_runs(id BIGSERIAL PRIMARY KEY,rule_id BIGINT NOT NULL REFERENCES ae_rules(id) ON DELETE CASCADE,user_id BIGINT,event_at TIMESTAMPTZ DEFAULT NOW(),status TEXT NOT NULL,detail TEXT NOT NULL DEFAULT '');
"""
ALLOWED_EVENTS={"member_join","member_leave","level_up","birthday"}
ALLOWED_ACTIONS={"send_message","add_role"}
def register_automation_engine(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    async def dispatch(guild_id,event_name,member,extra=None):
        if event_name not in ALLOWED_EVENTS: return
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,action,channel_id,role_id,message FROM ae_rules WHERE guild_id=%s AND event_name=%s AND enabled=TRUE",(guild_id,event_name))
            rules=cur.fetchall()
        for rule_id,action,channel_id,role_id,message in rules:
            status="skipped"; detail=""
            try:
                if action=="send_message" and channel_id:
                    channel=client.get_channel(channel_id)
                    if channel:
                        text=(message or "").replace("{user}",member.mention).replace("{name}",member.display_name[:80]).replace("{server}",member.guild.name[:100])
                        await channel.send(text[:1800],allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
                        status="done"
                    else: detail="channel_missing"
                elif action=="add_role" and role_id:
                    role=member.guild.get_role(role_id)
                    me=member.guild.me
                    if role and me and me.guild_permissions.manage_roles and role<me.top_role:
                        await member.add_roles(role,reason=f"Automation rule {rule_id}")
                        status="done"
                    else: detail="role_unavailable_or_hierarchy"
                else: detail="invalid_action_configuration"
            except (discord.Forbidden,discord.HTTPException) as exc:
                status="failed"; detail=type(exc).__name__
            with db_cursor() as (_,cur):
                cur.execute("INSERT INTO ae_runs(rule_id,user_id,status,detail) VALUES(%s,%s,%s,%s)",(rule_id,member.id,status,detail))
    @_client_listen("on_member_join")
    async def _auto_join(member): await dispatch(member.guild.id,"member_join",member)
    @_client_listen("on_member_remove")
    async def _auto_leave(member): await dispatch(member.guild.id,"member_leave",member)
    client.dispatch_community_automation=dispatch
    return True
def create_rule(db_cursor,guild_id,event_name,action,created_by,message="",channel_id=None,role_id=None):
    if event_name not in ALLOWED_EVENTS: raise ValueError("Olay türü geçersiz.")
    if action not in ALLOWED_ACTIONS: raise ValueError("Eylem türü geçersiz.")
    if action=="send_message" and not channel_id: raise ValueError("Mesaj eylemi için kanal gerekli.")
    if action=="add_role" and not role_id: raise ValueError("Rol eylemi için rol gerekli.")
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO ae_rules(guild_id,event_name,action,channel_id,role_id,message,created_by) VALUES(%s,%s,%s,%s,%s,%s,%s) RETURNING id",(guild_id,event_name,action,channel_id,role_id,str(message)[:1800],created_by))
        return cur.fetchone()[0]
def list_rules(db_cursor,guild_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT id,event_name,action,channel_id,role_id,enabled,created_at FROM ae_rules WHERE guild_id=%s ORDER BY id DESC",(guild_id,))
        return cur.fetchall()
def toggle_rule(db_cursor,guild_id,rule_id,enabled):
    with db_cursor() as (_,cur):
        cur.execute("UPDATE ae_rules SET enabled=%s WHERE id=%s AND guild_id=%s RETURNING id",(bool(enabled),rule_id,guild_id))
        return cur.fetchone() is not None
def delete_rule(db_cursor,guild_id,rule_id):
    with db_cursor() as (_,cur):
        cur.execute("DELETE FROM ae_rules WHERE id=%s AND guild_id=%s RETURNING id",(rule_id,guild_id))
        return cur.fetchone() is not None
def get_rule_history(db_cursor,guild_id,limit=30):
    limit=max(1,min(100,int(limit)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT r.id,r.event_name,r.action,r.status,r.detail,r.event_at FROM ae_runs r JOIN ae_rules a ON a.id=r.rule_id WHERE a.guild_id=%s ORDER BY r.id DESC LIMIT %s",(guild_id,limit))
        return cur.fetchall()


# ===== INLINE: background_automation.py =====
"""Background delivery service for scheduled reminders and calendar events."""
import asyncio
from datetime import datetime, timezone
import discord

DDL="""
CREATE TABLE IF NOT EXISTS ba_delivery_log(id BIGSERIAL PRIMARY KEY,kind TEXT NOT NULL,object_id BIGINT NOT NULL,delivered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),UNIQUE(kind,object_id));
CREATE INDEX IF NOT EXISTS ba_pending_reminders ON mt_reminders(due_at) WHERE sent=FALSE;
CREATE INDEX IF NOT EXISTS ba_pending_events ON ce_events(starts_at);
"""
def register_background_automation(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    async def deliver_due():
        await client.wait_until_ready()
        while not client.is_closed():
            try:
                with db_cursor() as (_,cur):
                    cur.execute("SELECT id,guild_id,user_id,channel_id,body FROM mt_reminders WHERE sent=FALSE AND due_at<=NOW() ORDER BY due_at LIMIT 30 FOR UPDATE SKIP LOCKED")
                    reminders=cur.fetchall()
                    for row in reminders:
                        cur.execute("UPDATE mt_reminders SET sent=TRUE WHERE id=%s",(row[0],))
                        cur.execute("INSERT INTO ba_delivery_log(kind,object_id) VALUES('reminder',%s) ON CONFLICT DO NOTHING",(row[0],))
                for rid,gid,uid,cid,body in reminders:
                    channel=client.get_channel(cid)
                    if channel:
                        try: await channel.send(f"⏰ <@{uid}> hatırlatıcın: {body}",allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
                        except (discord.Forbidden,discord.HTTPException): pass
                await asyncio.sleep(20)
            except asyncio.CancelledError: raise
            except Exception as exc:
                print(f"[automation] reminder delivery error: {exc}")
                await asyncio.sleep(30)
    async def announce_upcoming():
        await client.wait_until_ready()
        while not client.is_closed():
            try:
                with db_cursor() as (_,cur):
                    cur.execute("SELECT e.id,e.guild_id,e.channel_id,e.title,e.details,e.starts_at FROM ce_events e LEFT JOIN ba_delivery_log d ON d.kind='event' AND d.object_id=e.id WHERE d.id IS NULL AND e.starts_at<=NOW()+INTERVAL '15 minutes' AND e.starts_at>NOW()-INTERVAL '5 minutes' ORDER BY e.starts_at LIMIT 20 FOR UPDATE OF e SKIP LOCKED")
                    rows=cur.fetchall()
                    for row in rows:
                        cur.execute("INSERT INTO ba_delivery_log(kind,object_id) VALUES('event',%s) ON CONFLICT DO NOTHING",(row[0],))
                for eid,gid,cid,title,details,starts in rows:
                    channel=client.get_channel(cid)
                    if channel:
                        embed=discord.Embed(title="📅 Etkinlik başlıyor",description=f"**{title}**\n{details or ''}",color=discord.Color.green())
                        embed.add_field(name="Başlangıç",value=discord.utils.format_dt(starts,style="R"))
                        try: await channel.send(embed=embed)
                        except (discord.Forbidden,discord.HTTPException): pass
                await asyncio.sleep(60)
            except asyncio.CancelledError: raise
            except Exception as exc:
                print(f"[automation] event delivery error: {exc}")
                await asyncio.sleep(60)
    @_client_listen("on_ready")
    async def start_automation():
        if not getattr(client,"_background_automation_started",False):
            client._background_automation_started=True
            client.loop.create_task(deliver_due())
            client.loop.create_task(announce_upcoming())
    return True


# ===== INLINE: bot_observability.py =====
"""Structured diagnostics, bounded metrics and periodic health reporting."""
import asyncio
import logging
import time
from collections import Counter,deque
from datetime import datetime,timezone
import discord

class Metrics:
    def __init__(self,window=300):
        self.window=max(30,int(window))
        self.counters=Counter()
        self.samples={}
        self.started_at=time.monotonic()
    def increment(self,name,amount=1):
        self.counters[str(name)]+=int(amount)
        return self.counters[str(name)]
    def observe(self,name,value):
        queue=self.samples.setdefault(str(name),deque(maxlen=1000))
        queue.append((time.monotonic(),float(value)))
        self._prune(queue)
    def _prune(self,queue):
        cutoff=time.monotonic()-self.window
        while queue and queue[0][0]<cutoff: queue.popleft()
    def snapshot(self):
        result={"uptime_seconds":int(time.monotonic()-self.started_at),"counters":dict(self.counters),"gauges":{}}
        for name,queue in self.samples.items():
            self._prune(queue)
            values=[value for _,value in queue]
            if values:
                result["gauges"][name]={"count":len(values),"average":sum(values)/len(values),"maximum":max(values)}
        return result
    def reset(self):
        self.counters.clear()
        self.samples.clear()
        self.started_at=time.monotonic()

class RateLimitedLogger:
    def __init__(self,logger=None,interval=10):
        self.logger=logger or logging.getLogger("discord_bot")
        self.interval=max(1,float(interval))
        self.last={}
        self.suppressed=Counter()
    def log(self,level,key,message,*args):
        now=time.monotonic()
        last=self.last.get(key,0)
        if now-last<self.interval:
            self.suppressed[key]+=1
            return False
        extra=self.suppressed.pop(key,0)
        self.last[key]=now
        suffix=f" ({extra} benzer kayıt bastırıldı)" if extra else ""
        self.logger.log(level,str(message)+suffix,*args)
        return True
    def info(self,key,message,*args): return self.log(logging.INFO,key,message,*args)
    def warning(self,key,message,*args): return self.log(logging.WARNING,key,message,*args)
    def error(self,key,message,*args): return self.log(logging.ERROR,key,message,*args)

def configure_logging(level="INFO"):
    numeric=getattr(logging,str(level).upper(),logging.INFO)
    logging.basicConfig(level=numeric,format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    return logging.getLogger("discord_bot")

def register_observability(client,db_cursor,interval=120):
    logger=configure_logging()
    metrics=Metrics()
    limited=RateLimitedLogger(logger)
    @_client_listen("on_ready")
    async def _observe_ready():
        limited.info("ready","Bot hazır: %s sunucu",len(client.guilds))
    @_client_listen("on_message")
    async def _observe_message(message):
        if message.author.bot: return
        metrics.increment("messages")
    @_client_listen("on_command_completion")
    async def _observe_prefix_command(ctx):
        metrics.increment("prefix_commands")
    @_client_listen("on_app_command_completion")
    async def _observe_app_command(interaction,command):
        metrics.increment("application_commands")
        metrics.increment("command:"+command.qualified_name)
    @_client_listen("on_socket_response")
    async def _observe_socket(payload):
        metrics.increment("gateway_events")
    async def report_loop():
        await client.wait_until_ready()
        while not client.is_closed():
            try:
                snapshot=metrics.snapshot()
                logger.debug("Bot metrics: %s",snapshot)
                await asyncio.sleep(max(30,int(interval)))
            except asyncio.CancelledError: raise
            except Exception:
                logger.exception("Metrics döngüsü hata verdi")
                await asyncio.sleep(30)
    @_client_listen("on_ready")
    async def _start_reporter():
        if not getattr(client,"_metrics_task_started",False):
            client._metrics_task_started=True
            client.loop.create_task(report_loop())
    client.metrics=metrics
    client.rate_limited_logger=limited
    return metrics

def database_ping(db_cursor):
    started=time.perf_counter()
    try:
        with db_cursor() as (_,cur): cur.execute("SELECT 1")
        return True,(time.perf_counter()-started)*1000,None
    except Exception as exc:
        return False,(time.perf_counter()-started)*1000,type(exc).__name__

def make_health_payload(client,db_cursor):
    ok,latency,error=database_ping(db_cursor)
    return {"ready":client.is_ready(),"guilds":len(client.guilds),"latency_ms":round(client.latency*1000,2),"database_ok":ok,"database_latency_ms":round(latency,2),"database_error":error,"checked_at":datetime.now(timezone.utc).isoformat()}

def format_health_payload(payload):
    rows=[]
    for key,value in payload.items():
        rows.append(f"{key}: {value}")
    return "\n".join(rows)

async def send_health_report(client,db_cursor,channel_id):
    channel=client.get_channel(int(channel_id))
    if channel is None: return False
    payload=make_health_payload(client,db_cursor)
    color=discord.Color.green() if payload["database_ok"] else discord.Color.red()
    embed=discord.Embed(title="Bot sağlık raporu",description=format_health_payload(payload),color=color)
    await channel.send(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    return True


# ===== INLINE: command_audit.py =====
"""Application command usage audit with privacy-conscious fields."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ca_command_usage(id BIGSERIAL PRIMARY KEY,guild_id BIGINT,user_id BIGINT NOT NULL,command_name TEXT NOT NULL,success BOOLEAN NOT NULL DEFAULT TRUE,executed_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS ca_command_time ON ca_command_usage(guild_id,executed_at DESC);
CREATE INDEX IF NOT EXISTS ca_command_name ON ca_command_usage(guild_id,command_name);
"""
def register_command_audit(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @_client_listen("on_app_command_completion")
    async def _command_complete(interaction,command):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO ca_command_usage(guild_id,user_id,command_name,success) VALUES(%s,%s,%s,TRUE)",(interaction.guild_id,interaction.user.id,command.qualified_name[:100]))
    @_client_listen("on_app_command_error")
    async def _command_error(interaction,error):
        command=getattr(interaction,"command",None)
        name=getattr(command,"qualified_name","unknown")
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO ca_command_usage(guild_id,user_id,command_name,success) VALUES(%s,%s,%s,FALSE)",(interaction.guild_id,interaction.user.id,str(name)[:100]))
    return True
def command_usage_summary(db_cursor,guild_id,days=7):
    days=max(1,min(365,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT COUNT(*),COUNT(DISTINCT user_id),COUNT(*) FILTER(WHERE success=FALSE) FROM ca_command_usage WHERE guild_id=%s AND executed_at>=NOW()-(%s * INTERVAL '1 day')",(guild_id,days))
        totals=cur.fetchone()
        cur.execute("SELECT command_name,COUNT(*) FROM ca_command_usage WHERE guild_id=%s AND executed_at>=NOW()-(%s * INTERVAL '1 day') GROUP BY command_name ORDER BY COUNT(*) DESC LIMIT 15",(guild_id,days))
        commands=cur.fetchall()
    return {"total":totals[0],"unique_users":totals[1],"errors":totals[2],"commands":commands}
def command_usage_by_user(db_cursor,guild_id,limit=10):
    with db_cursor() as (_,cur):
        cur.execute("SELECT user_id,COUNT(*) FROM ca_command_usage WHERE guild_id=%s AND executed_at>=NOW()-INTERVAL '7 days' GROUP BY user_id ORDER BY COUNT(*) DESC LIMIT %s",(guild_id,max(1,min(25,int(limit)))))
        return cur.fetchall()


# ===== INLINE: community_clubs.py =====
"""Interest clubs with membership lists and leaderboards."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS cc_clubs(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,name TEXT NOT NULL,description TEXT NOT NULL,owner_id BIGINT NOT NULL,active BOOLEAN NOT NULL DEFAULT TRUE,created_at TIMESTAMPTZ DEFAULT NOW(),UNIQUE(guild_id,name));
CREATE TABLE IF NOT EXISTS cc_members(club_id BIGINT NOT NULL REFERENCES cc_clubs(id) ON DELETE CASCADE,user_id BIGINT NOT NULL,joined_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(club_id,user_id));
"""
def ensure_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
def register_community_clubs(tree,client,db_cursor):
    ensure_schema(db_cursor)
    group=tree.get_command("itibar")
    if group is None: raise RuntimeError("itibar grubu bulunamadı")
    @group.command(name="kulup_olustur",description="Bir ilgi alanı kulübü oluştur.")
    async def create(interaction:discord.Interaction,ad:str,aciklama:str):
        name=ad.strip()[:60]
        if len(name)<3: return await interaction.response.send_message("Kulüp adı en az 3 karakter olmalı.",ephemeral=True)
        try:
            with db_cursor() as (_,cur):
                cur.execute("INSERT INTO cc_clubs(guild_id,name,description,owner_id) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,name,aciklama[:500],interaction.user.id))
                club_id=cur.fetchone()[0]
                cur.execute("INSERT INTO cc_members(club_id,user_id) VALUES(%s,%s)",(club_id,interaction.user.id))
        except Exception:
            return await interaction.response.send_message("Bu isimde bir kulüp zaten var veya kayıt oluşturulamadı.",ephemeral=True)
        await interaction.response.send_message(f"🎉 **{name}** kulübü oluşturuldu. ID: #{club_id}")
    @group.command(name="kulup_liste",description="Sunucudaki aktif kulüpleri göster.")
    async def list_clubs(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT c.id,c.name,c.description,c.owner_id,COUNT(m.user_id) FROM cc_clubs c LEFT JOIN cc_members m ON m.club_id=c.id WHERE c.guild_id=%s AND c.active=TRUE GROUP BY c.id ORDER BY COUNT(m.user_id) DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz kulüp yok.",ephemeral=True)
        embed=discord.Embed(title="👥 Topluluk kulüpleri",color=discord.Color.blurple())
        for cid,name,description,owner,count in rows:
            embed.add_field(name=f"#{cid} {name} · {count} üye",value=f"{description}\nKurucu: <@{owner}>",inline=False)
        await interaction.response.send_message(embed=embed)
    @group.command(name="kulup_katil",description="Bir kulübe katıl.")
    async def join(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO cc_members(club_id,user_id) SELECT id,%s FROM cc_clubs WHERE id=%s AND guild_id=%s AND active=TRUE ON CONFLICT DO NOTHING RETURNING club_id",(interaction.user.id,kulup_id,interaction.guild_id))
            row=cur.fetchone()
        await interaction.response.send_message("Kulübe katıldın." if row else "Kulüp bulunamadı veya zaten üyesin.",ephemeral=True)
    @group.command(name="kulup_ayril",description="Üyesi olduğun bir kulüpten ayrıl.")
    async def leave(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM cc_members WHERE club_id=%s AND user_id=%s AND EXISTS(SELECT 1 FROM cc_clubs WHERE id=%s AND guild_id=%s AND owner_id<>%s) RETURNING club_id",(kulup_id,interaction.user.id,kulup_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Kulüpten ayrıldın." if row else "Kulüp bulunamadı veya kurucu kulüpten ayrılamaz.",ephemeral=True)
    @group.command(name="kulup_uyeleri",description="Bir kulübün üyelerini listeler.")
    async def members(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT c.name,m.user_id FROM cc_clubs c JOIN cc_members m ON m.club_id=c.id WHERE c.id=%s AND c.guild_id=%s ORDER BY m.joined_at LIMIT 50",(kulup_id,interaction.guild_id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Kulüp veya üye bulunamadı.",ephemeral=True)
        await interaction.response.send_message(f"**{rows[0][0]} üyeleri**\n"+"\n".join(f"• <@{uid}>" for _,uid in rows),ephemeral=True)
    return True


# ===== INLINE: community_events.py =====
"""Community event tools: polls, suggestions, birthdays and event calendar."""
from datetime import datetime, timedelta, timezone
import discord
from discord import app_commands

DDL = """
CREATE TABLE IF NOT EXISTS ce_polls(
 id BIGSERIAL PRIMARY KEY, guild_id BIGINT NOT NULL, channel_id BIGINT NOT NULL,
 message_id BIGINT, owner_id BIGINT NOT NULL, question TEXT NOT NULL,
 options JSONB NOT NULL, closes_at TIMESTAMPTZ, closed BOOLEAN NOT NULL DEFAULT FALSE,
 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS ce_votes(
 poll_id BIGINT NOT NULL REFERENCES ce_polls(id) ON DELETE CASCADE,
 user_id BIGINT NOT NULL, option_index INTEGER NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY(poll_id,user_id)
);
CREATE TABLE IF NOT EXISTS ce_suggestions(
 id BIGSERIAL PRIMARY KEY, guild_id BIGINT NOT NULL, user_id BIGINT NOT NULL,
 body TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'pending',
 staff_note TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS ce_birthdays(
 guild_id BIGINT NOT NULL, user_id BIGINT NOT NULL, month INTEGER NOT NULL,
 day INTEGER NOT NULL, year INTEGER, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 PRIMARY KEY(guild_id,user_id), CHECK(month BETWEEN 1 AND 12), CHECK(day BETWEEN 1 AND 31)
);
CREATE TABLE IF NOT EXISTS ce_events(
 id BIGSERIAL PRIMARY KEY, guild_id BIGINT NOT NULL, channel_id BIGINT NOT NULL,
 owner_id BIGINT NOT NULL, title TEXT NOT NULL, details TEXT NOT NULL,
 starts_at TIMESTAMPTZ NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ce_events_date ON ce_events(guild_id,starts_at);
CREATE INDEX IF NOT EXISTS ce_suggest_status ON ce_suggestions(guild_id,status,id DESC);
"""

def register_community_events(tree, client, db_cursor):
    with db_cursor() as (_, cur):
        cur.execute(DDL)

    polls = app_commands.Group(name="anketler", description="Topluluk anketleri")
    suggestions = app_commands.Group(name="onerim", description="Topluluk önerileri")
    birthdays = app_commands.Group(name="dogumgunu", description="Doğum günü kayıtları")
    events = app_commands.Group(name="etkinlik", description="Sunucu etkinlik takvimi")

    async def poll_embed(guild_id, poll_id):
        with db_cursor() as (_, cur):
            cur.execute("SELECT question,options,closes_at,closed FROM ce_polls WHERE id=%s AND guild_id=%s",(poll_id,guild_id))
            row=cur.fetchone()
            cur.execute("SELECT option_index,COUNT(*) FROM ce_votes WHERE poll_id=%s GROUP BY option_index",(poll_id,))
            counts=dict(cur.fetchall())
        if not row: return None
        question, options, closes_at, closed=row
        embed=discord.Embed(title="📊 "+question, color=discord.Color.blurple())
        total=sum(counts.values())
        for i,opt in enumerate(options):
            n=counts.get(i,0); bar="▰"*min(12,round((n/max(total,1))*12))
            embed.add_field(name=f"{i+1}. {opt}",value=f"{bar or '—'}  {n} oy ({(n/max(total,1))*100:.1f}%)",inline=False)
        embed.set_footer(text=f"Anket #{poll_id} • {total} oy • {'Kapalı' if closed else 'Açık'}")
        return embed

    class PollView(discord.ui.View):
        def __init__(self,poll_id,options,disabled=False):
            super().__init__(timeout=None)
            self.poll_id=poll_id
            for idx,label in enumerate(options[:5]):
                button=discord.ui.Button(label=label[:80],style=discord.ButtonStyle.primary,custom_id=f"cepoll:{poll_id}:{idx}",disabled=disabled,row=idx//3)
                button.callback=self.make_callback(idx)
                self.add_item(button)
        def make_callback(self,index):
            async def callback(interaction):
                with db_cursor() as (_,cur):
                    cur.execute("SELECT closed FROM ce_polls WHERE id=%s AND guild_id=%s",(self.poll_id,interaction.guild_id))
                    status=cur.fetchone()
                    if not status or status[0]:
                        return await interaction.response.send_message("Bu anket kapalı.",ephemeral=True)
                    cur.execute("SELECT 1 FROM ce_polls p WHERE p.id=%s AND (p.closes_at IS NULL OR p.closes_at>NOW())",(self.poll_id,))
                    if not cur.fetchone():
                        return await interaction.response.send_message("Anketin süresi dolmuş.",ephemeral=True)
                    cur.execute("INSERT INTO ce_votes(poll_id,user_id,option_index) VALUES(%s,%s,%s) ON CONFLICT(poll_id,user_id) DO UPDATE SET option_index=EXCLUDED.option_index,created_at=NOW()",(self.poll_id,interaction.user.id,index))
                embed=await poll_embed(interaction.guild_id,self.poll_id)
                await interaction.response.edit_message(embed=embed,view=self)
            return callback

    @polls.command(name="olustur",description="2-5 seçenekli anket oluştur.")
    @app_commands.describe(soru="Anket sorusu",secenekler="Seçenekleri virgülle ayır",sure_saat="0 ise süresiz")
    async def create_poll(interaction:discord.Interaction,soru:str,secenekler:str,sure_saat:app_commands.Range[int,0,720]=24):
        if not interaction.guild: return await interaction.response.send_message("Sunucuda kullanılabilir.",ephemeral=True)
        opts=[x.strip()[:80] for x in secenekler.split(",") if x.strip()]
        if len(opts)<2 or len(opts)>5 or len(set(x.casefold() for x in opts))!=len(opts):
            return await interaction.response.send_message("2-5 farklı seçenek gir; seçenekleri virgülle ayır.",ephemeral=True)
        closes=datetime.now(timezone.utc)+timedelta(hours=sure_saat) if sure_saat else None
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO ce_polls(guild_id,channel_id,owner_id,question,options,closes_at) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.channel_id,interaction.user.id,soru[:180],__import__('json').dumps(opts),closes))
            pid=cur.fetchone()[0]
        embed=await poll_embed(interaction.guild_id,pid)
        await interaction.response.send_message(embed=embed,view=PollView(pid,opts))
        msg=await interaction.original_response()
        with db_cursor() as (_,cur): cur.execute("UPDATE ce_polls SET message_id=%s WHERE id=%s",(msg.id,pid))

    @polls.command(name="sonuc",description="Anket sonuçlarını göster.")
    async def poll_result(interaction:discord.Interaction,anket_id:int):
        embed=await poll_embed(interaction.guild_id,anket_id)
        if not embed: return await interaction.response.send_message("Anket bulunamadı.",ephemeral=True)
        await interaction.response.send_message(embed=embed,ephemeral=True)

    @polls.command(name="kapat",description="Kendi anketini kapat veya yönetici olarak herhangi birini kapat.")
    async def poll_close(interaction:discord.Interaction,anket_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT owner_id FROM ce_polls WHERE id=%s AND guild_id=%s",(anket_id,interaction.guild_id))
            row=cur.fetchone()
            if not row: return await interaction.response.send_message("Anket bulunamadı.",ephemeral=True)
            if row[0]!=interaction.user.id and not interaction.user.guild_permissions.manage_guild:
                return await interaction.response.send_message("Bu anketi kapatma yetkin yok.",ephemeral=True)
            cur.execute("UPDATE ce_polls SET closed=TRUE WHERE id=%s",(anket_id,))
        await interaction.response.send_message(f"Anket #{anket_id} kapatıldı.",ephemeral=True)

    @suggestions.command(name="gonder",description="Sunucu için öneri gönder.")
    async def suggestion_send(interaction:discord.Interaction,metin:str):
        if not interaction.guild: return await interaction.response.send_message("Sunucuda kullanılabilir.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO ce_suggestions(guild_id,user_id,body) VALUES(%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,metin[:1500]))
            sid=cur.fetchone()[0]
        await interaction.response.send_message(f"Önerin kaydedildi. Takip numarası: **#{sid}**",ephemeral=True)

    @suggestions.command(name="durum",description="Gönderdiğin önerinin durumunu gör.")
    async def suggestion_status(interaction:discord.Interaction,oner_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,status,staff_note,body FROM ce_suggestions WHERE id=%s AND guild_id=%s",(oner_id,interaction.guild_id))
            row=cur.fetchone()
        if not row or (row[0]!=interaction.user.id and not interaction.user.guild_permissions.manage_guild):
            return await interaction.response.send_message("Öneri bulunamadı veya erişim iznin yok.",ephemeral=True)
        await interaction.response.send_message(f"**#{oner_id} — {row[1]}**\n{row[3][:500]}\nNot: {row[2] or 'Yok'}",ephemeral=True)

    @suggestions.command(name="incele",description="Öneri durumunu yönetici olarak güncelle.")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def suggestion_review(interaction:discord.Interaction,oner_id:int,durum:str,not_metni:str=""):
        if durum not in {"pending","accepted","rejected","planned"}:
            return await interaction.response.send_message("Durum: pending, accepted, rejected veya planned olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE ce_suggestions SET status=%s,staff_note=%s WHERE id=%s AND guild_id=%s RETURNING id",(durum,not_metni[:400],oner_id,interaction.guild_id))
            row=cur.fetchone()
        await interaction.response.send_message("Öneri güncellendi." if row else "Öneri bulunamadı.",ephemeral=True)

    @birthdays.command(name="kaydet",description="Doğum gününü kaydet (yıl isteğe bağlı).")
    async def birthday_set(interaction:discord.Interaction,ay:app_commands.Range[int,1,12],gun:app_commands.Range[int,1,31],yil:app_commands.Range[int,1900,2100]=None):
        import calendar
        if gun>calendar.monthrange(2024 if ay==2 else 2025,ay)[1]:
            return await interaction.response.send_message("Bu ay için geçersiz gün.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO ce_birthdays(guild_id,user_id,month,day,year) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET month=EXCLUDED.month,day=EXCLUDED.day,year=EXCLUDED.year",(interaction.guild_id,interaction.user.id,ay,gun,yil))
        await interaction.response.send_message("🎂 Doğum günün kaydedildi.",ephemeral=True)

    @birthdays.command(name="liste",description="Yaklaşan doğum günlerini listeler.")
    async def birthday_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,month,day FROM ce_birthdays WHERE guild_id=%s ORDER BY month,day LIMIT 30",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz doğum günü kaydı yok.",ephemeral=True)
        lines=[]
        for uid,m,d in rows:
            member=interaction.guild.get_member(uid)
            lines.append(f"• {(member.display_name if member else str(uid))}: {d:02d}.{m:02d}")
        await interaction.response.send_message("🎂 **Doğum günleri**\n"+"\n".join(lines),ephemeral=True)

    @events.command(name="ekle",description="Sunucu takvimine etkinlik ekle.")
    async def event_add(interaction:discord.Interaction,baslik:str,tarih:str,aciklama:str=""):
        try: starts=datetime.fromisoformat(tarih.replace("Z","+00:00"))
        except ValueError: return await interaction.response.send_message("Tarihi ISO biçiminde gir: 2026-12-24T19:00+04:00",ephemeral=True)
        if starts.tzinfo is None: return await interaction.response.send_message("Saat dilimini de belirt (ör. +04:00).",ephemeral=True)
        if starts<=datetime.now(timezone.utc): return await interaction.response.send_message("Etkinlik gelecekte olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO ce_events(guild_id,channel_id,owner_id,title,details,starts_at) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.channel_id,interaction.user.id,baslik[:100],aciklama[:1000],starts))
            eid=cur.fetchone()[0]
        await interaction.response.send_message(f"📅 Etkinlik takvime eklendi: **#{eid}** — {starts.isoformat()}")

    @events.command(name="liste",description="Yaklaşan sunucu etkinliklerini göster.")
    async def event_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,starts_at,details FROM ce_events WHERE guild_id=%s AND starts_at>NOW() ORDER BY starts_at LIMIT 10",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Yaklaşan etkinlik yok.",ephemeral=True)
        embed=discord.Embed(title="📅 Yaklaşan etkinlikler",color=discord.Color.green())
        for eid,title,starts,details in rows:
            embed.add_field(name=f"#{eid} · {title}",value=f"{starts.astimezone(timezone.utc).strftime('%d.%m.%Y %H:%M UTC')}\n{details or 'Açıklama yok'}",inline=False)
        await interaction.response.send_message(embed=embed)

    tree.add_command(polls); tree.add_command(suggestions); tree.add_command(birthdays); tree.add_command(events)
    return True


# ===== INLINE: community_reactions.py =====
"""Starboard and appreciation reactions with per-guild configuration."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS cr_starboard_config(guild_id BIGINT PRIMARY KEY,channel_id BIGINT NOT NULL,emoji TEXT NOT NULL DEFAULT '⭐',threshold INTEGER NOT NULL DEFAULT 3);
CREATE TABLE IF NOT EXISTS cr_starboard_posts(guild_id BIGINT NOT NULL,source_message_id BIGINT NOT NULL,starboard_message_id BIGINT NOT NULL,stars INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(guild_id,source_message_id));
CREATE TABLE IF NOT EXISTS cr_thanks(guild_id BIGINT NOT NULL,message_id BIGINT NOT NULL,user_id BIGINT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,message_id,user_id));
"""
def register_community_reactions(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @_client_listen("on_raw_reaction_add")
    async def _starboard_add(payload):
        if not payload.guild_id or payload.member and payload.member.bot: return
        guild=client.get_guild(payload.guild_id)
        if guild is None: return
        with db_cursor() as (_,cur):
            cur.execute("SELECT channel_id,emoji,threshold FROM cr_starboard_config WHERE guild_id=%s",(payload.guild_id,))
            config=cur.fetchone()
        if not config: return
        channel_id,emoji,threshold=config
        if str(payload.emoji)!=emoji: return
        source_channel=client.get_channel(payload.channel_id)
        target=client.get_channel(channel_id)
        if source_channel is None or target is None: return
        try: message=await source_channel.fetch_message(payload.message_id)
        except (discord.NotFound,discord.Forbidden,discord.HTTPException): return
        if message.author.bot: return
        reaction=discord.utils.get(message.reactions,emoji=payload.emoji)
        count=reaction.count if reaction else 0
        if count<threshold: return
        with db_cursor() as (_,cur):
            cur.execute("SELECT starboard_message_id FROM cr_starboard_posts WHERE guild_id=%s AND source_message_id=%s",(payload.guild_id,message.id))
            old=cur.fetchone()
        embed=discord.Embed(description=message.content[:3500] or "Metin içermeyen mesaj",color=discord.Color.gold(),timestamp=message.created_at)
        embed.set_author(name=message.author.display_name,icon_url=message.author.display_avatar.url)
        embed.add_field(name="Kaynak",value=f"[Mesaja git]({message.jump_url})")
        embed.set_footer(text=f"{emoji} {count} tepki")
        if message.attachments:
            first=message.attachments[0]
            if first.content_type and first.content_type.startswith("image/"): embed.set_image(url=first.url)
        try:
            if old:
                posted=await target.fetch_message(old[0])
                await posted.edit(embed=embed)
            else:
                posted=await target.send(embed=embed,allowed_mentions=discord.AllowedMentions.none())
                with db_cursor() as (_,cur):
                    cur.execute("INSERT INTO cr_starboard_posts(guild_id,source_message_id,starboard_message_id,stars) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id,source_message_id) DO UPDATE SET starboard_message_id=EXCLUDED.starboard_message_id,stars=EXCLUDED.stars",(payload.guild_id,message.id,posted.id,count))
        except discord.HTTPException: return
    @_client_listen("on_message")
    async def _thanks_listener(message):
        if not message.guild or message.author.bot: return
        if message.content.strip().lower() not in {"teşekkürler","tesekkurler","thanks","sağ ol","sagol"}: return
        if message.reference is None: return
        try: source=await message.channel.fetch_message(message.reference.message_id)
        except (discord.NotFound,discord.HTTPException): return
        if source.author.bot or source.author.id==message.author.id: return
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO cr_thanks(guild_id,message_id,user_id) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",(message.guild.id,source.id,message.author.id))
    return True


# ===== INLINE: community_reputation.py =====
"""Member kudos and community reputation ledger."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS rep_points(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,points BIGINT NOT NULL DEFAULT 0,received BIGINT NOT NULL DEFAULT 0,given BIGINT NOT NULL DEFAULT 0,PRIMARY KEY(guild_id,user_id));
CREATE TABLE IF NOT EXISTS rep_gifts(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,sender_id BIGINT NOT NULL,receiver_id BIGINT NOT NULL,amount INTEGER NOT NULL,message TEXT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE TABLE IF NOT EXISTS rep_daily(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,day DATE NOT NULL,PRIMARY KEY(guild_id,user_id,day));
CREATE INDEX IF NOT EXISTS rep_rank_idx ON rep_points(guild_id,points DESC);
"""
def register_community_reputation(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="itibar",description="Üyelere teşekkür ve topluluk itibarı")
    @group.command(name="ver",description="Bir üyeye teşekkür puanı ver.")
    async def give(interaction:discord.Interaction,uye:discord.Member,mesaj:str="Teşekkürler!"):
        if uye.bot or uye.id==interaction.user.id: return await interaction.response.send_message("Kendine veya botlara puan veremezsin.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO rep_daily(guild_id,user_id,day) VALUES(%s,%s,CURRENT_DATE) ON CONFLICT DO NOTHING RETURNING user_id",(interaction.guild_id,interaction.user.id))
            if not cur.fetchone(): return await interaction.response.send_message("Günde yalnızca bir teşekkür puanı verebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO rep_points(guild_id,user_id,points,received) VALUES(%s,%s,1,1) ON CONFLICT(guild_id,user_id) DO UPDATE SET points=rep_points.points+1,received=rep_points.received+1",(interaction.guild_id,uye.id))
            cur.execute("INSERT INTO rep_points(guild_id,user_id,given) VALUES(%s,%s,1) ON CONFLICT(guild_id,user_id) DO UPDATE SET given=rep_points.given+1",(interaction.guild_id,interaction.user.id))
            cur.execute("INSERT INTO rep_gifts(guild_id,sender_id,receiver_id,amount,message) VALUES(%s,%s,%s,1,%s)",(interaction.guild_id,interaction.user.id,uye.id,mesaj[:250]))
        await interaction.response.send_message(f"🌟 {uye.mention} için teşekkür puanı bıraktın: {mesaj[:250]}")
    @group.command(name="profil",description="Bir üyenin itibar bilgilerini göster.")
    async def profile(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT points,received,given FROM rep_points WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,target.id))
            row=cur.fetchone()
        points,received,given=row if row else (0,0,0)
        embed=discord.Embed(title=f"🌟 {target.display_name} itibarı",color=discord.Color.gold())
        embed.add_field(name="Toplam puan",value=str(points))
        embed.add_field(name="Alınan teşekkür",value=str(received))
        embed.add_field(name="Verilen teşekkür",value=str(given))
        embed.set_thumbnail(url=target.display_avatar.url)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="siralama",description="En yüksek itibara sahip üyeleri göster.")
    async def ranking(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,points FROM rep_points WHERE guild_id=%s ORDER BY points DESC LIMIT 10",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz itibar puanı yok.",ephemeral=True)
        lines=[]
        for pos,(uid,points) in enumerate(rows,1):
            member=interaction.guild.get_member(uid)
            lines.append(f"{pos}. {member.display_name if member else uid} — {points} puan")
        await interaction.response.send_message("🏆 **İtibar sıralaması**\n"+"\n".join(lines))
    @group.command(name="gecmis",description="Aldığın son teşekkürleri görüntüle.")
    async def history(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT sender_id,message,created_at FROM rep_gifts WHERE guild_id=%s AND receiver_id=%s ORDER BY id DESC LIMIT 10",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz teşekkür almadın.",ephemeral=True)
        lines=[f"• <@{uid}> — {msg} ({when:%d.%m})" for uid,msg,when in rows]
        await interaction.response.send_message("💬 **Teşekkür geçmişin**\n"+"\n".join(lines),ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: creator_market.py =====
"""Community marketplace: member listings, safe trade requests and history."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS cm_listings(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,seller_id BIGINT NOT NULL,title TEXT NOT NULL,description TEXT NOT NULL,price BIGINT NOT NULL CHECK(price>=0),active BOOLEAN NOT NULL DEFAULT TRUE,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE TABLE IF NOT EXISTS cm_orders(id BIGSERIAL PRIMARY KEY,listing_id BIGINT NOT NULL REFERENCES cm_listings(id),buyer_id BIGINT NOT NULL,seller_id BIGINT NOT NULL,status TEXT NOT NULL DEFAULT 'requested',created_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS cm_active_listings ON cm_listings(guild_id,active,created_at DESC);
CREATE INDEX IF NOT EXISTS cm_orders_buyer ON cm_orders(buyer_id,status);
"""
def register_creator_market(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="pazar",description="Topluluk içi sanal ürün ilan panosu")
    @group.command(name="ilan_ac",description="Sanal ürün veya hizmet ilanı oluştur.")
    async def create(interaction:discord.Interaction,baslik:str,aciklama:str,fiyat:app_commands.Range[int,0,1000000]):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO cm_listings(guild_id,seller_id,title,description,price) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,baslik[:100],aciklama[:800],fiyat))
            lid=cur.fetchone()[0]
        await interaction.response.send_message(f"İlanın açıldı: #{lid}",ephemeral=True)
    @group.command(name="ilanlar",description="Aktif ilanları göster.")
    async def browse(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,seller_id,title,description,price FROM cm_listings WHERE guild_id=%s AND active=TRUE ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Aktif ilan yok.",ephemeral=True)
        embed=discord.Embed(title="🛒 Topluluk pazarı",color=discord.Color.green())
        for lid,seller,title,desc,price in rows:
            embed.add_field(name=f"#{lid} · {title} · {price} jeton",value=f"{desc}\nSatıcı: <@{seller}>",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ilanim",description="Kendi ilanlarını listeler.")
    async def mine(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,price,active FROM cm_listings WHERE guild_id=%s AND seller_id=%s ORDER BY id DESC LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("İlanın yok.",ephemeral=True)
        await interaction.response.send_message("\n".join(f"#{i} {t} · {p} jeton · {'aktif' if a else 'kapalı'}" for i,t,p,a in rows),ephemeral=True)
    @group.command(name="ilan_kapat",description="Kendi ilanını kapat.")
    async def close(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE cm_listings SET active=FALSE WHERE id=%s AND guild_id=%s AND seller_id=%s AND active=TRUE RETURNING id",(ilan_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("İlan kapatıldı." if row else "Aktif ilan bulunamadı.",ephemeral=True)
    @group.command(name="teklif",description="Bir ilan için satıcıya teklif isteği gönder.")
    async def offer(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT seller_id,title,active FROM cm_listings WHERE id=%s AND guild_id=%s",(ilan_id,interaction.guild_id))
            listing=cur.fetchone()
            if not listing or not listing[2]: return await interaction.response.send_message("Aktif ilan bulunamadı.",ephemeral=True)
            if listing[0]==interaction.user.id: return await interaction.response.send_message("Kendi ilanına teklif veremezsin.",ephemeral=True)
            cur.execute("INSERT INTO cm_orders(listing_id,buyer_id,seller_id) VALUES(%s,%s,%s) RETURNING id",(ilan_id,interaction.user.id,listing[0]))
            oid=cur.fetchone()[0]
        await interaction.response.send_message(f"Teklif isteğin #{oid} olarak kaydedildi. Satıcıyla sunucu kuralları içinde iletişime geç.",ephemeral=True)
    @group.command(name="tekliflerim",description="Gelen ve gönderilen teklif isteklerini göster.")
    async def offers(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,listing_id,buyer_id,seller_id,status FROM cm_orders WHERE buyer_id=%s OR seller_id=%s ORDER BY id DESC LIMIT 20",(interaction.user.id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Teklif isteği yok.",ephemeral=True)
        lines=[f"#{i} ilan:{lid} alıcı:<@{buyer}> satıcı:<@{seller}> durum:{status}" for i,lid,buyer,seller,status in rows]
        await interaction.response.send_message("\n".join(lines),ephemeral=True)
    @group.command(name="teklif_durum",description="Teklif isteğini kabul et veya reddet.")
    async def offer_status(interaction:discord.Interaction,teklif_id:int,durum:str):
        if durum not in {"accepted","rejected"}: return await interaction.response.send_message("Durum accepted veya rejected olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE cm_orders SET status=%s WHERE id=%s AND seller_id=%s AND status='requested' RETURNING id",(durum,teklif_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Teklif durumu güncellendi." if row else "Teklif bulunamadı veya sana ait değil.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: custom_roles.py =====
"""Self-service cosmetic roles with hierarchy checks."""
import discord
from discord import app_commands
DDL="CREATE TABLE IF NOT EXISTS cr_catalog(guild_id BIGINT NOT NULL,role_id BIGINT NOT NULL,label TEXT NOT NULL,enabled BOOLEAN NOT NULL DEFAULT TRUE,PRIMARY KEY(guild_id,role_id));"
def register_custom_roles(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="ozelrol",description="Üyelerin seçebildiği kozmetik roller")
    @group.command(name="liste",description="Seçilebilir kozmetik rolleri göster.")
    async def list_roles(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT role_id,label FROM cr_catalog WHERE guild_id=%s AND enabled=TRUE ORDER BY label",(interaction.guild_id,))
            rows=cur.fetchall()
        lines=[]
        for rid,label in rows:
            role=interaction.guild.get_role(rid)
            if role: lines.append(f"• {role.mention} — {label}")
        await interaction.response.send_message("\n".join(lines) if lines else "Seçilebilir rol yok.",ephemeral=True)
    @group.command(name="al",description="Katalogdaki kozmetik rolü al.")
    async def take_role(interaction:discord.Interaction,rol:discord.Role):
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM cr_catalog WHERE guild_id=%s AND role_id=%s AND enabled=TRUE",(interaction.guild_id,rol.id))
            allowed=cur.fetchone()
        me=interaction.guild.me
        if not allowed: return await interaction.response.send_message("Bu rol katalogda yok.",ephemeral=True)
        if not me or not me.guild_permissions.manage_roles or rol>=me.top_role: return await interaction.response.send_message("Botun rol hiyerarşisi uygun değil.",ephemeral=True)
        if rol in interaction.user.roles: return await interaction.response.send_message("Bu role zaten sahipsin.",ephemeral=True)
        await interaction.user.add_roles(rol,reason="Self-service cosmetic role")
        await interaction.response.send_message(f"{rol.mention} rolünü aldın.",ephemeral=True)
    @group.command(name="birak",description="Katalogdan aldığın kozmetik rolü bırak.")
    async def leave_role(interaction:discord.Interaction,rol:discord.Role):
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM cr_catalog WHERE guild_id=%s AND role_id=%s",(interaction.guild_id,rol.id))
            allowed=cur.fetchone()
        if not allowed or rol not in interaction.user.roles: return await interaction.response.send_message("Bu katalog rolüne sahip değilsin.",ephemeral=True)
        me=interaction.guild.me
        if not me or rol>=me.top_role: return await interaction.response.send_message("Bot rol hiyerarşisi uygun değil.",ephemeral=True)
        await interaction.user.remove_roles(rol,reason="Self-service cosmetic role removal")
        await interaction.response.send_message(f"{rol.name} rolünü bıraktın.",ephemeral=True)
    @group.command(name="ekle",description="Kozmetik rol kataloğuna rol ekle.")
    @app_commands.checks.has_permissions(manage_roles=True)
    async def add_role(interaction:discord.Interaction,rol:discord.Role,etiket:str):
        me=interaction.guild.me
        if not me or rol>=me.top_role: return await interaction.response.send_message("Botun en üst rolünden aşağıda bir rol seç.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO cr_catalog(guild_id,role_id,label) VALUES(%s,%s,%s) ON CONFLICT(guild_id,role_id) DO UPDATE SET label=EXCLUDED.label,enabled=TRUE",(interaction.guild_id,rol.id,etiket[:60]))
        await interaction.response.send_message(f"{rol.mention} kataloğa eklendi.",ephemeral=True)
    @group.command(name="kaldir",description="Rolü katalogdan çıkar.")
    @app_commands.checks.has_permissions(manage_roles=True)
    async def remove_role(interaction:discord.Interaction,rol:discord.Role):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE cr_catalog SET enabled=FALSE WHERE guild_id=%s AND role_id=%s RETURNING role_id",(interaction.guild_id,rol.id))
            row=cur.fetchone()
        await interaction.response.send_message("Rol katalogdan çıkarıldı." if row else "Katalog kaydı yok.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: daily_quests.py =====
"""Daily and weekly community quests driven by member activity."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS dq_progress(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,quest_key TEXT NOT NULL,period_start DATE NOT NULL,progress INTEGER NOT NULL DEFAULT 0,claimed BOOLEAN NOT NULL DEFAULT FALSE,PRIMARY KEY(guild_id,user_id,quest_key,period_start));
CREATE TABLE IF NOT EXISTS dq_rewards(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,period_start DATE NOT NULL,coins BIGINT NOT NULL DEFAULT 0,claimed_count INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(guild_id,user_id,period_start));
"""
QUESTS={
 "chat_20":{"title":"Sohbetçi","description":"Bir günde 20 mesaj gönder.","target":20,"reward":40,"period":"day"},
 "chat_50":{"title":"Aktif üye","description":"Bir günde 50 mesaj gönder.","target":50,"reward":90,"period":"day"},
 "voice_30":{"title":"Sesli sohbet","description":"Bir günde 30 dakika ses kanalında kal.","target":30,"reward":50,"period":"day"},
 "voice_120":{"title":"Ses ustası","description":"Bir günde 120 dakika ses kanalında kal.","target":120,"reward":120,"period":"day"},
 "weekly_100":{"title":"Haftalık sohbet","description":"Bir haftada 100 mesaj gönder.","target":100,"reward":250,"period":"week"},
}
def ensure_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
def period_start(period):
    with db_cursor() as (_,cur):
        if period=="week":
            cur.execute("SELECT CURRENT_DATE-EXTRACT(ISODOW FROM CURRENT_DATE)::INTEGER+1")
        else: cur.execute("SELECT CURRENT_DATE")
        return cur.fetchone()[0]
def add_progress(db_cursor,guild_id,user_id,quest_key,amount=1):
    quest=QUESTS.get(quest_key)
    if not quest or amount<=0: return 0
    start=period_start(quest["period"])
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO dq_progress(guild_id,user_id,quest_key,period_start,progress) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(guild_id,user_id,quest_key,period_start) DO UPDATE SET progress=LEAST(%s,dq_progress.progress+EXCLUDED.progress) RETURNING progress",(guild_id,user_id,quest_key,start,int(amount),quest["target"]))
        return cur.fetchone()[0]
def get_progress(db_cursor,guild_id,user_id):
    result={}
    for key,quest in QUESTS.items():
        start=period_start(quest["period"])
        with db_cursor() as (_,cur):
            cur.execute("SELECT progress,claimed FROM dq_progress WHERE guild_id=%s AND user_id=%s AND quest_key=%s AND period_start=%s",(guild_id,user_id,key,start))
            row=cur.fetchone()
        result[key]={"quest":quest,"progress":row[0] if row else 0,"claimed":row[1] if row else False}
    return result
def claim_reward(db_cursor,guild_id,user_id,quest_key):
    quest=QUESTS.get(quest_key)
    if not quest: return None
    start=period_start(quest["period"])
    with db_cursor() as (_,cur):
        cur.execute("UPDATE dq_progress SET claimed=TRUE WHERE guild_id=%s AND user_id=%s AND quest_key=%s AND period_start=%s AND progress>=%s AND claimed=FALSE RETURNING progress",(guild_id,user_id,quest_key,start,quest["target"]))
        if not cur.fetchone(): return None
        cur.execute("INSERT INTO hub_wallets(guild_id,user_id,coins,total_earned) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET coins=hub_wallets.coins+EXCLUDED.coins,total_earned=hub_wallets.total_earned+EXCLUDED.total_earned RETURNING coins",(guild_id,user_id,quest["reward"],quest["reward"]))
        balance=cur.fetchone()[0]
        cur.execute("INSERT INTO dq_rewards(guild_id,user_id,period_start,coins,claimed_count) VALUES(%s,%s,%s,%s,1) ON CONFLICT(guild_id,user_id,period_start) DO UPDATE SET coins=dq_rewards.coins+EXCLUDED.coins,claimed_count=dq_rewards.claimed_count+1",(guild_id,user_id,start,quest["reward"]))
    return {"reward":quest["reward"],"balance":balance}
def register_daily_quests(tree,client,db_cursor):
    ensure_schema(db_cursor)
    group=tree.get_command("itibar")
    if group is None: raise RuntimeError("itibar komut grubu bulunamadı")
    @group.command(name="gorevler",description="Günlük ve haftalık görev ilerlemeni göster.")
    async def quests(interaction:discord.Interaction):
        data=get_progress(db_cursor,interaction.guild_id,interaction.user.id)
        embed=discord.Embed(title="🎯 Görev panosu",color=discord.Color.gold())
        for key,item in data.items():
            quest=item["quest"]; current=item["progress"]
            status="Ödül alındı" if item["claimed"] else "Tamamlandı" if current>=quest["target"] else "Devam ediyor"
            embed.add_field(name=quest["title"],value=f"{quest['description']}\nİlerleme: {current}/{quest['target']}\nÖdül: {quest['reward']} jeton\nDurum: {status}",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="gorev_odul",description="Tamamladığın bir görevin jeton ödülünü al.")
    async def quest_claim(interaction:discord.Interaction,gorev:str):
        result=claim_reward(db_cursor,interaction.guild_id,interaction.user.id,gorev)
        if not result: return await interaction.response.send_message("Görev tamamlanmamış, zaten alınmış veya görev kodu hatalı.",ephemeral=True)
        await interaction.response.send_message(f"🎉 {result['reward']} jeton kazandın. Bakiye: {result['balance']}",ephemeral=True)
    @_client_listen("on_message")
    async def _quest_message(message):
        if message.guild and not message.author.bot:
            add_progress(db_cursor,message.guild.id,message.author.id,"chat_20",1)
            add_progress(db_cursor,message.guild.id,message.author.id,"chat_50",1)
            add_progress(db_cursor,message.guild.id,message.author.id,"weekly_100",1)
    return True


# ===== INLINE: data_privacy.py =====
"""Member data export and deletion controls for optional feature modules."""
import json
import discord
from discord import app_commands
EXPORT_QUERIES={
 "wallet":"SELECT coins,total_earned,daily_at FROM hub_wallets WHERE guild_id=%s AND user_id=%s",
 "inventory":"SELECT item_key,quantity,purchased_at FROM hub_inventory WHERE guild_id=%s AND user_id=%s",
 "profile":"SELECT title,about,color,updated_at FROM hub_profiles WHERE guild_id=%s AND user_id=%s",
 "notes":"SELECT title,body,updated_at FROM mt_notes WHERE guild_id=%s AND user_id=%s",
 "tasks":"SELECT body,done,due_at,created_at FROM mt_tasks WHERE guild_id=%s AND user_id=%s",
 "reminders":"SELECT body,due_at,sent FROM mt_reminders WHERE guild_id=%s AND user_id=%s",
 "bookmarks":"SELECT label,url,created_at FROM mc_bookmarks WHERE guild_id=%s AND user_id=%s",
 "snippets":"SELECT shortcut,body,updated_at FROM mc_snippets WHERE guild_id=%s AND user_id=%s",
 "preferences":"SELECT locale,timezone,notifications,private_profile FROM mp_preferences WHERE guild_id=%s AND user_id=%s",
 "reputation":"SELECT points,received,given FROM rep_points WHERE guild_id=%s AND user_id=%s",
 "voice":"SELECT total_seconds,sessions,last_seen FROM vr_totals WHERE guild_id=%s AND user_id=%s",
}
DELETE_STATEMENTS=(
 "DELETE FROM hub_wallets WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM hub_inventory WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM hub_profiles WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mt_notes WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mt_tasks WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mt_reminders WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mc_bookmarks WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mc_snippets WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mp_preferences WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM rep_gifts WHERE guild_id=%s AND (sender_id=%s OR receiver_id=%s)",
 "DELETE FROM rep_points WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM vr_sessions WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM vr_totals WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM vr_optouts WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM si_message_daily WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM si_voice_daily WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM si_optouts WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM ms_streaks WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM ce_birthdays WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM ce_votes WHERE user_id=%s AND poll_id IN (SELECT id FROM ce_polls WHERE guild_id=%s)",
 "DELETE FROM ce_suggestions WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mn_inbox WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mb_awards WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM gc_scores WHERE guild_id=%s AND user_id=%s",
)
def export_member_data(db_cursor,guild_id,user_id):
    payload={"guild_id":int(guild_id),"user_id":int(user_id),"data":{}}
    with db_cursor() as (_,cur):
        for key,query in EXPORT_QUERIES.items():
            cur.execute(query,(guild_id,user_id))
            rows=cur.fetchall()
            payload["data"][key]=[list(row) for row in rows] if key in {"inventory","notes","tasks","reminders","bookmarks","snippets"} else (list(rows[0]) if rows else None)
    return payload
def delete_member_data(db_cursor,guild_id,user_id):
    deleted={}
    with db_cursor() as (_,cur):
        for index,statement in enumerate(DELETE_STATEMENTS):
            if "rep_gifts" in statement:
                cur.execute(statement,(guild_id,user_id,user_id))
            elif "ce_votes" in statement:
                cur.execute(statement,(user_id,guild_id))
            else:
                cur.execute(statement,(guild_id,user_id))
            deleted[str(index)]=cur.rowcount
    return deleted
def register_data_privacy(tree,client,db_cursor):
    group=tree.get_command("arsivim")
    if group is None: raise RuntimeError("arsivim grubu bulunamadı")
    @group.command(name="verilerim",description="Bu sunucuda özellik modüllerinde saklanan verilerini dışa aktar.")
    async def export_data(interaction:discord.Interaction):
        payload=export_member_data(db_cursor,interaction.guild_id or 0,interaction.user.id)
        text=json.dumps(payload,ensure_ascii=False,default=str,indent=2)
        file=discord.File(fp=__import__("io").BytesIO(text.encode("utf-8")),filename="verilerim.json")
        await interaction.response.send_message("Kişisel verilerinin dışa aktarımı hazır.",file=file,ephemeral=True)
    @group.command(name="verilerimi_sil",description="Özellik modüllerindeki kişisel verilerini sil.")
    async def delete_data(interaction:discord.Interaction,onay:str):
        if onay.casefold()!="sil": return await interaction.response.send_message("Onaylamak için onay alanına sil yaz.",ephemeral=True)
        deleted=delete_member_data(db_cursor,interaction.guild_id or 0,interaction.user.id)
        await interaction.response.send_message("Kişisel verilerin bu sunucudaki desteklenen özellik tablolarından silindi.",ephemeral=True)
    return True


# ===== INLINE: db_maintenance.py =====
"""Safe database maintenance and retention helpers."""
from datetime import datetime,timezone
import logging

logger=logging.getLogger("discord_bot.database")

MAINTENANCE_DDL="""
CREATE TABLE IF NOT EXISTS bot_maintenance_runs(
 id BIGSERIAL PRIMARY KEY,task TEXT NOT NULL,started_at TIMESTAMPTZ NOT NULL,
 finished_at TIMESTAMPTZ,deleted_rows BIGINT NOT NULL DEFAULT 0,
 status TEXT NOT NULL,detail TEXT NOT NULL DEFAULT ''
);
CREATE INDEX IF NOT EXISTS bot_maintenance_started ON bot_maintenance_runs(started_at DESC);
"""

def ensure_maintenance_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(MAINTENANCE_DDL)

def record_run(db_cursor,task,status,deleted_rows=0,detail=""):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO bot_maintenance_runs(task,started_at,finished_at,deleted_rows,status,detail) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(task,datetime.now(timezone.utc),datetime.now(timezone.utc),int(deleted_rows),status,str(detail)[:500]))
        return cur.fetchone()[0]

def cleanup_old_reminders(db_cursor,days=90,dry_run=True):
    days=max(1,min(3650,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT COUNT(*) FROM mt_reminders WHERE sent=TRUE AND due_at<NOW()-(%s * INTERVAL '1 day')",(days,))
        count=cur.fetchone()[0]
        if not dry_run:
            cur.execute("DELETE FROM mt_reminders WHERE sent=TRUE AND due_at<NOW()-(%s * INTERVAL '1 day')",(days,))
            count=cur.rowcount
    return int(count)

def cleanup_old_suggestions(db_cursor,days=365,dry_run=True):
    days=max(30,min(3650,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT COUNT(*) FROM ce_suggestions WHERE status IN ('accepted','rejected') AND created_at<NOW()-(%s * INTERVAL '1 day')",(days,))
        count=cur.fetchone()[0]
        if not dry_run:
            cur.execute("DELETE FROM ce_suggestions WHERE status IN ('accepted','rejected') AND created_at<NOW()-(%s * INTERVAL '1 day')",(days,))
            count=cur.rowcount
    return int(count)

def cleanup_expired_sessions(db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("DELETE FROM gc_sessions WHERE expires_at<NOW()")
        return cur.rowcount

def vacuum_analyze_recommended_tables(db_cursor):
    # VACUUM cannot run inside the transactional db_cursor context. Return
    # maintenance guidance rather than issuing an unsafe command here.
    return ["hub_wallets","hub_inventory","ce_votes","ce_suggestions","mt_reminders","gc_scores"]

def get_maintenance_history(db_cursor,limit=20):
    limit=max(1,min(100,int(limit)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT id,task,started_at,finished_at,deleted_rows,status,detail FROM bot_maintenance_runs ORDER BY id DESC LIMIT %s",(limit,))
        return cur.fetchall()

def run_retention_cleanup(db_cursor,dry_run=True):
    ensure_maintenance_schema(db_cursor)
    results={}
    jobs=(("reminders",cleanup_old_reminders),("suggestions",cleanup_old_suggestions),("game_sessions",cleanup_expired_sessions))
    for name,job in jobs:
        started=datetime.now(timezone.utc)
        try:
            deleted=job(db_cursor,dry_run=dry_run) if name!="game_sessions" else (0 if dry_run else job(db_cursor))
            status="preview" if dry_run else "completed"
            record_run(db_cursor,name,status,deleted,"dry-run" if dry_run else "retention policy")
            results[name]={"deleted":deleted,"status":status}
        except Exception as exc:
            logger.exception("Retention task failed: %s",name)
            record_run(db_cursor,name,"failed",0,type(exc).__name__)
            results[name]={"deleted":0,"status":"failed","error":type(exc).__name__}
    return results

def format_maintenance_report(results):
    lines=[]
    for name,result in results.items():
        lines.append(f"{name}: {result.get('status')} · {result.get('deleted',0)} kayıt")
    return "\n".join(lines) or "Bakım görevi yok."

def register_maintenance(client,db_cursor,interval_hours=24):
    import asyncio
    ensure_maintenance_schema(db_cursor)
    @_client_listen("on_ready")
    async def _start_maintenance():
        if getattr(client,"_maintenance_started",False): return
        client._maintenance_started=True
        async def loop():
            await client.wait_until_ready()
            while not client.is_closed():
                try:
                    await asyncio.to_thread(run_retention_cleanup,db_cursor,False)
                    await asyncio.sleep(max(1,int(interval_hours))*3600)
                except asyncio.CancelledError: raise
                except Exception:
                    logger.exception("Database maintenance loop failed")
                    await asyncio.sleep(3600)
        client.loop.create_task(loop())
    return True


# ===== INLINE: developer_tools.py =====
"""Runtime extension registry and safe startup diagnostics."""
import importlib
import logging
import time
from dataclasses import dataclass

logger=logging.getLogger("discord_bot.extensions")
@dataclass
class ExtensionResult:
    name:str
    loaded:bool
    elapsed_ms:float
    error:str=""
class ExtensionRegistry:
    def __init__(self):
        self.results={}
        self.started_at=time.monotonic()
    def record(self,result):
        self.results[result.name]=result
    def summary(self):
        loaded=sum(1 for result in self.results.values() if result.loaded)
        failed=len(self.results)-loaded
        return {"loaded":loaded,"failed":failed,"total":len(self.results),"uptime":time.monotonic()-self.started_at}
    def failures(self):
        return [result for result in self.results.values() if not result.loaded]
def load_extension_module(name,register_function,*args,**kwargs):
    started=time.perf_counter()
    try:
        module=importlib.import_module(name)
        register=getattr(module,register_function)
        value=register(*args,**kwargs)
        result=ExtensionResult(name,True,(time.perf_counter()-started)*1000)
        logger.info("Extension loaded: %s",name)
        return result,value
    except Exception as exc:
        result=ExtensionResult(name,False,(time.perf_counter()-started)*1000,type(exc).__name__)
        logger.exception("Extension failed: %s",name)
        return result,None
def load_extensions(registry,specifications):
    values={}
    for spec in specifications:
        result,value=load_extension_module(spec["module"],spec["register"],*spec.get("args",()),**spec.get("kwargs",{}))
        registry.record(result)
        values[spec["module"]]=value
    return values
def format_extension_report(registry):
    lines=[]
    for name,result in sorted(registry.results.items()):
        state="OK" if result.loaded else "FAILED"
        lines.append(f"{state} {name} {result.elapsed_ms:.1f}ms {result.error}")
    summary=registry.summary()
    lines.append(f"Loaded {summary['loaded']}/{summary['total']}; failed {summary['failed']}")
    return "\n".join(lines)
def validate_extension_spec(spec):
    if not isinstance(spec,dict): raise TypeError("Extension spec must be a dict.")
    module=str(spec.get("module",""))
    register=str(spec.get("register",""))
    if not module.isidentifier() or not register.isidentifier(): raise ValueError("Invalid extension identifier.")
    return {"module":module,"register":register,"args":tuple(spec.get("args",())),"kwargs":dict(spec.get("kwargs",{}))}
def build_extension_plan(specifications):
    plan=[]
    seen=set()
    for raw in specifications:
        spec=validate_extension_spec(raw)
        if spec["module"] in seen: raise ValueError(f"Duplicate extension: {spec['module']}")
        seen.add(spec["module"])
        plan.append(spec)
    return plan
def extension_health(registry):
    failures=registry.failures()
    return {"healthy":not failures,"failed_names":[item.name for item in failures],"summary":registry.summary()}
def assert_extensions_healthy(registry):
    failures=registry.failures()
    if failures:
        raise RuntimeError("Failed extensions: "+", ".join(item.name for item in failures))
def get_extension_result(registry,name):
    return registry.results.get(name)
def list_extension_results(registry):
    return [registry.results[key] for key in sorted(registry.results)]
def make_extension_registry():
    return ExtensionRegistry()


# ===== INLINE: economy_extensions.py =====
"""Economy convenience subcommands attached to the reputation group."""
import discord
from discord import app_commands
def register_economy_extensions(tree,client,db_cursor):
    group=tree.get_command("itibar")
    if group is None: raise RuntimeError("itibar grubu bulunamadı")
    @group.command(name="jetonhediye",description="Bir üyeye küçük bir jeton hediyesi gönder.")
    async def gift(interaction:discord.Interaction,uye:discord.Member,miktar:app_commands.Range[int,1,500],mesaj:str=""):
        if uye.bot or uye.id==interaction.user.id: return await interaction.response.send_message("Kendine veya botlara hediye gönderemezsin.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE hub_wallets SET coins=coins-%s WHERE guild_id=%s AND user_id=%s AND coins >= %s RETURNING coins",(miktar,interaction.guild_id,interaction.user.id,miktar))
            sender=cur.fetchone()
            if not sender: return await interaction.response.send_message("Yeterli jetonun yok.",ephemeral=True)
            cur.execute("INSERT INTO hub_wallets(guild_id,user_id,coins,total_earned) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET coins=hub_wallets.coins+EXCLUDED.coins,total_earned=hub_wallets.total_earned+EXCLUDED.total_earned",(interaction.guild_id,uye.id,miktar,miktar))
        await interaction.response.send_message(f"🎁 {uye.mention} kullanıcısına {miktar} jeton hediye ettin. {mesaj[:120]}",allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
    @group.command(name="jetongecmis",description="Son jeton transferlerini göster.")
    async def transfers(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT sender_id,receiver_id,amount,created_at FROM hub_transfers WHERE guild_id=%s AND (sender_id=%s OR receiver_id=%s) ORDER BY id DESC LIMIT 10",(interaction.guild_id,interaction.user.id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Transfer geçmişin boş.",ephemeral=True)
        lines=[]
        for sender,receiver,amount,created in rows:
            direction="Gönderdin" if sender==interaction.user.id else "Aldın"
            lines.append(f"• {direction}: {amount} jeton · {created:%d.%m.%Y}")
        await interaction.response.send_message("💸 **Transfer geçmişi**\n"+"\n".join(lines),ephemeral=True)
    return True


# ===== INLINE: event_attendance.py =====
"""Event attendance records and check-in utility."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ea_checkins(event_id BIGINT NOT NULL REFERENCES ce_events(id) ON DELETE CASCADE,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,checked_in_at TIMESTAMPTZ DEFAULT NOW(),checked_by BIGINT,PRIMARY KEY(event_id,user_id));
"""
def ensure_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
def check_in(db_cursor,guild_id,event_id,user_id,checked_by=None):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO ea_checkins(event_id,guild_id,user_id,checked_by) SELECT id,%s,%s,%s FROM ce_events WHERE id=%s AND guild_id=%s AND starts_at<=NOW()+INTERVAL '30 minutes' ON CONFLICT DO NOTHING RETURNING user_id",(guild_id,user_id,checked_by,event_id,guild_id))
        return cur.fetchone() is not None
def list_checkins(db_cursor,guild_id,event_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT user_id,checked_in_at,checked_by FROM ea_checkins WHERE guild_id=%s AND event_id=%s ORDER BY checked_in_at",(guild_id,event_id))
        return cur.fetchall()
def checkin_count(db_cursor,guild_id,event_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT COUNT(*) FROM ea_checkins WHERE guild_id=%s AND event_id=%s",(guild_id,event_id))
        return cur.fetchone()[0]
def register_event_attendance(tree,client,db_cursor):
    ensure_schema(db_cursor)
    group=tree.get_command("etkinlik")
    if group is None: raise RuntimeError("etkinlik grubu bulunamadı")
    @group.command(name="yoklama",description="Başlamış veya yaklaşan etkinlik için katılım yoklaması.")
    async def checkin(interaction:discord.Interaction,etkinlik_id:int):
        ok=check_in(db_cursor,interaction.guild_id,etkinlik_id,interaction.user.id,interaction.user.id)
        if not ok: return await interaction.response.send_message("Etkinlik bulunamadı, henüz başlamadı veya yoklaman zaten alınmış.",ephemeral=True)
        await interaction.response.send_message("✅ Katılımın kaydedildi.",ephemeral=True)
    @group.command(name="yoklama_listesi",description="Etkinliğin yoklama listesini göster.")
    @discord.app_commands.checks.has_permissions(manage_events=True)
    async def checkin_list(interaction:discord.Interaction,etkinlik_id:int):
        rows=list_checkins(db_cursor,interaction.guild_id,etkinlik_id)
        if not rows: return await interaction.response.send_message("Yoklama kaydı yok.",ephemeral=True)
        lines=[f"• <@{uid}> — {when:%d.%m %H:%M}" for uid,when,actor in rows]
        await interaction.response.send_message(f"Katılım: {len(rows)}\n"+"\n".join(lines),ephemeral=True)
    return True


# ===== INLINE: event_rsvp.py =====
"""RSVP management for events already created by community_events."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS er_rsvps(event_id BIGINT NOT NULL REFERENCES ce_events(id) ON DELETE CASCADE,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,status TEXT NOT NULL CHECK(status IN ('yes','no','maybe')),updated_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(event_id,user_id));
CREATE INDEX IF NOT EXISTS er_event_status ON er_rsvps(guild_id,event_id,status);
"""
def register_event_rsvp(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("etkinlik")
    if group is None: raise RuntimeError("etkinlik komut grubu bulunamadı")
    @group.command(name="katil",description="Bir etkinliğe katılım durumunu bildir.")
    async def rsvp(interaction:discord.Interaction,etkinlik_id:int,durum:str):
        if durum not in {"yes","no","maybe"}: return await interaction.response.send_message("Durum yes, no veya maybe olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,starts_at FROM ce_events WHERE id=%s AND guild_id=%s",(etkinlik_id,interaction.guild_id))
            event=cur.fetchone()
            if not event: return await interaction.response.send_message("Etkinlik bulunamadı.",ephemeral=True)
            if event[1].timestamp()<=discord.utils.utcnow().timestamp(): return await interaction.response.send_message("Başlamış etkinliğe katılım değiştirilemez.",ephemeral=True)
            cur.execute("INSERT INTO er_rsvps(event_id,guild_id,user_id,status) VALUES(%s,%s,%s,%s) ON CONFLICT(event_id,user_id) DO UPDATE SET status=EXCLUDED.status,updated_at=NOW()",(etkinlik_id,interaction.guild_id,interaction.user.id,durum))
        labels={"yes":"Katılıyorum","no":"Katılmıyorum","maybe":"Belki"}
        await interaction.response.send_message(f"{event[0]} için durumun: **{labels[durum]}**",ephemeral=True)
    @group.command(name="katilimcilar",description="Etkinliğin katılım listesini göster.")
    async def attendees(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT status,COUNT(*) FROM er_rsvps WHERE guild_id=%s AND event_id=%s GROUP BY status",(interaction.guild_id,etkinlik_id))
            counts=dict(cur.fetchall())
            cur.execute("SELECT user_id,status FROM er_rsvps WHERE guild_id=%s AND event_id=%s ORDER BY updated_at DESC LIMIT 40",(interaction.guild_id,etkinlik_id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz katılım yanıtı yok.",ephemeral=True)
        lines=[f"• <@{uid}> — {status}" for uid,status in rows]
        embed=discord.Embed(title=f"Etkinlik #{etkinlik_id} katılımcıları",description="\n".join(lines),color=discord.Color.green())
        embed.add_field(name="Katılıyor",value=str(counts.get("yes",0)))
        embed.add_field(name="Belki",value=str(counts.get("maybe",0)))
        embed.add_field(name="Katılmıyor",value=str(counts.get("no",0)))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    return True


# ===== INLINE: event_tools_extensions.py =====
"""Extra event calendar utilities."""
import discord
from discord import app_commands
def register_event_tools_extensions(tree,client,db_cursor):
    group=tree.get_command("etkinlik")
    if group is None: raise RuntimeError("etkinlik grubu bulunamadı")
    @group.command(name="sil",description="Kendi oluşturduğun etkinliği sil.")
    async def delete_event(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM ce_events WHERE id=%s AND guild_id=%s AND (owner_id=%s OR %s=TRUE) RETURNING title",(etkinlik_id,interaction.guild_id,interaction.user.id,interaction.user.guild_permissions.manage_guild))
            row=cur.fetchone()
        await interaction.response.send_message(f"{row[0]} etkinliği silindi." if row else "Etkinlik bulunamadı veya yetkin yok.",ephemeral=True)
    @group.command(name="duzenle",description="Kendi etkinliğinin açıklamasını güncelle.")
    async def edit_event(interaction:discord.Interaction,etkinlik_id:int,aciklama:str):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE ce_events SET details=%s WHERE id=%s AND guild_id=%s AND (owner_id=%s OR %s=TRUE) AND starts_at>NOW() RETURNING title",(aciklama[:1000],etkinlik_id,interaction.guild_id,interaction.user.id,interaction.user.guild_permissions.manage_guild))
            row=cur.fetchone()
        await interaction.response.send_message(f"{row[0]} etkinliği güncellendi." if row else "Etkinlik bulunamadı veya düzenleme yetkin yok.",ephemeral=True)
    @group.command(name="yaklasan",description="Önümüzdeki 30 gün içindeki etkinlikleri listeler.")
    async def upcoming(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,starts_at FROM ce_events WHERE guild_id=%s AND starts_at BETWEEN NOW() AND NOW()+INTERVAL '30 days' ORDER BY starts_at LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Önümüzdeki 30 günde etkinlik yok.",ephemeral=True)
        lines=[f"#{i} **{title}** — {discord.utils.format_dt(starts,style='R')}" for i,title,starts in rows]
        await interaction.response.send_message("📅 **Yaklaşan etkinlikler**\n"+"\n".join(lines),ephemeral=True)
    return True


# ===== INLINE: event_waitlist.py =====
"""Waitlists for popular community events."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS ew_waitlist(event_id BIGINT NOT NULL REFERENCES ce_events(id) ON DELETE CASCADE,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,position BIGSERIAL,joined_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(event_id,user_id));
"""
def register_event_waitlist(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("etkinlik")
    if group is None: raise RuntimeError("etkinlik grubu bulunamadı")
    @group.command(name="bekleme_listesi",description="Bir etkinliğin bekleme listesine katıl.")
    async def join(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,starts_at FROM ce_events WHERE id=%s AND guild_id=%s",(etkinlik_id,interaction.guild_id))
            event=cur.fetchone()
            if not event: return await interaction.response.send_message("Etkinlik bulunamadı.",ephemeral=True)
            if event[1]<=discord.utils.utcnow(): return await interaction.response.send_message("Etkinlik başlamış.",ephemeral=True)
            cur.execute("INSERT INTO ew_waitlist(event_id,guild_id,user_id) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING position",(etkinlik_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message(f"Bekleme listesine {'eklendi. Sıra numaran: '+str(row[0]) if row else 'zaten kayıtlısın.'}",ephemeral=True)
    @group.command(name="bekleme_sil",description="Etkinliğin bekleme listesinden ayrıl.")
    async def leave(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM ew_waitlist WHERE event_id=%s AND guild_id=%s AND user_id=%s RETURNING user_id",(etkinlik_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Bekleme listesinden ayrıldın." if row else "Bekleme kaydın yok.",ephemeral=True)
    @group.command(name="bekleme_goster",description="Etkinliğin bekleme listesini göster.")
    @app_commands.checks.has_permissions(manage_events=True)
    async def show(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,position FROM ew_waitlist WHERE event_id=%s AND guild_id=%s ORDER BY position LIMIT 30",(etkinlik_id,interaction.guild_id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bekleme listesi boş.",ephemeral=True)
        await interaction.response.send_message("\n".join(f"{i}. <@{uid}>" for uid,i in rows),ephemeral=True)
    return True


# ===== INLINE: feature_metrics.py =====
"""Low-overhead in-memory metrics for feature usage."""
from collections import Counter,deque
from datetime import datetime,timezone
import threading
import time
class FeatureMetrics:
    def __init__(self,max_samples=10000):
        self.max_samples=max(100,int(max_samples))
        self._lock=threading.RLock()
        self._counts=Counter()
        self._durations={}
        self._events=deque(maxlen=self.max_samples)
    def increment(self,feature,amount=1,guild_id=None):
        key=str(feature)[:80]
        with self._lock:
            self._counts[key]+=int(amount)
            self._events.append((time.time(),key,guild_id))
            return self._counts[key]
    def observe(self,feature,duration):
        key=str(feature)[:80]
        value=max(0.0,float(duration))
        with self._lock:
            values=self._durations.setdefault(key,deque(maxlen=1000))
            values.append(value)
    def count(self,feature):
        with self._lock: return self._counts.get(str(feature),0)
    def snapshot(self):
        with self._lock:
            return {"counts":dict(self._counts),"durations":{key:{"samples":len(values),"average":sum(values)/len(values) if values else 0,"max":max(values) if values else 0} for key,values in self._durations.items()},"events":len(self._events),"created_at":datetime.now(timezone.utc).isoformat()}
    def reset(self):
        with self._lock:
            self._counts.clear(); self._durations.clear(); self._events.clear()
    def recent_events(self,limit=100):
        limit=max(1,min(1000,int(limit)))
        with self._lock: return list(self._events)[-limit:]
    def top_features(self,limit=10):
        limit=max(1,min(50,int(limit)))
        with self._lock: return self._counts.most_common(limit)
    def guild_usage(self,guild_id):
        with self._lock:
            return sum(1 for _,_,gid in self._events if gid==guild_id)
def attach_metrics(client):
    metrics=FeatureMetrics()
    client.feature_metrics=metrics
    @_client_listen("on_app_command_completion")
    async def _count_command(interaction,command):
        metrics.increment("command:"+command.qualified_name,guild_id=interaction.guild_id)
    @_client_listen("on_message")
    async def _count_message(message):
        if message.guild and not message.author.bot: metrics.increment("message",guild_id=message.guild.id)
    @_client_listen("on_voice_state_update")
    async def _count_voice(member,before,after):
        if before.channel!=after.channel: metrics.increment("voice_change",guild_id=member.guild.id)
    return metrics
def metrics_text(metrics):
    snapshot=metrics.snapshot()
    lines=[]
    for name,count in sorted(snapshot["counts"].items(),key=lambda item:item[1],reverse=True):
        lines.append(f"{name}: {count}")
    return "\n".join(lines) or "Henüz metrik yok."


# ===== INLINE: game_question_bank.py =====
"""Large original arithmetic question bank for repeatable quiz sessions.
Each item is (question, four answer labels, correct option index).
"""
QUESTIONS = (
    ("60 - 28 işleminin sonucu kaçtır?", ("33", "30", "37", "32"), 3),
    ("45 × 61 işleminin sonucu kaçtır?", ("2743", "2750", "2745", "2746"), 2),
    ("434 ÷ 62 işleminin sonucu kaçtır?", ("12", "7", "8", "5"), 1),
    ("79 sayısının %36 değeri kaçtır?", ("28.44", "38.44", "18.44", "48.44"), 0),
    ("96 + 65 işleminin sonucu kaçtır?", ("162", "159", "166", "161"), 3),
    ("124 - 113 işleminin sonucu kaçtır?", ("9", "16", "11", "12"), 2),
    ("130 × 40 işleminin sonucu kaçtır?", ("5205", "5200", "5201", "5198"), 1),
    ("10143 ÷ 147 işleminin sonucu kaçtır?", ("69", "79", "59", "89"), 0),
    ("27 sayısının %15 değeri kaçtır?", ("5.05", "2.05", "9.05", "4.05"), 3),
    ("44 + 44 işleminin sonucu kaçtır?", ("86", "93", "88", "89"), 2),
    ("134 - 61 işleminin sonucu kaçtır?", ("78", "73", "74", "71"), 1),
    ("78 × 19 işleminin sonucu kaçtır?", ("1482", "1492", "1472", "1502"), 0),
    ("4560 ÷ 95 işleminin sonucu kaçtır?", ("49", "46", "53", "48"), 3),
    ("112 sayısının %77 değeri kaçtır?", ("84.24", "91.24", "86.24", "87.24"), 2),
    ("129 + 23 işleminin sonucu kaçtır?", ("157", "152", "153", "150"), 1),
    ("198 - 146 işleminin sonucu kaçtır?", ("52", "62", "42", "72"), 0),
    ("26 × 81 işleminin sonucu kaçtır?", ("2107", "2104", "2111", "2106"), 3),
    ("1161 ÷ 43 işleminin sonucu kaçtır?", ("25", "32", "27", "28"), 2),
    ("60 sayısının %56 değeri kaçtır?", ("38.6", "33.6", "34.6", "31.6"), 1),
    ("77 + 85 işleminin sonucu kaçtır?", ("162", "172", "152", "182"), 0),
    ("125 - 94 işleminin sonucu kaçtır?", ("32", "29", "36", "31"), 3),
    ("111 × 60 işleminin sonucu kaçtır?", ("6658", "6665", "6660", "6661"), 2),
    ("768 ÷ 128 işleminin sonucu kaçtır?", ("11", "6", "7", "4"), 1),
    ("145 sayısının %35 değeri kaçtır?", ("50.75", "60.75", "40.75", "70.75"), 0),
    ("25 + 64 işleminin sonucu kaçtır?", ("90", "87", "94", "89"), 3),
    ("52 - 42 işleminin sonucu kaçtır?", ("8", "15", "10", "11"), 2),
    ("59 × 39 işleminin sonucu kaçtır?", ("2306", "2301", "2302", "2299"), 1),
    ("5168 ÷ 76 işleminin sonucu kaçtır?", ("68", "78", "58", "88"), 0),
    ("93 sayısının %14 değeri kaçtır?", ("14.02", "11.02", "18.02", "13.02"), 3),
    ("110 + 43 işleminin sonucu kaçtır?", ("151", "158", "153", "154"), 2),
    ("199 - 127 işleminin sonucu kaçtır?", ("77", "72", "73", "70"), 1),
    ("144 × 18 işleminin sonucu kaçtır?", ("2592", "2602", "2582", "2612"), 0),
    ("1128 ÷ 24 işleminin sonucu kaçtır?", ("48", "45", "52", "47"), 3),
    ("41 sayısının %76 değeri kaçtır?", ("29.16", "36.16", "31.16", "32.16"), 2),
    ("58 + 22 işleminin sonucu kaçtır?", ("85", "80", "81", "78"), 1),
    ("126 - 75 işleminin sonucu kaçtır?", ("51", "61", "41", "71"), 0),
    ("92 × 80 işleminin sonucu kaçtır?", ("7361", "7358", "7365", "7360"), 3),
    ("2834 ÷ 109 işleminin sonucu kaçtır?", ("24", "31", "26", "27"), 2),
    ("126 sayısının %55 değeri kaçtır?", ("74.3", "69.3", "70.3", "67.3"), 1),
    ("143 + 84 işleminin sonucu kaçtır?", ("227", "237", "217", "247"), 0),
    ("53 - 23 işleminin sonucu kaçtır?", ("31", "28", "35", "30"), 3),
    ("40 × 59 işleminin sonucu kaçtır?", ("2358", "2365", "2360", "2361"), 2),
    ("285 ÷ 57 işleminin sonucu kaçtır?", ("10", "5", "6", "3"), 1),
    ("74 sayısının %34 değeri kaçtır?", ("25.16", "35.16", "15.16", "45.16"), 0),
    ("91 + 63 işleminin sonucu kaçtır?", ("155", "152", "159", "154"), 3),
    ("117 - 108 işleminin sonucu kaçtır?", ("7", "14", "9", "10"), 2),
    ("125 × 38 işleminin sonucu kaçtır?", ("4755", "4750", "4751", "4748"), 1),
    ("9514 ÷ 142 işleminin sonucu kaçtır?", ("67", "77", "57", "87"), 0),
    ("22 sayısının %13 değeri kaçtır?", ("3.86", "0.8599999999999999", "7.859999999999999", "2.86"), 3),
    ("39 + 42 işleminin sonucu kaçtır?", ("79", "86", "81", "82"), 2),
    ("127 - 56 işleminin sonucu kaçtır?", ("76", "71", "72", "69"), 1),
    ("73 × 17 işleminin sonucu kaçtır?", ("1241", "1251", "1231", "1261"), 0),
    ("4140 ÷ 90 işleminin sonucu kaçtır?", ("47", "44", "51", "46"), 3),
    ("107 sayısının %75 değeri kaçtır?", ("78.25", "85.25", "80.25", "81.25"), 2),
    ("124 + 21 işleminin sonucu kaçtır?", ("150", "145", "146", "143"), 1),
    ("191 - 141 işleminin sonucu kaçtır?", ("50", "60", "40", "70"), 0),
    ("21 × 79 işleminin sonucu kaçtır?", ("1660", "1657", "1664", "1659"), 3),
    ("950 ÷ 38 işleminin sonucu kaçtır?", ("23", "30", "25", "26"), 2),
    ("55 sayısının %54 değeri kaçtır?", ("34.7", "29.7", "30.7", "27.7"), 1),
    ("72 + 83 işleminin sonucu kaçtır?", ("155", "165", "145", "175"), 0),
    ("118 - 89 işleminin sonucu kaçtır?", ("30", "27", "34", "29"), 3),
    ("106 × 58 işleminin sonucu kaçtır?", ("6146", "6153", "6148", "6149"), 2),
    ("492 ÷ 123 işleminin sonucu kaçtır?", ("9", "4", "5", "2"), 1),
    ("140 sayısının %33 değeri kaçtır?", ("46.2", "56.2", "36.2", "66.2"), 0),
    ("20 + 62 işleminin sonucu kaçtır?", ("83", "80", "87", "82"), 3),
    ("45 - 37 işleminin sonucu kaçtır?", ("6", "13", "8", "9"), 2),
    ("54 × 37 işleminin sonucu kaçtır?", ("2003", "1998", "1999", "1996"), 1),
    ("4686 ÷ 71 işleminin sonucu kaçtır?", ("66", "76", "56", "86"), 0),
    ("88 sayısının %12 değeri kaçtır?", ("11.56", "8.56", "15.56", "10.56"), 3),
    ("105 + 41 işleminin sonucu kaçtır?", ("144", "151", "146", "147"), 2),
    ("192 - 122 işleminin sonucu kaçtır?", ("75", "70", "71", "68"), 1),
    ("139 × 16 işleminin sonucu kaçtır?", ("2224", "2234", "2214", "2244"), 0),
    ("855 ÷ 19 işleminin sonucu kaçtır?", ("46", "43", "50", "45"), 3),
    ("36 sayısının %74 değeri kaçtır?", ("24.64", "31.64", "26.64", "27.64"), 2),
    ("53 + 20 işleminin sonucu kaçtır?", ("78", "73", "74", "71"), 1),
    ("119 - 70 işleminin sonucu kaçtır?", ("49", "59", "39", "69"), 0),
    ("87 × 78 işleminin sonucu kaçtır?", ("6787", "6784", "6791", "6786"), 3),
    ("2496 ÷ 104 işleminin sonucu kaçtır?", ("22", "29", "24", "25"), 2),
    ("121 sayısının %53 değeri kaçtır?", ("69.13", "64.13", "65.13", "62.129999999999995"), 1),
    ("138 + 82 işleminin sonucu kaçtır?", ("220", "230", "210", "240"), 0),
    ("46 - 18 işleminin sonucu kaçtır?", ("29", "26", "33", "28"), 3),
    ("35 × 57 işleminin sonucu kaçtır?", ("1993", "2000", "1995", "1996"), 2),
    ("156 ÷ 52 işleminin sonucu kaçtır?", ("8", "3", "4", "1"), 1),
    ("69 sayısının %32 değeri kaçtır?", ("22.08", "32.08", "12.079999999999998", "42.08"), 0),
    ("86 + 61 işleminin sonucu kaçtır?", ("148", "145", "152", "147"), 3),
    ("110 - 103 işleminin sonucu kaçtır?", ("5", "12", "7", "8"), 2),
    ("120 × 36 işleminin sonucu kaçtır?", ("4325", "4320", "4321", "4318"), 1),
    ("8905 ÷ 137 işleminin sonucu kaçtır?", ("65", "75", "55", "85"), 0),
    ("17 sayısının %11 değeri kaçtır?", ("2.87", "-0.1299999999999999", "6.87", "1.87"), 3),
    ("34 + 40 işleminin sonucu kaçtır?", ("72", "79", "74", "75"), 2),
    ("120 - 51 işleminin sonucu kaçtır?", ("74", "69", "70", "67"), 1),
    ("68 × 15 işleminin sonucu kaçtır?", ("1020", "1030", "1010", "1040"), 0),
    ("3740 ÷ 85 işleminin sonucu kaçtır?", ("45", "42", "49", "44"), 3),
    ("102 sayısının %73 değeri kaçtır?", ("72.46", "79.46", "74.46", "75.46"), 2),
    ("119 + 19 işleminin sonucu kaçtır?", ("143", "138", "139", "136"), 1),
    ("184 - 136 işleminin sonucu kaçtır?", ("48", "58", "38", "68"), 0),
    ("16 × 77 işleminin sonucu kaçtır?", ("1233", "1230", "1237", "1232"), 3),
    ("759 ÷ 33 işleminin sonucu kaçtır?", ("21", "28", "23", "24"), 2),
    ("50 sayısının %52 değeri kaçtır?", ("31", "26", "27", "24"), 1),
    ("67 + 81 işleminin sonucu kaçtır?", ("148", "158", "138", "168"), 0),
    ("111 - 84 işleminin sonucu kaçtır?", ("28", "25", "32", "27"), 3),
    ("101 × 56 işleminin sonucu kaçtır?", ("5654", "5661", "5656", "5657"), 2),
    ("10030 ÷ 118 işleminin sonucu kaçtır?", ("90", "85", "86", "83"), 1),
    ("135 sayısının %31 değeri kaçtır?", ("41.85", "51.85", "31.85", "61.85"), 0),
    ("15 + 60 işleminin sonucu kaçtır?", ("76", "73", "80", "75"), 3),
    ("38 - 32 işleminin sonucu kaçtır?", ("4", "11", "6", "7"), 2),
    ("49 × 35 işleminin sonucu kaçtır?", ("1720", "1715", "1716", "1713"), 1),
    ("4224 ÷ 66 işleminin sonucu kaçtır?", ("64", "74", "54", "84"), 0),
    ("83 sayısının %10 değeri kaçtır?", ("9.3", "6.300000000000001", "13.3", "8.3"), 3),
    ("100 + 39 işleminin sonucu kaçtır?", ("137", "144", "139", "140"), 2),
    ("185 - 117 işleminin sonucu kaçtır?", ("73", "68", "69", "66"), 1),
    ("134 × 14 işleminin sonucu kaçtır?", ("1876", "1886", "1866", "1896"), 0),
    ("602 ÷ 14 işleminin sonucu kaçtır?", ("44", "41", "48", "43"), 3),
    ("31 sayısının %72 değeri kaçtır?", ("20.32", "27.32", "22.32", "23.32"), 2),
    ("48 + 18 işleminin sonucu kaçtır?", ("71", "66", "67", "64"), 1),
    ("112 - 65 işleminin sonucu kaçtır?", ("47", "57", "37", "67"), 0),
    ("82 × 76 işleminin sonucu kaçtır?", ("6233", "6230", "6237", "6232"), 3),
    ("2178 ÷ 99 işleminin sonucu kaçtır?", ("20", "27", "22", "23"), 2),
    ("116 sayısının %51 değeri kaçtır?", ("64.16", "59.16", "60.16", "57.16"), 1),
    ("133 + 80 işleminin sonucu kaçtır?", ("213", "223", "203", "233"), 0),
    ("39 - 13 işleminin sonucu kaçtır?", ("27", "24", "31", "26"), 3),
    ("30 × 55 işleminin sonucu kaçtır?", ("1648", "1655", "1650", "1651"), 2),
    ("3948 ÷ 47 işleminin sonucu kaçtır?", ("89", "84", "85", "82"), 1),
    ("64 sayısının %30 değeri kaçtır?", ("19.2", "29.2", "9.2", "39.2"), 0),
    ("81 + 59 işleminin sonucu kaçtır?", ("141", "138", "145", "140"), 3),
    ("103 - 98 işleminin sonucu kaçtır?", ("3", "10", "5", "6"), 2),
    ("115 × 34 işleminin sonucu kaçtır?", ("3915", "3910", "3911", "3908"), 1),
    ("8316 ÷ 132 işleminin sonucu kaçtır?", ("63", "73", "53", "83"), 0),
    ("12 sayısının %9 değeri kaçtır?", ("2.08", "-0.9199999999999999", "6.08", "1.08"), 3),
    ("29 + 38 işleminin sonucu kaçtır?", ("65", "72", "67", "68"), 2),
    ("113 - 46 işleminin sonucu kaçtır?", ("72", "67", "68", "65"), 1),
    ("63 × 13 işleminin sonucu kaçtır?", ("819", "829", "809", "839"), 0),
    ("3360 ÷ 80 işleminin sonucu kaçtır?", ("43", "40", "47", "42"), 3),
    ("97 sayısının %71 değeri kaçtır?", ("66.87", "73.87", "68.87", "69.87"), 2),
    ("114 + 17 işleminin sonucu kaçtır?", ("136", "131", "132", "129"), 1),
    ("177 - 131 işleminin sonucu kaçtır?", ("46", "56", "36", "66"), 0),
    ("11 × 75 işleminin sonucu kaçtır?", ("826", "823", "830", "825"), 3),
    ("588 ÷ 28 işleminin sonucu kaçtır?", ("19", "26", "21", "22"), 2),
    ("45 sayısının %50 değeri kaçtır?", ("27.5", "22.5", "23.5", "20.5"), 1),
    ("62 + 79 işleminin sonucu kaçtır?", ("141", "151", "131", "161"), 0),
    ("104 - 79 işleminin sonucu kaçtır?", ("26", "23", "30", "25"), 3),
    ("96 × 54 işleminin sonucu kaçtır?", ("5182", "5189", "5184", "5185"), 2),
    ("9379 ÷ 113 işleminin sonucu kaçtır?", ("88", "83", "84", "81"), 1),
    ("130 sayısının %29 değeri kaçtır?", ("37.7", "47.7", "27.700000000000003", "57.7"), 0),
    ("147 + 58 işleminin sonucu kaçtır?", ("206", "203", "210", "205"), 3),
    ("31 - 27 işleminin sonucu kaçtır?", ("2", "9", "4", "5"), 2),
    ("44 × 33 işleminin sonucu kaçtır?", ("1457", "1452", "1453", "1450"), 1),
    ("3782 ÷ 61 işleminin sonucu kaçtır?", ("62", "72", "52", "82"), 0),
    ("78 sayısının %8 değeri kaçtır?", ("7.24", "4.24", "11.24", "6.24"), 3),
    ("95 + 37 işleminin sonucu kaçtır?", ("130", "137", "132", "133"), 2),
    ("178 - 112 işleminin sonucu kaçtır?", ("71", "66", "67", "64"), 1),
    ("129 × 12 işleminin sonucu kaçtır?", ("1548", "1558", "1538", "1568"), 0),
    ("5986 ÷ 146 işleminin sonucu kaçtır?", ("42", "39", "46", "41"), 3),
    ("26 sayısının %70 değeri kaçtır?", ("16.2", "23.2", "18.2", "19.2"), 2),
    ("43 + 16 işleminin sonucu kaçtır?", ("64", "59", "60", "57"), 1),
    ("105 - 60 işleminin sonucu kaçtır?", ("45", "55", "35", "65"), 0),
    ("77 × 74 işleminin sonucu kaçtır?", ("5699", "5696", "5703", "5698"), 3),
    ("1880 ÷ 94 işleminin sonucu kaçtır?", ("18", "25", "20", "21"), 2),
    ("111 sayısının %49 değeri kaçtır?", ("59.39", "54.39", "55.39", "52.39"), 1),
    ("128 + 78 işleminin sonucu kaçtır?", ("206", "216", "196", "226"), 0),
    ("169 - 145 işleminin sonucu kaçtır?", ("25", "22", "29", "24"), 3),
    ("25 × 53 işleminin sonucu kaçtır?", ("1323", "1330", "1325", "1326"), 2),
    ("3444 ÷ 42 işleminin sonucu kaçtır?", ("87", "82", "83", "80"), 1),
    ("59 sayısının %28 değeri kaçtır?", ("16.52", "26.52", "6.52", "36.519999999999996"), 0),
    ("76 + 57 işleminin sonucu kaçtır?", ("134", "131", "138", "133"), 3),
    ("96 - 93 işleminin sonucu kaçtır?", ("1", "8", "3", "4"), 2),
    ("110 × 32 işleminin sonucu kaçtır?", ("3525", "3520", "3521", "3518"), 1),
    ("7747 ÷ 127 işleminin sonucu kaçtır?", ("61", "71", "51", "81"), 0),
    ("144 sayısının %7 değeri kaçtır?", ("11.08", "8.08", "15.08", "10.08"), 3),
    ("24 + 36 işleminin sonucu kaçtır?", ("58", "65", "60", "61"), 2),
    ("106 - 41 işleminin sonucu kaçtır?", ("70", "65", "66", "63"), 1),
    ("58 × 11 işleminin sonucu kaçtır?", ("638", "648", "628", "658"), 0),
    ("3000 ÷ 75 işleminin sonucu kaçtır?", ("41", "38", "45", "40"), 3),
    ("92 sayısının %69 değeri kaçtır?", ("61.48", "68.47999999999999", "63.48", "64.47999999999999"), 2),
    ("109 + 15 işleminin sonucu kaçtır?", ("129", "124", "125", "122"), 1),
    ("170 - 126 işleminin sonucu kaçtır?", ("44", "54", "34", "64"), 0),
    ("143 × 73 işleminin sonucu kaçtır?", ("10440", "10437", "10444", "10439"), 3),
    ("437 ÷ 23 işleminin sonucu kaçtır?", ("17", "24", "19", "20"), 2),
    ("40 sayısının %48 değeri kaçtır?", ("24.2", "19.2", "20.2", "17.2"), 1),
    ("57 + 77 işleminin sonucu kaçtır?", ("134", "144", "124", "154"), 0),
    ("97 - 74 işleminin sonucu kaçtır?", ("24", "21", "28", "23"), 3),
    ("91 × 52 işleminin sonucu kaçtır?", ("4730", "4737", "4732", "4733"), 2),
    ("8748 ÷ 108 işleminin sonucu kaçtır?", ("86", "81", "82", "79"), 1),
    ("125 sayısının %27 değeri kaçtır?", ("33.75", "43.75", "23.75", "53.75"), 0),
    ("142 + 56 işleminin sonucu kaçtır?", ("199", "196", "203", "198"), 3),
    ("107 - 22 işleminin sonucu kaçtır?", ("83", "90", "85", "86"), 2),
    ("39 × 31 işleminin sonucu kaçtır?", ("1214", "1209", "1210", "1207"), 1),
    ("3360 ÷ 56 işleminin sonucu kaçtır?", ("60", "70", "50", "80"), 0),
    ("73 sayısının %6 değeri kaçtır?", ("5.38", "2.38", "9.379999999999999", "4.38"), 3),
    ("90 + 35 işleminin sonucu kaçtır?", ("123", "130", "125", "126"), 2),
    ("171 - 107 işleminin sonucu kaçtır?", ("69", "64", "65", "62"), 1),
    ("124 × 10 işleminin sonucu kaçtır?", ("1240", "1250", "1230", "1260"), 0),
    ("5499 ÷ 141 işleminin sonucu kaçtır?", ("40", "37", "44", "39"), 3),
    ("21 sayısının %68 değeri kaçtır?", ("12.28", "19.28", "14.28", "15.28"), 2),
    ("38 + 14 işleminin sonucu kaçtır?", ("57", "52", "53", "50"), 1),
    ("98 - 55 işleminin sonucu kaçtır?", ("43", "53", "33", "63"), 0),
    ("72 × 72 işleminin sonucu kaçtır?", ("5185", "5182", "5189", "5184"), 3),
    ("1602 ÷ 89 işleminin sonucu kaçtır?", ("16", "23", "18", "19"), 2),
    ("106 sayısının %47 değeri kaçtır?", ("54.82", "49.82", "50.82", "47.82"), 1),
    ("123 + 76 işleminin sonucu kaçtır?", ("199", "209", "189", "219"), 0),
    ("162 - 140 işleminin sonucu kaçtır?", ("23", "20", "27", "22"), 3),
    ("20 × 51 işleminin sonucu kaçtır?", ("1018", "1025", "1020", "1021"), 2),
    ("2960 ÷ 37 işleminin sonucu kaçtır?", ("85", "80", "81", "78"), 1),
    ("54 sayısının %26 değeri kaçtır?", ("14.04", "24.04", "4.039999999999999", "34.04"), 0),
    ("71 + 55 işleminin sonucu kaçtır?", ("127", "124", "131", "126"), 3),
    ("172 - 88 işleminin sonucu kaçtır?", ("82", "89", "84", "85"), 2),
    ("105 × 30 işleminin sonucu kaçtır?", ("3155", "3150", "3151", "3148"), 1),
    ("7198 ÷ 122 işleminin sonucu kaçtır?", ("59", "69", "49", "79"), 0),
    ("139 sayısının %5 değeri kaçtır?", ("7.95", "4.95", "11.95", "6.95"), 3),
    ("19 + 34 işleminin sonucu kaçtır?", ("51", "58", "53", "54"), 2),
    ("99 - 36 işleminin sonucu kaçtır?", ("68", "63", "64", "61"), 1),
    ("53 × 9 işleminin sonucu kaçtır?", ("477", "487", "467", "497"), 0),
    ("2660 ÷ 70 işleminin sonucu kaçtır?", ("39", "36", "43", "38"), 3),
    ("87 sayısının %67 değeri kaçtır?", ("56.29", "63.29", "58.29", "59.29"), 2),
    ("104 + 13 işleminin sonucu kaçtır?", ("122", "117", "118", "115"), 1),
    ("163 - 121 işleminin sonucu kaçtır?", ("42", "52", "32", "62"), 0),
    ("138 × 71 işleminin sonucu kaçtır?", ("9799", "9796", "9803", "9798"), 3),
    ("306 ÷ 18 işleminin sonucu kaçtır?", ("15", "22", "17", "18"), 2),
    ("35 sayısının %46 değeri kaçtır?", ("21.1", "16.1", "17.1", "14.100000000000001"), 1),
    ("52 + 75 işleminin sonucu kaçtır?", ("127", "137", "117", "147"), 0),
    ("90 - 69 işleminin sonucu kaçtır?", ("22", "19", "26", "21"), 3),
    ("86 × 50 işleminin sonucu kaçtır?", ("4298", "4305", "4300", "4301"), 2),
    ("8137 ÷ 103 işleminin sonucu kaçtır?", ("84", "79", "80", "77"), 1),
    ("120 sayısının %25 değeri kaçtır?", ("30", "40", "20", "50"), 0),
    ("137 + 54 işleminin sonucu kaçtır?", ("192", "189", "196", "191"), 3),
    ("100 - 17 işleminin sonucu kaçtır?", ("81", "88", "83", "84"), 2),
    ("34 × 29 işleminin sonucu kaçtır?", ("991", "986", "987", "984"), 1),
    ("2958 ÷ 51 işleminin sonucu kaçtır?", ("58", "68", "48", "78"), 0),
    ("68 sayısının %4 değeri kaçtır?", ("3.72", "0.7200000000000002", "7.720000000000001", "2.72"), 3),
    ("85 + 33 işleminin sonucu kaçtır?", ("116", "123", "118", "119"), 2),
    ("164 - 102 işleminin sonucu kaçtır?", ("67", "62", "63", "60"), 1),
    ("119 × 8 işleminin sonucu kaçtır?", ("952", "962", "942", "972"), 0),
    ("5032 ÷ 136 işleminin sonucu kaçtır?", ("38", "35", "42", "37"), 3),
    ("16 sayısının %66 değeri kaçtır?", ("8.56", "15.56", "10.56", "11.56"), 2),
    ("33 + 12 işleminin sonucu kaçtır?", ("50", "45", "46", "43"), 1),
    ("91 - 50 işleminin sonucu kaçtır?", ("41", "51", "31", "61"), 0),
    ("67 × 70 işleminin sonucu kaçtır?", ("4691", "4688", "4695", "4690"), 3),
    ("1344 ÷ 84 işleminin sonucu kaçtır?", ("14", "21", "16", "17"), 2),
    ("101 sayısının %45 değeri kaçtır?", ("50.45", "45.45", "46.45", "43.45"), 1),
    ("118 + 74 işleminin sonucu kaçtır?", ("192", "202", "182", "212"), 0),
    ("155 - 135 işleminin sonucu kaçtır?", ("21", "18", "25", "20"), 3),
    ("15 × 49 işleminin sonucu kaçtır?", ("733", "740", "735", "736"), 2),
    ("2496 ÷ 32 işleminin sonucu kaçtır?", ("83", "78", "79", "76"), 1),
    ("49 sayısının %24 değeri kaçtır?", ("11.76", "21.759999999999998", "1.7599999999999998", "31.759999999999998"), 0),
    ("66 + 53 işleminin sonucu kaçtır?", ("120", "117", "124", "119"), 3),
    ("165 - 83 işleminin sonucu kaçtır?", ("80", "87", "82", "83"), 2),
    ("100 × 28 işleminin sonucu kaçtır?", ("2805", "2800", "2801", "2798"), 1),
    ("6669 ÷ 117 işleminin sonucu kaçtır?", ("57", "67", "47", "77"), 0),
    ("134 sayısının %3 değeri kaçtır?", ("5.02", "2.0199999999999996", "9.02", "4.02"), 3),
    ("14 + 32 işleminin sonucu kaçtır?", ("44", "51", "46", "47"), 2),
    ("92 - 31 işleminin sonucu kaçtır?", ("66", "61", "62", "59"), 1),
    ("48 × 7 işleminin sonucu kaçtır?", ("336", "346", "326", "356"), 0),
    ("2340 ÷ 65 işleminin sonucu kaçtır?", ("37", "34", "41", "36"), 3),
    ("82 sayısının %65 değeri kaçtır?", ("51.3", "58.3", "53.3", "54.3"), 2),
    ("99 + 11 işleminin sonucu kaçtır?", ("115", "110", "111", "108"), 1),
    ("156 - 116 işleminin sonucu kaçtır?", ("40", "50", "30", "60"), 0),
    ("133 × 69 işleminin sonucu kaçtır?", ("9178", "9175", "9182", "9177"), 3),
    ("195 ÷ 13 işleminin sonucu kaçtır?", ("13", "20", "15", "16"), 2),
    ("30 sayısının %44 değeri kaçtır?", ("18.2", "13.2", "14.2", "11.2"), 1),
    ("47 + 73 işleminin sonucu kaçtır?", ("120", "130", "110", "140"), 0),
    ("83 - 64 işleminin sonucu kaçtır?", ("20", "17", "24", "19"), 3),
    ("81 × 48 işleminin sonucu kaçtır?", ("3886", "3893", "3888", "3889"), 2),
    ("7546 ÷ 98 işleminin sonucu kaçtır?", ("82", "77", "78", "75"), 1),
    ("115 sayısının %23 değeri kaçtır?", ("26.45", "36.45", "16.45", "46.45"), 0),
    ("132 + 52 işleminin sonucu kaçtır?", ("185", "182", "189", "184"), 3),
    ("93 - 12 işleminin sonucu kaçtır?", ("79", "86", "81", "82"), 2),
    ("29 × 27 işleminin sonucu kaçtır?", ("788", "783", "784", "781"), 1),
    ("2576 ÷ 46 işleminin sonucu kaçtır?", ("56", "66", "46", "76"), 0),
    ("63 sayısının %85 değeri kaçtır?", ("54.55", "51.55", "58.55", "53.55"), 3),
    ("80 + 31 işleminin sonucu kaçtır?", ("109", "116", "111", "112"), 2),
    ("157 - 97 işleminin sonucu kaçtır?", ("65", "60", "61", "58"), 1),
    ("114 × 6 işleminin sonucu kaçtır?", ("684", "694", "674", "704"), 0),
    ("4585 ÷ 131 işleminin sonucu kaçtır?", ("36", "33", "40", "35"), 3),
    ("11 sayısının %64 değeri kaçtır?", ("5.04", "12.04", "7.04", "8.04"), 2),
    ("28 + 10 işleminin sonucu kaçtır?", ("43", "38", "39", "36"), 1),
    ("84 - 45 işleminin sonucu kaçtır?", ("39", "49", "29", "59"), 0),
    ("62 × 68 işleminin sonucu kaçtır?", ("4217", "4214", "4221", "4216"), 3),
    ("1106 ÷ 79 işleminin sonucu kaçtır?", ("12", "19", "14", "15"), 2),
    ("96 sayısının %43 değeri kaçtır?", ("46.28", "41.28", "42.28", "39.28"), 1),
    ("113 + 72 işleminin sonucu kaçtır?", ("185", "195", "175", "205"), 0),
    ("148 - 130 işleminin sonucu kaçtır?", ("19", "16", "23", "18"), 3),
    ("147 × 47 işleminin sonucu kaçtır?", ("6907", "6914", "6909", "6910"), 2),
    ("2052 ÷ 27 işleminin sonucu kaçtır?", ("81", "76", "77", "74"), 1),
    ("44 sayısının %22 değeri kaçtır?", ("9.68", "19.68", "0", "29.68"), 0),
    ("61 + 51 işleminin sonucu kaçtır?", ("113", "110", "117", "112"), 3),
    ("158 - 78 işleminin sonucu kaçtır?", ("78", "85", "80", "81"), 2),
    ("95 × 26 işleminin sonucu kaçtır?", ("2475", "2470", "2471", "2468"), 1),
    ("6160 ÷ 112 işleminin sonucu kaçtır?", ("55", "65", "45", "75"), 0),
    ("129 sayısının %84 değeri kaçtır?", ("109.36", "106.36", "113.36", "108.36"), 3),
    ("146 + 30 işleminin sonucu kaçtır?", ("174", "181", "176", "177"), 2),
    ("85 - 26 işleminin sonucu kaçtır?", ("64", "59", "60", "57"), 1),
    ("43 × 5 işleminin sonucu kaçtır?", ("215", "225", "205", "235"), 0),
    ("2040 ÷ 60 işleminin sonucu kaçtır?", ("35", "32", "39", "34"), 3),
    ("77 sayısının %63 değeri kaçtır?", ("46.51", "53.51", "48.51", "49.51"), 2),
    ("94 + 9 işleminin sonucu kaçtır?", ("108", "103", "104", "101"), 1),
    ("149 - 111 işleminin sonucu kaçtır?", ("38", "48", "28", "58"), 0),
    ("128 × 67 işleminin sonucu kaçtır?", ("8577", "8574", "8581", "8576"), 3),
    ("1885 ÷ 145 işleminin sonucu kaçtır?", ("11", "18", "13", "14"), 2),
    ("25 sayısının %42 değeri kaçtır?", ("15.5", "10.5", "11.5", "8.5"), 1),
    ("42 + 71 işleminin sonucu kaçtır?", ("113", "123", "103", "133"), 0),
    ("76 - 59 işleminin sonucu kaçtır?", ("18", "15", "22", "17"), 3),
    ("76 × 46 işleminin sonucu kaçtır?", ("3494", "3501", "3496", "3497"), 2),
    ("6975 ÷ 93 işleminin sonucu kaçtır?", ("80", "75", "76", "73"), 1),
    ("110 sayısının %21 değeri kaçtır?", ("23.1", "33.1", "13.100000000000001", "43.1"), 0),
    ("127 + 50 işleminin sonucu kaçtır?", ("178", "175", "182", "177"), 3),
    ("223 - 144 işleminin sonucu kaçtır?", ("77", "84", "79", "80"), 2),
    ("24 × 25 işleminin sonucu kaçtır?", ("605", "600", "601", "598"), 1),
    ("2214 ÷ 41 işleminin sonucu kaçtır?", ("54", "64", "44", "74"), 0),
    ("58 sayısının %83 değeri kaçtır?", ("49.14", "46.14", "53.14", "48.14"), 3),
    ("75 + 29 işleminin sonucu kaçtır?", ("102", "109", "104", "105"), 2),
    ("150 - 92 işleminin sonucu kaçtır?", ("63", "58", "59", "56"), 1),
    ("109 × 4 işleminin sonucu kaçtır?", ("436", "446", "426", "456"), 0),
    ("4158 ÷ 126 işleminin sonucu kaçtır?", ("34", "31", "38", "33"), 3),
    ("143 sayısının %62 değeri kaçtır?", ("86.66", "93.66", "88.66", "89.66"), 2),
    ("23 + 8 işleminin sonucu kaçtır?", ("36", "31", "32", "29"), 1),
    ("77 - 40 işleminin sonucu kaçtır?", ("37", "47", "27", "57"), 0),
    ("57 × 66 işleminin sonucu kaçtır?", ("3763", "3760", "3767", "3762"), 3),
    ("888 ÷ 74 işleminin sonucu kaçtır?", ("10", "17", "12", "13"), 2),
    ("91 sayısının %41 değeri kaçtır?", ("42.31", "37.31", "38.31", "35.31"), 1),
    ("108 + 70 işleminin sonucu kaçtır?", ("178", "188", "168", "198"), 0),
    ("141 - 125 işleminin sonucu kaçtır?", ("17", "14", "21", "16"), 3),
    ("142 × 45 işleminin sonucu kaçtır?", ("6388", "6395", "6390", "6391"), 2),
    ("1628 ÷ 22 işleminin sonucu kaçtır?", ("79", "74", "75", "72"), 1),
    ("39 sayısının %20 değeri kaçtır?", ("7.8", "17.8", "0", "27.8"), 0),
    ("56 + 49 işleminin sonucu kaçtır?", ("106", "103", "110", "105"), 3),
    ("151 - 73 işleminin sonucu kaçtır?", ("76", "83", "78", "79"), 2),
    ("90 × 24 işleminin sonucu kaçtır?", ("2165", "2160", "2161", "2158"), 1),
    ("5671 ÷ 107 işleminin sonucu kaçtır?", ("53", "63", "43", "73"), 0),
    ("124 sayısının %82 değeri kaçtır?", ("102.68", "99.68", "106.68", "101.68"), 3),
    ("141 + 28 işleminin sonucu kaçtır?", ("167", "174", "169", "170"), 2),
    ("78 - 21 işleminin sonucu kaçtır?", ("62", "57", "58", "55"), 1),
    ("38 × 3 işleminin sonucu kaçtır?", ("114", "124", "104", "134"), 0),
    ("1760 ÷ 55 işleminin sonucu kaçtır?", ("33", "30", "37", "32"), 3),
    ("72 sayısının %61 değeri kaçtır?", ("41.92", "48.92", "43.92", "44.92"), 2),
    ("89 + 7 işleminin sonucu kaçtır?", ("101", "96", "97", "94"), 1),
    ("142 - 106 işleminin sonucu kaçtır?", ("36", "46", "26", "56"), 0),
    ("123 × 65 işleminin sonucu kaçtır?", ("7996", "7993", "8000", "7995"), 3),
    ("1540 ÷ 140 işleminin sonucu kaçtır?", ("9", "16", "11", "12"), 2),
    ("20 sayısının %40 değeri kaçtır?", ("13", "8", "9", "6"), 1),
    ("37 + 69 işleminin sonucu kaçtır?", ("106", "116", "96", "126"), 0),
    ("69 - 54 işleminin sonucu kaçtır?", ("16", "13", "20", "15"), 3),
    ("71 × 44 işleminin sonucu kaçtır?", ("3122", "3129", "3124", "3125"), 2),
    ("6424 ÷ 88 işleminin sonucu kaçtır?", ("78", "73", "74", "71"), 1),
    ("105 sayısının %19 değeri kaçtır?", ("19.95", "29.95", "9.95", "39.95"), 0),
    ("122 + 48 işleminin sonucu kaçtır?", ("171", "168", "175", "170"), 3),
    ("216 - 139 işleminin sonucu kaçtır?", ("75", "82", "77", "78"), 2),
    ("19 × 23 işleminin sonucu kaçtır?", ("442", "437", "438", "435"), 1),
    ("1872 ÷ 36 işleminin sonucu kaçtır?", ("52", "62", "42", "72"), 0),
    ("53 sayısının %81 değeri kaçtır?", ("43.93", "40.93", "47.93", "42.93"), 3),
    ("70 + 27 işleminin sonucu kaçtır?", ("95", "102", "97", "98"), 2),
    ("143 - 87 işleminin sonucu kaçtır?", ("61", "56", "57", "54"), 1),
    ("104 × 85 işleminin sonucu kaçtır?", ("8840", "8850", "8830", "8860"), 0),
    ("3751 ÷ 121 işleminin sonucu kaçtır?", ("32", "29", "36", "31"), 3),
    ("138 sayısının %60 değeri kaçtır?", ("80.8", "87.8", "82.8", "83.8"), 2),
    ("18 + 6 işleminin sonucu kaçtır?", ("29", "24", "25", "22"), 1),
    ("70 - 35 işleminin sonucu kaçtır?", ("35", "45", "25", "55"), 0),
    ("52 × 64 işleminin sonucu kaçtır?", ("3329", "3326", "3333", "3328"), 3),
    ("690 ÷ 69 işleminin sonucu kaçtır?", ("8", "15", "10", "11"), 2),
    ("86 sayısının %39 değeri kaçtır?", ("38.54", "33.54", "34.54", "31.54"), 1),
    ("103 + 68 işleminin sonucu kaçtır?", ("171", "181", "161", "191"), 0),
    ("134 - 120 işleminin sonucu kaçtır?", ("15", "12", "19", "14"), 3),
    ("137 × 43 işleminin sonucu kaçtır?", ("5889", "5896", "5891", "5892"), 2),
    ("1224 ÷ 17 işleminin sonucu kaçtır?", ("77", "72", "73", "70"), 1),
    ("34 sayısının %18 değeri kaçtır?", ("6.12", "16.12", "0", "26.12"), 0),
    ("51 + 47 işleminin sonucu kaçtır?", ("99", "96", "103", "98"), 3),
    ("144 - 68 işleminin sonucu kaçtır?", ("74", "81", "76", "77"), 2),
    ("85 × 22 işleminin sonucu kaçtır?", ("1875", "1870", "1871", "1868"), 1),
    ("5202 ÷ 102 işleminin sonucu kaçtır?", ("51", "61", "41", "71"), 0),
    ("119 sayısının %80 değeri kaçtır?", ("96.2", "93.2", "100.2", "95.2"), 3),
    ("136 + 26 işleminin sonucu kaçtır?", ("160", "167", "162", "163"), 2),
    ("71 - 16 işleminin sonucu kaçtır?", ("60", "55", "56", "53"), 1),
    ("33 × 84 işleminin sonucu kaçtır?", ("2772", "2782", "2762", "2792"), 0),
    ("1500 ÷ 50 işleminin sonucu kaçtır?", ("31", "28", "35", "30"), 3),
    ("67 sayısının %59 değeri kaçtır?", ("37.53", "44.53", "39.53", "40.53"), 2),
    ("84 + 5 işleminin sonucu kaçtır?", ("94", "89", "90", "87"), 1),
    ("135 - 101 işleminin sonucu kaçtır?", ("34", "44", "24", "54"), 0),
    ("118 × 63 işleminin sonucu kaçtır?", ("7435", "7432", "7439", "7434"), 3),
    ("1215 ÷ 135 işleminin sonucu kaçtır?", ("7", "14", "9", "10"), 2),
    ("15 sayısının %38 değeri kaçtır?", ("10.7", "5.7", "6.7", "3.7"), 1),
    ("32 + 67 işleminin sonucu kaçtır?", ("99", "109", "89", "119"), 0),
    ("62 - 49 işleminin sonucu kaçtır?", ("14", "11", "18", "13"), 3),
    ("66 × 42 işleminin sonucu kaçtır?", ("2770", "2777", "2772", "2773"), 2),
    ("5893 ÷ 83 işleminin sonucu kaçtır?", ("76", "71", "72", "69"), 1),
    ("100 sayısının %17 değeri kaçtır?", ("17", "27", "7", "37"), 0),
    ("117 + 46 işleminin sonucu kaçtır?", ("164", "161", "168", "163"), 3),
    ("209 - 134 işleminin sonucu kaçtır?", ("73", "80", "75", "76"), 2),
    ("14 × 21 işleminin sonucu kaçtır?", ("299", "294", "295", "292"), 1),
    ("1550 ÷ 31 işleminin sonucu kaçtır?", ("50", "60", "40", "70"), 0),
    ("48 sayısının %79 değeri kaçtır?", ("38.92", "35.92", "42.92", "37.92"), 3),
    ("65 + 25 işleminin sonucu kaçtır?", ("88", "95", "90", "91"), 2),
    ("136 - 82 işleminin sonucu kaçtır?", ("59", "54", "55", "52"), 1),
    ("99 × 83 işleminin sonucu kaçtır?", ("8217", "8227", "8207", "8237"), 0),
    ("3364 ÷ 116 işleminin sonucu kaçtır?", ("30", "27", "34", "29"), 3),
    ("133 sayısının %58 değeri kaçtır?", ("75.14", "82.14", "77.14", "78.14"), 2),
    ("13 + 4 işleminin sonucu kaçtır?", ("22", "17", "18", "15"), 1),
    ("63 - 30 işleminin sonucu kaçtır?", ("33", "43", "23", "53"), 0),
    ("47 × 62 işleminin sonucu kaçtır?", ("2915", "2912", "2919", "2914"), 3),
    ("512 ÷ 64 işleminin sonucu kaçtır?", ("6", "13", "8", "9"), 2),
    ("81 sayısının %37 değeri kaçtır?", ("34.97", "29.97", "30.97", "27.97"), 1),
    ("98 + 66 işleminin sonucu kaçtır?", ("164", "174", "154", "184"), 0),
    ("127 - 115 işleminin sonucu kaçtır?", ("13", "10", "17", "12"), 3),
    ("132 × 41 işleminin sonucu kaçtır?", ("5410", "5417", "5412", "5413"), 2),
    ("840 ÷ 12 işleminin sonucu kaçtır?", ("75", "70", "71", "68"), 1),
    ("29 sayısının %16 değeri kaçtır?", ("4.64", "14.64", "0", "24.64"), 0),
    ("46 + 45 işleminin sonucu kaçtır?", ("92", "89", "96", "91"), 3),
    ("137 - 63 işleminin sonucu kaçtır?", ("72", "79", "74", "75"), 2),
    ("80 × 20 işleminin sonucu kaçtır?", ("1605", "1600", "1601", "1598"), 1),
    ("4753 ÷ 97 işleminin sonucu kaçtır?", ("49", "59", "39", "69"), 0),
    ("114 sayısının %78 değeri kaçtır?", ("89.92", "86.92", "93.92", "88.92"), 3),
    ("131 + 24 işleminin sonucu kaçtır?", ("153", "160", "155", "156"), 2),
    ("64 - 11 işleminin sonucu kaçtır?", ("58", "53", "54", "51"), 1),
    ("28 × 82 işleminin sonucu kaçtır?", ("2296", "2306", "2286", "2316"), 0),
    ("1260 ÷ 45 işleminin sonucu kaçtır?", ("29", "26", "33", "28"), 3),
    ("62 sayısının %57 değeri kaçtır?", ("33.34", "40.34", "35.34", "36.34"), 2),
    ("79 + 3 işleminin sonucu kaçtır?", ("87", "82", "83", "80"), 1),
    ("128 - 96 işleminin sonucu kaçtır?", ("32", "42", "22", "52"), 0),
    ("113 × 61 işleminin sonucu kaçtır?", ("6894", "6891", "6898", "6893"), 3),
    ("910 ÷ 130 işleminin sonucu kaçtır?", ("5", "12", "7", "8"), 2),
    ("147 sayısının %36 değeri kaçtır?", ("57.92", "52.92", "53.92", "50.92"), 1),
    ("27 + 65 işleminin sonucu kaçtır?", ("92", "102", "82", "112"), 0),
    ("55 - 44 işleminin sonucu kaçtır?", ("12", "9", "16", "11"), 3),
    ("61 × 40 işleminin sonucu kaçtır?", ("2438", "2445", "2440", "2441"), 2),
    ("5382 ÷ 78 işleminin sonucu kaçtır?", ("74", "69", "70", "67"), 1),
    ("95 sayısının %15 değeri kaçtır?", ("14.25", "24.25", "4.25", "34.25"), 0),
    ("112 + 44 işleminin sonucu kaçtır?", ("157", "154", "161", "156"), 3),
    ("202 - 129 işleminin sonucu kaçtır?", ("71", "78", "73", "74"), 2),
    ("146 × 19 işleminin sonucu kaçtır?", ("2779", "2774", "2775", "2772"), 1),
    ("1248 ÷ 26 işleminin sonucu kaçtır?", ("48", "58", "38", "68"), 0),
    ("43 sayısının %77 değeri kaçtır?", ("34.11", "31.11", "38.11", "33.11"), 3),
    ("60 + 23 işleminin sonucu kaçtır?", ("81", "88", "83", "84"), 2),
    ("129 - 77 işleminin sonucu kaçtır?", ("57", "52", "53", "50"), 1),
    ("94 × 81 işleminin sonucu kaçtır?", ("7614", "7624", "7604", "7634"), 0),
    ("2997 ÷ 111 işleminin sonucu kaçtır?", ("28", "25", "32", "27"), 3),
    ("128 sayısının %56 değeri kaçtır?", ("69.68", "76.68", "71.68", "72.68"), 2),
    ("145 + 85 işleminin sonucu kaçtır?", ("235", "230", "231", "228"), 1),
    ("56 - 25 işleminin sonucu kaçtır?", ("31", "41", "21", "51"), 0),
    ("42 × 60 işleminin sonucu kaçtır?", ("2521", "2518", "2525", "2520"), 3),
    ("354 ÷ 59 işleminin sonucu kaçtır?", ("4", "11", "6", "7"), 2),
    ("76 sayısının %35 değeri kaçtır?", ("31.6", "26.6", "27.6", "24.6"), 1),
    ("93 + 64 işleminin sonucu kaçtır?", ("157", "167", "147", "177"), 0),
    ("120 - 110 işleminin sonucu kaçtır?", ("11", "8", "15", "10"), 3),
    ("127 × 39 işleminin sonucu kaçtır?", ("4951", "4958", "4953", "4954"), 2),
    ("9792 ÷ 144 işleminin sonucu kaçtır?", ("73", "68", "69", "66"), 1),
    ("24 sayısının %14 değeri kaçtır?", ("3.36", "13.36", "0", "23.36"), 0),
    ("41 + 43 işleminin sonucu kaçtır?", ("85", "82", "89", "84"), 3),
    ("130 - 58 işleminin sonucu kaçtır?", ("70", "77", "72", "73"), 2),
    ("75 × 18 işleminin sonucu kaçtır?", ("1355", "1350", "1351", "1348"), 1),
    ("4324 ÷ 92 işleminin sonucu kaçtır?", ("47", "57", "37", "67"), 0),
    ("109 sayısının %76 değeri kaçtır?", ("83.84", "80.84", "87.84", "82.84"), 3),
    ("126 + 22 işleminin sonucu kaçtır?", ("146", "153", "148", "149"), 2),
    ("194 - 143 işleminin sonucu kaçtır?", ("56", "51", "52", "49"), 1),
    ("23 × 80 işleminin sonucu kaçtır?", ("1840", "1850", "1830", "1860"), 0),
    ("1040 ÷ 40 işleminin sonucu kaçtır?", ("27", "24", "31", "26"), 3),
    ("57 sayısının %55 değeri kaçtır?", ("29.35", "36.35", "31.35", "32.35"), 2),
    ("74 + 84 işleminin sonucu kaçtır?", ("163", "158", "159", "156"), 1),
    ("121 - 91 işleminin sonucu kaçtır?", ("30", "40", "20", "50"), 0),
    ("108 × 59 işleminin sonucu kaçtır?", ("6373", "6370", "6377", "6372"), 3),
    ("625 ÷ 125 işleminin sonucu kaçtır?", ("3", "10", "5", "6"), 2),
    ("142 sayısının %34 değeri kaçtır?", ("53.28", "48.28", "49.28", "46.28"), 1),
    ("22 + 63 işleminin sonucu kaçtır?", ("85", "95", "75", "105"), 0),
    ("48 - 39 işleminin sonucu kaçtır?", ("10", "7", "14", "9"), 3),
    ("56 × 38 işleminin sonucu kaçtır?", ("2126", "2133", "2128", "2129"), 2),
    ("4891 ÷ 73 işleminin sonucu kaçtır?", ("72", "67", "68", "65"), 1),
    ("90 sayısının %13 değeri kaçtır?", ("11.7", "21.7", "1.6999999999999993", "31.7"), 0),
    ("107 + 42 işleminin sonucu kaçtır?", ("150", "147", "154", "149"), 3),
    ("195 - 124 işleminin sonucu kaçtır?", ("69", "76", "71", "72"), 2),
    ("141 × 17 işleminin sonucu kaçtır?", ("2402", "2397", "2398", "2395"), 1),
    ("966 ÷ 21 işleminin sonucu kaçtır?", ("46", "56", "36", "66"), 0),
    ("38 sayısının %75 değeri kaçtır?", ("29.5", "26.5", "33.5", "28.5"), 3),
    ("55 + 21 işleminin sonucu kaçtır?", ("74", "81", "76", "77"), 2),
    ("122 - 72 işleminin sonucu kaçtır?", ("55", "50", "51", "48"), 1),
    ("89 × 79 işleminin sonucu kaçtır?", ("7031", "7041", "7021", "7051"), 0),
    ("2650 ÷ 106 işleminin sonucu kaçtır?", ("26", "23", "30", "25"), 3),
    ("123 sayısının %54 değeri kaçtır?", ("64.42", "71.42", "66.42", "67.42"), 2),
    ("140 + 83 işleminin sonucu kaçtır?", ("228", "223", "224", "221"), 1),
    ("49 - 20 işleminin sonucu kaçtır?", ("29", "39", "19", "49"), 0),
    ("37 × 58 işleminin sonucu kaçtır?", ("2147", "2144", "2151", "2146"), 3),
    ("216 ÷ 54 işleminin sonucu kaçtır?", ("2", "9", "4", "5"), 2),
    ("71 sayısının %33 değeri kaçtır?", ("28.43", "23.43", "24.43", "21.43"), 1),
    ("88 + 62 işleminin sonucu kaçtır?", ("150", "160", "140", "170"), 0),
    ("113 - 105 işleminin sonucu kaçtır?", ("9", "6", "13", "8"), 3),
    ("122 × 37 işleminin sonucu kaçtır?", ("4512", "4519", "4514", "4515"), 2),
    ("9174 ÷ 139 işleminin sonucu kaçtır?", ("71", "66", "67", "64"), 1),
    ("19 sayısının %12 değeri kaçtır?", ("2.28", "12.28", "0", "22.28"), 0),
    ("36 + 41 işleminin sonucu kaçtır?", ("78", "75", "82", "77"), 3),
    ("123 - 53 işleminin sonucu kaçtır?", ("68", "75", "70", "71"), 2),
    ("70 × 16 işleminin sonucu kaçtır?", ("1125", "1120", "1121", "1118"), 1),
    ("3915 ÷ 87 işleminin sonucu kaçtır?", ("45", "55", "35", "65"), 0),
    ("104 sayısının %74 değeri kaçtır?", ("77.96", "74.96", "81.96", "76.96"), 3),
    ("121 + 20 işleminin sonucu kaçtır?", ("139", "146", "141", "142"), 2),
    ("187 - 138 işleminin sonucu kaçtır?", ("54", "49", "50", "47"), 1),
    ("18 × 78 işleminin sonucu kaçtır?", ("1404", "1414", "1394", "1424"), 0),
    ("840 ÷ 35 işleminin sonucu kaçtır?", ("25", "22", "29", "24"), 3),
    ("52 sayısının %53 değeri kaçtır?", ("25.56", "32.56", "27.56", "28.56"), 2),
    ("69 + 82 işleminin sonucu kaçtır?", ("156", "151", "152", "149"), 1),
    ("114 - 86 işleminin sonucu kaçtır?", ("28", "38", "18", "48"), 0),
    ("103 × 57 işleminin sonucu kaçtır?", ("5872", "5869", "5876", "5871"), 3),
    ("360 ÷ 120 işleminin sonucu kaçtır?", ("1", "8", "3", "4"), 2),
    ("137 sayısının %32 değeri kaçtır?", ("48.84", "43.84", "44.84", "41.84"), 1),
    ("17 + 61 işleminin sonucu kaçtır?", ("78", "88", "68", "98"), 0),
    ("41 - 34 işleminin sonucu kaçtır?", ("8", "5", "12", "7"), 3),
    ("51 × 36 işleminin sonucu kaçtır?", ("1834", "1841", "1836", "1837"), 2),
    ("4420 ÷ 68 işleminin sonucu kaçtır?", ("70", "65", "66", "63"), 1),
    ("85 sayısının %11 değeri kaçtır?", ("9.35", "19.35", "0", "29.35"), 0),
    ("102 + 40 işleminin sonucu kaçtır?", ("143", "140", "147", "142"), 3),
    ("188 - 119 işleminin sonucu kaçtır?", ("67", "74", "69", "70"), 2),
    ("136 × 15 işleminin sonucu kaçtır?", ("2045", "2040", "2041", "2038"), 1),
    ("704 ÷ 16 işleminin sonucu kaçtır?", ("44", "54", "34", "64"), 0),
    ("33 sayısının %73 değeri kaçtır?", ("25.09", "22.09", "29.09", "24.09"), 3),
    ("50 + 19 işleminin sonucu kaçtır?", ("67", "74", "69", "70"), 2),
    ("115 - 67 işleminin sonucu kaçtır?", ("53", "48", "49", "46"), 1),
    ("84 × 77 işleminin sonucu kaçtır?", ("6468", "6478", "6458", "6488"), 0),
    ("2323 ÷ 101 işleminin sonucu kaçtır?", ("24", "21", "28", "23"), 3),
    ("118 sayısının %52 değeri kaçtır?", ("59.36", "66.36", "61.36", "62.36"), 2),
    ("135 + 81 işleminin sonucu kaçtır?", ("221", "216", "217", "214"), 1),
    ("42 - 15 işleminin sonucu kaçtır?", ("27", "37", "17", "47"), 0),
    ("32 × 56 işleminin sonucu kaçtır?", ("1793", "1790", "1797", "1792"), 3),
    ("4165 ÷ 49 işleminin sonucu kaçtır?", ("83", "90", "85", "86"), 2),
    ("66 sayısının %31 değeri kaçtır?", ("25.46", "20.46", "21.46", "18.46"), 1),
    ("83 + 60 işleminin sonucu kaçtır?", ("143", "153", "133", "163"), 0),
    ("106 - 100 işleminin sonucu kaçtır?", ("7", "4", "11", "6"), 3),
    ("117 × 35 işleminin sonucu kaçtır?", ("4093", "4100", "4095", "4096"), 2),
    ("8576 ÷ 134 işleminin sonucu kaçtır?", ("69", "64", "65", "62"), 1),
    ("14 sayısının %10 değeri kaçtır?", ("1.4", "11.4", "0", "21.4"), 0),
    ("31 + 39 işleminin sonucu kaçtır?", ("71", "68", "75", "70"), 3),
    ("116 - 48 işleminin sonucu kaçtır?", ("66", "73", "68", "69"), 2),
    ("65 × 14 işleminin sonucu kaçtır?", ("915", "910", "911", "908"), 1),
    ("3526 ÷ 82 işleminin sonucu kaçtır?", ("43", "53", "33", "63"), 0),
    ("99 sayısının %72 değeri kaçtır?", ("72.28", "69.28", "76.28", "71.28"), 3),
    ("116 + 18 işleminin sonucu kaçtır?", ("132", "139", "134", "135"), 2),
    ("180 - 133 işleminin sonucu kaçtır?", ("52", "47", "48", "45"), 1),
    ("13 × 76 işleminin sonucu kaçtır?", ("988", "998", "978", "1008"), 0),
    ("660 ÷ 30 işleminin sonucu kaçtır?", ("23", "20", "27", "22"), 3),
    ("47 sayısının %51 değeri kaçtır?", ("21.97", "28.97", "23.97", "24.97"), 2),
    ("64 + 80 işleminin sonucu kaçtır?", ("149", "144", "145", "142"), 1),
    ("107 - 81 işleminin sonucu kaçtır?", ("26", "36", "16", "46"), 0),
    ("98 × 55 işleminin sonucu kaçtır?", ("5391", "5388", "5395", "5390"), 3),
    ("9660 ÷ 115 işleminin sonucu kaçtır?", ("82", "89", "84", "85"), 2),
    ("132 sayısının %30 değeri kaçtır?", ("44.6", "39.6", "40.6", "37.6"), 1),
    ("12 + 59 işleminin sonucu kaçtır?", ("71", "81", "61", "91"), 0),
    ("34 - 29 işleminin sonucu kaçtır?", ("6", "3", "10", "5"), 3),
    ("46 × 34 işleminin sonucu kaçtır?", ("1562", "1569", "1564", "1565"), 2),
    ("3969 ÷ 63 işleminin sonucu kaçtır?", ("68", "63", "64", "61"), 1),
    ("80 sayısının %9 değeri kaçtır?", ("7.2", "17.2", "0", "27.2"), 0),
    ("97 + 38 işleminin sonucu kaçtır?", ("136", "133", "140", "135"), 3),
    ("181 - 114 işleminin sonucu kaçtır?", ("65", "72", "67", "68"), 2),
    ("131 × 13 işleminin sonucu kaçtır?", ("1708", "1703", "1704", "1701"), 1),
    ("462 ÷ 11 işleminin sonucu kaçtır?", ("42", "52", "32", "62"), 0),
    ("28 sayısının %71 değeri kaçtır?", ("20.88", "17.88", "24.88", "19.88"), 3),
    ("45 + 17 işleminin sonucu kaçtır?", ("60", "67", "62", "63"), 2),
    ("108 - 62 işleminin sonucu kaçtır?", ("51", "46", "47", "44"), 1),
    ("79 × 75 işleminin sonucu kaçtır?", ("5925", "5935", "5915", "5945"), 0),
    ("2016 ÷ 96 işleminin sonucu kaçtır?", ("22", "19", "26", "21"), 3),
    ("113 sayısının %50 değeri kaçtır?", ("54.5", "61.5", "56.5", "57.5"), 2),
    ("130 + 79 işleminin sonucu kaçtır?", ("214", "209", "210", "207"), 1),
    ("172 - 147 işleminin sonucu kaçtır?", ("25", "35", "15", "45"), 0),
    ("27 × 54 işleminin sonucu kaçtır?", ("1459", "1456", "1463", "1458"), 3),
    ("3652 ÷ 44 işleminin sonucu kaçtır?", ("81", "88", "83", "84"), 2),
    ("61 sayısının %29 değeri kaçtır?", ("22.69", "17.69", "18.69", "15.690000000000001"), 1),
    ("78 + 58 işleminin sonucu kaçtır?", ("136", "146", "126", "156"), 0),
    ("99 - 95 işleminin sonucu kaçtır?", ("5", "2", "9", "4"), 3),
    ("112 × 33 işleminin sonucu kaçtır?", ("3694", "3701", "3696", "3697"), 2),
    ("7998 ÷ 129 işleminin sonucu kaçtır?", ("67", "62", "63", "60"), 1),
    ("146 sayısının %8 değeri kaçtır?", ("11.68", "21.68", "1.6799999999999997", "31.68"), 0),
    ("26 + 37 işleminin sonucu kaçtır?", ("64", "61", "68", "63"), 3),
    ("109 - 43 işleminin sonucu kaçtır?", ("64", "71", "66", "67"), 2),
    ("60 × 12 işleminin sonucu kaçtır?", ("725", "720", "721", "718"), 1),
    ("3157 ÷ 77 işleminin sonucu kaçtır?", ("41", "51", "31", "61"), 0),
    ("94 sayısının %70 değeri kaçtır?", ("66.8", "63.8", "70.8", "65.8"), 3),
    ("111 + 16 işleminin sonucu kaçtır?", ("125", "132", "127", "128"), 2),
    ("173 - 128 işleminin sonucu kaçtır?", ("50", "45", "46", "43"), 1),
    ("145 × 74 işleminin sonucu kaçtır?", ("10730", "10740", "10720", "10750"), 0),
    ("500 ÷ 25 işleminin sonucu kaçtır?", ("21", "18", "25", "20"), 3),
    ("42 sayısının %49 değeri kaçtır?", ("18.58", "25.58", "20.58", "21.58"), 2),
    ("59 + 78 işleminin sonucu kaçtır?", ("142", "137", "138", "135"), 1),
    ("100 - 76 işleminin sonucu kaçtır?", ("24", "34", "14", "44"), 0),
    ("93 × 53 işleminin sonucu kaçtır?", ("4930", "4927", "4934", "4929"), 3),
    ("9020 ÷ 110 işleminin sonucu kaçtır?", ("80", "87", "82", "83"), 2),
    ("127 sayısının %28 değeri kaçtır?", ("40.56", "35.56", "36.56", "33.56"), 1),
    ("144 + 57 işleminin sonucu kaçtır?", ("201", "211", "191", "221"), 0),
    ("27 - 24 işleminin sonucu kaçtır?", ("4", "1", "8", "3"), 3),
    ("41 × 32 işleminin sonucu kaçtır?", ("1310", "1317", "1312", "1313"), 2),
    ("3538 ÷ 58 işleminin sonucu kaçtır?", ("66", "61", "62", "59"), 1),
    ("75 sayısının %7 değeri kaçtır?", ("5.25", "15.25", "0", "25.25"), 0),
    ("92 + 36 işleminin sonucu kaçtır?", ("129", "126", "133", "128"), 3),
    ("174 - 109 işleminin sonucu kaçtır?", ("63", "70", "65", "66"), 2),
    ("126 × 11 işleminin sonucu kaçtır?", ("1391", "1386", "1387", "1384"), 1),
    ("5720 ÷ 143 işleminin sonucu kaçtır?", ("40", "50", "30", "60"), 0),
    ("23 sayısının %69 değeri kaçtır?", ("16.869999999999997", "13.87", "20.869999999999997", "15.87"), 3),
    ("40 + 15 işleminin sonucu kaçtır?", ("53", "60", "55", "56"), 2),
    ("101 - 57 işleminin sonucu kaçtır?", ("49", "44", "45", "42"), 1),
    ("74 × 73 işleminin sonucu kaçtır?", ("5402", "5412", "5392", "5422"), 0),
    ("1729 ÷ 91 işleminin sonucu kaçtır?", ("20", "17", "24", "19"), 3),
    ("108 sayısının %48 değeri kaçtır?", ("49.84", "56.84", "51.84", "52.84"), 2),
    ("125 + 77 işleminin sonucu kaçtır?", ("207", "202", "203", "200"), 1),
    ("165 - 142 işleminin sonucu kaçtır?", ("23", "33", "13", "43"), 0),
    ("22 × 52 işleminin sonucu kaçtır?", ("1145", "1142", "1149", "1144"), 3),
    ("3159 ÷ 39 işleminin sonucu kaçtır?", ("79", "86", "81", "82"), 2),
    ("56 sayısının %27 değeri kaçtır?", ("20.119999999999997", "15.12", "16.119999999999997", "13.12"), 1),
    ("73 + 56 işleminin sonucu kaçtır?", ("129", "139", "119", "149"), 0),
    ("175 - 90 işleminin sonucu kaçtır?", ("86", "83", "90", "85"), 3),
    ("107 × 31 işleminin sonucu kaçtır?", ("3315", "3322", "3317", "3318"), 2),
    ("7440 ÷ 124 işleminin sonucu kaçtır?", ("65", "60", "61", "58"), 1),
    ("141 sayısının %6 değeri kaçtır?", ("8.46", "18.46", "0", "28.46"), 0),
    ("21 + 35 işleminin sonucu kaçtır?", ("57", "54", "61", "56"), 3),
    ("102 - 38 işleminin sonucu kaçtır?", ("62", "69", "64", "65"), 2),
    ("55 × 10 işleminin sonucu kaçtır?", ("555", "550", "551", "548"), 1),
    ("2808 ÷ 72 işleminin sonucu kaçtır?", ("39", "49", "29", "59"), 0),
    ("89 sayısının %68 değeri kaçtır?", ("61.52", "58.52", "65.52000000000001", "60.52"), 3),
    ("106 + 14 işleminin sonucu kaçtır?", ("118", "125", "120", "121"), 2),
    ("166 - 123 işleminin sonucu kaçtır?", ("48", "43", "44", "41"), 1),
    ("140 × 72 işleminin sonucu kaçtır?", ("10080", "10090", "10070", "10100"), 0),
    ("360 ÷ 20 işleminin sonucu kaçtır?", ("19", "16", "23", "18"), 3),
    ("37 sayısının %47 değeri kaçtır?", ("15.39", "22.39", "17.39", "18.39"), 2),
    ("54 + 76 işleminin sonucu kaçtır?", ("135", "130", "131", "128"), 1),
    ("93 - 71 işleminin sonucu kaçtır?", ("22", "32", "12", "42"), 0),
    ("88 × 51 işleminin sonucu kaçtır?", ("4489", "4486", "4493", "4488"), 3),
    ("8400 ÷ 105 işleminin sonucu kaçtır?", ("78", "85", "80", "81"), 2),
    ("122 sayısının %26 değeri kaçtır?", ("36.72", "31.72", "32.72", "29.72"), 1),
    ("139 + 55 işleminin sonucu kaçtır?", ("194", "204", "184", "214"), 0),
    ("103 - 19 işleminin sonucu kaçtır?", ("85", "82", "89", "84"), 3),
    ("36 × 30 işleminin sonucu kaçtır?", ("1078", "1085", "1080", "1081"), 2),
    ("3127 ÷ 53 işleminin sonucu kaçtır?", ("64", "59", "60", "57"), 1),
    ("70 sayısının %5 değeri kaçtır?", ("3.5", "13.5", "0", "23.5"), 0),
    ("87 + 34 işleminin sonucu kaçtır?", ("122", "119", "126", "121"), 3),
    ("167 - 104 işleminin sonucu kaçtır?", ("61", "68", "63", "64"), 2),
    ("121 × 9 işleminin sonucu kaçtır?", ("1094", "1089", "1090", "1087"), 1),
    ("5244 ÷ 138 işleminin sonucu kaçtır?", ("38", "48", "28", "58"), 0),
    ("18 sayısının %67 değeri kaçtır?", ("13.06", "10.06", "17.060000000000002", "12.06"), 3),
    ("35 + 13 işleminin sonucu kaçtır?", ("46", "53", "48", "49"), 2),
    ("94 - 52 işleminin sonucu kaçtır?", ("47", "42", "43", "40"), 1),
    ("69 × 71 işleminin sonucu kaçtır?", ("4899", "4909", "4889", "4919"), 0),
    ("1462 ÷ 86 işleminin sonucu kaçtır?", ("18", "15", "22", "17"), 3),
    ("103 sayısının %46 değeri kaçtır?", ("45.38", "52.38", "47.38", "48.38"), 2),
    ("120 + 75 işleminin sonucu kaçtır?", ("200", "195", "196", "193"), 1),
    ("158 - 137 işleminin sonucu kaçtır?", ("21", "31", "11", "41"), 0),
    ("17 × 50 işleminin sonucu kaçtır?", ("851", "848", "855", "850"), 3),
    ("2686 ÷ 34 işleminin sonucu kaçtır?", ("77", "84", "79", "80"), 2),
    ("51 sayısının %25 değeri kaçtır?", ("17.75", "12.75", "13.75", "10.75"), 1),
    ("68 + 54 işleminin sonucu kaçtır?", ("122", "132", "112", "142"), 0),
    ("168 - 85 işleminin sonucu kaçtır?", ("84", "81", "88", "83"), 3),
    ("102 × 29 işleminin sonucu kaçtır?", ("2956", "2963", "2958", "2959"), 2),
    ("6902 ÷ 119 işleminin sonucu kaçtır?", ("63", "58", "59", "56"), 1),
    ("136 sayısının %4 değeri kaçtır?", ("5.44", "15.440000000000001", "0", "25.44"), 0),
    ("16 + 33 işleminin sonucu kaçtır?", ("50", "47", "54", "49"), 3),
    ("95 - 33 işleminin sonucu kaçtır?", ("60", "67", "62", "63"), 2),
    ("50 × 8 işleminin sonucu kaçtır?", ("405", "400", "401", "398"), 1),
    ("2479 ÷ 67 işleminin sonucu kaçtır?", ("37", "47", "27", "57"), 0),
    ("84 sayısının %66 değeri kaçtır?", ("56.44", "53.44", "60.44", "55.44"), 3),
    ("101 + 12 işleminin sonucu kaçtır?", ("111", "118", "113", "114"), 2),
    ("159 - 118 işleminin sonucu kaçtır?", ("46", "41", "42", "39"), 1),
    ("135 × 70 işleminin sonucu kaçtır?", ("9450", "9460", "9440", "9470"), 0),
    ("240 ÷ 15 işleminin sonucu kaçtır?", ("17", "14", "21", "16"), 3),
    ("32 sayısının %45 değeri kaçtır?", ("12.4", "19.4", "14.4", "15.4"), 2),
    ("49 + 74 işleminin sonucu kaçtır?", ("128", "123", "124", "121"), 1),
    ("86 - 66 işleminin sonucu kaçtır?", ("20", "30", "10", "40"), 0),
    ("83 × 49 işleminin sonucu kaçtır?", ("4068", "4065", "4072", "4067"), 3),
    ("7800 ÷ 100 işleminin sonucu kaçtır?", ("76", "83", "78", "79"), 2),
    ("117 sayısının %24 değeri kaçtır?", ("33.08", "28.08", "29.08", "26.08"), 1),
    ("134 + 53 işleminin sonucu kaçtır?", ("187", "197", "177", "207"), 0),
    ("96 - 14 işleminin sonucu kaçtır?", ("83", "80", "87", "82"), 3),
    ("31 × 28 işleminin sonucu kaçtır?", ("866", "873", "868", "869"), 2),
    ("2736 ÷ 48 işleminin sonucu kaçtır?", ("62", "57", "58", "55"), 1),
    ("65 sayısının %3 değeri kaçtır?", ("1.95", "11.95", "0", "21.95"), 0),
    ("82 + 32 işleminin sonucu kaçtır?", ("115", "112", "119", "114"), 3),
    ("160 - 99 işleminin sonucu kaçtır?", ("59", "66", "61", "62"), 2),
    ("116 × 7 işleminin sonucu kaçtır?", ("817", "812", "813", "810"), 1),
    ("4788 ÷ 133 işleminin sonucu kaçtır?", ("36", "46", "26", "56"), 0),
    ("13 sayısının %65 değeri kaçtır?", ("9.45", "6.449999999999999", "13.45", "8.45"), 3),
    ("30 + 11 işleminin sonucu kaçtır?", ("39", "46", "41", "42"), 2),
    ("87 - 47 işleminin sonucu kaçtır?", ("45", "40", "41", "38"), 1),
    ("64 × 69 işleminin sonucu kaçtır?", ("4416", "4426", "4406", "4436"), 0),
    ("1215 ÷ 81 işleminin sonucu kaçtır?", ("16", "13", "20", "15"), 3),
    ("98 sayısının %44 değeri kaçtır?", ("41.12", "48.12", "43.12", "44.12"), 2),
    ("115 + 73 işleminin sonucu kaçtır?", ("193", "188", "189", "186"), 1),
    ("151 - 132 işleminin sonucu kaçtır?", ("19", "29", "9", "39"), 0),
    ("12 × 48 işleminin sonucu kaçtır?", ("577", "574", "581", "576"), 3),
    ("2233 ÷ 29 işleminin sonucu kaçtır?", ("75", "82", "77", "78"), 2),
    ("46 sayısının %23 değeri kaçtır?", ("15.58", "10.58", "11.58", "8.58"), 1),
    ("63 + 52 işleminin sonucu kaçtır?", ("115", "125", "105", "135"), 0),
    ("161 - 80 işleminin sonucu kaçtır?", ("82", "79", "86", "81"), 3),
    ("97 × 27 işleminin sonucu kaçtır?", ("2617", "2624", "2619", "2620"), 2),
    ("6384 ÷ 114 işleminin sonucu kaçtır?", ("61", "56", "57", "54"), 1),
    ("131 sayısının %85 değeri kaçtır?", ("111.35", "121.35", "101.35", "131.35"), 0),
    ("11 + 31 işleminin sonucu kaçtır?", ("43", "40", "47", "42"), 3),
    ("88 - 28 işleminin sonucu kaçtır?", ("58", "65", "60", "61"), 2),
    ("45 × 6 işleminin sonucu kaçtır?", ("275", "270", "271", "268"), 1),
    ("2170 ÷ 62 işleminin sonucu kaçtır?", ("35", "45", "25", "55"), 0),
    ("79 sayısının %64 değeri kaçtır?", ("51.56", "48.56", "55.56", "50.56"), 3),
    ("96 + 10 işleminin sonucu kaçtır?", ("104", "111", "106", "107"), 2),
    ("152 - 113 işleminin sonucu kaçtır?", ("44", "39", "40", "37"), 1),
    ("130 × 68 işleminin sonucu kaçtır?", ("8840", "8850", "8830", "8860"), 0),
    ("2058 ÷ 147 işleminin sonucu kaçtır?", ("15", "12", "19", "14"), 3),
    ("27 sayısının %43 değeri kaçtır?", ("9.61", "16.61", "11.61", "12.61"), 2),
    ("44 + 72 işleminin sonucu kaçtır?", ("121", "116", "117", "114"), 1),
    ("79 - 61 işleminin sonucu kaçtır?", ("18", "28", "8", "38"), 0),
    ("78 × 47 işleminin sonucu kaçtır?", ("3667", "3664", "3671", "3666"), 3),
    ("7220 ÷ 95 işleminin sonucu kaçtır?", ("74", "81", "76", "77"), 2),
    ("112 sayısının %22 değeri kaçtır?", ("29.64", "24.64", "25.64", "22.64"), 1),
    ("129 + 51 işleminin sonucu kaçtır?", ("180", "190", "170", "200"), 0),
    ("226 - 146 işleminin sonucu kaçtır?", ("81", "78", "85", "80"), 3),
    ("26 × 26 işleminin sonucu kaçtır?", ("674", "681", "676", "677"), 2),
    ("2365 ÷ 43 işleminin sonucu kaçtır?", ("60", "55", "56", "53"), 1),
    ("60 sayısının %84 değeri kaçtır?", ("50.4", "60.4", "40.4", "70.4"), 0),
    ("77 + 30 işleminin sonucu kaçtır?", ("108", "105", "112", "107"), 3),
    ("153 - 94 işleminin sonucu kaçtır?", ("57", "64", "59", "60"), 2),
    ("111 × 5 işleminin sonucu kaçtır?", ("560", "555", "556", "553"), 1),
    ("4352 ÷ 128 işleminin sonucu kaçtır?", ("34", "44", "24", "54"), 0),
    ("145 sayısının %63 değeri kaçtır?", ("92.35", "89.35", "96.35", "91.35"), 3),
    ("25 + 9 işleminin sonucu kaçtır?", ("32", "39", "34", "35"), 2),
    ("80 - 42 işleminin sonucu kaçtır?", ("43", "38", "39", "36"), 1),
    ("59 × 67 işleminin sonucu kaçtır?", ("3953", "3963", "3943", "3973"), 0),
    ("988 ÷ 76 işleminin sonucu kaçtır?", ("14", "11", "18", "13"), 3),
    ("93 sayısının %42 değeri kaçtır?", ("37.06", "44.06", "39.06", "40.06"), 2),
    ("110 + 71 işleminin sonucu kaçtır?", ("186", "181", "182", "179"), 1),
    ("144 - 127 işleminin sonucu kaçtır?", ("17", "27", "7", "37"), 0),
    ("144 × 46 işleminin sonucu kaçtır?", ("6625", "6622", "6629", "6624"), 3),
    ("1800 ÷ 24 işleminin sonucu kaçtır?", ("73", "80", "75", "76"), 2),
    ("41 sayısının %21 değeri kaçtır?", ("13.61", "8.61", "9.61", "6.609999999999999"), 1),
    ("58 + 50 işleminin sonucu kaçtır?", ("108", "118", "98", "128"), 0),
    ("154 - 75 işleminin sonucu kaçtır?", ("80", "77", "84", "79"), 3),
    ("92 × 25 işleminin sonucu kaçtır?", ("2298", "2305", "2300", "2301"), 2),
    ("5886 ÷ 109 işleminin sonucu kaçtır?", ("59", "54", "55", "52"), 1),
    ("126 sayısının %83 değeri kaçtır?", ("104.58", "114.58", "94.58", "124.58"), 0),
    ("143 + 29 işleminin sonucu kaçtır?", ("173", "170", "177", "172"), 3),
    ("81 - 23 işleminin sonucu kaçtır?", ("56", "63", "58", "59"), 2),
    ("40 × 4 işleminin sonucu kaçtır?", ("165", "160", "161", "158"), 1),
    ("1881 ÷ 57 işleminin sonucu kaçtır?", ("33", "43", "23", "53"), 0),
    ("74 sayısının %62 değeri kaçtır?", ("46.88", "43.88", "50.88", "45.88"), 3),
    ("91 + 8 işleminin sonucu kaçtır?", ("97", "104", "99", "100"), 2),
    ("145 - 108 işleminin sonucu kaçtır?", ("42", "37", "38", "35"), 1),
    ("125 × 66 işleminin sonucu kaçtır?", ("8250", "8260", "8240", "8270"), 0),
    ("1704 ÷ 142 işleminin sonucu kaçtır?", ("13", "10", "17", "12"), 3),
    ("22 sayısının %41 değeri kaçtır?", ("7.02", "14.02", "9.02", "10.02"), 2),
    ("39 + 70 işleminin sonucu kaçtır?", ("114", "109", "110", "107"), 1),
    ("72 - 56 işleminin sonucu kaçtır?", ("16", "26", "6", "36"), 0),
    ("73 × 45 işleminin sonucu kaçtır?", ("3286", "3283", "3290", "3285"), 3),
    ("6660 ÷ 90 işleminin sonucu kaçtır?", ("72", "79", "74", "75"), 2),
    ("107 sayısının %20 değeri kaçtır?", ("26.4", "21.4", "22.4", "19.4"), 1),
    ("124 + 49 işleminin sonucu kaçtır?", ("173", "183", "163", "193"), 0),
    ("219 - 141 işleminin sonucu kaçtır?", ("79", "76", "83", "78"), 3),
    ("21 × 24 işleminin sonucu kaçtır?", ("502", "509", "504", "505"), 2),
    ("2014 ÷ 38 işleminin sonucu kaçtır?", ("58", "53", "54", "51"), 1),
    ("55 sayısının %82 değeri kaçtır?", ("45.1", "55.1", "35.1", "65.1"), 0),
    ("72 + 28 işleminin sonucu kaçtır?", ("101", "98", "105", "100"), 3),
    ("146 - 89 işleminin sonucu kaçtır?", ("55", "62", "57", "58"), 2),
    ("106 × 3 işleminin sonucu kaçtır?", ("323", "318", "319", "316"), 1),
    ("3936 ÷ 123 işleminin sonucu kaçtır?", ("32", "42", "22", "52"), 0),
    ("140 sayısının %61 değeri kaçtır?", ("86.4", "83.4", "90.4", "85.4"), 3),
    ("20 + 7 işleminin sonucu kaçtır?", ("25", "32", "27", "28"), 2),
    ("73 - 37 işleminin sonucu kaçtır?", ("41", "36", "37", "34"), 1),
    ("54 × 65 işleminin sonucu kaçtır?", ("3510", "3520", "3500", "3530"), 0),
    ("781 ÷ 71 işleminin sonucu kaçtır?", ("12", "9", "16", "11"), 3),
    ("88 sayısının %40 değeri kaçtır?", ("33.2", "40.2", "35.2", "36.2"), 2),
    ("105 + 69 işleminin sonucu kaçtır?", ("179", "174", "175", "172"), 1),
    ("137 - 122 işleminin sonucu kaçtır?", ("15", "25", "5", "35"), 0),
    ("139 × 44 işleminin sonucu kaçtır?", ("6117", "6114", "6121", "6116"), 3),
    ("1387 ÷ 19 işleminin sonucu kaçtır?", ("71", "78", "73", "74"), 2),
    ("36 sayısının %19 değeri kaçtır?", ("11.84", "6.84", "7.84", "4.84"), 1),
    ("53 + 48 işleminin sonucu kaçtır?", ("101", "111", "91", "121"), 0),
    ("147 - 70 işleminin sonucu kaçtır?", ("78", "75", "82", "77"), 3),
    ("87 × 23 işleminin sonucu kaçtır?", ("1999", "2006", "2001", "2002"), 2),
    ("5408 ÷ 104 işleminin sonucu kaçtır?", ("57", "52", "53", "50"), 1),
    ("121 sayısının %81 değeri kaçtır?", ("98.01", "108.01", "88.01", "118.01"), 0),
    ("138 + 27 işleminin sonucu kaçtır?", ("166", "163", "170", "165"), 3),
    ("74 - 18 işleminin sonucu kaçtır?", ("54", "61", "56", "57"), 2),
    ("35 × 85 işleminin sonucu kaçtır?", ("2980", "2975", "2976", "2973"), 1),
    ("1612 ÷ 52 işleminin sonucu kaçtır?", ("31", "41", "21", "51"), 0),
    ("69 sayısının %60 değeri kaçtır?", ("42.4", "39.4", "46.4", "41.4"), 3),
    ("86 + 6 işleminin sonucu kaçtır?", ("90", "97", "92", "93"), 2),
    ("138 - 103 işleminin sonucu kaçtır?", ("40", "35", "36", "33"), 1),
    ("120 × 64 işleminin sonucu kaçtır?", ("7680", "7690", "7670", "7700"), 0),
    ("1370 ÷ 137 işleminin sonucu kaçtır?", ("11", "8", "15", "10"), 3),
    ("17 sayısının %39 değeri kaçtır?", ("4.63", "11.629999999999999", "6.63", "7.63"), 2),
    ("34 + 68 işleminin sonucu kaçtır?", ("107", "102", "103", "100"), 1),
    ("65 - 51 işleminin sonucu kaçtır?", ("14", "24", "4", "34"), 0),
    ("68 × 43 işleminin sonucu kaçtır?", ("2925", "2922", "2929", "2924"), 3),
    ("6120 ÷ 85 işleminin sonucu kaçtır?", ("70", "77", "72", "73"), 2),
    ("102 sayısının %18 değeri kaçtır?", ("23.36", "18.36", "19.36", "16.36"), 1),
    ("119 + 47 işleminin sonucu kaçtır?", ("166", "176", "156", "186"), 0),
    ("212 - 136 işleminin sonucu kaçtır?", ("77", "74", "81", "76"), 3),
    ("16 × 22 işleminin sonucu kaçtır?", ("350", "357", "352", "353"), 2),
    ("1683 ÷ 33 işleminin sonucu kaçtır?", ("56", "51", "52", "49"), 1),
    ("50 sayısının %80 değeri kaçtır?", ("40", "50", "30", "60"), 0),
    ("67 + 26 işleminin sonucu kaçtır?", ("94", "91", "98", "93"), 3),
    ("139 - 84 işleminin sonucu kaçtır?", ("53", "60", "55", "56"), 2),
    ("101 × 84 işleminin sonucu kaçtır?", ("8489", "8484", "8485", "8482"), 1),
    ("3540 ÷ 118 işleminin sonucu kaçtır?", ("30", "40", "20", "50"), 0),
    ("135 sayısının %59 değeri kaçtır?", ("80.65", "77.65", "84.65", "79.65"), 3),
    ("15 + 5 işleminin sonucu kaçtır?", ("18", "25", "20", "21"), 2),
    ("66 - 32 işleminin sonucu kaçtır?", ("39", "34", "35", "32"), 1),
    ("49 × 63 işleminin sonucu kaçtır?", ("3087", "3097", "3077", "3107"), 0),
    ("594 ÷ 66 işleminin sonucu kaçtır?", ("10", "7", "14", "9"), 3),
    ("83 sayısının %38 değeri kaçtır?", ("29.54", "36.54", "31.54", "32.54"), 2),
    ("100 + 67 işleminin sonucu kaçtır?", ("172", "167", "168", "165"), 1),
    ("130 - 117 işleminin sonucu kaçtır?", ("13", "23", "3", "33"), 0),
    ("134 × 42 işleminin sonucu kaçtır?", ("5629", "5626", "5633", "5628"), 3),
    ("994 ÷ 14 işleminin sonucu kaçtır?", ("69", "76", "71", "72"), 2),
    ("31 sayısının %17 değeri kaçtır?", ("10.27", "5.27", "6.27", "3.2699999999999996"), 1),
    ("48 + 46 işleminin sonucu kaçtır?", ("94", "104", "84", "114"), 0),
    ("140 - 65 işleminin sonucu kaçtır?", ("76", "73", "80", "75"), 3),
    ("82 × 21 işleminin sonucu kaçtır?", ("1720", "1727", "1722", "1723"), 2),
    ("4950 ÷ 99 işleminin sonucu kaçtır?", ("55", "50", "51", "48"), 1),
    ("116 sayısının %79 değeri kaçtır?", ("91.64", "101.64", "81.64", "111.64"), 0),
    ("133 + 25 işleminin sonucu kaçtır?", ("159", "156", "163", "158"), 3),
    ("67 - 13 işleminin sonucu kaçtır?", ("52", "59", "54", "55"), 2),
    ("30 × 83 işleminin sonucu kaçtır?", ("2495", "2490", "2491", "2488"), 1),
    ("1363 ÷ 47 işleminin sonucu kaçtır?", ("29", "39", "19", "49"), 0),
    ("64 sayısının %58 değeri kaçtır?", ("38.12", "35.12", "42.12", "37.12"), 3),
    ("81 + 4 işleminin sonucu kaçtır?", ("83", "90", "85", "86"), 2),
    ("131 - 98 işleminin sonucu kaçtır?", ("38", "33", "34", "31"), 1),
    ("115 × 62 işleminin sonucu kaçtır?", ("7130", "7140", "7120", "7150"), 0),
    ("1056 ÷ 132 işleminin sonucu kaçtır?", ("9", "6", "13", "8"), 3),
    ("12 sayısının %37 değeri kaçtır?", ("2.4400000000000004", "9.440000000000001", "4.44", "5.44"), 2),
    ("29 + 66 işleminin sonucu kaçtır?", ("100", "95", "96", "93"), 1),
    ("58 - 46 işleminin sonucu kaçtır?", ("12", "22", "2", "32"), 0),
    ("63 × 41 işleminin sonucu kaçtır?", ("2584", "2581", "2588", "2583"), 3),
    ("5600 ÷ 80 işleminin sonucu kaçtır?", ("68", "75", "70", "71"), 2),
    ("97 sayısının %16 değeri kaçtır?", ("20.52", "15.52", "16.52", "13.52"), 1),
    ("114 + 45 işleminin sonucu kaçtır?", ("159", "169", "149", "179"), 0),
    ("205 - 131 işleminin sonucu kaçtır?", ("75", "72", "79", "74"), 3),
    ("11 × 20 işleminin sonucu kaçtır?", ("218", "225", "220", "221"), 2),
    ("1372 ÷ 28 işleminin sonucu kaçtır?", ("54", "49", "50", "47"), 1),
    ("45 sayısının %78 değeri kaçtır?", ("35.1", "45.1", "25.1", "55.1"), 0),
    ("62 + 24 işleminin sonucu kaçtır?", ("87", "84", "91", "86"), 3),
    ("132 - 79 işleminin sonucu kaçtır?", ("51", "58", "53", "54"), 2),
    ("96 × 82 işleminin sonucu kaçtır?", ("7877", "7872", "7873", "7870"), 1),
    ("3164 ÷ 113 işleminin sonucu kaçtır?", ("28", "38", "18", "48"), 0),
    ("130 sayısının %57 değeri kaçtır?", ("75.1", "72.1", "79.1", "74.1"), 3),
    ("147 + 3 işleminin sonucu kaçtır?", ("148", "155", "150", "151"), 2),
    ("59 - 27 işleminin sonucu kaçtır?", ("37", "32", "33", "30"), 1),
    ("44 × 61 işleminin sonucu kaçtır?", ("2684", "2694", "2674", "2704"), 0),
    ("427 ÷ 61 işleminin sonucu kaçtır?", ("8", "5", "12", "7"), 3),
    ("78 sayısının %36 değeri kaçtır?", ("26.08", "33.08", "28.08", "29.08"), 2),
    ("95 + 65 işleminin sonucu kaçtır?", ("165", "160", "161", "158"), 1),
    ("123 - 112 işleminin sonucu kaçtır?", ("11", "21", "1", "31"), 0),
    ("129 × 40 işleminin sonucu kaçtır?", ("5161", "5158", "5165", "5160"), 3),
    ("10074 ÷ 146 işleminin sonucu kaçtır?", ("67", "74", "69", "70"), 2),
    ("26 sayısının %15 değeri kaçtır?", ("8.9", "3.9", "4.9", "1.9"), 1),
    ("43 + 44 işleminin sonucu kaçtır?", ("87", "97", "77", "107"), 0),
    ("133 - 60 işleminin sonucu kaçtır?", ("74", "71", "78", "73"), 3),
    ("77 × 19 işleminin sonucu kaçtır?", ("1461", "1468", "1463", "1464"), 2),
    ("4512 ÷ 94 işleminin sonucu kaçtır?", ("53", "48", "49", "46"), 1),
    ("111 sayısının %77 değeri kaçtır?", ("85.47", "95.47", "75.47", "105.47"), 0),
    ("128 + 23 işleminin sonucu kaçtır?", ("152", "149", "156", "151"), 3),
    ("197 - 145 işleminin sonucu kaçtır?", ("50", "57", "52", "53"), 2),
    ("25 × 81 işleminin sonucu kaçtır?", ("2030", "2025", "2026", "2023"), 1),
    ("1134 ÷ 42 işleminin sonucu kaçtır?", ("27", "37", "17", "47"), 0),
    ("59 sayısının %56 değeri kaçtır?", ("34.04", "31.04", "38.04", "33.04"), 3),
    ("76 + 85 işleminin sonucu kaçtır?", ("159", "166", "161", "162"), 2),
    ("124 - 93 işleminin sonucu kaçtır?", ("36", "31", "32", "29"), 1),
    ("110 × 60 işleminin sonucu kaçtır?", ("6600", "6610", "6590", "6620"), 0),
    ("762 ÷ 127 işleminin sonucu kaçtır?", ("7", "4", "11", "6"), 3),
    ("144 sayısının %35 değeri kaçtır?", ("48.4", "55.4", "50.4", "51.4"), 2),
    ("24 + 64 işleminin sonucu kaçtır?", ("93", "88", "89", "86"), 1),
    ("51 - 41 işleminin sonucu kaçtır?", ("10", "20", "0", "30"), 0),
    ("58 × 39 işleminin sonucu kaçtır?", ("2263", "2260", "2267", "2262"), 3),
    ("5100 ÷ 75 işleminin sonucu kaçtır?", ("66", "73", "68", "69"), 2),
    ("92 sayısının %14 değeri kaçtır?", ("17.880000000000003", "12.88", "13.88", "10.88"), 1),
    ("109 + 43 işleminin sonucu kaçtır?", ("152", "162", "142", "172"), 0),
    ("198 - 126 işleminin sonucu kaçtır?", ("73", "70", "77", "72"), 3),
    ("143 × 18 işleminin sonucu kaçtır?", ("2572", "2579", "2574", "2575"), 2),
    ("1081 ÷ 23 işleminin sonucu kaçtır?", ("52", "47", "48", "45"), 1),
    ("40 sayısının %76 değeri kaçtır?", ("30.4", "40.4", "20.4", "50.4"), 0),
    ("57 + 22 işleminin sonucu kaçtır?", ("80", "77", "84", "79"), 3),
    ("125 - 74 işleminin sonucu kaçtır?", ("49", "56", "51", "52"), 2),
    ("91 × 80 işleminin sonucu kaçtır?", ("7285", "7280", "7281", "7278"), 1),
    ("2808 ÷ 108 işleminin sonucu kaçtır?", ("26", "36", "16", "46"), 0),
    ("125 sayısının %55 değeri kaçtır?", ("69.75", "66.75", "73.75", "68.75"), 3),
    ("142 + 84 işleminin sonucu kaçtır?", ("224", "231", "226", "227"), 2),
    ("52 - 22 işleminin sonucu kaçtır?", ("35", "30", "31", "28"), 1),
    ("39 × 59 işleminin sonucu kaçtır?", ("2301", "2311", "2291", "2321"), 0),
    ("280 ÷ 56 işleminin sonucu kaçtır?", ("6", "3", "10", "5"), 3),
    ("73 sayısının %34 değeri kaçtır?", ("22.82", "29.82", "24.82", "25.82"), 2),
    ("90 + 63 işleminin sonucu kaçtır?", ("158", "153", "154", "151"), 1),
    ("116 - 107 işleminin sonucu kaçtır?", ("9", "19", "0", "29"), 0),
    ("124 × 38 işleminin sonucu kaçtır?", ("4713", "4710", "4717", "4712"), 3),
    ("9447 ÷ 141 işleminin sonucu kaçtır?", ("65", "72", "67", "68"), 2),
    ("21 sayısının %13 değeri kaçtır?", ("7.73", "2.73", "3.73", "0.73"), 1),
    ("38 + 42 işleminin sonucu kaçtır?", ("80", "90", "70", "100"), 0),
    ("126 - 55 işleminin sonucu kaçtır?", ("72", "69", "76", "71"), 3),
    ("72 × 17 işleminin sonucu kaçtır?", ("1222", "1229", "1224", "1225"), 2),
    ("4094 ÷ 89 işleminin sonucu kaçtır?", ("51", "46", "47", "44"), 1),
    ("106 sayısının %75 değeri kaçtır?", ("79.5", "89.5", "69.5", "99.5"), 0),
    ("123 + 21 işleminin sonucu kaçtır?", ("145", "142", "149", "144"), 3),
    ("190 - 140 işleminin sonucu kaçtır?", ("48", "55", "50", "51"), 2),
    ("20 × 79 işleminin sonucu kaçtır?", ("1585", "1580", "1581", "1578"), 1),
    ("925 ÷ 37 işleminin sonucu kaçtır?", ("25", "35", "15", "45"), 0),
    ("54 sayısının %54 değeri kaçtır?", ("30.16", "27.16", "34.16", "29.16"), 3),
    ("71 + 83 işleminin sonucu kaçtır?", ("152", "159", "154", "155"), 2),
    ("117 - 88 işleminin sonucu kaçtır?", ("34", "29", "30", "27"), 1),
    ("105 × 58 işleminin sonucu kaçtır?", ("6090", "6100", "6080", "6110"), 0),
    ("488 ÷ 122 işleminin sonucu kaçtır?", ("5", "2", "9", "4"), 3),
    ("139 sayısının %33 değeri kaçtır?", ("43.87", "50.87", "45.87", "46.87"), 2),
    ("19 + 62 işleminin sonucu kaçtır?", ("86", "81", "82", "79"), 1),
    ("44 - 36 işleminin sonucu kaçtır?", ("8", "18", "0", "28"), 0),
    ("53 × 37 işleminin sonucu kaçtır?", ("1962", "1959", "1966", "1961"), 3),
    ("4620 ÷ 70 işleminin sonucu kaçtır?", ("64", "71", "66", "67"), 2),
    ("87 sayısının %12 değeri kaçtır?", ("15.44", "10.44", "11.44", "8.44"), 1),
    ("104 + 41 işleminin sonucu kaçtır?", ("145", "155", "135", "165"), 0),
    ("191 - 121 işleminin sonucu kaçtır?", ("71", "68", "75", "70"), 3),
    ("138 × 16 işleminin sonucu kaçtır?", ("2206", "2213", "2208", "2209"), 2),
    ("810 ÷ 18 işleminin sonucu kaçtır?", ("50", "45", "46", "43"), 1),
    ("35 sayısının %74 değeri kaçtır?", ("25.9", "35.9", "15.899999999999999", "45.9"), 0),
    ("52 + 20 işleminin sonucu kaçtır?", ("73", "70", "77", "72"), 3),
    ("118 - 69 işleminin sonucu kaçtır?", ("47", "54", "49", "50"), 2),
    ("86 × 78 işleminin sonucu kaçtır?", ("6713", "6708", "6709", "6706"), 1),
    ("2472 ÷ 103 işleminin sonucu kaçtır?", ("24", "34", "14", "44"), 0),
    ("120 sayısının %53 değeri kaçtır?", ("64.6", "61.6", "68.6", "63.6"), 3),
    ("137 + 82 işleminin sonucu kaçtır?", ("217", "224", "219", "220"), 2),
    ("45 - 17 işleminin sonucu kaçtır?", ("33", "28", "29", "26"), 1),
    ("34 × 57 işleminin sonucu kaçtır?", ("1938", "1948", "1928", "1958"), 0),
    ("153 ÷ 51 işleminin sonucu kaçtır?", ("4", "1", "8", "3"), 3),
    ("68 sayısının %32 değeri kaçtır?", ("19.76", "26.76", "21.76", "22.76"), 2),
    ("85 + 61 işleminin sonucu kaçtır?", ("151", "146", "147", "144"), 1),
    ("109 - 102 işleminin sonucu kaçtır?", ("7", "17", "0", "27"), 0),
    ("119 × 36 işleminin sonucu kaçtır?", ("4285", "4282", "4289", "4284"), 3),
    ("8840 ÷ 136 işleminin sonucu kaçtır?", ("63", "70", "65", "66"), 2),
    ("16 sayısının %11 değeri kaçtır?", ("6.76", "1.76", "2.76", "-0.24"), 1),
    ("33 + 40 işleminin sonucu kaçtır?", ("73", "83", "63", "93"), 0),
    ("119 - 50 işleminin sonucu kaçtır?", ("70", "67", "74", "69"), 3),
    ("67 × 15 işleminin sonucu kaçtır?", ("1003", "1010", "1005", "1006"), 2),
    ("3696 ÷ 84 işleminin sonucu kaçtır?", ("49", "44", "45", "42"), 1),
    ("101 sayısının %73 değeri kaçtır?", ("73.73", "83.73", "63.730000000000004", "93.73"), 0),
    ("118 + 19 işleminin sonucu kaçtır?", ("138", "135", "142", "137"), 3),
    ("183 - 135 işleminin sonucu kaçtır?", ("46", "53", "48", "49"), 2),
    ("15 × 77 işleminin sonucu kaçtır?", ("1160", "1155", "1156", "1153"), 1),
    ("736 ÷ 32 işleminin sonucu kaçtır?", ("23", "33", "13", "43"), 0),
    ("49 sayısının %52 değeri kaçtır?", ("26.48", "23.48", "30.48", "25.48"), 3),
    ("66 + 81 işleminin sonucu kaçtır?", ("145", "152", "147", "148"), 2),
    ("110 - 83 işleminin sonucu kaçtır?", ("32", "27", "28", "25"), 1),
    ("100 × 56 işleminin sonucu kaçtır?", ("5600", "5610", "5590", "5620"), 0),
    ("9945 ÷ 117 işleminin sonucu kaçtır?", ("86", "83", "90", "85"), 3),
    ("134 sayısının %31 değeri kaçtır?", ("39.54", "46.54", "41.54", "42.54"), 2),
    ("14 + 60 işleminin sonucu kaçtır?", ("79", "74", "75", "72"), 1),
    ("37 - 31 işleminin sonucu kaçtır?", ("6", "16", "0", "26"), 0),
    ("48 × 35 işleminin sonucu kaçtır?", ("1681", "1678", "1685", "1680"), 3),
    ("4160 ÷ 65 işleminin sonucu kaçtır?", ("62", "69", "64", "65"), 2),
    ("82 sayısının %10 değeri kaçtır?", ("13.2", "8.2", "9.2", "6.199999999999999"), 1),
    ("99 + 39 işleminin sonucu kaçtır?", ("138", "148", "128", "158"), 0),
    ("184 - 116 işleminin sonucu kaçtır?", ("69", "66", "73", "68"), 3),
    ("133 × 14 işleminin sonucu kaçtır?", ("1860", "1867", "1862", "1863"), 2),
    ("559 ÷ 13 işleminin sonucu kaçtır?", ("48", "43", "44", "41"), 1),
    ("30 sayısının %72 değeri kaçtır?", ("21.6", "31.6", "11.600000000000001", "41.6"), 0),
    ("47 + 18 işleminin sonucu kaçtır?", ("66", "63", "70", "65"), 3),
    ("111 - 64 işleminin sonucu kaçtır?", ("45", "52", "47", "48"), 2),
    ("81 × 76 işleminin sonucu kaçtır?", ("6161", "6156", "6157", "6154"), 1),
    ("2156 ÷ 98 işleminin sonucu kaçtır?", ("22", "32", "12", "42"), 0),
    ("115 sayısının %51 değeri kaçtır?", ("59.65", "56.65", "63.65", "58.65"), 3),
    ("132 + 80 işleminin sonucu kaçtır?", ("210", "217", "212", "213"), 2),
    ("38 - 12 işleminin sonucu kaçtır?", ("31", "26", "27", "24"), 1),
    ("29 × 55 işleminin sonucu kaçtır?", ("1595", "1605", "1585", "1615"), 0),
    ("3864 ÷ 46 işleminin sonucu kaçtır?", ("85", "82", "89", "84"), 3),
    ("63 sayısının %30 değeri kaçtır?", ("16.9", "23.9", "18.9", "19.9"), 2),
    ("80 + 59 işleminin sonucu kaçtır?", ("144", "139", "140", "137"), 1),
    ("102 - 97 işleminin sonucu kaçtır?", ("5", "15", "0", "25"), 0),
    ("114 × 34 işleminin sonucu kaçtır?", ("3877", "3874", "3881", "3876"), 3),
    ("8253 ÷ 131 işleminin sonucu kaçtır?", ("61", "68", "63", "64"), 2),
    ("11 sayısının %9 değeri kaçtır?", ("5.99", "0.99", "1.99", "-1.01"), 1),
    ("28 + 38 işleminin sonucu kaçtır?", ("66", "76", "56", "86"), 0),
    ("112 - 45 işleminin sonucu kaçtır?", ("68", "65", "72", "67"), 3),
    ("62 × 13 işleminin sonucu kaçtır?", ("804", "811", "806", "807"), 2),
    ("3318 ÷ 79 işleminin sonucu kaçtır?", ("47", "42", "43", "40"), 1),
    ("96 sayısının %71 değeri kaçtır?", ("68.16", "78.16", "58.16", "88.16"), 0),
    ("113 + 17 işleminin sonucu kaçtır?", ("131", "128", "135", "130"), 3),
    ("176 - 130 işleminin sonucu kaçtır?", ("44", "51", "46", "47"), 2),
    ("147 × 75 işleminin sonucu kaçtır?", ("11030", "11025", "11026", "11023"), 1),
    ("567 ÷ 27 işleminin sonucu kaçtır?", ("21", "31", "11", "41"), 0),
    ("44 sayısının %50 değeri kaçtır?", ("23", "20", "27", "22"), 3),
    ("61 + 79 işleminin sonucu kaçtır?", ("138", "145", "140", "141"), 2),
    ("103 - 78 işleminin sonucu kaçtır?", ("30", "25", "26", "23"), 1),
    ("95 × 54 işleminin sonucu kaçtır?", ("5130", "5140", "5120", "5150"), 0),
    ("9296 ÷ 112 işleminin sonucu kaçtır?", ("84", "81", "88", "83"), 3),
    ("129 sayısının %29 değeri kaçtır?", ("35.41", "42.41", "37.41", "38.41"), 2),
    ("146 + 58 işleminin sonucu kaçtır?", ("209", "204", "205", "202"), 1),
    ("30 - 26 işleminin sonucu kaçtır?", ("4", "14", "0", "24"), 0),
    ("43 × 33 işleminin sonucu kaçtır?", ("1420", "1417", "1424", "1419"), 3),
    ("3720 ÷ 60 işleminin sonucu kaçtır?", ("60", "67", "62", "63"), 2),
    ("77 sayısının %8 değeri kaçtır?", ("11.16", "6.16", "7.16", "4.16"), 1),
    ("94 + 37 işleminin sonucu kaçtır?", ("131", "141", "121", "151"), 0),
    ("177 - 111 işleminin sonucu kaçtır?", ("67", "64", "71", "66"), 3),
    ("128 × 12 işleminin sonucu kaçtır?", ("1534", "1541", "1536", "1537"), 2),
    ("5945 ÷ 145 işleminin sonucu kaçtır?", ("46", "41", "42", "39"), 1),
    ("25 sayısının %70 değeri kaçtır?", ("17.5", "27.5", "7.5", "37.5"), 0),
    ("42 + 16 işleminin sonucu kaçtır?", ("59", "56", "63", "58"), 3),
    ("104 - 59 işleminin sonucu kaçtır?", ("43", "50", "45", "46"), 2),
    ("76 × 74 işleminin sonucu kaçtır?", ("5629", "5624", "5625", "5622"), 1),
    ("1860 ÷ 93 işleminin sonucu kaçtır?", ("20", "30", "10", "40"), 0),
    ("110 sayısının %49 değeri kaçtır?", ("54.9", "51.9", "58.9", "53.9"), 3),
    ("127 + 78 işleminin sonucu kaçtır?", ("203", "210", "205", "206"), 2),
    ("168 - 144 işleminin sonucu kaçtır?", ("29", "24", "25", "22"), 1),
    ("24 × 53 işleminin sonucu kaçtır?", ("1272", "1282", "1262", "1292"), 0),
    ("3362 ÷ 41 işleminin sonucu kaçtır?", ("83", "80", "87", "82"), 3),
    ("58 sayısının %28 değeri kaçtır?", ("14.239999999999998", "21.24", "16.24", "17.24"), 2),
    ("75 + 57 işleminin sonucu kaçtır?", ("137", "132", "133", "130"), 1),
    ("95 - 92 işleminin sonucu kaçtır?", ("3", "13", "0", "23"), 0),
    ("109 × 32 işleminin sonucu kaçtır?", ("3489", "3486", "3493", "3488"), 3),
    ("7686 ÷ 126 işleminin sonucu kaçtır?", ("59", "66", "61", "62"), 2),
    ("143 sayısının %7 değeri kaçtır?", ("15.01", "10.01", "11.01", "8.01"), 1),
    ("23 + 36 işleminin sonucu kaçtır?", ("59", "69", "49", "79"), 0),
)

def get_questions(limit=20, difficulty=None):
    import random
    pool=list(QUESTIONS)
    if difficulty=="easy": pool=pool[:300]
    elif difficulty=="medium": pool=pool[300:700]
    elif difficulty=="hard": pool=pool[700:]
    random.shuffle(pool)
    return pool[:max(1,min(100,int(limit)))]

def validate_question_bank():
    errors=[]
    for index,item in enumerate(QUESTIONS):
        if len(item)!=3: errors.append((index,"shape")); continue
        question,options,answer=item
        if not question or len(options)!=4: errors.append((index,"options"))
        if not 0<=answer<4: errors.append((index,"answer-index"))
        if len(set(options))!=4: errors.append((index,"duplicate-options"))
        if options[answer] not in options: errors.append((index,"answer-missing"))
    return errors


# ===== INLINE: game_question_bank_az.py =====
"""Azərbaycan dilində 1000 orijinal riyaziyyat viktorina sualı."""
QUESTIONS_AZ = (
    ("60 - 28 əməliyyatının nəticəsi neçədir?", ("33", "30", "37", "32"), 3),
    ("45 × 61 hasilini tapın.", ("2743", "2750", "2745", "2746"), 2),
    ("434 ədədini 62-ə böldükdə nəticə neçə olar?", ("12", "7", "8", "5"), 1),
    ("79 ədədinin 36% hissəsi neçədir?", ("28.44", "38.44", "18.44", "48.44"), 0),
    ("96 + 65 əməliyyatının nəticəsi neçədir?", ("162", "159", "166", "161"), 3),
    ("124 - 113 əməliyyatının nəticəsi neçədir?", ("9", "16", "11", "12"), 2),
    ("130 × 40 hasilini tapın.", ("5205", "5200", "5201", "5198"), 1),
    ("10143 ədədini 147-ə böldükdə nəticə neçə olar?", ("69", "79", "59", "89"), 0),
    ("27 ədədinin 15% hissəsi neçədir?", ("5.05", "2.05", "9.05", "4.05"), 3),
    ("44 + 44 əməliyyatının nəticəsi neçədir?", ("86", "93", "88", "89"), 2),
    ("134 - 61 əməliyyatının nəticəsi neçədir?", ("78", "73", "74", "71"), 1),
    ("78 × 19 hasilini tapın.", ("1482", "1492", "1472", "1502"), 0),
    ("4560 ədədini 95-ə böldükdə nəticə neçə olar?", ("49", "46", "53", "48"), 3),
    ("112 ədədinin 77% hissəsi neçədir?", ("84.24", "91.24", "86.24", "87.24"), 2),
    ("129 + 23 əməliyyatının nəticəsi neçədir?", ("157", "152", "153", "150"), 1),
    ("198 - 146 əməliyyatının nəticəsi neçədir?", ("52", "62", "42", "72"), 0),
    ("26 × 81 hasilini tapın.", ("2107", "2104", "2111", "2106"), 3),
    ("1161 ədədini 43-ə böldükdə nəticə neçə olar?", ("25", "32", "27", "28"), 2),
    ("60 ədədinin 56% hissəsi neçədir?", ("38.6", "33.6", "34.6", "31.6"), 1),
    ("77 + 85 əməliyyatının nəticəsi neçədir?", ("162", "172", "152", "182"), 0),
    ("125 - 94 əməliyyatının nəticəsi neçədir?", ("32", "29", "36", "31"), 3),
    ("111 × 60 hasilini tapın.", ("6658", "6665", "6660", "6661"), 2),
    ("768 ədədini 128-ə böldükdə nəticə neçə olar?", ("11", "6", "7", "4"), 1),
    ("145 ədədinin 35% hissəsi neçədir?", ("50.75", "60.75", "40.75", "70.75"), 0),
    ("25 + 64 əməliyyatının nəticəsi neçədir?", ("90", "87", "94", "89"), 3),
    ("52 - 42 əməliyyatının nəticəsi neçədir?", ("8", "15", "10", "11"), 2),
    ("59 × 39 hasilini tapın.", ("2306", "2301", "2302", "2299"), 1),
    ("5168 ədədini 76-ə böldükdə nəticə neçə olar?", ("68", "78", "58", "88"), 0),
    ("93 ədədinin 14% hissəsi neçədir?", ("14.02", "11.02", "18.02", "13.02"), 3),
    ("110 + 43 əməliyyatının nəticəsi neçədir?", ("151", "158", "153", "154"), 2),
    ("199 - 127 əməliyyatının nəticəsi neçədir?", ("77", "72", "73", "70"), 1),
    ("144 × 18 hasilini tapın.", ("2592", "2602", "2582", "2612"), 0),
    ("1128 ədədini 24-ə böldükdə nəticə neçə olar?", ("48", "45", "52", "47"), 3),
    ("41 ədədinin 76% hissəsi neçədir?", ("29.16", "36.16", "31.16", "32.16"), 2),
    ("58 + 22 əməliyyatının nəticəsi neçədir?", ("85", "80", "81", "78"), 1),
    ("126 - 75 əməliyyatının nəticəsi neçədir?", ("51", "61", "41", "71"), 0),
    ("92 × 80 hasilini tapın.", ("7361", "7358", "7365", "7360"), 3),
    ("2834 ədədini 109-ə böldükdə nəticə neçə olar?", ("24", "31", "26", "27"), 2),
    ("126 ədədinin 55% hissəsi neçədir?", ("74.3", "69.3", "70.3", "67.3"), 1),
    ("143 + 84 əməliyyatının nəticəsi neçədir?", ("227", "237", "217", "247"), 0),
    ("53 - 23 əməliyyatının nəticəsi neçədir?", ("31", "28", "35", "30"), 3),
    ("40 × 59 hasilini tapın.", ("2358", "2365", "2360", "2361"), 2),
    ("285 ədədini 57-ə böldükdə nəticə neçə olar?", ("10", "5", "6", "3"), 1),
    ("74 ədədinin 34% hissəsi neçədir?", ("25.16", "35.16", "15.16", "45.16"), 0),
    ("91 + 63 əməliyyatının nəticəsi neçədir?", ("155", "152", "159", "154"), 3),
    ("117 - 108 əməliyyatının nəticəsi neçədir?", ("7", "14", "9", "10"), 2),
    ("125 × 38 hasilini tapın.", ("4755", "4750", "4751", "4748"), 1),
    ("9514 ədədini 142-ə böldükdə nəticə neçə olar?", ("67", "77", "57", "87"), 0),
    ("22 ədədinin 13% hissəsi neçədir?", ("3.86", "0.8599999999999999", "7.859999999999999", "2.86"), 3),
    ("39 + 42 əməliyyatının nəticəsi neçədir?", ("79", "86", "81", "82"), 2),
    ("127 - 56 əməliyyatının nəticəsi neçədir?", ("76", "71", "72", "69"), 1),
    ("73 × 17 hasilini tapın.", ("1241", "1251", "1231", "1261"), 0),
    ("4140 ədədini 90-ə böldükdə nəticə neçə olar?", ("47", "44", "51", "46"), 3),
    ("107 ədədinin 75% hissəsi neçədir?", ("78.25", "85.25", "80.25", "81.25"), 2),
    ("124 + 21 əməliyyatının nəticəsi neçədir?", ("150", "145", "146", "143"), 1),
    ("191 - 141 əməliyyatının nəticəsi neçədir?", ("50", "60", "40", "70"), 0),
    ("21 × 79 hasilini tapın.", ("1660", "1657", "1664", "1659"), 3),
    ("950 ədədini 38-ə böldükdə nəticə neçə olar?", ("23", "30", "25", "26"), 2),
    ("55 ədədinin 54% hissəsi neçədir?", ("34.7", "29.7", "30.7", "27.7"), 1),
    ("72 + 83 əməliyyatının nəticəsi neçədir?", ("155", "165", "145", "175"), 0),
    ("118 - 89 əməliyyatının nəticəsi neçədir?", ("30", "27", "34", "29"), 3),
    ("106 × 58 hasilini tapın.", ("6146", "6153", "6148", "6149"), 2),
    ("492 ədədini 123-ə böldükdə nəticə neçə olar?", ("9", "4", "5", "2"), 1),
    ("140 ədədinin 33% hissəsi neçədir?", ("46.2", "56.2", "36.2", "66.2"), 0),
    ("20 + 62 əməliyyatının nəticəsi neçədir?", ("83", "80", "87", "82"), 3),
    ("45 - 37 əməliyyatının nəticəsi neçədir?", ("6", "13", "8", "9"), 2),
    ("54 × 37 hasilini tapın.", ("2003", "1998", "1999", "1996"), 1),
    ("4686 ədədini 71-ə böldükdə nəticə neçə olar?", ("66", "76", "56", "86"), 0),
    ("88 ədədinin 12% hissəsi neçədir?", ("11.56", "8.56", "15.56", "10.56"), 3),
    ("105 + 41 əməliyyatının nəticəsi neçədir?", ("144", "151", "146", "147"), 2),
    ("192 - 122 əməliyyatının nəticəsi neçədir?", ("75", "70", "71", "68"), 1),
    ("139 × 16 hasilini tapın.", ("2224", "2234", "2214", "2244"), 0),
    ("855 ədədini 19-ə böldükdə nəticə neçə olar?", ("46", "43", "50", "45"), 3),
    ("36 ədədinin 74% hissəsi neçədir?", ("24.64", "31.64", "26.64", "27.64"), 2),
    ("53 + 20 əməliyyatının nəticəsi neçədir?", ("78", "73", "74", "71"), 1),
    ("119 - 70 əməliyyatının nəticəsi neçədir?", ("49", "59", "39", "69"), 0),
    ("87 × 78 hasilini tapın.", ("6787", "6784", "6791", "6786"), 3),
    ("2496 ədədini 104-ə böldükdə nəticə neçə olar?", ("22", "29", "24", "25"), 2),
    ("121 ədədinin 53% hissəsi neçədir?", ("69.13", "64.13", "65.13", "62.129999999999995"), 1),
    ("138 + 82 əməliyyatının nəticəsi neçədir?", ("220", "230", "210", "240"), 0),
    ("46 - 18 əməliyyatının nəticəsi neçədir?", ("29", "26", "33", "28"), 3),
    ("35 × 57 hasilini tapın.", ("1993", "2000", "1995", "1996"), 2),
    ("156 ədədini 52-ə böldükdə nəticə neçə olar?", ("8", "3", "4", "1"), 1),
    ("69 ədədinin 32% hissəsi neçədir?", ("22.08", "32.08", "12.079999999999998", "42.08"), 0),
    ("86 + 61 əməliyyatının nəticəsi neçədir?", ("148", "145", "152", "147"), 3),
    ("110 - 103 əməliyyatının nəticəsi neçədir?", ("5", "12", "7", "8"), 2),
    ("120 × 36 hasilini tapın.", ("4325", "4320", "4321", "4318"), 1),
    ("8905 ədədini 137-ə böldükdə nəticə neçə olar?", ("65", "75", "55", "85"), 0),
    ("17 ədədinin 11% hissəsi neçədir?", ("2.87", "-0.1299999999999999", "6.87", "1.87"), 3),
    ("34 + 40 əməliyyatının nəticəsi neçədir?", ("72", "79", "74", "75"), 2),
    ("120 - 51 əməliyyatının nəticəsi neçədir?", ("74", "69", "70", "67"), 1),
    ("68 × 15 hasilini tapın.", ("1020", "1030", "1010", "1040"), 0),
    ("3740 ədədini 85-ə böldükdə nəticə neçə olar?", ("45", "42", "49", "44"), 3),
    ("102 ədədinin 73% hissəsi neçədir?", ("72.46", "79.46", "74.46", "75.46"), 2),
    ("119 + 19 əməliyyatının nəticəsi neçədir?", ("143", "138", "139", "136"), 1),
    ("184 - 136 əməliyyatının nəticəsi neçədir?", ("48", "58", "38", "68"), 0),
    ("16 × 77 hasilini tapın.", ("1233", "1230", "1237", "1232"), 3),
    ("759 ədədini 33-ə böldükdə nəticə neçə olar?", ("21", "28", "23", "24"), 2),
    ("50 ədədinin 52% hissəsi neçədir?", ("31", "26", "27", "24"), 1),
    ("67 + 81 əməliyyatının nəticəsi neçədir?", ("148", "158", "138", "168"), 0),
    ("111 - 84 əməliyyatının nəticəsi neçədir?", ("28", "25", "32", "27"), 3),
    ("101 × 56 hasilini tapın.", ("5654", "5661", "5656", "5657"), 2),
    ("10030 ədədini 118-ə böldükdə nəticə neçə olar?", ("90", "85", "86", "83"), 1),
    ("135 ədədinin 31% hissəsi neçədir?", ("41.85", "51.85", "31.85", "61.85"), 0),
    ("15 + 60 əməliyyatının nəticəsi neçədir?", ("76", "73", "80", "75"), 3),
    ("38 - 32 əməliyyatının nəticəsi neçədir?", ("4", "11", "6", "7"), 2),
    ("49 × 35 hasilini tapın.", ("1720", "1715", "1716", "1713"), 1),
    ("4224 ədədini 66-ə böldükdə nəticə neçə olar?", ("64", "74", "54", "84"), 0),
    ("83 ədədinin 10% hissəsi neçədir?", ("9.3", "6.300000000000001", "13.3", "8.3"), 3),
    ("100 + 39 əməliyyatının nəticəsi neçədir?", ("137", "144", "139", "140"), 2),
    ("185 - 117 əməliyyatının nəticəsi neçədir?", ("73", "68", "69", "66"), 1),
    ("134 × 14 hasilini tapın.", ("1876", "1886", "1866", "1896"), 0),
    ("602 ədədini 14-ə böldükdə nəticə neçə olar?", ("44", "41", "48", "43"), 3),
    ("31 ədədinin 72% hissəsi neçədir?", ("20.32", "27.32", "22.32", "23.32"), 2),
    ("48 + 18 əməliyyatının nəticəsi neçədir?", ("71", "66", "67", "64"), 1),
    ("112 - 65 əməliyyatının nəticəsi neçədir?", ("47", "57", "37", "67"), 0),
    ("82 × 76 hasilini tapın.", ("6233", "6230", "6237", "6232"), 3),
    ("2178 ədədini 99-ə böldükdə nəticə neçə olar?", ("20", "27", "22", "23"), 2),
    ("116 ədədinin 51% hissəsi neçədir?", ("64.16", "59.16", "60.16", "57.16"), 1),
    ("133 + 80 əməliyyatının nəticəsi neçədir?", ("213", "223", "203", "233"), 0),
    ("39 - 13 əməliyyatının nəticəsi neçədir?", ("27", "24", "31", "26"), 3),
    ("30 × 55 hasilini tapın.", ("1648", "1655", "1650", "1651"), 2),
    ("3948 ədədini 47-ə böldükdə nəticə neçə olar?", ("89", "84", "85", "82"), 1),
    ("64 ədədinin 30% hissəsi neçədir?", ("19.2", "29.2", "9.2", "39.2"), 0),
    ("81 + 59 əməliyyatının nəticəsi neçədir?", ("141", "138", "145", "140"), 3),
    ("103 - 98 əməliyyatının nəticəsi neçədir?", ("3", "10", "5", "6"), 2),
    ("115 × 34 hasilini tapın.", ("3915", "3910", "3911", "3908"), 1),
    ("8316 ədədini 132-ə böldükdə nəticə neçə olar?", ("63", "73", "53", "83"), 0),
    ("12 ədədinin 9% hissəsi neçədir?", ("2.08", "-0.9199999999999999", "6.08", "1.08"), 3),
    ("29 + 38 əməliyyatının nəticəsi neçədir?", ("65", "72", "67", "68"), 2),
    ("113 - 46 əməliyyatının nəticəsi neçədir?", ("72", "67", "68", "65"), 1),
    ("63 × 13 hasilini tapın.", ("819", "829", "809", "839"), 0),
    ("3360 ədədini 80-ə böldükdə nəticə neçə olar?", ("43", "40", "47", "42"), 3),
    ("97 ədədinin 71% hissəsi neçədir?", ("66.87", "73.87", "68.87", "69.87"), 2),
    ("114 + 17 əməliyyatının nəticəsi neçədir?", ("136", "131", "132", "129"), 1),
    ("177 - 131 əməliyyatının nəticəsi neçədir?", ("46", "56", "36", "66"), 0),
    ("11 × 75 hasilini tapın.", ("826", "823", "830", "825"), 3),
    ("588 ədədini 28-ə böldükdə nəticə neçə olar?", ("19", "26", "21", "22"), 2),
    ("45 ədədinin 50% hissəsi neçədir?", ("27.5", "22.5", "23.5", "20.5"), 1),
    ("62 + 79 əməliyyatının nəticəsi neçədir?", ("141", "151", "131", "161"), 0),
    ("104 - 79 əməliyyatının nəticəsi neçədir?", ("26", "23", "30", "25"), 3),
    ("96 × 54 hasilini tapın.", ("5182", "5189", "5184", "5185"), 2),
    ("9379 ədədini 113-ə böldükdə nəticə neçə olar?", ("88", "83", "84", "81"), 1),
    ("130 ədədinin 29% hissəsi neçədir?", ("37.7", "47.7", "27.700000000000003", "57.7"), 0),
    ("147 + 58 əməliyyatının nəticəsi neçədir?", ("206", "203", "210", "205"), 3),
    ("31 - 27 əməliyyatının nəticəsi neçədir?", ("2", "9", "4", "5"), 2),
    ("44 × 33 hasilini tapın.", ("1457", "1452", "1453", "1450"), 1),
    ("3782 ədədini 61-ə böldükdə nəticə neçə olar?", ("62", "72", "52", "82"), 0),
    ("78 ədədinin 8% hissəsi neçədir?", ("7.24", "4.24", "11.24", "6.24"), 3),
    ("95 + 37 əməliyyatının nəticəsi neçədir?", ("130", "137", "132", "133"), 2),
    ("178 - 112 əməliyyatının nəticəsi neçədir?", ("71", "66", "67", "64"), 1),
    ("129 × 12 hasilini tapın.", ("1548", "1558", "1538", "1568"), 0),
    ("5986 ədədini 146-ə böldükdə nəticə neçə olar?", ("42", "39", "46", "41"), 3),
    ("26 ədədinin 70% hissəsi neçədir?", ("16.2", "23.2", "18.2", "19.2"), 2),
    ("43 + 16 əməliyyatının nəticəsi neçədir?", ("64", "59", "60", "57"), 1),
    ("105 - 60 əməliyyatının nəticəsi neçədir?", ("45", "55", "35", "65"), 0),
    ("77 × 74 hasilini tapın.", ("5699", "5696", "5703", "5698"), 3),
    ("1880 ədədini 94-ə böldükdə nəticə neçə olar?", ("18", "25", "20", "21"), 2),
    ("111 ədədinin 49% hissəsi neçədir?", ("59.39", "54.39", "55.39", "52.39"), 1),
    ("128 + 78 əməliyyatının nəticəsi neçədir?", ("206", "216", "196", "226"), 0),
    ("169 - 145 əməliyyatının nəticəsi neçədir?", ("25", "22", "29", "24"), 3),
    ("25 × 53 hasilini tapın.", ("1323", "1330", "1325", "1326"), 2),
    ("3444 ədədini 42-ə böldükdə nəticə neçə olar?", ("87", "82", "83", "80"), 1),
    ("59 ədədinin 28% hissəsi neçədir?", ("16.52", "26.52", "6.52", "36.519999999999996"), 0),
    ("76 + 57 əməliyyatının nəticəsi neçədir?", ("134", "131", "138", "133"), 3),
    ("96 - 93 əməliyyatının nəticəsi neçədir?", ("1", "8", "3", "4"), 2),
    ("110 × 32 hasilini tapın.", ("3525", "3520", "3521", "3518"), 1),
    ("7747 ədədini 127-ə böldükdə nəticə neçə olar?", ("61", "71", "51", "81"), 0),
    ("144 ədədinin 7% hissəsi neçədir?", ("11.08", "8.08", "15.08", "10.08"), 3),
    ("24 + 36 əməliyyatının nəticəsi neçədir?", ("58", "65", "60", "61"), 2),
    ("106 - 41 əməliyyatının nəticəsi neçədir?", ("70", "65", "66", "63"), 1),
    ("58 × 11 hasilini tapın.", ("638", "648", "628", "658"), 0),
    ("3000 ədədini 75-ə böldükdə nəticə neçə olar?", ("41", "38", "45", "40"), 3),
    ("92 ədədinin 69% hissəsi neçədir?", ("61.48", "68.47999999999999", "63.48", "64.47999999999999"), 2),
    ("109 + 15 əməliyyatının nəticəsi neçədir?", ("129", "124", "125", "122"), 1),
    ("170 - 126 əməliyyatının nəticəsi neçədir?", ("44", "54", "34", "64"), 0),
    ("143 × 73 hasilini tapın.", ("10440", "10437", "10444", "10439"), 3),
    ("437 ədədini 23-ə böldükdə nəticə neçə olar?", ("17", "24", "19", "20"), 2),
    ("40 ədədinin 48% hissəsi neçədir?", ("24.2", "19.2", "20.2", "17.2"), 1),
    ("57 + 77 əməliyyatının nəticəsi neçədir?", ("134", "144", "124", "154"), 0),
    ("97 - 74 əməliyyatının nəticəsi neçədir?", ("24", "21", "28", "23"), 3),
    ("91 × 52 hasilini tapın.", ("4730", "4737", "4732", "4733"), 2),
    ("8748 ədədini 108-ə böldükdə nəticə neçə olar?", ("86", "81", "82", "79"), 1),
    ("125 ədədinin 27% hissəsi neçədir?", ("33.75", "43.75", "23.75", "53.75"), 0),
    ("142 + 56 əməliyyatının nəticəsi neçədir?", ("199", "196", "203", "198"), 3),
    ("107 - 22 əməliyyatının nəticəsi neçədir?", ("83", "90", "85", "86"), 2),
    ("39 × 31 hasilini tapın.", ("1214", "1209", "1210", "1207"), 1),
    ("3360 ədədini 56-ə böldükdə nəticə neçə olar?", ("60", "70", "50", "80"), 0),
    ("73 ədədinin 6% hissəsi neçədir?", ("5.38", "2.38", "9.379999999999999", "4.38"), 3),
    ("90 + 35 əməliyyatının nəticəsi neçədir?", ("123", "130", "125", "126"), 2),
    ("171 - 107 əməliyyatının nəticəsi neçədir?", ("69", "64", "65", "62"), 1),
    ("124 × 10 hasilini tapın.", ("1240", "1250", "1230", "1260"), 0),
    ("5499 ədədini 141-ə böldükdə nəticə neçə olar?", ("40", "37", "44", "39"), 3),
    ("21 ədədinin 68% hissəsi neçədir?", ("12.28", "19.28", "14.28", "15.28"), 2),
    ("38 + 14 əməliyyatının nəticəsi neçədir?", ("57", "52", "53", "50"), 1),
    ("98 - 55 əməliyyatının nəticəsi neçədir?", ("43", "53", "33", "63"), 0),
    ("72 × 72 hasilini tapın.", ("5185", "5182", "5189", "5184"), 3),
    ("1602 ədədini 89-ə böldükdə nəticə neçə olar?", ("16", "23", "18", "19"), 2),
    ("106 ədədinin 47% hissəsi neçədir?", ("54.82", "49.82", "50.82", "47.82"), 1),
    ("123 + 76 əməliyyatının nəticəsi neçədir?", ("199", "209", "189", "219"), 0),
    ("162 - 140 əməliyyatının nəticəsi neçədir?", ("23", "20", "27", "22"), 3),
    ("20 × 51 hasilini tapın.", ("1018", "1025", "1020", "1021"), 2),
    ("2960 ədədini 37-ə böldükdə nəticə neçə olar?", ("85", "80", "81", "78"), 1),
    ("54 ədədinin 26% hissəsi neçədir?", ("14.04", "24.04", "4.039999999999999", "34.04"), 0),
    ("71 + 55 əməliyyatının nəticəsi neçədir?", ("127", "124", "131", "126"), 3),
    ("172 - 88 əməliyyatının nəticəsi neçədir?", ("82", "89", "84", "85"), 2),
    ("105 × 30 hasilini tapın.", ("3155", "3150", "3151", "3148"), 1),
    ("7198 ədədini 122-ə böldükdə nəticə neçə olar?", ("59", "69", "49", "79"), 0),
    ("139 ədədinin 5% hissəsi neçədir?", ("7.95", "4.95", "11.95", "6.95"), 3),
    ("19 + 34 əməliyyatının nəticəsi neçədir?", ("51", "58", "53", "54"), 2),
    ("99 - 36 əməliyyatının nəticəsi neçədir?", ("68", "63", "64", "61"), 1),
    ("53 × 9 hasilini tapın.", ("477", "487", "467", "497"), 0),
    ("2660 ədədini 70-ə böldükdə nəticə neçə olar?", ("39", "36", "43", "38"), 3),
    ("87 ədədinin 67% hissəsi neçədir?", ("56.29", "63.29", "58.29", "59.29"), 2),
    ("104 + 13 əməliyyatının nəticəsi neçədir?", ("122", "117", "118", "115"), 1),
    ("163 - 121 əməliyyatının nəticəsi neçədir?", ("42", "52", "32", "62"), 0),
    ("138 × 71 hasilini tapın.", ("9799", "9796", "9803", "9798"), 3),
    ("306 ədədini 18-ə böldükdə nəticə neçə olar?", ("15", "22", "17", "18"), 2),
    ("35 ədədinin 46% hissəsi neçədir?", ("21.1", "16.1", "17.1", "14.100000000000001"), 1),
    ("52 + 75 əməliyyatının nəticəsi neçədir?", ("127", "137", "117", "147"), 0),
    ("90 - 69 əməliyyatının nəticəsi neçədir?", ("22", "19", "26", "21"), 3),
    ("86 × 50 hasilini tapın.", ("4298", "4305", "4300", "4301"), 2),
    ("8137 ədədini 103-ə böldükdə nəticə neçə olar?", ("84", "79", "80", "77"), 1),
    ("120 ədədinin 25% hissəsi neçədir?", ("30", "40", "20", "50"), 0),
    ("137 + 54 əməliyyatının nəticəsi neçədir?", ("192", "189", "196", "191"), 3),
    ("100 - 17 əməliyyatının nəticəsi neçədir?", ("81", "88", "83", "84"), 2),
    ("34 × 29 hasilini tapın.", ("991", "986", "987", "984"), 1),
    ("2958 ədədini 51-ə böldükdə nəticə neçə olar?", ("58", "68", "48", "78"), 0),
    ("68 ədədinin 4% hissəsi neçədir?", ("3.72", "0.7200000000000002", "7.720000000000001", "2.72"), 3),
    ("85 + 33 əməliyyatının nəticəsi neçədir?", ("116", "123", "118", "119"), 2),
    ("164 - 102 əməliyyatının nəticəsi neçədir?", ("67", "62", "63", "60"), 1),
    ("119 × 8 hasilini tapın.", ("952", "962", "942", "972"), 0),
    ("5032 ədədini 136-ə böldükdə nəticə neçə olar?", ("38", "35", "42", "37"), 3),
    ("16 ədədinin 66% hissəsi neçədir?", ("8.56", "15.56", "10.56", "11.56"), 2),
    ("33 + 12 əməliyyatının nəticəsi neçədir?", ("50", "45", "46", "43"), 1),
    ("91 - 50 əməliyyatının nəticəsi neçədir?", ("41", "51", "31", "61"), 0),
    ("67 × 70 hasilini tapın.", ("4691", "4688", "4695", "4690"), 3),
    ("1344 ədədini 84-ə böldükdə nəticə neçə olar?", ("14", "21", "16", "17"), 2),
    ("101 ədədinin 45% hissəsi neçədir?", ("50.45", "45.45", "46.45", "43.45"), 1),
    ("118 + 74 əməliyyatının nəticəsi neçədir?", ("192", "202", "182", "212"), 0),
    ("155 - 135 əməliyyatının nəticəsi neçədir?", ("21", "18", "25", "20"), 3),
    ("15 × 49 hasilini tapın.", ("733", "740", "735", "736"), 2),
    ("2496 ədədini 32-ə böldükdə nəticə neçə olar?", ("83", "78", "79", "76"), 1),
    ("49 ədədinin 24% hissəsi neçədir?", ("11.76", "21.759999999999998", "1.7599999999999998", "31.759999999999998"), 0),
    ("66 + 53 əməliyyatının nəticəsi neçədir?", ("120", "117", "124", "119"), 3),
    ("165 - 83 əməliyyatının nəticəsi neçədir?", ("80", "87", "82", "83"), 2),
    ("100 × 28 hasilini tapın.", ("2805", "2800", "2801", "2798"), 1),
    ("6669 ədədini 117-ə böldükdə nəticə neçə olar?", ("57", "67", "47", "77"), 0),
    ("134 ədədinin 3% hissəsi neçədir?", ("5.02", "2.0199999999999996", "9.02", "4.02"), 3),
    ("14 + 32 əməliyyatının nəticəsi neçədir?", ("44", "51", "46", "47"), 2),
    ("92 - 31 əməliyyatının nəticəsi neçədir?", ("66", "61", "62", "59"), 1),
    ("48 × 7 hasilini tapın.", ("336", "346", "326", "356"), 0),
    ("2340 ədədini 65-ə böldükdə nəticə neçə olar?", ("37", "34", "41", "36"), 3),
    ("82 ədədinin 65% hissəsi neçədir?", ("51.3", "58.3", "53.3", "54.3"), 2),
    ("99 + 11 əməliyyatının nəticəsi neçədir?", ("115", "110", "111", "108"), 1),
    ("156 - 116 əməliyyatının nəticəsi neçədir?", ("40", "50", "30", "60"), 0),
    ("133 × 69 hasilini tapın.", ("9178", "9175", "9182", "9177"), 3),
    ("195 ədədini 13-ə böldükdə nəticə neçə olar?", ("13", "20", "15", "16"), 2),
    ("30 ədədinin 44% hissəsi neçədir?", ("18.2", "13.2", "14.2", "11.2"), 1),
    ("47 + 73 əməliyyatının nəticəsi neçədir?", ("120", "130", "110", "140"), 0),
    ("83 - 64 əməliyyatının nəticəsi neçədir?", ("20", "17", "24", "19"), 3),
    ("81 × 48 hasilini tapın.", ("3886", "3893", "3888", "3889"), 2),
    ("7546 ədədini 98-ə böldükdə nəticə neçə olar?", ("82", "77", "78", "75"), 1),
    ("115 ədədinin 23% hissəsi neçədir?", ("26.45", "36.45", "16.45", "46.45"), 0),
    ("132 + 52 əməliyyatının nəticəsi neçədir?", ("185", "182", "189", "184"), 3),
    ("93 - 12 əməliyyatının nəticəsi neçədir?", ("79", "86", "81", "82"), 2),
    ("29 × 27 hasilini tapın.", ("788", "783", "784", "781"), 1),
    ("2576 ədədini 46-ə böldükdə nəticə neçə olar?", ("56", "66", "46", "76"), 0),
    ("63 ədədinin 85% hissəsi neçədir?", ("54.55", "51.55", "58.55", "53.55"), 3),
    ("80 + 31 əməliyyatının nəticəsi neçədir?", ("109", "116", "111", "112"), 2),
    ("157 - 97 əməliyyatının nəticəsi neçədir?", ("65", "60", "61", "58"), 1),
    ("114 × 6 hasilini tapın.", ("684", "694", "674", "704"), 0),
    ("4585 ədədini 131-ə böldükdə nəticə neçə olar?", ("36", "33", "40", "35"), 3),
    ("11 ədədinin 64% hissəsi neçədir?", ("5.04", "12.04", "7.04", "8.04"), 2),
    ("28 + 10 əməliyyatının nəticəsi neçədir?", ("43", "38", "39", "36"), 1),
    ("84 - 45 əməliyyatının nəticəsi neçədir?", ("39", "49", "29", "59"), 0),
    ("62 × 68 hasilini tapın.", ("4217", "4214", "4221", "4216"), 3),
    ("1106 ədədini 79-ə böldükdə nəticə neçə olar?", ("12", "19", "14", "15"), 2),
    ("96 ədədinin 43% hissəsi neçədir?", ("46.28", "41.28", "42.28", "39.28"), 1),
    ("113 + 72 əməliyyatının nəticəsi neçədir?", ("185", "195", "175", "205"), 0),
    ("148 - 130 əməliyyatının nəticəsi neçədir?", ("19", "16", "23", "18"), 3),
    ("147 × 47 hasilini tapın.", ("6907", "6914", "6909", "6910"), 2),
    ("2052 ədədini 27-ə böldükdə nəticə neçə olar?", ("81", "76", "77", "74"), 1),
    ("44 ədədinin 22% hissəsi neçədir?", ("9.68", "19.68", "0", "29.68"), 0),
    ("61 + 51 əməliyyatının nəticəsi neçədir?", ("113", "110", "117", "112"), 3),
    ("158 - 78 əməliyyatının nəticəsi neçədir?", ("78", "85", "80", "81"), 2),
    ("95 × 26 hasilini tapın.", ("2475", "2470", "2471", "2468"), 1),
    ("6160 ədədini 112-ə böldükdə nəticə neçə olar?", ("55", "65", "45", "75"), 0),
    ("129 ədədinin 84% hissəsi neçədir?", ("109.36", "106.36", "113.36", "108.36"), 3),
    ("146 + 30 əməliyyatının nəticəsi neçədir?", ("174", "181", "176", "177"), 2),
    ("85 - 26 əməliyyatının nəticəsi neçədir?", ("64", "59", "60", "57"), 1),
    ("43 × 5 hasilini tapın.", ("215", "225", "205", "235"), 0),
    ("2040 ədədini 60-ə böldükdə nəticə neçə olar?", ("35", "32", "39", "34"), 3),
    ("77 ədədinin 63% hissəsi neçədir?", ("46.51", "53.51", "48.51", "49.51"), 2),
    ("94 + 9 əməliyyatının nəticəsi neçədir?", ("108", "103", "104", "101"), 1),
    ("149 - 111 əməliyyatının nəticəsi neçədir?", ("38", "48", "28", "58"), 0),
    ("128 × 67 hasilini tapın.", ("8577", "8574", "8581", "8576"), 3),
    ("1885 ədədini 145-ə böldükdə nəticə neçə olar?", ("11", "18", "13", "14"), 2),
    ("25 ədədinin 42% hissəsi neçədir?", ("15.5", "10.5", "11.5", "8.5"), 1),
    ("42 + 71 əməliyyatının nəticəsi neçədir?", ("113", "123", "103", "133"), 0),
    ("76 - 59 əməliyyatının nəticəsi neçədir?", ("18", "15", "22", "17"), 3),
    ("76 × 46 hasilini tapın.", ("3494", "3501", "3496", "3497"), 2),
    ("6975 ədədini 93-ə böldükdə nəticə neçə olar?", ("80", "75", "76", "73"), 1),
    ("110 ədədinin 21% hissəsi neçədir?", ("23.1", "33.1", "13.100000000000001", "43.1"), 0),
    ("127 + 50 əməliyyatının nəticəsi neçədir?", ("178", "175", "182", "177"), 3),
    ("223 - 144 əməliyyatının nəticəsi neçədir?", ("77", "84", "79", "80"), 2),
    ("24 × 25 hasilini tapın.", ("605", "600", "601", "598"), 1),
    ("2214 ədədini 41-ə böldükdə nəticə neçə olar?", ("54", "64", "44", "74"), 0),
    ("58 ədədinin 83% hissəsi neçədir?", ("49.14", "46.14", "53.14", "48.14"), 3),
    ("75 + 29 əməliyyatının nəticəsi neçədir?", ("102", "109", "104", "105"), 2),
    ("150 - 92 əməliyyatının nəticəsi neçədir?", ("63", "58", "59", "56"), 1),
    ("109 × 4 hasilini tapın.", ("436", "446", "426", "456"), 0),
    ("4158 ədədini 126-ə böldükdə nəticə neçə olar?", ("34", "31", "38", "33"), 3),
    ("143 ədədinin 62% hissəsi neçədir?", ("86.66", "93.66", "88.66", "89.66"), 2),
    ("23 + 8 əməliyyatının nəticəsi neçədir?", ("36", "31", "32", "29"), 1),
    ("77 - 40 əməliyyatının nəticəsi neçədir?", ("37", "47", "27", "57"), 0),
    ("57 × 66 hasilini tapın.", ("3763", "3760", "3767", "3762"), 3),
    ("888 ədədini 74-ə böldükdə nəticə neçə olar?", ("10", "17", "12", "13"), 2),
    ("91 ədədinin 41% hissəsi neçədir?", ("42.31", "37.31", "38.31", "35.31"), 1),
    ("108 + 70 əməliyyatının nəticəsi neçədir?", ("178", "188", "168", "198"), 0),
    ("141 - 125 əməliyyatının nəticəsi neçədir?", ("17", "14", "21", "16"), 3),
    ("142 × 45 hasilini tapın.", ("6388", "6395", "6390", "6391"), 2),
    ("1628 ədədini 22-ə böldükdə nəticə neçə olar?", ("79", "74", "75", "72"), 1),
    ("39 ədədinin 20% hissəsi neçədir?", ("7.8", "17.8", "0", "27.8"), 0),
    ("56 + 49 əməliyyatının nəticəsi neçədir?", ("106", "103", "110", "105"), 3),
    ("151 - 73 əməliyyatının nəticəsi neçədir?", ("76", "83", "78", "79"), 2),
    ("90 × 24 hasilini tapın.", ("2165", "2160", "2161", "2158"), 1),
    ("5671 ədədini 107-ə böldükdə nəticə neçə olar?", ("53", "63", "43", "73"), 0),
    ("124 ədədinin 82% hissəsi neçədir?", ("102.68", "99.68", "106.68", "101.68"), 3),
    ("141 + 28 əməliyyatının nəticəsi neçədir?", ("167", "174", "169", "170"), 2),
    ("78 - 21 əməliyyatının nəticəsi neçədir?", ("62", "57", "58", "55"), 1),
    ("38 × 3 hasilini tapın.", ("114", "124", "104", "134"), 0),
    ("1760 ədədini 55-ə böldükdə nəticə neçə olar?", ("33", "30", "37", "32"), 3),
    ("72 ədədinin 61% hissəsi neçədir?", ("41.92", "48.92", "43.92", "44.92"), 2),
    ("89 + 7 əməliyyatının nəticəsi neçədir?", ("101", "96", "97", "94"), 1),
    ("142 - 106 əməliyyatının nəticəsi neçədir?", ("36", "46", "26", "56"), 0),
    ("123 × 65 hasilini tapın.", ("7996", "7993", "8000", "7995"), 3),
    ("1540 ədədini 140-ə böldükdə nəticə neçə olar?", ("9", "16", "11", "12"), 2),
    ("20 ədədinin 40% hissəsi neçədir?", ("13", "8", "9", "6"), 1),
    ("37 + 69 əməliyyatının nəticəsi neçədir?", ("106", "116", "96", "126"), 0),
    ("69 - 54 əməliyyatının nəticəsi neçədir?", ("16", "13", "20", "15"), 3),
    ("71 × 44 hasilini tapın.", ("3122", "3129", "3124", "3125"), 2),
    ("6424 ədədini 88-ə böldükdə nəticə neçə olar?", ("78", "73", "74", "71"), 1),
    ("105 ədədinin 19% hissəsi neçədir?", ("19.95", "29.95", "9.95", "39.95"), 0),
    ("122 + 48 əməliyyatının nəticəsi neçədir?", ("171", "168", "175", "170"), 3),
    ("216 - 139 əməliyyatının nəticəsi neçədir?", ("75", "82", "77", "78"), 2),
    ("19 × 23 hasilini tapın.", ("442", "437", "438", "435"), 1),
    ("1872 ədədini 36-ə böldükdə nəticə neçə olar?", ("52", "62", "42", "72"), 0),
    ("53 ədədinin 81% hissəsi neçədir?", ("43.93", "40.93", "47.93", "42.93"), 3),
    ("70 + 27 əməliyyatının nəticəsi neçədir?", ("95", "102", "97", "98"), 2),
    ("143 - 87 əməliyyatının nəticəsi neçədir?", ("61", "56", "57", "54"), 1),
    ("104 × 85 hasilini tapın.", ("8840", "8850", "8830", "8860"), 0),
    ("3751 ədədini 121-ə böldükdə nəticə neçə olar?", ("32", "29", "36", "31"), 3),
    ("138 ədədinin 60% hissəsi neçədir?", ("80.8", "87.8", "82.8", "83.8"), 2),
    ("18 + 6 əməliyyatının nəticəsi neçədir?", ("29", "24", "25", "22"), 1),
    ("70 - 35 əməliyyatının nəticəsi neçədir?", ("35", "45", "25", "55"), 0),
    ("52 × 64 hasilini tapın.", ("3329", "3326", "3333", "3328"), 3),
    ("690 ədədini 69-ə böldükdə nəticə neçə olar?", ("8", "15", "10", "11"), 2),
    ("86 ədədinin 39% hissəsi neçədir?", ("38.54", "33.54", "34.54", "31.54"), 1),
    ("103 + 68 əməliyyatının nəticəsi neçədir?", ("171", "181", "161", "191"), 0),
    ("134 - 120 əməliyyatının nəticəsi neçədir?", ("15", "12", "19", "14"), 3),
    ("137 × 43 hasilini tapın.", ("5889", "5896", "5891", "5892"), 2),
    ("1224 ədədini 17-ə böldükdə nəticə neçə olar?", ("77", "72", "73", "70"), 1),
    ("34 ədədinin 18% hissəsi neçədir?", ("6.12", "16.12", "0", "26.12"), 0),
    ("51 + 47 əməliyyatının nəticəsi neçədir?", ("99", "96", "103", "98"), 3),
    ("144 - 68 əməliyyatının nəticəsi neçədir?", ("74", "81", "76", "77"), 2),
    ("85 × 22 hasilini tapın.", ("1875", "1870", "1871", "1868"), 1),
    ("5202 ədədini 102-ə böldükdə nəticə neçə olar?", ("51", "61", "41", "71"), 0),
    ("119 ədədinin 80% hissəsi neçədir?", ("96.2", "93.2", "100.2", "95.2"), 3),
    ("136 + 26 əməliyyatının nəticəsi neçədir?", ("160", "167", "162", "163"), 2),
    ("71 - 16 əməliyyatının nəticəsi neçədir?", ("60", "55", "56", "53"), 1),
    ("33 × 84 hasilini tapın.", ("2772", "2782", "2762", "2792"), 0),
    ("1500 ədədini 50-ə böldükdə nəticə neçə olar?", ("31", "28", "35", "30"), 3),
    ("67 ədədinin 59% hissəsi neçədir?", ("37.53", "44.53", "39.53", "40.53"), 2),
    ("84 + 5 əməliyyatının nəticəsi neçədir?", ("94", "89", "90", "87"), 1),
    ("135 - 101 əməliyyatının nəticəsi neçədir?", ("34", "44", "24", "54"), 0),
    ("118 × 63 hasilini tapın.", ("7435", "7432", "7439", "7434"), 3),
    ("1215 ədədini 135-ə böldükdə nəticə neçə olar?", ("7", "14", "9", "10"), 2),
    ("15 ədədinin 38% hissəsi neçədir?", ("10.7", "5.7", "6.7", "3.7"), 1),
    ("32 + 67 əməliyyatının nəticəsi neçədir?", ("99", "109", "89", "119"), 0),
    ("62 - 49 əməliyyatının nəticəsi neçədir?", ("14", "11", "18", "13"), 3),
    ("66 × 42 hasilini tapın.", ("2770", "2777", "2772", "2773"), 2),
    ("5893 ədədini 83-ə böldükdə nəticə neçə olar?", ("76", "71", "72", "69"), 1),
    ("100 ədədinin 17% hissəsi neçədir?", ("17", "27", "7", "37"), 0),
    ("117 + 46 əməliyyatının nəticəsi neçədir?", ("164", "161", "168", "163"), 3),
    ("209 - 134 əməliyyatının nəticəsi neçədir?", ("73", "80", "75", "76"), 2),
    ("14 × 21 hasilini tapın.", ("299", "294", "295", "292"), 1),
    ("1550 ədədini 31-ə böldükdə nəticə neçə olar?", ("50", "60", "40", "70"), 0),
    ("48 ədədinin 79% hissəsi neçədir?", ("38.92", "35.92", "42.92", "37.92"), 3),
    ("65 + 25 əməliyyatının nəticəsi neçədir?", ("88", "95", "90", "91"), 2),
    ("136 - 82 əməliyyatının nəticəsi neçədir?", ("59", "54", "55", "52"), 1),
    ("99 × 83 hasilini tapın.", ("8217", "8227", "8207", "8237"), 0),
    ("3364 ədədini 116-ə böldükdə nəticə neçə olar?", ("30", "27", "34", "29"), 3),
    ("133 ədədinin 58% hissəsi neçədir?", ("75.14", "82.14", "77.14", "78.14"), 2),
    ("13 + 4 əməliyyatının nəticəsi neçədir?", ("22", "17", "18", "15"), 1),
    ("63 - 30 əməliyyatının nəticəsi neçədir?", ("33", "43", "23", "53"), 0),
    ("47 × 62 hasilini tapın.", ("2915", "2912", "2919", "2914"), 3),
    ("512 ədədini 64-ə böldükdə nəticə neçə olar?", ("6", "13", "8", "9"), 2),
    ("81 ədədinin 37% hissəsi neçədir?", ("34.97", "29.97", "30.97", "27.97"), 1),
    ("98 + 66 əməliyyatının nəticəsi neçədir?", ("164", "174", "154", "184"), 0),
    ("127 - 115 əməliyyatının nəticəsi neçədir?", ("13", "10", "17", "12"), 3),
    ("132 × 41 hasilini tapın.", ("5410", "5417", "5412", "5413"), 2),
    ("840 ədədini 12-ə böldükdə nəticə neçə olar?", ("75", "70", "71", "68"), 1),
    ("29 ədədinin 16% hissəsi neçədir?", ("4.64", "14.64", "0", "24.64"), 0),
    ("46 + 45 əməliyyatının nəticəsi neçədir?", ("92", "89", "96", "91"), 3),
    ("137 - 63 əməliyyatının nəticəsi neçədir?", ("72", "79", "74", "75"), 2),
    ("80 × 20 hasilini tapın.", ("1605", "1600", "1601", "1598"), 1),
    ("4753 ədədini 97-ə böldükdə nəticə neçə olar?", ("49", "59", "39", "69"), 0),
    ("114 ədədinin 78% hissəsi neçədir?", ("89.92", "86.92", "93.92", "88.92"), 3),
    ("131 + 24 əməliyyatının nəticəsi neçədir?", ("153", "160", "155", "156"), 2),
    ("64 - 11 əməliyyatının nəticəsi neçədir?", ("58", "53", "54", "51"), 1),
    ("28 × 82 hasilini tapın.", ("2296", "2306", "2286", "2316"), 0),
    ("1260 ədədini 45-ə böldükdə nəticə neçə olar?", ("29", "26", "33", "28"), 3),
    ("62 ədədinin 57% hissəsi neçədir?", ("33.34", "40.34", "35.34", "36.34"), 2),
    ("79 + 3 əməliyyatının nəticəsi neçədir?", ("87", "82", "83", "80"), 1),
    ("128 - 96 əməliyyatının nəticəsi neçədir?", ("32", "42", "22", "52"), 0),
    ("113 × 61 hasilini tapın.", ("6894", "6891", "6898", "6893"), 3),
    ("910 ədədini 130-ə böldükdə nəticə neçə olar?", ("5", "12", "7", "8"), 2),
    ("147 ədədinin 36% hissəsi neçədir?", ("57.92", "52.92", "53.92", "50.92"), 1),
    ("27 + 65 əməliyyatının nəticəsi neçədir?", ("92", "102", "82", "112"), 0),
    ("55 - 44 əməliyyatının nəticəsi neçədir?", ("12", "9", "16", "11"), 3),
    ("61 × 40 hasilini tapın.", ("2438", "2445", "2440", "2441"), 2),
    ("5382 ədədini 78-ə böldükdə nəticə neçə olar?", ("74", "69", "70", "67"), 1),
    ("95 ədədinin 15% hissəsi neçədir?", ("14.25", "24.25", "4.25", "34.25"), 0),
    ("112 + 44 əməliyyatının nəticəsi neçədir?", ("157", "154", "161", "156"), 3),
    ("202 - 129 əməliyyatının nəticəsi neçədir?", ("71", "78", "73", "74"), 2),
    ("146 × 19 hasilini tapın.", ("2779", "2774", "2775", "2772"), 1),
    ("1248 ədədini 26-ə böldükdə nəticə neçə olar?", ("48", "58", "38", "68"), 0),
    ("43 ədədinin 77% hissəsi neçədir?", ("34.11", "31.11", "38.11", "33.11"), 3),
    ("60 + 23 əməliyyatının nəticəsi neçədir?", ("81", "88", "83", "84"), 2),
    ("129 - 77 əməliyyatının nəticəsi neçədir?", ("57", "52", "53", "50"), 1),
    ("94 × 81 hasilini tapın.", ("7614", "7624", "7604", "7634"), 0),
    ("2997 ədədini 111-ə böldükdə nəticə neçə olar?", ("28", "25", "32", "27"), 3),
    ("128 ədədinin 56% hissəsi neçədir?", ("69.68", "76.68", "71.68", "72.68"), 2),
    ("145 + 85 əməliyyatının nəticəsi neçədir?", ("235", "230", "231", "228"), 1),
    ("56 - 25 əməliyyatının nəticəsi neçədir?", ("31", "41", "21", "51"), 0),
    ("42 × 60 hasilini tapın.", ("2521", "2518", "2525", "2520"), 3),
    ("354 ədədini 59-ə böldükdə nəticə neçə olar?", ("4", "11", "6", "7"), 2),
    ("76 ədədinin 35% hissəsi neçədir?", ("31.6", "26.6", "27.6", "24.6"), 1),
    ("93 + 64 əməliyyatının nəticəsi neçədir?", ("157", "167", "147", "177"), 0),
    ("120 - 110 əməliyyatının nəticəsi neçədir?", ("11", "8", "15", "10"), 3),
    ("127 × 39 hasilini tapın.", ("4951", "4958", "4953", "4954"), 2),
    ("9792 ədədini 144-ə böldükdə nəticə neçə olar?", ("73", "68", "69", "66"), 1),
    ("24 ədədinin 14% hissəsi neçədir?", ("3.36", "13.36", "0", "23.36"), 0),
    ("41 + 43 əməliyyatının nəticəsi neçədir?", ("85", "82", "89", "84"), 3),
    ("130 - 58 əməliyyatının nəticəsi neçədir?", ("70", "77", "72", "73"), 2),
    ("75 × 18 hasilini tapın.", ("1355", "1350", "1351", "1348"), 1),
    ("4324 ədədini 92-ə böldükdə nəticə neçə olar?", ("47", "57", "37", "67"), 0),
    ("109 ədədinin 76% hissəsi neçədir?", ("83.84", "80.84", "87.84", "82.84"), 3),
    ("126 + 22 əməliyyatının nəticəsi neçədir?", ("146", "153", "148", "149"), 2),
    ("194 - 143 əməliyyatının nəticəsi neçədir?", ("56", "51", "52", "49"), 1),
    ("23 × 80 hasilini tapın.", ("1840", "1850", "1830", "1860"), 0),
    ("1040 ədədini 40-ə böldükdə nəticə neçə olar?", ("27", "24", "31", "26"), 3),
    ("57 ədədinin 55% hissəsi neçədir?", ("29.35", "36.35", "31.35", "32.35"), 2),
    ("74 + 84 əməliyyatının nəticəsi neçədir?", ("163", "158", "159", "156"), 1),
    ("121 - 91 əməliyyatının nəticəsi neçədir?", ("30", "40", "20", "50"), 0),
    ("108 × 59 hasilini tapın.", ("6373", "6370", "6377", "6372"), 3),
    ("625 ədədini 125-ə böldükdə nəticə neçə olar?", ("3", "10", "5", "6"), 2),
    ("142 ədədinin 34% hissəsi neçədir?", ("53.28", "48.28", "49.28", "46.28"), 1),
    ("22 + 63 əməliyyatının nəticəsi neçədir?", ("85", "95", "75", "105"), 0),
    ("48 - 39 əməliyyatının nəticəsi neçədir?", ("10", "7", "14", "9"), 3),
    ("56 × 38 hasilini tapın.", ("2126", "2133", "2128", "2129"), 2),
    ("4891 ədədini 73-ə böldükdə nəticə neçə olar?", ("72", "67", "68", "65"), 1),
    ("90 ədədinin 13% hissəsi neçədir?", ("11.7", "21.7", "1.6999999999999993", "31.7"), 0),
    ("107 + 42 əməliyyatının nəticəsi neçədir?", ("150", "147", "154", "149"), 3),
    ("195 - 124 əməliyyatının nəticəsi neçədir?", ("69", "76", "71", "72"), 2),
    ("141 × 17 hasilini tapın.", ("2402", "2397", "2398", "2395"), 1),
    ("966 ədədini 21-ə böldükdə nəticə neçə olar?", ("46", "56", "36", "66"), 0),
    ("38 ədədinin 75% hissəsi neçədir?", ("29.5", "26.5", "33.5", "28.5"), 3),
    ("55 + 21 əməliyyatının nəticəsi neçədir?", ("74", "81", "76", "77"), 2),
    ("122 - 72 əməliyyatının nəticəsi neçədir?", ("55", "50", "51", "48"), 1),
    ("89 × 79 hasilini tapın.", ("7031", "7041", "7021", "7051"), 0),
    ("2650 ədədini 106-ə böldükdə nəticə neçə olar?", ("26", "23", "30", "25"), 3),
    ("123 ədədinin 54% hissəsi neçədir?", ("64.42", "71.42", "66.42", "67.42"), 2),
    ("140 + 83 əməliyyatının nəticəsi neçədir?", ("228", "223", "224", "221"), 1),
    ("49 - 20 əməliyyatının nəticəsi neçədir?", ("29", "39", "19", "49"), 0),
    ("37 × 58 hasilini tapın.", ("2147", "2144", "2151", "2146"), 3),
    ("216 ədədini 54-ə böldükdə nəticə neçə olar?", ("2", "9", "4", "5"), 2),
    ("71 ədədinin 33% hissəsi neçədir?", ("28.43", "23.43", "24.43", "21.43"), 1),
    ("88 + 62 əməliyyatının nəticəsi neçədir?", ("150", "160", "140", "170"), 0),
    ("113 - 105 əməliyyatının nəticəsi neçədir?", ("9", "6", "13", "8"), 3),
    ("122 × 37 hasilini tapın.", ("4512", "4519", "4514", "4515"), 2),
    ("9174 ədədini 139-ə böldükdə nəticə neçə olar?", ("71", "66", "67", "64"), 1),
    ("19 ədədinin 12% hissəsi neçədir?", ("2.28", "12.28", "0", "22.28"), 0),
    ("36 + 41 əməliyyatının nəticəsi neçədir?", ("78", "75", "82", "77"), 3),
    ("123 - 53 əməliyyatının nəticəsi neçədir?", ("68", "75", "70", "71"), 2),
    ("70 × 16 hasilini tapın.", ("1125", "1120", "1121", "1118"), 1),
    ("3915 ədədini 87-ə böldükdə nəticə neçə olar?", ("45", "55", "35", "65"), 0),
    ("104 ədədinin 74% hissəsi neçədir?", ("77.96", "74.96", "81.96", "76.96"), 3),
    ("121 + 20 əməliyyatının nəticəsi neçədir?", ("139", "146", "141", "142"), 2),
    ("187 - 138 əməliyyatının nəticəsi neçədir?", ("54", "49", "50", "47"), 1),
    ("18 × 78 hasilini tapın.", ("1404", "1414", "1394", "1424"), 0),
    ("840 ədədini 35-ə böldükdə nəticə neçə olar?", ("25", "22", "29", "24"), 3),
    ("52 ədədinin 53% hissəsi neçədir?", ("25.56", "32.56", "27.56", "28.56"), 2),
    ("69 + 82 əməliyyatının nəticəsi neçədir?", ("156", "151", "152", "149"), 1),
    ("114 - 86 əməliyyatının nəticəsi neçədir?", ("28", "38", "18", "48"), 0),
    ("103 × 57 hasilini tapın.", ("5872", "5869", "5876", "5871"), 3),
    ("360 ədədini 120-ə böldükdə nəticə neçə olar?", ("1", "8", "3", "4"), 2),
    ("137 ədədinin 32% hissəsi neçədir?", ("48.84", "43.84", "44.84", "41.84"), 1),
    ("17 + 61 əməliyyatının nəticəsi neçədir?", ("78", "88", "68", "98"), 0),
    ("41 - 34 əməliyyatının nəticəsi neçədir?", ("8", "5", "12", "7"), 3),
    ("51 × 36 hasilini tapın.", ("1834", "1841", "1836", "1837"), 2),
    ("4420 ədədini 68-ə böldükdə nəticə neçə olar?", ("70", "65", "66", "63"), 1),
    ("85 ədədinin 11% hissəsi neçədir?", ("9.35", "19.35", "0", "29.35"), 0),
    ("102 + 40 əməliyyatının nəticəsi neçədir?", ("143", "140", "147", "142"), 3),
    ("188 - 119 əməliyyatının nəticəsi neçədir?", ("67", "74", "69", "70"), 2),
    ("136 × 15 hasilini tapın.", ("2045", "2040", "2041", "2038"), 1),
    ("704 ədədini 16-ə böldükdə nəticə neçə olar?", ("44", "54", "34", "64"), 0),
    ("33 ədədinin 73% hissəsi neçədir?", ("25.09", "22.09", "29.09", "24.09"), 3),
    ("50 + 19 əməliyyatının nəticəsi neçədir?", ("67", "74", "69", "70"), 2),
    ("115 - 67 əməliyyatının nəticəsi neçədir?", ("53", "48", "49", "46"), 1),
    ("84 × 77 hasilini tapın.", ("6468", "6478", "6458", "6488"), 0),
    ("2323 ədədini 101-ə böldükdə nəticə neçə olar?", ("24", "21", "28", "23"), 3),
    ("118 ədədinin 52% hissəsi neçədir?", ("59.36", "66.36", "61.36", "62.36"), 2),
    ("135 + 81 əməliyyatının nəticəsi neçədir?", ("221", "216", "217", "214"), 1),
    ("42 - 15 əməliyyatının nəticəsi neçədir?", ("27", "37", "17", "47"), 0),
    ("32 × 56 hasilini tapın.", ("1793", "1790", "1797", "1792"), 3),
    ("4165 ədədini 49-ə böldükdə nəticə neçə olar?", ("83", "90", "85", "86"), 2),
    ("66 ədədinin 31% hissəsi neçədir?", ("25.46", "20.46", "21.46", "18.46"), 1),
    ("83 + 60 əməliyyatının nəticəsi neçədir?", ("143", "153", "133", "163"), 0),
    ("106 - 100 əməliyyatının nəticəsi neçədir?", ("7", "4", "11", "6"), 3),
    ("117 × 35 hasilini tapın.", ("4093", "4100", "4095", "4096"), 2),
    ("8576 ədədini 134-ə böldükdə nəticə neçə olar?", ("69", "64", "65", "62"), 1),
    ("14 ədədinin 10% hissəsi neçədir?", ("1.4", "11.4", "0", "21.4"), 0),
    ("31 + 39 əməliyyatının nəticəsi neçədir?", ("71", "68", "75", "70"), 3),
    ("116 - 48 əməliyyatının nəticəsi neçədir?", ("66", "73", "68", "69"), 2),
    ("65 × 14 hasilini tapın.", ("915", "910", "911", "908"), 1),
    ("3526 ədədini 82-ə böldükdə nəticə neçə olar?", ("43", "53", "33", "63"), 0),
    ("99 ədədinin 72% hissəsi neçədir?", ("72.28", "69.28", "76.28", "71.28"), 3),
    ("116 + 18 əməliyyatının nəticəsi neçədir?", ("132", "139", "134", "135"), 2),
    ("180 - 133 əməliyyatının nəticəsi neçədir?", ("52", "47", "48", "45"), 1),
    ("13 × 76 hasilini tapın.", ("988", "998", "978", "1008"), 0),
    ("660 ədədini 30-ə böldükdə nəticə neçə olar?", ("23", "20", "27", "22"), 3),
    ("47 ədədinin 51% hissəsi neçədir?", ("21.97", "28.97", "23.97", "24.97"), 2),
    ("64 + 80 əməliyyatının nəticəsi neçədir?", ("149", "144", "145", "142"), 1),
    ("107 - 81 əməliyyatının nəticəsi neçədir?", ("26", "36", "16", "46"), 0),
    ("98 × 55 hasilini tapın.", ("5391", "5388", "5395", "5390"), 3),
    ("9660 ədədini 115-ə böldükdə nəticə neçə olar?", ("82", "89", "84", "85"), 2),
    ("132 ədədinin 30% hissəsi neçədir?", ("44.6", "39.6", "40.6", "37.6"), 1),
    ("12 + 59 əməliyyatının nəticəsi neçədir?", ("71", "81", "61", "91"), 0),
    ("34 - 29 əməliyyatının nəticəsi neçədir?", ("6", "3", "10", "5"), 3),
    ("46 × 34 hasilini tapın.", ("1562", "1569", "1564", "1565"), 2),
    ("3969 ədədini 63-ə böldükdə nəticə neçə olar?", ("68", "63", "64", "61"), 1),
    ("80 ədədinin 9% hissəsi neçədir?", ("7.2", "17.2", "0", "27.2"), 0),
    ("97 + 38 əməliyyatının nəticəsi neçədir?", ("136", "133", "140", "135"), 3),
    ("181 - 114 əməliyyatının nəticəsi neçədir?", ("65", "72", "67", "68"), 2),
    ("131 × 13 hasilini tapın.", ("1708", "1703", "1704", "1701"), 1),
    ("462 ədədini 11-ə böldükdə nəticə neçə olar?", ("42", "52", "32", "62"), 0),
    ("28 ədədinin 71% hissəsi neçədir?", ("20.88", "17.88", "24.88", "19.88"), 3),
    ("45 + 17 əməliyyatının nəticəsi neçədir?", ("60", "67", "62", "63"), 2),
    ("108 - 62 əməliyyatının nəticəsi neçədir?", ("51", "46", "47", "44"), 1),
    ("79 × 75 hasilini tapın.", ("5925", "5935", "5915", "5945"), 0),
    ("2016 ədədini 96-ə böldükdə nəticə neçə olar?", ("22", "19", "26", "21"), 3),
    ("113 ədədinin 50% hissəsi neçədir?", ("54.5", "61.5", "56.5", "57.5"), 2),
    ("130 + 79 əməliyyatının nəticəsi neçədir?", ("214", "209", "210", "207"), 1),
    ("172 - 147 əməliyyatının nəticəsi neçədir?", ("25", "35", "15", "45"), 0),
    ("27 × 54 hasilini tapın.", ("1459", "1456", "1463", "1458"), 3),
    ("3652 ədədini 44-ə böldükdə nəticə neçə olar?", ("81", "88", "83", "84"), 2),
    ("61 ədədinin 29% hissəsi neçədir?", ("22.69", "17.69", "18.69", "15.690000000000001"), 1),
    ("78 + 58 əməliyyatının nəticəsi neçədir?", ("136", "146", "126", "156"), 0),
    ("99 - 95 əməliyyatının nəticəsi neçədir?", ("5", "2", "9", "4"), 3),
    ("112 × 33 hasilini tapın.", ("3694", "3701", "3696", "3697"), 2),
    ("7998 ədədini 129-ə böldükdə nəticə neçə olar?", ("67", "62", "63", "60"), 1),
    ("146 ədədinin 8% hissəsi neçədir?", ("11.68", "21.68", "1.6799999999999997", "31.68"), 0),
    ("26 + 37 əməliyyatının nəticəsi neçədir?", ("64", "61", "68", "63"), 3),
    ("109 - 43 əməliyyatının nəticəsi neçədir?", ("64", "71", "66", "67"), 2),
    ("60 × 12 hasilini tapın.", ("725", "720", "721", "718"), 1),
    ("3157 ədədini 77-ə böldükdə nəticə neçə olar?", ("41", "51", "31", "61"), 0),
    ("94 ədədinin 70% hissəsi neçədir?", ("66.8", "63.8", "70.8", "65.8"), 3),
    ("111 + 16 əməliyyatının nəticəsi neçədir?", ("125", "132", "127", "128"), 2),
    ("173 - 128 əməliyyatının nəticəsi neçədir?", ("50", "45", "46", "43"), 1),
    ("145 × 74 hasilini tapın.", ("10730", "10740", "10720", "10750"), 0),
    ("500 ədədini 25-ə böldükdə nəticə neçə olar?", ("21", "18", "25", "20"), 3),
    ("42 ədədinin 49% hissəsi neçədir?", ("18.58", "25.58", "20.58", "21.58"), 2),
    ("59 + 78 əməliyyatının nəticəsi neçədir?", ("142", "137", "138", "135"), 1),
    ("100 - 76 əməliyyatının nəticəsi neçədir?", ("24", "34", "14", "44"), 0),
    ("93 × 53 hasilini tapın.", ("4930", "4927", "4934", "4929"), 3),
    ("9020 ədədini 110-ə böldükdə nəticə neçə olar?", ("80", "87", "82", "83"), 2),
    ("127 ədədinin 28% hissəsi neçədir?", ("40.56", "35.56", "36.56", "33.56"), 1),
    ("144 + 57 əməliyyatının nəticəsi neçədir?", ("201", "211", "191", "221"), 0),
    ("27 - 24 əməliyyatının nəticəsi neçədir?", ("4", "1", "8", "3"), 3),
    ("41 × 32 hasilini tapın.", ("1310", "1317", "1312", "1313"), 2),
    ("3538 ədədini 58-ə böldükdə nəticə neçə olar?", ("66", "61", "62", "59"), 1),
    ("75 ədədinin 7% hissəsi neçədir?", ("5.25", "15.25", "0", "25.25"), 0),
    ("92 + 36 əməliyyatının nəticəsi neçədir?", ("129", "126", "133", "128"), 3),
    ("174 - 109 əməliyyatının nəticəsi neçədir?", ("63", "70", "65", "66"), 2),
    ("126 × 11 hasilini tapın.", ("1391", "1386", "1387", "1384"), 1),
    ("5720 ədədini 143-ə böldükdə nəticə neçə olar?", ("40", "50", "30", "60"), 0),
    ("23 ədədinin 69% hissəsi neçədir?", ("16.869999999999997", "13.87", "20.869999999999997", "15.87"), 3),
    ("40 + 15 əməliyyatının nəticəsi neçədir?", ("53", "60", "55", "56"), 2),
    ("101 - 57 əməliyyatının nəticəsi neçədir?", ("49", "44", "45", "42"), 1),
    ("74 × 73 hasilini tapın.", ("5402", "5412", "5392", "5422"), 0),
    ("1729 ədədini 91-ə böldükdə nəticə neçə olar?", ("20", "17", "24", "19"), 3),
    ("108 ədədinin 48% hissəsi neçədir?", ("49.84", "56.84", "51.84", "52.84"), 2),
    ("125 + 77 əməliyyatının nəticəsi neçədir?", ("207", "202", "203", "200"), 1),
    ("165 - 142 əməliyyatının nəticəsi neçədir?", ("23", "33", "13", "43"), 0),
    ("22 × 52 hasilini tapın.", ("1145", "1142", "1149", "1144"), 3),
    ("3159 ədədini 39-ə böldükdə nəticə neçə olar?", ("79", "86", "81", "82"), 2),
    ("56 ədədinin 27% hissəsi neçədir?", ("20.119999999999997", "15.12", "16.119999999999997", "13.12"), 1),
    ("73 + 56 əməliyyatının nəticəsi neçədir?", ("129", "139", "119", "149"), 0),
    ("175 - 90 əməliyyatının nəticəsi neçədir?", ("86", "83", "90", "85"), 3),
    ("107 × 31 hasilini tapın.", ("3315", "3322", "3317", "3318"), 2),
    ("7440 ədədini 124-ə böldükdə nəticə neçə olar?", ("65", "60", "61", "58"), 1),
    ("141 ədədinin 6% hissəsi neçədir?", ("8.46", "18.46", "0", "28.46"), 0),
    ("21 + 35 əməliyyatının nəticəsi neçədir?", ("57", "54", "61", "56"), 3),
    ("102 - 38 əməliyyatının nəticəsi neçədir?", ("62", "69", "64", "65"), 2),
    ("55 × 10 hasilini tapın.", ("555", "550", "551", "548"), 1),
    ("2808 ədədini 72-ə böldükdə nəticə neçə olar?", ("39", "49", "29", "59"), 0),
    ("89 ədədinin 68% hissəsi neçədir?", ("61.52", "58.52", "65.52000000000001", "60.52"), 3),
    ("106 + 14 əməliyyatının nəticəsi neçədir?", ("118", "125", "120", "121"), 2),
    ("166 - 123 əməliyyatının nəticəsi neçədir?", ("48", "43", "44", "41"), 1),
    ("140 × 72 hasilini tapın.", ("10080", "10090", "10070", "10100"), 0),
    ("360 ədədini 20-ə böldükdə nəticə neçə olar?", ("19", "16", "23", "18"), 3),
    ("37 ədədinin 47% hissəsi neçədir?", ("15.39", "22.39", "17.39", "18.39"), 2),
    ("54 + 76 əməliyyatının nəticəsi neçədir?", ("135", "130", "131", "128"), 1),
    ("93 - 71 əməliyyatının nəticəsi neçədir?", ("22", "32", "12", "42"), 0),
    ("88 × 51 hasilini tapın.", ("4489", "4486", "4493", "4488"), 3),
    ("8400 ədədini 105-ə böldükdə nəticə neçə olar?", ("78", "85", "80", "81"), 2),
    ("122 ədədinin 26% hissəsi neçədir?", ("36.72", "31.72", "32.72", "29.72"), 1),
    ("139 + 55 əməliyyatının nəticəsi neçədir?", ("194", "204", "184", "214"), 0),
    ("103 - 19 əməliyyatının nəticəsi neçədir?", ("85", "82", "89", "84"), 3),
    ("36 × 30 hasilini tapın.", ("1078", "1085", "1080", "1081"), 2),
    ("3127 ədədini 53-ə böldükdə nəticə neçə olar?", ("64", "59", "60", "57"), 1),
    ("70 ədədinin 5% hissəsi neçədir?", ("3.5", "13.5", "0", "23.5"), 0),
    ("87 + 34 əməliyyatının nəticəsi neçədir?", ("122", "119", "126", "121"), 3),
    ("167 - 104 əməliyyatının nəticəsi neçədir?", ("61", "68", "63", "64"), 2),
    ("121 × 9 hasilini tapın.", ("1094", "1089", "1090", "1087"), 1),
    ("5244 ədədini 138-ə böldükdə nəticə neçə olar?", ("38", "48", "28", "58"), 0),
    ("18 ədədinin 67% hissəsi neçədir?", ("13.06", "10.06", "17.060000000000002", "12.06"), 3),
    ("35 + 13 əməliyyatının nəticəsi neçədir?", ("46", "53", "48", "49"), 2),
    ("94 - 52 əməliyyatının nəticəsi neçədir?", ("47", "42", "43", "40"), 1),
    ("69 × 71 hasilini tapın.", ("4899", "4909", "4889", "4919"), 0),
    ("1462 ədədini 86-ə böldükdə nəticə neçə olar?", ("18", "15", "22", "17"), 3),
    ("103 ədədinin 46% hissəsi neçədir?", ("45.38", "52.38", "47.38", "48.38"), 2),
    ("120 + 75 əməliyyatının nəticəsi neçədir?", ("200", "195", "196", "193"), 1),
    ("158 - 137 əməliyyatının nəticəsi neçədir?", ("21", "31", "11", "41"), 0),
    ("17 × 50 hasilini tapın.", ("851", "848", "855", "850"), 3),
    ("2686 ədədini 34-ə böldükdə nəticə neçə olar?", ("77", "84", "79", "80"), 2),
    ("51 ədədinin 25% hissəsi neçədir?", ("17.75", "12.75", "13.75", "10.75"), 1),
    ("68 + 54 əməliyyatının nəticəsi neçədir?", ("122", "132", "112", "142"), 0),
    ("168 - 85 əməliyyatının nəticəsi neçədir?", ("84", "81", "88", "83"), 3),
    ("102 × 29 hasilini tapın.", ("2956", "2963", "2958", "2959"), 2),
    ("6902 ədədini 119-ə böldükdə nəticə neçə olar?", ("63", "58", "59", "56"), 1),
    ("136 ədədinin 4% hissəsi neçədir?", ("5.44", "15.440000000000001", "0", "25.44"), 0),
    ("16 + 33 əməliyyatının nəticəsi neçədir?", ("50", "47", "54", "49"), 3),
    ("95 - 33 əməliyyatının nəticəsi neçədir?", ("60", "67", "62", "63"), 2),
    ("50 × 8 hasilini tapın.", ("405", "400", "401", "398"), 1),
    ("2479 ədədini 67-ə böldükdə nəticə neçə olar?", ("37", "47", "27", "57"), 0),
    ("84 ədədinin 66% hissəsi neçədir?", ("56.44", "53.44", "60.44", "55.44"), 3),
    ("101 + 12 əməliyyatının nəticəsi neçədir?", ("111", "118", "113", "114"), 2),
    ("159 - 118 əməliyyatının nəticəsi neçədir?", ("46", "41", "42", "39"), 1),
    ("135 × 70 hasilini tapın.", ("9450", "9460", "9440", "9470"), 0),
    ("240 ədədini 15-ə böldükdə nəticə neçə olar?", ("17", "14", "21", "16"), 3),
    ("32 ədədinin 45% hissəsi neçədir?", ("12.4", "19.4", "14.4", "15.4"), 2),
    ("49 + 74 əməliyyatının nəticəsi neçədir?", ("128", "123", "124", "121"), 1),
    ("86 - 66 əməliyyatının nəticəsi neçədir?", ("20", "30", "10", "40"), 0),
    ("83 × 49 hasilini tapın.", ("4068", "4065", "4072", "4067"), 3),
    ("7800 ədədini 100-ə böldükdə nəticə neçə olar?", ("76", "83", "78", "79"), 2),
    ("117 ədədinin 24% hissəsi neçədir?", ("33.08", "28.08", "29.08", "26.08"), 1),
    ("134 + 53 əməliyyatının nəticəsi neçədir?", ("187", "197", "177", "207"), 0),
    ("96 - 14 əməliyyatının nəticəsi neçədir?", ("83", "80", "87", "82"), 3),
    ("31 × 28 hasilini tapın.", ("866", "873", "868", "869"), 2),
    ("2736 ədədini 48-ə böldükdə nəticə neçə olar?", ("62", "57", "58", "55"), 1),
    ("65 ədədinin 3% hissəsi neçədir?", ("1.95", "11.95", "0", "21.95"), 0),
    ("82 + 32 əməliyyatının nəticəsi neçədir?", ("115", "112", "119", "114"), 3),
    ("160 - 99 əməliyyatının nəticəsi neçədir?", ("59", "66", "61", "62"), 2),
    ("116 × 7 hasilini tapın.", ("817", "812", "813", "810"), 1),
    ("4788 ədədini 133-ə böldükdə nəticə neçə olar?", ("36", "46", "26", "56"), 0),
    ("13 ədədinin 65% hissəsi neçədir?", ("9.45", "6.449999999999999", "13.45", "8.45"), 3),
    ("30 + 11 əməliyyatının nəticəsi neçədir?", ("39", "46", "41", "42"), 2),
    ("87 - 47 əməliyyatının nəticəsi neçədir?", ("45", "40", "41", "38"), 1),
    ("64 × 69 hasilini tapın.", ("4416", "4426", "4406", "4436"), 0),
    ("1215 ədədini 81-ə böldükdə nəticə neçə olar?", ("16", "13", "20", "15"), 3),
    ("98 ədədinin 44% hissəsi neçədir?", ("41.12", "48.12", "43.12", "44.12"), 2),
    ("115 + 73 əməliyyatının nəticəsi neçədir?", ("193", "188", "189", "186"), 1),
    ("151 - 132 əməliyyatının nəticəsi neçədir?", ("19", "29", "9", "39"), 0),
    ("12 × 48 hasilini tapın.", ("577", "574", "581", "576"), 3),
    ("2233 ədədini 29-ə böldükdə nəticə neçə olar?", ("75", "82", "77", "78"), 2),
    ("46 ədədinin 23% hissəsi neçədir?", ("15.58", "10.58", "11.58", "8.58"), 1),
    ("63 + 52 əməliyyatının nəticəsi neçədir?", ("115", "125", "105", "135"), 0),
    ("161 - 80 əməliyyatının nəticəsi neçədir?", ("82", "79", "86", "81"), 3),
    ("97 × 27 hasilini tapın.", ("2617", "2624", "2619", "2620"), 2),
    ("6384 ədədini 114-ə böldükdə nəticə neçə olar?", ("61", "56", "57", "54"), 1),
    ("131 ədədinin 85% hissəsi neçədir?", ("111.35", "121.35", "101.35", "131.35"), 0),
    ("11 + 31 əməliyyatının nəticəsi neçədir?", ("43", "40", "47", "42"), 3),
    ("88 - 28 əməliyyatının nəticəsi neçədir?", ("58", "65", "60", "61"), 2),
    ("45 × 6 hasilini tapın.", ("275", "270", "271", "268"), 1),
    ("2170 ədədini 62-ə böldükdə nəticə neçə olar?", ("35", "45", "25", "55"), 0),
    ("79 ədədinin 64% hissəsi neçədir?", ("51.56", "48.56", "55.56", "50.56"), 3),
    ("96 + 10 əməliyyatının nəticəsi neçədir?", ("104", "111", "106", "107"), 2),
    ("152 - 113 əməliyyatının nəticəsi neçədir?", ("44", "39", "40", "37"), 1),
    ("130 × 68 hasilini tapın.", ("8840", "8850", "8830", "8860"), 0),
    ("2058 ədədini 147-ə böldükdə nəticə neçə olar?", ("15", "12", "19", "14"), 3),
    ("27 ədədinin 43% hissəsi neçədir?", ("9.61", "16.61", "11.61", "12.61"), 2),
    ("44 + 72 əməliyyatının nəticəsi neçədir?", ("121", "116", "117", "114"), 1),
    ("79 - 61 əməliyyatının nəticəsi neçədir?", ("18", "28", "8", "38"), 0),
    ("78 × 47 hasilini tapın.", ("3667", "3664", "3671", "3666"), 3),
    ("7220 ədədini 95-ə böldükdə nəticə neçə olar?", ("74", "81", "76", "77"), 2),
    ("112 ədədinin 22% hissəsi neçədir?", ("29.64", "24.64", "25.64", "22.64"), 1),
    ("129 + 51 əməliyyatının nəticəsi neçədir?", ("180", "190", "170", "200"), 0),
    ("226 - 146 əməliyyatının nəticəsi neçədir?", ("81", "78", "85", "80"), 3),
    ("26 × 26 hasilini tapın.", ("674", "681", "676", "677"), 2),
    ("2365 ədədini 43-ə böldükdə nəticə neçə olar?", ("60", "55", "56", "53"), 1),
    ("60 ədədinin 84% hissəsi neçədir?", ("50.4", "60.4", "40.4", "70.4"), 0),
    ("77 + 30 əməliyyatının nəticəsi neçədir?", ("108", "105", "112", "107"), 3),
    ("153 - 94 əməliyyatının nəticəsi neçədir?", ("57", "64", "59", "60"), 2),
    ("111 × 5 hasilini tapın.", ("560", "555", "556", "553"), 1),
    ("4352 ədədini 128-ə böldükdə nəticə neçə olar?", ("34", "44", "24", "54"), 0),
    ("145 ədədinin 63% hissəsi neçədir?", ("92.35", "89.35", "96.35", "91.35"), 3),
    ("25 + 9 əməliyyatının nəticəsi neçədir?", ("32", "39", "34", "35"), 2),
    ("80 - 42 əməliyyatının nəticəsi neçədir?", ("43", "38", "39", "36"), 1),
    ("59 × 67 hasilini tapın.", ("3953", "3963", "3943", "3973"), 0),
    ("988 ədədini 76-ə böldükdə nəticə neçə olar?", ("14", "11", "18", "13"), 3),
    ("93 ədədinin 42% hissəsi neçədir?", ("37.06", "44.06", "39.06", "40.06"), 2),
    ("110 + 71 əməliyyatının nəticəsi neçədir?", ("186", "181", "182", "179"), 1),
    ("144 - 127 əməliyyatının nəticəsi neçədir?", ("17", "27", "7", "37"), 0),
    ("144 × 46 hasilini tapın.", ("6625", "6622", "6629", "6624"), 3),
    ("1800 ədədini 24-ə böldükdə nəticə neçə olar?", ("73", "80", "75", "76"), 2),
    ("41 ədədinin 21% hissəsi neçədir?", ("13.61", "8.61", "9.61", "6.609999999999999"), 1),
    ("58 + 50 əməliyyatının nəticəsi neçədir?", ("108", "118", "98", "128"), 0),
    ("154 - 75 əməliyyatının nəticəsi neçədir?", ("80", "77", "84", "79"), 3),
    ("92 × 25 hasilini tapın.", ("2298", "2305", "2300", "2301"), 2),
    ("5886 ədədini 109-ə böldükdə nəticə neçə olar?", ("59", "54", "55", "52"), 1),
    ("126 ədədinin 83% hissəsi neçədir?", ("104.58", "114.58", "94.58", "124.58"), 0),
    ("143 + 29 əməliyyatının nəticəsi neçədir?", ("173", "170", "177", "172"), 3),
    ("81 - 23 əməliyyatının nəticəsi neçədir?", ("56", "63", "58", "59"), 2),
    ("40 × 4 hasilini tapın.", ("165", "160", "161", "158"), 1),
    ("1881 ədədini 57-ə böldükdə nəticə neçə olar?", ("33", "43", "23", "53"), 0),
    ("74 ədədinin 62% hissəsi neçədir?", ("46.88", "43.88", "50.88", "45.88"), 3),
    ("91 + 8 əməliyyatının nəticəsi neçədir?", ("97", "104", "99", "100"), 2),
    ("145 - 108 əməliyyatının nəticəsi neçədir?", ("42", "37", "38", "35"), 1),
    ("125 × 66 hasilini tapın.", ("8250", "8260", "8240", "8270"), 0),
    ("1704 ədədini 142-ə böldükdə nəticə neçə olar?", ("13", "10", "17", "12"), 3),
    ("22 ədədinin 41% hissəsi neçədir?", ("7.02", "14.02", "9.02", "10.02"), 2),
    ("39 + 70 əməliyyatının nəticəsi neçədir?", ("114", "109", "110", "107"), 1),
    ("72 - 56 əməliyyatının nəticəsi neçədir?", ("16", "26", "6", "36"), 0),
    ("73 × 45 hasilini tapın.", ("3286", "3283", "3290", "3285"), 3),
    ("6660 ədədini 90-ə böldükdə nəticə neçə olar?", ("72", "79", "74", "75"), 2),
    ("107 ədədinin 20% hissəsi neçədir?", ("26.4", "21.4", "22.4", "19.4"), 1),
    ("124 + 49 əməliyyatının nəticəsi neçədir?", ("173", "183", "163", "193"), 0),
    ("219 - 141 əməliyyatının nəticəsi neçədir?", ("79", "76", "83", "78"), 3),
    ("21 × 24 hasilini tapın.", ("502", "509", "504", "505"), 2),
    ("2014 ədədini 38-ə böldükdə nəticə neçə olar?", ("58", "53", "54", "51"), 1),
    ("55 ədədinin 82% hissəsi neçədir?", ("45.1", "55.1", "35.1", "65.1"), 0),
    ("72 + 28 əməliyyatının nəticəsi neçədir?", ("101", "98", "105", "100"), 3),
    ("146 - 89 əməliyyatının nəticəsi neçədir?", ("55", "62", "57", "58"), 2),
    ("106 × 3 hasilini tapın.", ("323", "318", "319", "316"), 1),
    ("3936 ədədini 123-ə böldükdə nəticə neçə olar?", ("32", "42", "22", "52"), 0),
    ("140 ədədinin 61% hissəsi neçədir?", ("86.4", "83.4", "90.4", "85.4"), 3),
    ("20 + 7 əməliyyatının nəticəsi neçədir?", ("25", "32", "27", "28"), 2),
    ("73 - 37 əməliyyatının nəticəsi neçədir?", ("41", "36", "37", "34"), 1),
    ("54 × 65 hasilini tapın.", ("3510", "3520", "3500", "3530"), 0),
    ("781 ədədini 71-ə böldükdə nəticə neçə olar?", ("12", "9", "16", "11"), 3),
    ("88 ədədinin 40% hissəsi neçədir?", ("33.2", "40.2", "35.2", "36.2"), 2),
    ("105 + 69 əməliyyatının nəticəsi neçədir?", ("179", "174", "175", "172"), 1),
    ("137 - 122 əməliyyatının nəticəsi neçədir?", ("15", "25", "5", "35"), 0),
    ("139 × 44 hasilini tapın.", ("6117", "6114", "6121", "6116"), 3),
    ("1387 ədədini 19-ə böldükdə nəticə neçə olar?", ("71", "78", "73", "74"), 2),
    ("36 ədədinin 19% hissəsi neçədir?", ("11.84", "6.84", "7.84", "4.84"), 1),
    ("53 + 48 əməliyyatının nəticəsi neçədir?", ("101", "111", "91", "121"), 0),
    ("147 - 70 əməliyyatının nəticəsi neçədir?", ("78", "75", "82", "77"), 3),
    ("87 × 23 hasilini tapın.", ("1999", "2006", "2001", "2002"), 2),
    ("5408 ədədini 104-ə böldükdə nəticə neçə olar?", ("57", "52", "53", "50"), 1),
    ("121 ədədinin 81% hissəsi neçədir?", ("98.01", "108.01", "88.01", "118.01"), 0),
    ("138 + 27 əməliyyatının nəticəsi neçədir?", ("166", "163", "170", "165"), 3),
    ("74 - 18 əməliyyatının nəticəsi neçədir?", ("54", "61", "56", "57"), 2),
    ("35 × 85 hasilini tapın.", ("2980", "2975", "2976", "2973"), 1),
    ("1612 ədədini 52-ə böldükdə nəticə neçə olar?", ("31", "41", "21", "51"), 0),
    ("69 ədədinin 60% hissəsi neçədir?", ("42.4", "39.4", "46.4", "41.4"), 3),
    ("86 + 6 əməliyyatının nəticəsi neçədir?", ("90", "97", "92", "93"), 2),
    ("138 - 103 əməliyyatının nəticəsi neçədir?", ("40", "35", "36", "33"), 1),
    ("120 × 64 hasilini tapın.", ("7680", "7690", "7670", "7700"), 0),
    ("1370 ədədini 137-ə böldükdə nəticə neçə olar?", ("11", "8", "15", "10"), 3),
    ("17 ədədinin 39% hissəsi neçədir?", ("4.63", "11.629999999999999", "6.63", "7.63"), 2),
    ("34 + 68 əməliyyatının nəticəsi neçədir?", ("107", "102", "103", "100"), 1),
    ("65 - 51 əməliyyatının nəticəsi neçədir?", ("14", "24", "4", "34"), 0),
    ("68 × 43 hasilini tapın.", ("2925", "2922", "2929", "2924"), 3),
    ("6120 ədədini 85-ə böldükdə nəticə neçə olar?", ("70", "77", "72", "73"), 2),
    ("102 ədədinin 18% hissəsi neçədir?", ("23.36", "18.36", "19.36", "16.36"), 1),
    ("119 + 47 əməliyyatının nəticəsi neçədir?", ("166", "176", "156", "186"), 0),
    ("212 - 136 əməliyyatının nəticəsi neçədir?", ("77", "74", "81", "76"), 3),
    ("16 × 22 hasilini tapın.", ("350", "357", "352", "353"), 2),
    ("1683 ədədini 33-ə böldükdə nəticə neçə olar?", ("56", "51", "52", "49"), 1),
    ("50 ədədinin 80% hissəsi neçədir?", ("40", "50", "30", "60"), 0),
    ("67 + 26 əməliyyatının nəticəsi neçədir?", ("94", "91", "98", "93"), 3),
    ("139 - 84 əməliyyatının nəticəsi neçədir?", ("53", "60", "55", "56"), 2),
    ("101 × 84 hasilini tapın.", ("8489", "8484", "8485", "8482"), 1),
    ("3540 ədədini 118-ə böldükdə nəticə neçə olar?", ("30", "40", "20", "50"), 0),
    ("135 ədədinin 59% hissəsi neçədir?", ("80.65", "77.65", "84.65", "79.65"), 3),
    ("15 + 5 əməliyyatının nəticəsi neçədir?", ("18", "25", "20", "21"), 2),
    ("66 - 32 əməliyyatının nəticəsi neçədir?", ("39", "34", "35", "32"), 1),
    ("49 × 63 hasilini tapın.", ("3087", "3097", "3077", "3107"), 0),
    ("594 ədədini 66-ə böldükdə nəticə neçə olar?", ("10", "7", "14", "9"), 3),
    ("83 ədədinin 38% hissəsi neçədir?", ("29.54", "36.54", "31.54", "32.54"), 2),
    ("100 + 67 əməliyyatının nəticəsi neçədir?", ("172", "167", "168", "165"), 1),
    ("130 - 117 əməliyyatının nəticəsi neçədir?", ("13", "23", "3", "33"), 0),
    ("134 × 42 hasilini tapın.", ("5629", "5626", "5633", "5628"), 3),
    ("994 ədədini 14-ə böldükdə nəticə neçə olar?", ("69", "76", "71", "72"), 2),
    ("31 ədədinin 17% hissəsi neçədir?", ("10.27", "5.27", "6.27", "3.2699999999999996"), 1),
    ("48 + 46 əməliyyatının nəticəsi neçədir?", ("94", "104", "84", "114"), 0),
    ("140 - 65 əməliyyatının nəticəsi neçədir?", ("76", "73", "80", "75"), 3),
    ("82 × 21 hasilini tapın.", ("1720", "1727", "1722", "1723"), 2),
    ("4950 ədədini 99-ə böldükdə nəticə neçə olar?", ("55", "50", "51", "48"), 1),
    ("116 ədədinin 79% hissəsi neçədir?", ("91.64", "101.64", "81.64", "111.64"), 0),
    ("133 + 25 əməliyyatının nəticəsi neçədir?", ("159", "156", "163", "158"), 3),
    ("67 - 13 əməliyyatının nəticəsi neçədir?", ("52", "59", "54", "55"), 2),
    ("30 × 83 hasilini tapın.", ("2495", "2490", "2491", "2488"), 1),
    ("1363 ədədini 47-ə böldükdə nəticə neçə olar?", ("29", "39", "19", "49"), 0),
    ("64 ədədinin 58% hissəsi neçədir?", ("38.12", "35.12", "42.12", "37.12"), 3),
    ("81 + 4 əməliyyatının nəticəsi neçədir?", ("83", "90", "85", "86"), 2),
    ("131 - 98 əməliyyatının nəticəsi neçədir?", ("38", "33", "34", "31"), 1),
    ("115 × 62 hasilini tapın.", ("7130", "7140", "7120", "7150"), 0),
    ("1056 ədədini 132-ə böldükdə nəticə neçə olar?", ("9", "6", "13", "8"), 3),
    ("12 ədədinin 37% hissəsi neçədir?", ("2.4400000000000004", "9.440000000000001", "4.44", "5.44"), 2),
    ("29 + 66 əməliyyatının nəticəsi neçədir?", ("100", "95", "96", "93"), 1),
    ("58 - 46 əməliyyatının nəticəsi neçədir?", ("12", "22", "2", "32"), 0),
    ("63 × 41 hasilini tapın.", ("2584", "2581", "2588", "2583"), 3),
    ("5600 ədədini 80-ə böldükdə nəticə neçə olar?", ("68", "75", "70", "71"), 2),
    ("97 ədədinin 16% hissəsi neçədir?", ("20.52", "15.52", "16.52", "13.52"), 1),
    ("114 + 45 əməliyyatının nəticəsi neçədir?", ("159", "169", "149", "179"), 0),
    ("205 - 131 əməliyyatının nəticəsi neçədir?", ("75", "72", "79", "74"), 3),
    ("11 × 20 hasilini tapın.", ("218", "225", "220", "221"), 2),
    ("1372 ədədini 28-ə böldükdə nəticə neçə olar?", ("54", "49", "50", "47"), 1),
    ("45 ədədinin 78% hissəsi neçədir?", ("35.1", "45.1", "25.1", "55.1"), 0),
    ("62 + 24 əməliyyatının nəticəsi neçədir?", ("87", "84", "91", "86"), 3),
    ("132 - 79 əməliyyatının nəticəsi neçədir?", ("51", "58", "53", "54"), 2),
    ("96 × 82 hasilini tapın.", ("7877", "7872", "7873", "7870"), 1),
    ("3164 ədədini 113-ə böldükdə nəticə neçə olar?", ("28", "38", "18", "48"), 0),
    ("130 ədədinin 57% hissəsi neçədir?", ("75.1", "72.1", "79.1", "74.1"), 3),
    ("147 + 3 əməliyyatının nəticəsi neçədir?", ("148", "155", "150", "151"), 2),
    ("59 - 27 əməliyyatının nəticəsi neçədir?", ("37", "32", "33", "30"), 1),
    ("44 × 61 hasilini tapın.", ("2684", "2694", "2674", "2704"), 0),
    ("427 ədədini 61-ə böldükdə nəticə neçə olar?", ("8", "5", "12", "7"), 3),
    ("78 ədədinin 36% hissəsi neçədir?", ("26.08", "33.08", "28.08", "29.08"), 2),
    ("95 + 65 əməliyyatının nəticəsi neçədir?", ("165", "160", "161", "158"), 1),
    ("123 - 112 əməliyyatının nəticəsi neçədir?", ("11", "21", "1", "31"), 0),
    ("129 × 40 hasilini tapın.", ("5161", "5158", "5165", "5160"), 3),
    ("10074 ədədini 146-ə böldükdə nəticə neçə olar?", ("67", "74", "69", "70"), 2),
    ("26 ədədinin 15% hissəsi neçədir?", ("8.9", "3.9", "4.9", "1.9"), 1),
    ("43 + 44 əməliyyatının nəticəsi neçədir?", ("87", "97", "77", "107"), 0),
    ("133 - 60 əməliyyatının nəticəsi neçədir?", ("74", "71", "78", "73"), 3),
    ("77 × 19 hasilini tapın.", ("1461", "1468", "1463", "1464"), 2),
    ("4512 ədədini 94-ə böldükdə nəticə neçə olar?", ("53", "48", "49", "46"), 1),
    ("111 ədədinin 77% hissəsi neçədir?", ("85.47", "95.47", "75.47", "105.47"), 0),
    ("128 + 23 əməliyyatının nəticəsi neçədir?", ("152", "149", "156", "151"), 3),
    ("197 - 145 əməliyyatının nəticəsi neçədir?", ("50", "57", "52", "53"), 2),
    ("25 × 81 hasilini tapın.", ("2030", "2025", "2026", "2023"), 1),
    ("1134 ədədini 42-ə böldükdə nəticə neçə olar?", ("27", "37", "17", "47"), 0),
    ("59 ədədinin 56% hissəsi neçədir?", ("34.04", "31.04", "38.04", "33.04"), 3),
    ("76 + 85 əməliyyatının nəticəsi neçədir?", ("159", "166", "161", "162"), 2),
    ("124 - 93 əməliyyatının nəticəsi neçədir?", ("36", "31", "32", "29"), 1),
    ("110 × 60 hasilini tapın.", ("6600", "6610", "6590", "6620"), 0),
    ("762 ədədini 127-ə böldükdə nəticə neçə olar?", ("7", "4", "11", "6"), 3),
    ("144 ədədinin 35% hissəsi neçədir?", ("48.4", "55.4", "50.4", "51.4"), 2),
    ("24 + 64 əməliyyatının nəticəsi neçədir?", ("93", "88", "89", "86"), 1),
    ("51 - 41 əməliyyatının nəticəsi neçədir?", ("10", "20", "0", "30"), 0),
    ("58 × 39 hasilini tapın.", ("2263", "2260", "2267", "2262"), 3),
    ("5100 ədədini 75-ə böldükdə nəticə neçə olar?", ("66", "73", "68", "69"), 2),
    ("92 ədədinin 14% hissəsi neçədir?", ("17.880000000000003", "12.88", "13.88", "10.88"), 1),
    ("109 + 43 əməliyyatının nəticəsi neçədir?", ("152", "162", "142", "172"), 0),
    ("198 - 126 əməliyyatının nəticəsi neçədir?", ("73", "70", "77", "72"), 3),
    ("143 × 18 hasilini tapın.", ("2572", "2579", "2574", "2575"), 2),
    ("1081 ədədini 23-ə böldükdə nəticə neçə olar?", ("52", "47", "48", "45"), 1),
    ("40 ədədinin 76% hissəsi neçədir?", ("30.4", "40.4", "20.4", "50.4"), 0),
    ("57 + 22 əməliyyatının nəticəsi neçədir?", ("80", "77", "84", "79"), 3),
    ("125 - 74 əməliyyatının nəticəsi neçədir?", ("49", "56", "51", "52"), 2),
    ("91 × 80 hasilini tapın.", ("7285", "7280", "7281", "7278"), 1),
    ("2808 ədədini 108-ə böldükdə nəticə neçə olar?", ("26", "36", "16", "46"), 0),
    ("125 ədədinin 55% hissəsi neçədir?", ("69.75", "66.75", "73.75", "68.75"), 3),
    ("142 + 84 əməliyyatının nəticəsi neçədir?", ("224", "231", "226", "227"), 2),
    ("52 - 22 əməliyyatının nəticəsi neçədir?", ("35", "30", "31", "28"), 1),
    ("39 × 59 hasilini tapın.", ("2301", "2311", "2291", "2321"), 0),
    ("280 ədədini 56-ə böldükdə nəticə neçə olar?", ("6", "3", "10", "5"), 3),
    ("73 ədədinin 34% hissəsi neçədir?", ("22.82", "29.82", "24.82", "25.82"), 2),
    ("90 + 63 əməliyyatının nəticəsi neçədir?", ("158", "153", "154", "151"), 1),
    ("116 - 107 əməliyyatının nəticəsi neçədir?", ("9", "19", "0", "29"), 0),
    ("124 × 38 hasilini tapın.", ("4713", "4710", "4717", "4712"), 3),
    ("9447 ədədini 141-ə böldükdə nəticə neçə olar?", ("65", "72", "67", "68"), 2),
    ("21 ədədinin 13% hissəsi neçədir?", ("7.73", "2.73", "3.73", "0.73"), 1),
    ("38 + 42 əməliyyatının nəticəsi neçədir?", ("80", "90", "70", "100"), 0),
    ("126 - 55 əməliyyatının nəticəsi neçədir?", ("72", "69", "76", "71"), 3),
    ("72 × 17 hasilini tapın.", ("1222", "1229", "1224", "1225"), 2),
    ("4094 ədədini 89-ə böldükdə nəticə neçə olar?", ("51", "46", "47", "44"), 1),
    ("106 ədədinin 75% hissəsi neçədir?", ("79.5", "89.5", "69.5", "99.5"), 0),
    ("123 + 21 əməliyyatının nəticəsi neçədir?", ("145", "142", "149", "144"), 3),
    ("190 - 140 əməliyyatının nəticəsi neçədir?", ("48", "55", "50", "51"), 2),
    ("20 × 79 hasilini tapın.", ("1585", "1580", "1581", "1578"), 1),
    ("925 ədədini 37-ə böldükdə nəticə neçə olar?", ("25", "35", "15", "45"), 0),
    ("54 ədədinin 54% hissəsi neçədir?", ("30.16", "27.16", "34.16", "29.16"), 3),
    ("71 + 83 əməliyyatının nəticəsi neçədir?", ("152", "159", "154", "155"), 2),
    ("117 - 88 əməliyyatının nəticəsi neçədir?", ("34", "29", "30", "27"), 1),
    ("105 × 58 hasilini tapın.", ("6090", "6100", "6080", "6110"), 0),
    ("488 ədədini 122-ə böldükdə nəticə neçə olar?", ("5", "2", "9", "4"), 3),
    ("139 ədədinin 33% hissəsi neçədir?", ("43.87", "50.87", "45.87", "46.87"), 2),
    ("19 + 62 əməliyyatının nəticəsi neçədir?", ("86", "81", "82", "79"), 1),
    ("44 - 36 əməliyyatının nəticəsi neçədir?", ("8", "18", "0", "28"), 0),
    ("53 × 37 hasilini tapın.", ("1962", "1959", "1966", "1961"), 3),
    ("4620 ədədini 70-ə böldükdə nəticə neçə olar?", ("64", "71", "66", "67"), 2),
    ("87 ədədinin 12% hissəsi neçədir?", ("15.44", "10.44", "11.44", "8.44"), 1),
    ("104 + 41 əməliyyatının nəticəsi neçədir?", ("145", "155", "135", "165"), 0),
    ("191 - 121 əməliyyatının nəticəsi neçədir?", ("71", "68", "75", "70"), 3),
    ("138 × 16 hasilini tapın.", ("2206", "2213", "2208", "2209"), 2),
    ("810 ədədini 18-ə böldükdə nəticə neçə olar?", ("50", "45", "46", "43"), 1),
    ("35 ədədinin 74% hissəsi neçədir?", ("25.9", "35.9", "15.899999999999999", "45.9"), 0),
    ("52 + 20 əməliyyatının nəticəsi neçədir?", ("73", "70", "77", "72"), 3),
    ("118 - 69 əməliyyatının nəticəsi neçədir?", ("47", "54", "49", "50"), 2),
    ("86 × 78 hasilini tapın.", ("6713", "6708", "6709", "6706"), 1),
    ("2472 ədədini 103-ə böldükdə nəticə neçə olar?", ("24", "34", "14", "44"), 0),
    ("120 ədədinin 53% hissəsi neçədir?", ("64.6", "61.6", "68.6", "63.6"), 3),
    ("137 + 82 əməliyyatının nəticəsi neçədir?", ("217", "224", "219", "220"), 2),
    ("45 - 17 əməliyyatının nəticəsi neçədir?", ("33", "28", "29", "26"), 1),
    ("34 × 57 hasilini tapın.", ("1938", "1948", "1928", "1958"), 0),
    ("153 ədədini 51-ə böldükdə nəticə neçə olar?", ("4", "1", "8", "3"), 3),
    ("68 ədədinin 32% hissəsi neçədir?", ("19.76", "26.76", "21.76", "22.76"), 2),
    ("85 + 61 əməliyyatının nəticəsi neçədir?", ("151", "146", "147", "144"), 1),
    ("109 - 102 əməliyyatının nəticəsi neçədir?", ("7", "17", "0", "27"), 0),
    ("119 × 36 hasilini tapın.", ("4285", "4282", "4289", "4284"), 3),
    ("8840 ədədini 136-ə böldükdə nəticə neçə olar?", ("63", "70", "65", "66"), 2),
    ("16 ədədinin 11% hissəsi neçədir?", ("6.76", "1.76", "2.76", "-0.24"), 1),
    ("33 + 40 əməliyyatının nəticəsi neçədir?", ("73", "83", "63", "93"), 0),
    ("119 - 50 əməliyyatının nəticəsi neçədir?", ("70", "67", "74", "69"), 3),
    ("67 × 15 hasilini tapın.", ("1003", "1010", "1005", "1006"), 2),
    ("3696 ədədini 84-ə böldükdə nəticə neçə olar?", ("49", "44", "45", "42"), 1),
    ("101 ədədinin 73% hissəsi neçədir?", ("73.73", "83.73", "63.730000000000004", "93.73"), 0),
    ("118 + 19 əməliyyatının nəticəsi neçədir?", ("138", "135", "142", "137"), 3),
    ("183 - 135 əməliyyatının nəticəsi neçədir?", ("46", "53", "48", "49"), 2),
    ("15 × 77 hasilini tapın.", ("1160", "1155", "1156", "1153"), 1),
    ("736 ədədini 32-ə böldükdə nəticə neçə olar?", ("23", "33", "13", "43"), 0),
    ("49 ədədinin 52% hissəsi neçədir?", ("26.48", "23.48", "30.48", "25.48"), 3),
    ("66 + 81 əməliyyatının nəticəsi neçədir?", ("145", "152", "147", "148"), 2),
    ("110 - 83 əməliyyatının nəticəsi neçədir?", ("32", "27", "28", "25"), 1),
    ("100 × 56 hasilini tapın.", ("5600", "5610", "5590", "5620"), 0),
    ("9945 ədədini 117-ə böldükdə nəticə neçə olar?", ("86", "83", "90", "85"), 3),
    ("134 ədədinin 31% hissəsi neçədir?", ("39.54", "46.54", "41.54", "42.54"), 2),
    ("14 + 60 əməliyyatının nəticəsi neçədir?", ("79", "74", "75", "72"), 1),
    ("37 - 31 əməliyyatının nəticəsi neçədir?", ("6", "16", "0", "26"), 0),
    ("48 × 35 hasilini tapın.", ("1681", "1678", "1685", "1680"), 3),
    ("4160 ədədini 65-ə böldükdə nəticə neçə olar?", ("62", "69", "64", "65"), 2),
    ("82 ədədinin 10% hissəsi neçədir?", ("13.2", "8.2", "9.2", "6.199999999999999"), 1),
    ("99 + 39 əməliyyatının nəticəsi neçədir?", ("138", "148", "128", "158"), 0),
    ("184 - 116 əməliyyatının nəticəsi neçədir?", ("69", "66", "73", "68"), 3),
    ("133 × 14 hasilini tapın.", ("1860", "1867", "1862", "1863"), 2),
    ("559 ədədini 13-ə böldükdə nəticə neçə olar?", ("48", "43", "44", "41"), 1),
    ("30 ədədinin 72% hissəsi neçədir?", ("21.6", "31.6", "11.600000000000001", "41.6"), 0),
    ("47 + 18 əməliyyatının nəticəsi neçədir?", ("66", "63", "70", "65"), 3),
    ("111 - 64 əməliyyatının nəticəsi neçədir?", ("45", "52", "47", "48"), 2),
    ("81 × 76 hasilini tapın.", ("6161", "6156", "6157", "6154"), 1),
    ("2156 ədədini 98-ə böldükdə nəticə neçə olar?", ("22", "32", "12", "42"), 0),
    ("115 ədədinin 51% hissəsi neçədir?", ("59.65", "56.65", "63.65", "58.65"), 3),
    ("132 + 80 əməliyyatının nəticəsi neçədir?", ("210", "217", "212", "213"), 2),
    ("38 - 12 əməliyyatının nəticəsi neçədir?", ("31", "26", "27", "24"), 1),
    ("29 × 55 hasilini tapın.", ("1595", "1605", "1585", "1615"), 0),
    ("3864 ədədini 46-ə böldükdə nəticə neçə olar?", ("85", "82", "89", "84"), 3),
    ("63 ədədinin 30% hissəsi neçədir?", ("16.9", "23.9", "18.9", "19.9"), 2),
    ("80 + 59 əməliyyatının nəticəsi neçədir?", ("144", "139", "140", "137"), 1),
    ("102 - 97 əməliyyatının nəticəsi neçədir?", ("5", "15", "0", "25"), 0),
    ("114 × 34 hasilini tapın.", ("3877", "3874", "3881", "3876"), 3),
    ("8253 ədədini 131-ə böldükdə nəticə neçə olar?", ("61", "68", "63", "64"), 2),
    ("11 ədədinin 9% hissəsi neçədir?", ("5.99", "0.99", "1.99", "-1.01"), 1),
    ("28 + 38 əməliyyatının nəticəsi neçədir?", ("66", "76", "56", "86"), 0),
    ("112 - 45 əməliyyatının nəticəsi neçədir?", ("68", "65", "72", "67"), 3),
    ("62 × 13 hasilini tapın.", ("804", "811", "806", "807"), 2),
    ("3318 ədədini 79-ə böldükdə nəticə neçə olar?", ("47", "42", "43", "40"), 1),
    ("96 ədədinin 71% hissəsi neçədir?", ("68.16", "78.16", "58.16", "88.16"), 0),
    ("113 + 17 əməliyyatının nəticəsi neçədir?", ("131", "128", "135", "130"), 3),
    ("176 - 130 əməliyyatının nəticəsi neçədir?", ("44", "51", "46", "47"), 2),
    ("147 × 75 hasilini tapın.", ("11030", "11025", "11026", "11023"), 1),
    ("567 ədədini 27-ə böldükdə nəticə neçə olar?", ("21", "31", "11", "41"), 0),
    ("44 ədədinin 50% hissəsi neçədir?", ("23", "20", "27", "22"), 3),
    ("61 + 79 əməliyyatının nəticəsi neçədir?", ("138", "145", "140", "141"), 2),
    ("103 - 78 əməliyyatının nəticəsi neçədir?", ("30", "25", "26", "23"), 1),
    ("95 × 54 hasilini tapın.", ("5130", "5140", "5120", "5150"), 0),
    ("9296 ədədini 112-ə böldükdə nəticə neçə olar?", ("84", "81", "88", "83"), 3),
    ("129 ədədinin 29% hissəsi neçədir?", ("35.41", "42.41", "37.41", "38.41"), 2),
    ("146 + 58 əməliyyatının nəticəsi neçədir?", ("209", "204", "205", "202"), 1),
    ("30 - 26 əməliyyatının nəticəsi neçədir?", ("4", "14", "0", "24"), 0),
    ("43 × 33 hasilini tapın.", ("1420", "1417", "1424", "1419"), 3),
    ("3720 ədədini 60-ə böldükdə nəticə neçə olar?", ("60", "67", "62", "63"), 2),
    ("77 ədədinin 8% hissəsi neçədir?", ("11.16", "6.16", "7.16", "4.16"), 1),
    ("94 + 37 əməliyyatının nəticəsi neçədir?", ("131", "141", "121", "151"), 0),
    ("177 - 111 əməliyyatının nəticəsi neçədir?", ("67", "64", "71", "66"), 3),
    ("128 × 12 hasilini tapın.", ("1534", "1541", "1536", "1537"), 2),
    ("5945 ədədini 145-ə böldükdə nəticə neçə olar?", ("46", "41", "42", "39"), 1),
    ("25 ədədinin 70% hissəsi neçədir?", ("17.5", "27.5", "7.5", "37.5"), 0),
    ("42 + 16 əməliyyatının nəticəsi neçədir?", ("59", "56", "63", "58"), 3),
    ("104 - 59 əməliyyatının nəticəsi neçədir?", ("43", "50", "45", "46"), 2),
    ("76 × 74 hasilini tapın.", ("5629", "5624", "5625", "5622"), 1),
    ("1860 ədədini 93-ə böldükdə nəticə neçə olar?", ("20", "30", "10", "40"), 0),
    ("110 ədədinin 49% hissəsi neçədir?", ("54.9", "51.9", "58.9", "53.9"), 3),
    ("127 + 78 əməliyyatının nəticəsi neçədir?", ("203", "210", "205", "206"), 2),
    ("168 - 144 əməliyyatının nəticəsi neçədir?", ("29", "24", "25", "22"), 1),
    ("24 × 53 hasilini tapın.", ("1272", "1282", "1262", "1292"), 0),
    ("3362 ədədini 41-ə böldükdə nəticə neçə olar?", ("83", "80", "87", "82"), 3),
    ("58 ədədinin 28% hissəsi neçədir?", ("14.239999999999998", "21.24", "16.24", "17.24"), 2),
    ("75 + 57 əməliyyatının nəticəsi neçədir?", ("137", "132", "133", "130"), 1),
    ("95 - 92 əməliyyatının nəticəsi neçədir?", ("3", "13", "0", "23"), 0),
    ("109 × 32 hasilini tapın.", ("3489", "3486", "3493", "3488"), 3),
    ("7686 ədədini 126-ə böldükdə nəticə neçə olar?", ("59", "66", "61", "62"), 2),
    ("143 ədədinin 7% hissəsi neçədir?", ("15.01", "10.01", "11.01", "8.01"), 1),
    ("23 + 36 əməliyyatının nəticəsi neçədir?", ("59", "69", "49", "79"), 0),
)

def get_questions(limit=20):
    import random
    pool=list(QUESTIONS_AZ)
    random.shuffle(pool)
    return pool[:max(1,min(100,int(limit)))]

def validate_question_bank():
    return [(i,"invalid") for i,(question,options,answer) in enumerate(QUESTIONS_AZ) if not question or len(options)!=4 or len(set(options))!=4 or answer not in range(4)]


# ===== INLINE: game_question_bank_en.py =====
"""One thousand original English arithmetic quiz questions."""
QUESTIONS_EN = (
    ("What is 60 minus 28?", ("33", "30", "37", "32"), 3),
    ("Calculate 45 multiplied by 61.", ("2743", "2750", "2745", "2746"), 2),
    ("What is 434 divided by 62?", ("12", "7", "8", "5"), 1),
    ("What is 36 percent of 79?", ("28.44", "38.44", "18.44", "48.44"), 0),
    ("What is 96 + 65?", ("162", "159", "166", "161"), 3),
    ("What is 124 minus 113?", ("9", "16", "11", "12"), 2),
    ("Calculate 130 multiplied by 40.", ("5205", "5200", "5201", "5198"), 1),
    ("What is 10143 divided by 147?", ("69", "79", "59", "89"), 0),
    ("What is 15 percent of 27?", ("5.05", "2.05", "9.05", "4.05"), 3),
    ("What is 44 + 44?", ("86", "93", "88", "89"), 2),
    ("What is 134 minus 61?", ("78", "73", "74", "71"), 1),
    ("Calculate 78 multiplied by 19.", ("1482", "1492", "1472", "1502"), 0),
    ("What is 4560 divided by 95?", ("49", "46", "53", "48"), 3),
    ("What is 77 percent of 112?", ("84.24", "91.24", "86.24", "87.24"), 2),
    ("What is 129 + 23?", ("157", "152", "153", "150"), 1),
    ("What is 198 minus 146?", ("52", "62", "42", "72"), 0),
    ("Calculate 26 multiplied by 81.", ("2107", "2104", "2111", "2106"), 3),
    ("What is 1161 divided by 43?", ("25", "32", "27", "28"), 2),
    ("What is 56 percent of 60?", ("38.6", "33.6", "34.6", "31.6"), 1),
    ("What is 77 + 85?", ("162", "172", "152", "182"), 0),
    ("What is 125 minus 94?", ("32", "29", "36", "31"), 3),
    ("Calculate 111 multiplied by 60.", ("6658", "6665", "6660", "6661"), 2),
    ("What is 768 divided by 128?", ("11", "6", "7", "4"), 1),
    ("What is 35 percent of 145?", ("50.75", "60.75", "40.75", "70.75"), 0),
    ("What is 25 + 64?", ("90", "87", "94", "89"), 3),
    ("What is 52 minus 42?", ("8", "15", "10", "11"), 2),
    ("Calculate 59 multiplied by 39.", ("2306", "2301", "2302", "2299"), 1),
    ("What is 5168 divided by 76?", ("68", "78", "58", "88"), 0),
    ("What is 14 percent of 93?", ("14.02", "11.02", "18.02", "13.02"), 3),
    ("What is 110 + 43?", ("151", "158", "153", "154"), 2),
    ("What is 199 minus 127?", ("77", "72", "73", "70"), 1),
    ("Calculate 144 multiplied by 18.", ("2592", "2602", "2582", "2612"), 0),
    ("What is 1128 divided by 24?", ("48", "45", "52", "47"), 3),
    ("What is 76 percent of 41?", ("29.16", "36.16", "31.16", "32.16"), 2),
    ("What is 58 + 22?", ("85", "80", "81", "78"), 1),
    ("What is 126 minus 75?", ("51", "61", "41", "71"), 0),
    ("Calculate 92 multiplied by 80.", ("7361", "7358", "7365", "7360"), 3),
    ("What is 2834 divided by 109?", ("24", "31", "26", "27"), 2),
    ("What is 55 percent of 126?", ("74.3", "69.3", "70.3", "67.3"), 1),
    ("What is 143 + 84?", ("227", "237", "217", "247"), 0),
    ("What is 53 minus 23?", ("31", "28", "35", "30"), 3),
    ("Calculate 40 multiplied by 59.", ("2358", "2365", "2360", "2361"), 2),
    ("What is 285 divided by 57?", ("10", "5", "6", "3"), 1),
    ("What is 34 percent of 74?", ("25.16", "35.16", "15.16", "45.16"), 0),
    ("What is 91 + 63?", ("155", "152", "159", "154"), 3),
    ("What is 117 minus 108?", ("7", "14", "9", "10"), 2),
    ("Calculate 125 multiplied by 38.", ("4755", "4750", "4751", "4748"), 1),
    ("What is 9514 divided by 142?", ("67", "77", "57", "87"), 0),
    ("What is 13 percent of 22?", ("3.86", "0.8599999999999999", "7.859999999999999", "2.86"), 3),
    ("What is 39 + 42?", ("79", "86", "81", "82"), 2),
    ("What is 127 minus 56?", ("76", "71", "72", "69"), 1),
    ("Calculate 73 multiplied by 17.", ("1241", "1251", "1231", "1261"), 0),
    ("What is 4140 divided by 90?", ("47", "44", "51", "46"), 3),
    ("What is 75 percent of 107?", ("78.25", "85.25", "80.25", "81.25"), 2),
    ("What is 124 + 21?", ("150", "145", "146", "143"), 1),
    ("What is 191 minus 141?", ("50", "60", "40", "70"), 0),
    ("Calculate 21 multiplied by 79.", ("1660", "1657", "1664", "1659"), 3),
    ("What is 950 divided by 38?", ("23", "30", "25", "26"), 2),
    ("What is 54 percent of 55?", ("34.7", "29.7", "30.7", "27.7"), 1),
    ("What is 72 + 83?", ("155", "165", "145", "175"), 0),
    ("What is 118 minus 89?", ("30", "27", "34", "29"), 3),
    ("Calculate 106 multiplied by 58.", ("6146", "6153", "6148", "6149"), 2),
    ("What is 492 divided by 123?", ("9", "4", "5", "2"), 1),
    ("What is 33 percent of 140?", ("46.2", "56.2", "36.2", "66.2"), 0),
    ("What is 20 + 62?", ("83", "80", "87", "82"), 3),
    ("What is 45 minus 37?", ("6", "13", "8", "9"), 2),
    ("Calculate 54 multiplied by 37.", ("2003", "1998", "1999", "1996"), 1),
    ("What is 4686 divided by 71?", ("66", "76", "56", "86"), 0),
    ("What is 12 percent of 88?", ("11.56", "8.56", "15.56", "10.56"), 3),
    ("What is 105 + 41?", ("144", "151", "146", "147"), 2),
    ("What is 192 minus 122?", ("75", "70", "71", "68"), 1),
    ("Calculate 139 multiplied by 16.", ("2224", "2234", "2214", "2244"), 0),
    ("What is 855 divided by 19?", ("46", "43", "50", "45"), 3),
    ("What is 74 percent of 36?", ("24.64", "31.64", "26.64", "27.64"), 2),
    ("What is 53 + 20?", ("78", "73", "74", "71"), 1),
    ("What is 119 minus 70?", ("49", "59", "39", "69"), 0),
    ("Calculate 87 multiplied by 78.", ("6787", "6784", "6791", "6786"), 3),
    ("What is 2496 divided by 104?", ("22", "29", "24", "25"), 2),
    ("What is 53 percent of 121?", ("69.13", "64.13", "65.13", "62.129999999999995"), 1),
    ("What is 138 + 82?", ("220", "230", "210", "240"), 0),
    ("What is 46 minus 18?", ("29", "26", "33", "28"), 3),
    ("Calculate 35 multiplied by 57.", ("1993", "2000", "1995", "1996"), 2),
    ("What is 156 divided by 52?", ("8", "3", "4", "1"), 1),
    ("What is 32 percent of 69?", ("22.08", "32.08", "12.079999999999998", "42.08"), 0),
    ("What is 86 + 61?", ("148", "145", "152", "147"), 3),
    ("What is 110 minus 103?", ("5", "12", "7", "8"), 2),
    ("Calculate 120 multiplied by 36.", ("4325", "4320", "4321", "4318"), 1),
    ("What is 8905 divided by 137?", ("65", "75", "55", "85"), 0),
    ("What is 11 percent of 17?", ("2.87", "-0.1299999999999999", "6.87", "1.87"), 3),
    ("What is 34 + 40?", ("72", "79", "74", "75"), 2),
    ("What is 120 minus 51?", ("74", "69", "70", "67"), 1),
    ("Calculate 68 multiplied by 15.", ("1020", "1030", "1010", "1040"), 0),
    ("What is 3740 divided by 85?", ("45", "42", "49", "44"), 3),
    ("What is 73 percent of 102?", ("72.46", "79.46", "74.46", "75.46"), 2),
    ("What is 119 + 19?", ("143", "138", "139", "136"), 1),
    ("What is 184 minus 136?", ("48", "58", "38", "68"), 0),
    ("Calculate 16 multiplied by 77.", ("1233", "1230", "1237", "1232"), 3),
    ("What is 759 divided by 33?", ("21", "28", "23", "24"), 2),
    ("What is 52 percent of 50?", ("31", "26", "27", "24"), 1),
    ("What is 67 + 81?", ("148", "158", "138", "168"), 0),
    ("What is 111 minus 84?", ("28", "25", "32", "27"), 3),
    ("Calculate 101 multiplied by 56.", ("5654", "5661", "5656", "5657"), 2),
    ("What is 10030 divided by 118?", ("90", "85", "86", "83"), 1),
    ("What is 31 percent of 135?", ("41.85", "51.85", "31.85", "61.85"), 0),
    ("What is 15 + 60?", ("76", "73", "80", "75"), 3),
    ("What is 38 minus 32?", ("4", "11", "6", "7"), 2),
    ("Calculate 49 multiplied by 35.", ("1720", "1715", "1716", "1713"), 1),
    ("What is 4224 divided by 66?", ("64", "74", "54", "84"), 0),
    ("What is 10 percent of 83?", ("9.3", "6.300000000000001", "13.3", "8.3"), 3),
    ("What is 100 + 39?", ("137", "144", "139", "140"), 2),
    ("What is 185 minus 117?", ("73", "68", "69", "66"), 1),
    ("Calculate 134 multiplied by 14.", ("1876", "1886", "1866", "1896"), 0),
    ("What is 602 divided by 14?", ("44", "41", "48", "43"), 3),
    ("What is 72 percent of 31?", ("20.32", "27.32", "22.32", "23.32"), 2),
    ("What is 48 + 18?", ("71", "66", "67", "64"), 1),
    ("What is 112 minus 65?", ("47", "57", "37", "67"), 0),
    ("Calculate 82 multiplied by 76.", ("6233", "6230", "6237", "6232"), 3),
    ("What is 2178 divided by 99?", ("20", "27", "22", "23"), 2),
    ("What is 51 percent of 116?", ("64.16", "59.16", "60.16", "57.16"), 1),
    ("What is 133 + 80?", ("213", "223", "203", "233"), 0),
    ("What is 39 minus 13?", ("27", "24", "31", "26"), 3),
    ("Calculate 30 multiplied by 55.", ("1648", "1655", "1650", "1651"), 2),
    ("What is 3948 divided by 47?", ("89", "84", "85", "82"), 1),
    ("What is 30 percent of 64?", ("19.2", "29.2", "9.2", "39.2"), 0),
    ("What is 81 + 59?", ("141", "138", "145", "140"), 3),
    ("What is 103 minus 98?", ("3", "10", "5", "6"), 2),
    ("Calculate 115 multiplied by 34.", ("3915", "3910", "3911", "3908"), 1),
    ("What is 8316 divided by 132?", ("63", "73", "53", "83"), 0),
    ("What is 9 percent of 12?", ("2.08", "-0.9199999999999999", "6.08", "1.08"), 3),
    ("What is 29 + 38?", ("65", "72", "67", "68"), 2),
    ("What is 113 minus 46?", ("72", "67", "68", "65"), 1),
    ("Calculate 63 multiplied by 13.", ("819", "829", "809", "839"), 0),
    ("What is 3360 divided by 80?", ("43", "40", "47", "42"), 3),
    ("What is 71 percent of 97?", ("66.87", "73.87", "68.87", "69.87"), 2),
    ("What is 114 + 17?", ("136", "131", "132", "129"), 1),
    ("What is 177 minus 131?", ("46", "56", "36", "66"), 0),
    ("Calculate 11 multiplied by 75.", ("826", "823", "830", "825"), 3),
    ("What is 588 divided by 28?", ("19", "26", "21", "22"), 2),
    ("What is 50 percent of 45?", ("27.5", "22.5", "23.5", "20.5"), 1),
    ("What is 62 + 79?", ("141", "151", "131", "161"), 0),
    ("What is 104 minus 79?", ("26", "23", "30", "25"), 3),
    ("Calculate 96 multiplied by 54.", ("5182", "5189", "5184", "5185"), 2),
    ("What is 9379 divided by 113?", ("88", "83", "84", "81"), 1),
    ("What is 29 percent of 130?", ("37.7", "47.7", "27.700000000000003", "57.7"), 0),
    ("What is 147 + 58?", ("206", "203", "210", "205"), 3),
    ("What is 31 minus 27?", ("2", "9", "4", "5"), 2),
    ("Calculate 44 multiplied by 33.", ("1457", "1452", "1453", "1450"), 1),
    ("What is 3782 divided by 61?", ("62", "72", "52", "82"), 0),
    ("What is 8 percent of 78?", ("7.24", "4.24", "11.24", "6.24"), 3),
    ("What is 95 + 37?", ("130", "137", "132", "133"), 2),
    ("What is 178 minus 112?", ("71", "66", "67", "64"), 1),
    ("Calculate 129 multiplied by 12.", ("1548", "1558", "1538", "1568"), 0),
    ("What is 5986 divided by 146?", ("42", "39", "46", "41"), 3),
    ("What is 70 percent of 26?", ("16.2", "23.2", "18.2", "19.2"), 2),
    ("What is 43 + 16?", ("64", "59", "60", "57"), 1),
    ("What is 105 minus 60?", ("45", "55", "35", "65"), 0),
    ("Calculate 77 multiplied by 74.", ("5699", "5696", "5703", "5698"), 3),
    ("What is 1880 divided by 94?", ("18", "25", "20", "21"), 2),
    ("What is 49 percent of 111?", ("59.39", "54.39", "55.39", "52.39"), 1),
    ("What is 128 + 78?", ("206", "216", "196", "226"), 0),
    ("What is 169 minus 145?", ("25", "22", "29", "24"), 3),
    ("Calculate 25 multiplied by 53.", ("1323", "1330", "1325", "1326"), 2),
    ("What is 3444 divided by 42?", ("87", "82", "83", "80"), 1),
    ("What is 28 percent of 59?", ("16.52", "26.52", "6.52", "36.519999999999996"), 0),
    ("What is 76 + 57?", ("134", "131", "138", "133"), 3),
    ("What is 96 minus 93?", ("1", "8", "3", "4"), 2),
    ("Calculate 110 multiplied by 32.", ("3525", "3520", "3521", "3518"), 1),
    ("What is 7747 divided by 127?", ("61", "71", "51", "81"), 0),
    ("What is 7 percent of 144?", ("11.08", "8.08", "15.08", "10.08"), 3),
    ("What is 24 + 36?", ("58", "65", "60", "61"), 2),
    ("What is 106 minus 41?", ("70", "65", "66", "63"), 1),
    ("Calculate 58 multiplied by 11.", ("638", "648", "628", "658"), 0),
    ("What is 3000 divided by 75?", ("41", "38", "45", "40"), 3),
    ("What is 69 percent of 92?", ("61.48", "68.47999999999999", "63.48", "64.47999999999999"), 2),
    ("What is 109 + 15?", ("129", "124", "125", "122"), 1),
    ("What is 170 minus 126?", ("44", "54", "34", "64"), 0),
    ("Calculate 143 multiplied by 73.", ("10440", "10437", "10444", "10439"), 3),
    ("What is 437 divided by 23?", ("17", "24", "19", "20"), 2),
    ("What is 48 percent of 40?", ("24.2", "19.2", "20.2", "17.2"), 1),
    ("What is 57 + 77?", ("134", "144", "124", "154"), 0),
    ("What is 97 minus 74?", ("24", "21", "28", "23"), 3),
    ("Calculate 91 multiplied by 52.", ("4730", "4737", "4732", "4733"), 2),
    ("What is 8748 divided by 108?", ("86", "81", "82", "79"), 1),
    ("What is 27 percent of 125?", ("33.75", "43.75", "23.75", "53.75"), 0),
    ("What is 142 + 56?", ("199", "196", "203", "198"), 3),
    ("What is 107 minus 22?", ("83", "90", "85", "86"), 2),
    ("Calculate 39 multiplied by 31.", ("1214", "1209", "1210", "1207"), 1),
    ("What is 3360 divided by 56?", ("60", "70", "50", "80"), 0),
    ("What is 6 percent of 73?", ("5.38", "2.38", "9.379999999999999", "4.38"), 3),
    ("What is 90 + 35?", ("123", "130", "125", "126"), 2),
    ("What is 171 minus 107?", ("69", "64", "65", "62"), 1),
    ("Calculate 124 multiplied by 10.", ("1240", "1250", "1230", "1260"), 0),
    ("What is 5499 divided by 141?", ("40", "37", "44", "39"), 3),
    ("What is 68 percent of 21?", ("12.28", "19.28", "14.28", "15.28"), 2),
    ("What is 38 + 14?", ("57", "52", "53", "50"), 1),
    ("What is 98 minus 55?", ("43", "53", "33", "63"), 0),
    ("Calculate 72 multiplied by 72.", ("5185", "5182", "5189", "5184"), 3),
    ("What is 1602 divided by 89?", ("16", "23", "18", "19"), 2),
    ("What is 47 percent of 106?", ("54.82", "49.82", "50.82", "47.82"), 1),
    ("What is 123 + 76?", ("199", "209", "189", "219"), 0),
    ("What is 162 minus 140?", ("23", "20", "27", "22"), 3),
    ("Calculate 20 multiplied by 51.", ("1018", "1025", "1020", "1021"), 2),
    ("What is 2960 divided by 37?", ("85", "80", "81", "78"), 1),
    ("What is 26 percent of 54?", ("14.04", "24.04", "4.039999999999999", "34.04"), 0),
    ("What is 71 + 55?", ("127", "124", "131", "126"), 3),
    ("What is 172 minus 88?", ("82", "89", "84", "85"), 2),
    ("Calculate 105 multiplied by 30.", ("3155", "3150", "3151", "3148"), 1),
    ("What is 7198 divided by 122?", ("59", "69", "49", "79"), 0),
    ("What is 5 percent of 139?", ("7.95", "4.95", "11.95", "6.95"), 3),
    ("What is 19 + 34?", ("51", "58", "53", "54"), 2),
    ("What is 99 minus 36?", ("68", "63", "64", "61"), 1),
    ("Calculate 53 multiplied by 9.", ("477", "487", "467", "497"), 0),
    ("What is 2660 divided by 70?", ("39", "36", "43", "38"), 3),
    ("What is 67 percent of 87?", ("56.29", "63.29", "58.29", "59.29"), 2),
    ("What is 104 + 13?", ("122", "117", "118", "115"), 1),
    ("What is 163 minus 121?", ("42", "52", "32", "62"), 0),
    ("Calculate 138 multiplied by 71.", ("9799", "9796", "9803", "9798"), 3),
    ("What is 306 divided by 18?", ("15", "22", "17", "18"), 2),
    ("What is 46 percent of 35?", ("21.1", "16.1", "17.1", "14.100000000000001"), 1),
    ("What is 52 + 75?", ("127", "137", "117", "147"), 0),
    ("What is 90 minus 69?", ("22", "19", "26", "21"), 3),
    ("Calculate 86 multiplied by 50.", ("4298", "4305", "4300", "4301"), 2),
    ("What is 8137 divided by 103?", ("84", "79", "80", "77"), 1),
    ("What is 25 percent of 120?", ("30", "40", "20", "50"), 0),
    ("What is 137 + 54?", ("192", "189", "196", "191"), 3),
    ("What is 100 minus 17?", ("81", "88", "83", "84"), 2),
    ("Calculate 34 multiplied by 29.", ("991", "986", "987", "984"), 1),
    ("What is 2958 divided by 51?", ("58", "68", "48", "78"), 0),
    ("What is 4 percent of 68?", ("3.72", "0.7200000000000002", "7.720000000000001", "2.72"), 3),
    ("What is 85 + 33?", ("116", "123", "118", "119"), 2),
    ("What is 164 minus 102?", ("67", "62", "63", "60"), 1),
    ("Calculate 119 multiplied by 8.", ("952", "962", "942", "972"), 0),
    ("What is 5032 divided by 136?", ("38", "35", "42", "37"), 3),
    ("What is 66 percent of 16?", ("8.56", "15.56", "10.56", "11.56"), 2),
    ("What is 33 + 12?", ("50", "45", "46", "43"), 1),
    ("What is 91 minus 50?", ("41", "51", "31", "61"), 0),
    ("Calculate 67 multiplied by 70.", ("4691", "4688", "4695", "4690"), 3),
    ("What is 1344 divided by 84?", ("14", "21", "16", "17"), 2),
    ("What is 45 percent of 101?", ("50.45", "45.45", "46.45", "43.45"), 1),
    ("What is 118 + 74?", ("192", "202", "182", "212"), 0),
    ("What is 155 minus 135?", ("21", "18", "25", "20"), 3),
    ("Calculate 15 multiplied by 49.", ("733", "740", "735", "736"), 2),
    ("What is 2496 divided by 32?", ("83", "78", "79", "76"), 1),
    ("What is 24 percent of 49?", ("11.76", "21.759999999999998", "1.7599999999999998", "31.759999999999998"), 0),
    ("What is 66 + 53?", ("120", "117", "124", "119"), 3),
    ("What is 165 minus 83?", ("80", "87", "82", "83"), 2),
    ("Calculate 100 multiplied by 28.", ("2805", "2800", "2801", "2798"), 1),
    ("What is 6669 divided by 117?", ("57", "67", "47", "77"), 0),
    ("What is 3 percent of 134?", ("5.02", "2.0199999999999996", "9.02", "4.02"), 3),
    ("What is 14 + 32?", ("44", "51", "46", "47"), 2),
    ("What is 92 minus 31?", ("66", "61", "62", "59"), 1),
    ("Calculate 48 multiplied by 7.", ("336", "346", "326", "356"), 0),
    ("What is 2340 divided by 65?", ("37", "34", "41", "36"), 3),
    ("What is 65 percent of 82?", ("51.3", "58.3", "53.3", "54.3"), 2),
    ("What is 99 + 11?", ("115", "110", "111", "108"), 1),
    ("What is 156 minus 116?", ("40", "50", "30", "60"), 0),
    ("Calculate 133 multiplied by 69.", ("9178", "9175", "9182", "9177"), 3),
    ("What is 195 divided by 13?", ("13", "20", "15", "16"), 2),
    ("What is 44 percent of 30?", ("18.2", "13.2", "14.2", "11.2"), 1),
    ("What is 47 + 73?", ("120", "130", "110", "140"), 0),
    ("What is 83 minus 64?", ("20", "17", "24", "19"), 3),
    ("Calculate 81 multiplied by 48.", ("3886", "3893", "3888", "3889"), 2),
    ("What is 7546 divided by 98?", ("82", "77", "78", "75"), 1),
    ("What is 23 percent of 115?", ("26.45", "36.45", "16.45", "46.45"), 0),
    ("What is 132 + 52?", ("185", "182", "189", "184"), 3),
    ("What is 93 minus 12?", ("79", "86", "81", "82"), 2),
    ("Calculate 29 multiplied by 27.", ("788", "783", "784", "781"), 1),
    ("What is 2576 divided by 46?", ("56", "66", "46", "76"), 0),
    ("What is 85 percent of 63?", ("54.55", "51.55", "58.55", "53.55"), 3),
    ("What is 80 + 31?", ("109", "116", "111", "112"), 2),
    ("What is 157 minus 97?", ("65", "60", "61", "58"), 1),
    ("Calculate 114 multiplied by 6.", ("684", "694", "674", "704"), 0),
    ("What is 4585 divided by 131?", ("36", "33", "40", "35"), 3),
    ("What is 64 percent of 11?", ("5.04", "12.04", "7.04", "8.04"), 2),
    ("What is 28 + 10?", ("43", "38", "39", "36"), 1),
    ("What is 84 minus 45?", ("39", "49", "29", "59"), 0),
    ("Calculate 62 multiplied by 68.", ("4217", "4214", "4221", "4216"), 3),
    ("What is 1106 divided by 79?", ("12", "19", "14", "15"), 2),
    ("What is 43 percent of 96?", ("46.28", "41.28", "42.28", "39.28"), 1),
    ("What is 113 + 72?", ("185", "195", "175", "205"), 0),
    ("What is 148 minus 130?", ("19", "16", "23", "18"), 3),
    ("Calculate 147 multiplied by 47.", ("6907", "6914", "6909", "6910"), 2),
    ("What is 2052 divided by 27?", ("81", "76", "77", "74"), 1),
    ("What is 22 percent of 44?", ("9.68", "19.68", "0", "29.68"), 0),
    ("What is 61 + 51?", ("113", "110", "117", "112"), 3),
    ("What is 158 minus 78?", ("78", "85", "80", "81"), 2),
    ("Calculate 95 multiplied by 26.", ("2475", "2470", "2471", "2468"), 1),
    ("What is 6160 divided by 112?", ("55", "65", "45", "75"), 0),
    ("What is 84 percent of 129?", ("109.36", "106.36", "113.36", "108.36"), 3),
    ("What is 146 + 30?", ("174", "181", "176", "177"), 2),
    ("What is 85 minus 26?", ("64", "59", "60", "57"), 1),
    ("Calculate 43 multiplied by 5.", ("215", "225", "205", "235"), 0),
    ("What is 2040 divided by 60?", ("35", "32", "39", "34"), 3),
    ("What is 63 percent of 77?", ("46.51", "53.51", "48.51", "49.51"), 2),
    ("What is 94 + 9?", ("108", "103", "104", "101"), 1),
    ("What is 149 minus 111?", ("38", "48", "28", "58"), 0),
    ("Calculate 128 multiplied by 67.", ("8577", "8574", "8581", "8576"), 3),
    ("What is 1885 divided by 145?", ("11", "18", "13", "14"), 2),
    ("What is 42 percent of 25?", ("15.5", "10.5", "11.5", "8.5"), 1),
    ("What is 42 + 71?", ("113", "123", "103", "133"), 0),
    ("What is 76 minus 59?", ("18", "15", "22", "17"), 3),
    ("Calculate 76 multiplied by 46.", ("3494", "3501", "3496", "3497"), 2),
    ("What is 6975 divided by 93?", ("80", "75", "76", "73"), 1),
    ("What is 21 percent of 110?", ("23.1", "33.1", "13.100000000000001", "43.1"), 0),
    ("What is 127 + 50?", ("178", "175", "182", "177"), 3),
    ("What is 223 minus 144?", ("77", "84", "79", "80"), 2),
    ("Calculate 24 multiplied by 25.", ("605", "600", "601", "598"), 1),
    ("What is 2214 divided by 41?", ("54", "64", "44", "74"), 0),
    ("What is 83 percent of 58?", ("49.14", "46.14", "53.14", "48.14"), 3),
    ("What is 75 + 29?", ("102", "109", "104", "105"), 2),
    ("What is 150 minus 92?", ("63", "58", "59", "56"), 1),
    ("Calculate 109 multiplied by 4.", ("436", "446", "426", "456"), 0),
    ("What is 4158 divided by 126?", ("34", "31", "38", "33"), 3),
    ("What is 62 percent of 143?", ("86.66", "93.66", "88.66", "89.66"), 2),
    ("What is 23 + 8?", ("36", "31", "32", "29"), 1),
    ("What is 77 minus 40?", ("37", "47", "27", "57"), 0),
    ("Calculate 57 multiplied by 66.", ("3763", "3760", "3767", "3762"), 3),
    ("What is 888 divided by 74?", ("10", "17", "12", "13"), 2),
    ("What is 41 percent of 91?", ("42.31", "37.31", "38.31", "35.31"), 1),
    ("What is 108 + 70?", ("178", "188", "168", "198"), 0),
    ("What is 141 minus 125?", ("17", "14", "21", "16"), 3),
    ("Calculate 142 multiplied by 45.", ("6388", "6395", "6390", "6391"), 2),
    ("What is 1628 divided by 22?", ("79", "74", "75", "72"), 1),
    ("What is 20 percent of 39?", ("7.8", "17.8", "0", "27.8"), 0),
    ("What is 56 + 49?", ("106", "103", "110", "105"), 3),
    ("What is 151 minus 73?", ("76", "83", "78", "79"), 2),
    ("Calculate 90 multiplied by 24.", ("2165", "2160", "2161", "2158"), 1),
    ("What is 5671 divided by 107?", ("53", "63", "43", "73"), 0),
    ("What is 82 percent of 124?", ("102.68", "99.68", "106.68", "101.68"), 3),
    ("What is 141 + 28?", ("167", "174", "169", "170"), 2),
    ("What is 78 minus 21?", ("62", "57", "58", "55"), 1),
    ("Calculate 38 multiplied by 3.", ("114", "124", "104", "134"), 0),
    ("What is 1760 divided by 55?", ("33", "30", "37", "32"), 3),
    ("What is 61 percent of 72?", ("41.92", "48.92", "43.92", "44.92"), 2),
    ("What is 89 + 7?", ("101", "96", "97", "94"), 1),
    ("What is 142 minus 106?", ("36", "46", "26", "56"), 0),
    ("Calculate 123 multiplied by 65.", ("7996", "7993", "8000", "7995"), 3),
    ("What is 1540 divided by 140?", ("9", "16", "11", "12"), 2),
    ("What is 40 percent of 20?", ("13", "8", "9", "6"), 1),
    ("What is 37 + 69?", ("106", "116", "96", "126"), 0),
    ("What is 69 minus 54?", ("16", "13", "20", "15"), 3),
    ("Calculate 71 multiplied by 44.", ("3122", "3129", "3124", "3125"), 2),
    ("What is 6424 divided by 88?", ("78", "73", "74", "71"), 1),
    ("What is 19 percent of 105?", ("19.95", "29.95", "9.95", "39.95"), 0),
    ("What is 122 + 48?", ("171", "168", "175", "170"), 3),
    ("What is 216 minus 139?", ("75", "82", "77", "78"), 2),
    ("Calculate 19 multiplied by 23.", ("442", "437", "438", "435"), 1),
    ("What is 1872 divided by 36?", ("52", "62", "42", "72"), 0),
    ("What is 81 percent of 53?", ("43.93", "40.93", "47.93", "42.93"), 3),
    ("What is 70 + 27?", ("95", "102", "97", "98"), 2),
    ("What is 143 minus 87?", ("61", "56", "57", "54"), 1),
    ("Calculate 104 multiplied by 85.", ("8840", "8850", "8830", "8860"), 0),
    ("What is 3751 divided by 121?", ("32", "29", "36", "31"), 3),
    ("What is 60 percent of 138?", ("80.8", "87.8", "82.8", "83.8"), 2),
    ("What is 18 + 6?", ("29", "24", "25", "22"), 1),
    ("What is 70 minus 35?", ("35", "45", "25", "55"), 0),
    ("Calculate 52 multiplied by 64.", ("3329", "3326", "3333", "3328"), 3),
    ("What is 690 divided by 69?", ("8", "15", "10", "11"), 2),
    ("What is 39 percent of 86?", ("38.54", "33.54", "34.54", "31.54"), 1),
    ("What is 103 + 68?", ("171", "181", "161", "191"), 0),
    ("What is 134 minus 120?", ("15", "12", "19", "14"), 3),
    ("Calculate 137 multiplied by 43.", ("5889", "5896", "5891", "5892"), 2),
    ("What is 1224 divided by 17?", ("77", "72", "73", "70"), 1),
    ("What is 18 percent of 34?", ("6.12", "16.12", "0", "26.12"), 0),
    ("What is 51 + 47?", ("99", "96", "103", "98"), 3),
    ("What is 144 minus 68?", ("74", "81", "76", "77"), 2),
    ("Calculate 85 multiplied by 22.", ("1875", "1870", "1871", "1868"), 1),
    ("What is 5202 divided by 102?", ("51", "61", "41", "71"), 0),
    ("What is 80 percent of 119?", ("96.2", "93.2", "100.2", "95.2"), 3),
    ("What is 136 + 26?", ("160", "167", "162", "163"), 2),
    ("What is 71 minus 16?", ("60", "55", "56", "53"), 1),
    ("Calculate 33 multiplied by 84.", ("2772", "2782", "2762", "2792"), 0),
    ("What is 1500 divided by 50?", ("31", "28", "35", "30"), 3),
    ("What is 59 percent of 67?", ("37.53", "44.53", "39.53", "40.53"), 2),
    ("What is 84 + 5?", ("94", "89", "90", "87"), 1),
    ("What is 135 minus 101?", ("34", "44", "24", "54"), 0),
    ("Calculate 118 multiplied by 63.", ("7435", "7432", "7439", "7434"), 3),
    ("What is 1215 divided by 135?", ("7", "14", "9", "10"), 2),
    ("What is 38 percent of 15?", ("10.7", "5.7", "6.7", "3.7"), 1),
    ("What is 32 + 67?", ("99", "109", "89", "119"), 0),
    ("What is 62 minus 49?", ("14", "11", "18", "13"), 3),
    ("Calculate 66 multiplied by 42.", ("2770", "2777", "2772", "2773"), 2),
    ("What is 5893 divided by 83?", ("76", "71", "72", "69"), 1),
    ("What is 17 percent of 100?", ("17", "27", "7", "37"), 0),
    ("What is 117 + 46?", ("164", "161", "168", "163"), 3),
    ("What is 209 minus 134?", ("73", "80", "75", "76"), 2),
    ("Calculate 14 multiplied by 21.", ("299", "294", "295", "292"), 1),
    ("What is 1550 divided by 31?", ("50", "60", "40", "70"), 0),
    ("What is 79 percent of 48?", ("38.92", "35.92", "42.92", "37.92"), 3),
    ("What is 65 + 25?", ("88", "95", "90", "91"), 2),
    ("What is 136 minus 82?", ("59", "54", "55", "52"), 1),
    ("Calculate 99 multiplied by 83.", ("8217", "8227", "8207", "8237"), 0),
    ("What is 3364 divided by 116?", ("30", "27", "34", "29"), 3),
    ("What is 58 percent of 133?", ("75.14", "82.14", "77.14", "78.14"), 2),
    ("What is 13 + 4?", ("22", "17", "18", "15"), 1),
    ("What is 63 minus 30?", ("33", "43", "23", "53"), 0),
    ("Calculate 47 multiplied by 62.", ("2915", "2912", "2919", "2914"), 3),
    ("What is 512 divided by 64?", ("6", "13", "8", "9"), 2),
    ("What is 37 percent of 81?", ("34.97", "29.97", "30.97", "27.97"), 1),
    ("What is 98 + 66?", ("164", "174", "154", "184"), 0),
    ("What is 127 minus 115?", ("13", "10", "17", "12"), 3),
    ("Calculate 132 multiplied by 41.", ("5410", "5417", "5412", "5413"), 2),
    ("What is 840 divided by 12?", ("75", "70", "71", "68"), 1),
    ("What is 16 percent of 29?", ("4.64", "14.64", "0", "24.64"), 0),
    ("What is 46 + 45?", ("92", "89", "96", "91"), 3),
    ("What is 137 minus 63?", ("72", "79", "74", "75"), 2),
    ("Calculate 80 multiplied by 20.", ("1605", "1600", "1601", "1598"), 1),
    ("What is 4753 divided by 97?", ("49", "59", "39", "69"), 0),
    ("What is 78 percent of 114?", ("89.92", "86.92", "93.92", "88.92"), 3),
    ("What is 131 + 24?", ("153", "160", "155", "156"), 2),
    ("What is 64 minus 11?", ("58", "53", "54", "51"), 1),
    ("Calculate 28 multiplied by 82.", ("2296", "2306", "2286", "2316"), 0),
    ("What is 1260 divided by 45?", ("29", "26", "33", "28"), 3),
    ("What is 57 percent of 62?", ("33.34", "40.34", "35.34", "36.34"), 2),
    ("What is 79 + 3?", ("87", "82", "83", "80"), 1),
    ("What is 128 minus 96?", ("32", "42", "22", "52"), 0),
    ("Calculate 113 multiplied by 61.", ("6894", "6891", "6898", "6893"), 3),
    ("What is 910 divided by 130?", ("5", "12", "7", "8"), 2),
    ("What is 36 percent of 147?", ("57.92", "52.92", "53.92", "50.92"), 1),
    ("What is 27 + 65?", ("92", "102", "82", "112"), 0),
    ("What is 55 minus 44?", ("12", "9", "16", "11"), 3),
    ("Calculate 61 multiplied by 40.", ("2438", "2445", "2440", "2441"), 2),
    ("What is 5382 divided by 78?", ("74", "69", "70", "67"), 1),
    ("What is 15 percent of 95?", ("14.25", "24.25", "4.25", "34.25"), 0),
    ("What is 112 + 44?", ("157", "154", "161", "156"), 3),
    ("What is 202 minus 129?", ("71", "78", "73", "74"), 2),
    ("Calculate 146 multiplied by 19.", ("2779", "2774", "2775", "2772"), 1),
    ("What is 1248 divided by 26?", ("48", "58", "38", "68"), 0),
    ("What is 77 percent of 43?", ("34.11", "31.11", "38.11", "33.11"), 3),
    ("What is 60 + 23?", ("81", "88", "83", "84"), 2),
    ("What is 129 minus 77?", ("57", "52", "53", "50"), 1),
    ("Calculate 94 multiplied by 81.", ("7614", "7624", "7604", "7634"), 0),
    ("What is 2997 divided by 111?", ("28", "25", "32", "27"), 3),
    ("What is 56 percent of 128?", ("69.68", "76.68", "71.68", "72.68"), 2),
    ("What is 145 + 85?", ("235", "230", "231", "228"), 1),
    ("What is 56 minus 25?", ("31", "41", "21", "51"), 0),
    ("Calculate 42 multiplied by 60.", ("2521", "2518", "2525", "2520"), 3),
    ("What is 354 divided by 59?", ("4", "11", "6", "7"), 2),
    ("What is 35 percent of 76?", ("31.6", "26.6", "27.6", "24.6"), 1),
    ("What is 93 + 64?", ("157", "167", "147", "177"), 0),
    ("What is 120 minus 110?", ("11", "8", "15", "10"), 3),
    ("Calculate 127 multiplied by 39.", ("4951", "4958", "4953", "4954"), 2),
    ("What is 9792 divided by 144?", ("73", "68", "69", "66"), 1),
    ("What is 14 percent of 24?", ("3.36", "13.36", "0", "23.36"), 0),
    ("What is 41 + 43?", ("85", "82", "89", "84"), 3),
    ("What is 130 minus 58?", ("70", "77", "72", "73"), 2),
    ("Calculate 75 multiplied by 18.", ("1355", "1350", "1351", "1348"), 1),
    ("What is 4324 divided by 92?", ("47", "57", "37", "67"), 0),
    ("What is 76 percent of 109?", ("83.84", "80.84", "87.84", "82.84"), 3),
    ("What is 126 + 22?", ("146", "153", "148", "149"), 2),
    ("What is 194 minus 143?", ("56", "51", "52", "49"), 1),
    ("Calculate 23 multiplied by 80.", ("1840", "1850", "1830", "1860"), 0),
    ("What is 1040 divided by 40?", ("27", "24", "31", "26"), 3),
    ("What is 55 percent of 57?", ("29.35", "36.35", "31.35", "32.35"), 2),
    ("What is 74 + 84?", ("163", "158", "159", "156"), 1),
    ("What is 121 minus 91?", ("30", "40", "20", "50"), 0),
    ("Calculate 108 multiplied by 59.", ("6373", "6370", "6377", "6372"), 3),
    ("What is 625 divided by 125?", ("3", "10", "5", "6"), 2),
    ("What is 34 percent of 142?", ("53.28", "48.28", "49.28", "46.28"), 1),
    ("What is 22 + 63?", ("85", "95", "75", "105"), 0),
    ("What is 48 minus 39?", ("10", "7", "14", "9"), 3),
    ("Calculate 56 multiplied by 38.", ("2126", "2133", "2128", "2129"), 2),
    ("What is 4891 divided by 73?", ("72", "67", "68", "65"), 1),
    ("What is 13 percent of 90?", ("11.7", "21.7", "1.6999999999999993", "31.7"), 0),
    ("What is 107 + 42?", ("150", "147", "154", "149"), 3),
    ("What is 195 minus 124?", ("69", "76", "71", "72"), 2),
    ("Calculate 141 multiplied by 17.", ("2402", "2397", "2398", "2395"), 1),
    ("What is 966 divided by 21?", ("46", "56", "36", "66"), 0),
    ("What is 75 percent of 38?", ("29.5", "26.5", "33.5", "28.5"), 3),
    ("What is 55 + 21?", ("74", "81", "76", "77"), 2),
    ("What is 122 minus 72?", ("55", "50", "51", "48"), 1),
    ("Calculate 89 multiplied by 79.", ("7031", "7041", "7021", "7051"), 0),
    ("What is 2650 divided by 106?", ("26", "23", "30", "25"), 3),
    ("What is 54 percent of 123?", ("64.42", "71.42", "66.42", "67.42"), 2),
    ("What is 140 + 83?", ("228", "223", "224", "221"), 1),
    ("What is 49 minus 20?", ("29", "39", "19", "49"), 0),
    ("Calculate 37 multiplied by 58.", ("2147", "2144", "2151", "2146"), 3),
    ("What is 216 divided by 54?", ("2", "9", "4", "5"), 2),
    ("What is 33 percent of 71?", ("28.43", "23.43", "24.43", "21.43"), 1),
    ("What is 88 + 62?", ("150", "160", "140", "170"), 0),
    ("What is 113 minus 105?", ("9", "6", "13", "8"), 3),
    ("Calculate 122 multiplied by 37.", ("4512", "4519", "4514", "4515"), 2),
    ("What is 9174 divided by 139?", ("71", "66", "67", "64"), 1),
    ("What is 12 percent of 19?", ("2.28", "12.28", "0", "22.28"), 0),
    ("What is 36 + 41?", ("78", "75", "82", "77"), 3),
    ("What is 123 minus 53?", ("68", "75", "70", "71"), 2),
    ("Calculate 70 multiplied by 16.", ("1125", "1120", "1121", "1118"), 1),
    ("What is 3915 divided by 87?", ("45", "55", "35", "65"), 0),
    ("What is 74 percent of 104?", ("77.96", "74.96", "81.96", "76.96"), 3),
    ("What is 121 + 20?", ("139", "146", "141", "142"), 2),
    ("What is 187 minus 138?", ("54", "49", "50", "47"), 1),
    ("Calculate 18 multiplied by 78.", ("1404", "1414", "1394", "1424"), 0),
    ("What is 840 divided by 35?", ("25", "22", "29", "24"), 3),
    ("What is 53 percent of 52?", ("25.56", "32.56", "27.56", "28.56"), 2),
    ("What is 69 + 82?", ("156", "151", "152", "149"), 1),
    ("What is 114 minus 86?", ("28", "38", "18", "48"), 0),
    ("Calculate 103 multiplied by 57.", ("5872", "5869", "5876", "5871"), 3),
    ("What is 360 divided by 120?", ("1", "8", "3", "4"), 2),
    ("What is 32 percent of 137?", ("48.84", "43.84", "44.84", "41.84"), 1),
    ("What is 17 + 61?", ("78", "88", "68", "98"), 0),
    ("What is 41 minus 34?", ("8", "5", "12", "7"), 3),
    ("Calculate 51 multiplied by 36.", ("1834", "1841", "1836", "1837"), 2),
    ("What is 4420 divided by 68?", ("70", "65", "66", "63"), 1),
    ("What is 11 percent of 85?", ("9.35", "19.35", "0", "29.35"), 0),
    ("What is 102 + 40?", ("143", "140", "147", "142"), 3),
    ("What is 188 minus 119?", ("67", "74", "69", "70"), 2),
    ("Calculate 136 multiplied by 15.", ("2045", "2040", "2041", "2038"), 1),
    ("What is 704 divided by 16?", ("44", "54", "34", "64"), 0),
    ("What is 73 percent of 33?", ("25.09", "22.09", "29.09", "24.09"), 3),
    ("What is 50 + 19?", ("67", "74", "69", "70"), 2),
    ("What is 115 minus 67?", ("53", "48", "49", "46"), 1),
    ("Calculate 84 multiplied by 77.", ("6468", "6478", "6458", "6488"), 0),
    ("What is 2323 divided by 101?", ("24", "21", "28", "23"), 3),
    ("What is 52 percent of 118?", ("59.36", "66.36", "61.36", "62.36"), 2),
    ("What is 135 + 81?", ("221", "216", "217", "214"), 1),
    ("What is 42 minus 15?", ("27", "37", "17", "47"), 0),
    ("Calculate 32 multiplied by 56.", ("1793", "1790", "1797", "1792"), 3),
    ("What is 4165 divided by 49?", ("83", "90", "85", "86"), 2),
    ("What is 31 percent of 66?", ("25.46", "20.46", "21.46", "18.46"), 1),
    ("What is 83 + 60?", ("143", "153", "133", "163"), 0),
    ("What is 106 minus 100?", ("7", "4", "11", "6"), 3),
    ("Calculate 117 multiplied by 35.", ("4093", "4100", "4095", "4096"), 2),
    ("What is 8576 divided by 134?", ("69", "64", "65", "62"), 1),
    ("What is 10 percent of 14?", ("1.4", "11.4", "0", "21.4"), 0),
    ("What is 31 + 39?", ("71", "68", "75", "70"), 3),
    ("What is 116 minus 48?", ("66", "73", "68", "69"), 2),
    ("Calculate 65 multiplied by 14.", ("915", "910", "911", "908"), 1),
    ("What is 3526 divided by 82?", ("43", "53", "33", "63"), 0),
    ("What is 72 percent of 99?", ("72.28", "69.28", "76.28", "71.28"), 3),
    ("What is 116 + 18?", ("132", "139", "134", "135"), 2),
    ("What is 180 minus 133?", ("52", "47", "48", "45"), 1),
    ("Calculate 13 multiplied by 76.", ("988", "998", "978", "1008"), 0),
    ("What is 660 divided by 30?", ("23", "20", "27", "22"), 3),
    ("What is 51 percent of 47?", ("21.97", "28.97", "23.97", "24.97"), 2),
    ("What is 64 + 80?", ("149", "144", "145", "142"), 1),
    ("What is 107 minus 81?", ("26", "36", "16", "46"), 0),
    ("Calculate 98 multiplied by 55.", ("5391", "5388", "5395", "5390"), 3),
    ("What is 9660 divided by 115?", ("82", "89", "84", "85"), 2),
    ("What is 30 percent of 132?", ("44.6", "39.6", "40.6", "37.6"), 1),
    ("What is 12 + 59?", ("71", "81", "61", "91"), 0),
    ("What is 34 minus 29?", ("6", "3", "10", "5"), 3),
    ("Calculate 46 multiplied by 34.", ("1562", "1569", "1564", "1565"), 2),
    ("What is 3969 divided by 63?", ("68", "63", "64", "61"), 1),
    ("What is 9 percent of 80?", ("7.2", "17.2", "0", "27.2"), 0),
    ("What is 97 + 38?", ("136", "133", "140", "135"), 3),
    ("What is 181 minus 114?", ("65", "72", "67", "68"), 2),
    ("Calculate 131 multiplied by 13.", ("1708", "1703", "1704", "1701"), 1),
    ("What is 462 divided by 11?", ("42", "52", "32", "62"), 0),
    ("What is 71 percent of 28?", ("20.88", "17.88", "24.88", "19.88"), 3),
    ("What is 45 + 17?", ("60", "67", "62", "63"), 2),
    ("What is 108 minus 62?", ("51", "46", "47", "44"), 1),
    ("Calculate 79 multiplied by 75.", ("5925", "5935", "5915", "5945"), 0),
    ("What is 2016 divided by 96?", ("22", "19", "26", "21"), 3),
    ("What is 50 percent of 113?", ("54.5", "61.5", "56.5", "57.5"), 2),
    ("What is 130 + 79?", ("214", "209", "210", "207"), 1),
    ("What is 172 minus 147?", ("25", "35", "15", "45"), 0),
    ("Calculate 27 multiplied by 54.", ("1459", "1456", "1463", "1458"), 3),
    ("What is 3652 divided by 44?", ("81", "88", "83", "84"), 2),
    ("What is 29 percent of 61?", ("22.69", "17.69", "18.69", "15.690000000000001"), 1),
    ("What is 78 + 58?", ("136", "146", "126", "156"), 0),
    ("What is 99 minus 95?", ("5", "2", "9", "4"), 3),
    ("Calculate 112 multiplied by 33.", ("3694", "3701", "3696", "3697"), 2),
    ("What is 7998 divided by 129?", ("67", "62", "63", "60"), 1),
    ("What is 8 percent of 146?", ("11.68", "21.68", "1.6799999999999997", "31.68"), 0),
    ("What is 26 + 37?", ("64", "61", "68", "63"), 3),
    ("What is 109 minus 43?", ("64", "71", "66", "67"), 2),
    ("Calculate 60 multiplied by 12.", ("725", "720", "721", "718"), 1),
    ("What is 3157 divided by 77?", ("41", "51", "31", "61"), 0),
    ("What is 70 percent of 94?", ("66.8", "63.8", "70.8", "65.8"), 3),
    ("What is 111 + 16?", ("125", "132", "127", "128"), 2),
    ("What is 173 minus 128?", ("50", "45", "46", "43"), 1),
    ("Calculate 145 multiplied by 74.", ("10730", "10740", "10720", "10750"), 0),
    ("What is 500 divided by 25?", ("21", "18", "25", "20"), 3),
    ("What is 49 percent of 42?", ("18.58", "25.58", "20.58", "21.58"), 2),
    ("What is 59 + 78?", ("142", "137", "138", "135"), 1),
    ("What is 100 minus 76?", ("24", "34", "14", "44"), 0),
    ("Calculate 93 multiplied by 53.", ("4930", "4927", "4934", "4929"), 3),
    ("What is 9020 divided by 110?", ("80", "87", "82", "83"), 2),
    ("What is 28 percent of 127?", ("40.56", "35.56", "36.56", "33.56"), 1),
    ("What is 144 + 57?", ("201", "211", "191", "221"), 0),
    ("What is 27 minus 24?", ("4", "1", "8", "3"), 3),
    ("Calculate 41 multiplied by 32.", ("1310", "1317", "1312", "1313"), 2),
    ("What is 3538 divided by 58?", ("66", "61", "62", "59"), 1),
    ("What is 7 percent of 75?", ("5.25", "15.25", "0", "25.25"), 0),
    ("What is 92 + 36?", ("129", "126", "133", "128"), 3),
    ("What is 174 minus 109?", ("63", "70", "65", "66"), 2),
    ("Calculate 126 multiplied by 11.", ("1391", "1386", "1387", "1384"), 1),
    ("What is 5720 divided by 143?", ("40", "50", "30", "60"), 0),
    ("What is 69 percent of 23?", ("16.869999999999997", "13.87", "20.869999999999997", "15.87"), 3),
    ("What is 40 + 15?", ("53", "60", "55", "56"), 2),
    ("What is 101 minus 57?", ("49", "44", "45", "42"), 1),
    ("Calculate 74 multiplied by 73.", ("5402", "5412", "5392", "5422"), 0),
    ("What is 1729 divided by 91?", ("20", "17", "24", "19"), 3),
    ("What is 48 percent of 108?", ("49.84", "56.84", "51.84", "52.84"), 2),
    ("What is 125 + 77?", ("207", "202", "203", "200"), 1),
    ("What is 165 minus 142?", ("23", "33", "13", "43"), 0),
    ("Calculate 22 multiplied by 52.", ("1145", "1142", "1149", "1144"), 3),
    ("What is 3159 divided by 39?", ("79", "86", "81", "82"), 2),
    ("What is 27 percent of 56?", ("20.119999999999997", "15.12", "16.119999999999997", "13.12"), 1),
    ("What is 73 + 56?", ("129", "139", "119", "149"), 0),
    ("What is 175 minus 90?", ("86", "83", "90", "85"), 3),
    ("Calculate 107 multiplied by 31.", ("3315", "3322", "3317", "3318"), 2),
    ("What is 7440 divided by 124?", ("65", "60", "61", "58"), 1),
    ("What is 6 percent of 141?", ("8.46", "18.46", "0", "28.46"), 0),
    ("What is 21 + 35?", ("57", "54", "61", "56"), 3),
    ("What is 102 minus 38?", ("62", "69", "64", "65"), 2),
    ("Calculate 55 multiplied by 10.", ("555", "550", "551", "548"), 1),
    ("What is 2808 divided by 72?", ("39", "49", "29", "59"), 0),
    ("What is 68 percent of 89?", ("61.52", "58.52", "65.52000000000001", "60.52"), 3),
    ("What is 106 + 14?", ("118", "125", "120", "121"), 2),
    ("What is 166 minus 123?", ("48", "43", "44", "41"), 1),
    ("Calculate 140 multiplied by 72.", ("10080", "10090", "10070", "10100"), 0),
    ("What is 360 divided by 20?", ("19", "16", "23", "18"), 3),
    ("What is 47 percent of 37?", ("15.39", "22.39", "17.39", "18.39"), 2),
    ("What is 54 + 76?", ("135", "130", "131", "128"), 1),
    ("What is 93 minus 71?", ("22", "32", "12", "42"), 0),
    ("Calculate 88 multiplied by 51.", ("4489", "4486", "4493", "4488"), 3),
    ("What is 8400 divided by 105?", ("78", "85", "80", "81"), 2),
    ("What is 26 percent of 122?", ("36.72", "31.72", "32.72", "29.72"), 1),
    ("What is 139 + 55?", ("194", "204", "184", "214"), 0),
    ("What is 103 minus 19?", ("85", "82", "89", "84"), 3),
    ("Calculate 36 multiplied by 30.", ("1078", "1085", "1080", "1081"), 2),
    ("What is 3127 divided by 53?", ("64", "59", "60", "57"), 1),
    ("What is 5 percent of 70?", ("3.5", "13.5", "0", "23.5"), 0),
    ("What is 87 + 34?", ("122", "119", "126", "121"), 3),
    ("What is 167 minus 104?", ("61", "68", "63", "64"), 2),
    ("Calculate 121 multiplied by 9.", ("1094", "1089", "1090", "1087"), 1),
    ("What is 5244 divided by 138?", ("38", "48", "28", "58"), 0),
    ("What is 67 percent of 18?", ("13.06", "10.06", "17.060000000000002", "12.06"), 3),
    ("What is 35 + 13?", ("46", "53", "48", "49"), 2),
    ("What is 94 minus 52?", ("47", "42", "43", "40"), 1),
    ("Calculate 69 multiplied by 71.", ("4899", "4909", "4889", "4919"), 0),
    ("What is 1462 divided by 86?", ("18", "15", "22", "17"), 3),
    ("What is 46 percent of 103?", ("45.38", "52.38", "47.38", "48.38"), 2),
    ("What is 120 + 75?", ("200", "195", "196", "193"), 1),
    ("What is 158 minus 137?", ("21", "31", "11", "41"), 0),
    ("Calculate 17 multiplied by 50.", ("851", "848", "855", "850"), 3),
    ("What is 2686 divided by 34?", ("77", "84", "79", "80"), 2),
    ("What is 25 percent of 51?", ("17.75", "12.75", "13.75", "10.75"), 1),
    ("What is 68 + 54?", ("122", "132", "112", "142"), 0),
    ("What is 168 minus 85?", ("84", "81", "88", "83"), 3),
    ("Calculate 102 multiplied by 29.", ("2956", "2963", "2958", "2959"), 2),
    ("What is 6902 divided by 119?", ("63", "58", "59", "56"), 1),
    ("What is 4 percent of 136?", ("5.44", "15.440000000000001", "0", "25.44"), 0),
    ("What is 16 + 33?", ("50", "47", "54", "49"), 3),
    ("What is 95 minus 33?", ("60", "67", "62", "63"), 2),
    ("Calculate 50 multiplied by 8.", ("405", "400", "401", "398"), 1),
    ("What is 2479 divided by 67?", ("37", "47", "27", "57"), 0),
    ("What is 66 percent of 84?", ("56.44", "53.44", "60.44", "55.44"), 3),
    ("What is 101 + 12?", ("111", "118", "113", "114"), 2),
    ("What is 159 minus 118?", ("46", "41", "42", "39"), 1),
    ("Calculate 135 multiplied by 70.", ("9450", "9460", "9440", "9470"), 0),
    ("What is 240 divided by 15?", ("17", "14", "21", "16"), 3),
    ("What is 45 percent of 32?", ("12.4", "19.4", "14.4", "15.4"), 2),
    ("What is 49 + 74?", ("128", "123", "124", "121"), 1),
    ("What is 86 minus 66?", ("20", "30", "10", "40"), 0),
    ("Calculate 83 multiplied by 49.", ("4068", "4065", "4072", "4067"), 3),
    ("What is 7800 divided by 100?", ("76", "83", "78", "79"), 2),
    ("What is 24 percent of 117?", ("33.08", "28.08", "29.08", "26.08"), 1),
    ("What is 134 + 53?", ("187", "197", "177", "207"), 0),
    ("What is 96 minus 14?", ("83", "80", "87", "82"), 3),
    ("Calculate 31 multiplied by 28.", ("866", "873", "868", "869"), 2),
    ("What is 2736 divided by 48?", ("62", "57", "58", "55"), 1),
    ("What is 3 percent of 65?", ("1.95", "11.95", "0", "21.95"), 0),
    ("What is 82 + 32?", ("115", "112", "119", "114"), 3),
    ("What is 160 minus 99?", ("59", "66", "61", "62"), 2),
    ("Calculate 116 multiplied by 7.", ("817", "812", "813", "810"), 1),
    ("What is 4788 divided by 133?", ("36", "46", "26", "56"), 0),
    ("What is 65 percent of 13?", ("9.45", "6.449999999999999", "13.45", "8.45"), 3),
    ("What is 30 + 11?", ("39", "46", "41", "42"), 2),
    ("What is 87 minus 47?", ("45", "40", "41", "38"), 1),
    ("Calculate 64 multiplied by 69.", ("4416", "4426", "4406", "4436"), 0),
    ("What is 1215 divided by 81?", ("16", "13", "20", "15"), 3),
    ("What is 44 percent of 98?", ("41.12", "48.12", "43.12", "44.12"), 2),
    ("What is 115 + 73?", ("193", "188", "189", "186"), 1),
    ("What is 151 minus 132?", ("19", "29", "9", "39"), 0),
    ("Calculate 12 multiplied by 48.", ("577", "574", "581", "576"), 3),
    ("What is 2233 divided by 29?", ("75", "82", "77", "78"), 2),
    ("What is 23 percent of 46?", ("15.58", "10.58", "11.58", "8.58"), 1),
    ("What is 63 + 52?", ("115", "125", "105", "135"), 0),
    ("What is 161 minus 80?", ("82", "79", "86", "81"), 3),
    ("Calculate 97 multiplied by 27.", ("2617", "2624", "2619", "2620"), 2),
    ("What is 6384 divided by 114?", ("61", "56", "57", "54"), 1),
    ("What is 85 percent of 131?", ("111.35", "121.35", "101.35", "131.35"), 0),
    ("What is 11 + 31?", ("43", "40", "47", "42"), 3),
    ("What is 88 minus 28?", ("58", "65", "60", "61"), 2),
    ("Calculate 45 multiplied by 6.", ("275", "270", "271", "268"), 1),
    ("What is 2170 divided by 62?", ("35", "45", "25", "55"), 0),
    ("What is 64 percent of 79?", ("51.56", "48.56", "55.56", "50.56"), 3),
    ("What is 96 + 10?", ("104", "111", "106", "107"), 2),
    ("What is 152 minus 113?", ("44", "39", "40", "37"), 1),
    ("Calculate 130 multiplied by 68.", ("8840", "8850", "8830", "8860"), 0),
    ("What is 2058 divided by 147?", ("15", "12", "19", "14"), 3),
    ("What is 43 percent of 27?", ("9.61", "16.61", "11.61", "12.61"), 2),
    ("What is 44 + 72?", ("121", "116", "117", "114"), 1),
    ("What is 79 minus 61?", ("18", "28", "8", "38"), 0),
    ("Calculate 78 multiplied by 47.", ("3667", "3664", "3671", "3666"), 3),
    ("What is 7220 divided by 95?", ("74", "81", "76", "77"), 2),
    ("What is 22 percent of 112?", ("29.64", "24.64", "25.64", "22.64"), 1),
    ("What is 129 + 51?", ("180", "190", "170", "200"), 0),
    ("What is 226 minus 146?", ("81", "78", "85", "80"), 3),
    ("Calculate 26 multiplied by 26.", ("674", "681", "676", "677"), 2),
    ("What is 2365 divided by 43?", ("60", "55", "56", "53"), 1),
    ("What is 84 percent of 60?", ("50.4", "60.4", "40.4", "70.4"), 0),
    ("What is 77 + 30?", ("108", "105", "112", "107"), 3),
    ("What is 153 minus 94?", ("57", "64", "59", "60"), 2),
    ("Calculate 111 multiplied by 5.", ("560", "555", "556", "553"), 1),
    ("What is 4352 divided by 128?", ("34", "44", "24", "54"), 0),
    ("What is 63 percent of 145?", ("92.35", "89.35", "96.35", "91.35"), 3),
    ("What is 25 + 9?", ("32", "39", "34", "35"), 2),
    ("What is 80 minus 42?", ("43", "38", "39", "36"), 1),
    ("Calculate 59 multiplied by 67.", ("3953", "3963", "3943", "3973"), 0),
    ("What is 988 divided by 76?", ("14", "11", "18", "13"), 3),
    ("What is 42 percent of 93?", ("37.06", "44.06", "39.06", "40.06"), 2),
    ("What is 110 + 71?", ("186", "181", "182", "179"), 1),
    ("What is 144 minus 127?", ("17", "27", "7", "37"), 0),
    ("Calculate 144 multiplied by 46.", ("6625", "6622", "6629", "6624"), 3),
    ("What is 1800 divided by 24?", ("73", "80", "75", "76"), 2),
    ("What is 21 percent of 41?", ("13.61", "8.61", "9.61", "6.609999999999999"), 1),
    ("What is 58 + 50?", ("108", "118", "98", "128"), 0),
    ("What is 154 minus 75?", ("80", "77", "84", "79"), 3),
    ("Calculate 92 multiplied by 25.", ("2298", "2305", "2300", "2301"), 2),
    ("What is 5886 divided by 109?", ("59", "54", "55", "52"), 1),
    ("What is 83 percent of 126?", ("104.58", "114.58", "94.58", "124.58"), 0),
    ("What is 143 + 29?", ("173", "170", "177", "172"), 3),
    ("What is 81 minus 23?", ("56", "63", "58", "59"), 2),
    ("Calculate 40 multiplied by 4.", ("165", "160", "161", "158"), 1),
    ("What is 1881 divided by 57?", ("33", "43", "23", "53"), 0),
    ("What is 62 percent of 74?", ("46.88", "43.88", "50.88", "45.88"), 3),
    ("What is 91 + 8?", ("97", "104", "99", "100"), 2),
    ("What is 145 minus 108?", ("42", "37", "38", "35"), 1),
    ("Calculate 125 multiplied by 66.", ("8250", "8260", "8240", "8270"), 0),
    ("What is 1704 divided by 142?", ("13", "10", "17", "12"), 3),
    ("What is 41 percent of 22?", ("7.02", "14.02", "9.02", "10.02"), 2),
    ("What is 39 + 70?", ("114", "109", "110", "107"), 1),
    ("What is 72 minus 56?", ("16", "26", "6", "36"), 0),
    ("Calculate 73 multiplied by 45.", ("3286", "3283", "3290", "3285"), 3),
    ("What is 6660 divided by 90?", ("72", "79", "74", "75"), 2),
    ("What is 20 percent of 107?", ("26.4", "21.4", "22.4", "19.4"), 1),
    ("What is 124 + 49?", ("173", "183", "163", "193"), 0),
    ("What is 219 minus 141?", ("79", "76", "83", "78"), 3),
    ("Calculate 21 multiplied by 24.", ("502", "509", "504", "505"), 2),
    ("What is 2014 divided by 38?", ("58", "53", "54", "51"), 1),
    ("What is 82 percent of 55?", ("45.1", "55.1", "35.1", "65.1"), 0),
    ("What is 72 + 28?", ("101", "98", "105", "100"), 3),
    ("What is 146 minus 89?", ("55", "62", "57", "58"), 2),
    ("Calculate 106 multiplied by 3.", ("323", "318", "319", "316"), 1),
    ("What is 3936 divided by 123?", ("32", "42", "22", "52"), 0),
    ("What is 61 percent of 140?", ("86.4", "83.4", "90.4", "85.4"), 3),
    ("What is 20 + 7?", ("25", "32", "27", "28"), 2),
    ("What is 73 minus 37?", ("41", "36", "37", "34"), 1),
    ("Calculate 54 multiplied by 65.", ("3510", "3520", "3500", "3530"), 0),
    ("What is 781 divided by 71?", ("12", "9", "16", "11"), 3),
    ("What is 40 percent of 88?", ("33.2", "40.2", "35.2", "36.2"), 2),
    ("What is 105 + 69?", ("179", "174", "175", "172"), 1),
    ("What is 137 minus 122?", ("15", "25", "5", "35"), 0),
    ("Calculate 139 multiplied by 44.", ("6117", "6114", "6121", "6116"), 3),
    ("What is 1387 divided by 19?", ("71", "78", "73", "74"), 2),
    ("What is 19 percent of 36?", ("11.84", "6.84", "7.84", "4.84"), 1),
    ("What is 53 + 48?", ("101", "111", "91", "121"), 0),
    ("What is 147 minus 70?", ("78", "75", "82", "77"), 3),
    ("Calculate 87 multiplied by 23.", ("1999", "2006", "2001", "2002"), 2),
    ("What is 5408 divided by 104?", ("57", "52", "53", "50"), 1),
    ("What is 81 percent of 121?", ("98.01", "108.01", "88.01", "118.01"), 0),
    ("What is 138 + 27?", ("166", "163", "170", "165"), 3),
    ("What is 74 minus 18?", ("54", "61", "56", "57"), 2),
    ("Calculate 35 multiplied by 85.", ("2980", "2975", "2976", "2973"), 1),
    ("What is 1612 divided by 52?", ("31", "41", "21", "51"), 0),
    ("What is 60 percent of 69?", ("42.4", "39.4", "46.4", "41.4"), 3),
    ("What is 86 + 6?", ("90", "97", "92", "93"), 2),
    ("What is 138 minus 103?", ("40", "35", "36", "33"), 1),
    ("Calculate 120 multiplied by 64.", ("7680", "7690", "7670", "7700"), 0),
    ("What is 1370 divided by 137?", ("11", "8", "15", "10"), 3),
    ("What is 39 percent of 17?", ("4.63", "11.629999999999999", "6.63", "7.63"), 2),
    ("What is 34 + 68?", ("107", "102", "103", "100"), 1),
    ("What is 65 minus 51?", ("14", "24", "4", "34"), 0),
    ("Calculate 68 multiplied by 43.", ("2925", "2922", "2929", "2924"), 3),
    ("What is 6120 divided by 85?", ("70", "77", "72", "73"), 2),
    ("What is 18 percent of 102?", ("23.36", "18.36", "19.36", "16.36"), 1),
    ("What is 119 + 47?", ("166", "176", "156", "186"), 0),
    ("What is 212 minus 136?", ("77", "74", "81", "76"), 3),
    ("Calculate 16 multiplied by 22.", ("350", "357", "352", "353"), 2),
    ("What is 1683 divided by 33?", ("56", "51", "52", "49"), 1),
    ("What is 80 percent of 50?", ("40", "50", "30", "60"), 0),
    ("What is 67 + 26?", ("94", "91", "98", "93"), 3),
    ("What is 139 minus 84?", ("53", "60", "55", "56"), 2),
    ("Calculate 101 multiplied by 84.", ("8489", "8484", "8485", "8482"), 1),
    ("What is 3540 divided by 118?", ("30", "40", "20", "50"), 0),
    ("What is 59 percent of 135?", ("80.65", "77.65", "84.65", "79.65"), 3),
    ("What is 15 + 5?", ("18", "25", "20", "21"), 2),
    ("What is 66 minus 32?", ("39", "34", "35", "32"), 1),
    ("Calculate 49 multiplied by 63.", ("3087", "3097", "3077", "3107"), 0),
    ("What is 594 divided by 66?", ("10", "7", "14", "9"), 3),
    ("What is 38 percent of 83?", ("29.54", "36.54", "31.54", "32.54"), 2),
    ("What is 100 + 67?", ("172", "167", "168", "165"), 1),
    ("What is 130 minus 117?", ("13", "23", "3", "33"), 0),
    ("Calculate 134 multiplied by 42.", ("5629", "5626", "5633", "5628"), 3),
    ("What is 994 divided by 14?", ("69", "76", "71", "72"), 2),
    ("What is 17 percent of 31?", ("10.27", "5.27", "6.27", "3.2699999999999996"), 1),
    ("What is 48 + 46?", ("94", "104", "84", "114"), 0),
    ("What is 140 minus 65?", ("76", "73", "80", "75"), 3),
    ("Calculate 82 multiplied by 21.", ("1720", "1727", "1722", "1723"), 2),
    ("What is 4950 divided by 99?", ("55", "50", "51", "48"), 1),
    ("What is 79 percent of 116?", ("91.64", "101.64", "81.64", "111.64"), 0),
    ("What is 133 + 25?", ("159", "156", "163", "158"), 3),
    ("What is 67 minus 13?", ("52", "59", "54", "55"), 2),
    ("Calculate 30 multiplied by 83.", ("2495", "2490", "2491", "2488"), 1),
    ("What is 1363 divided by 47?", ("29", "39", "19", "49"), 0),
    ("What is 58 percent of 64?", ("38.12", "35.12", "42.12", "37.12"), 3),
    ("What is 81 + 4?", ("83", "90", "85", "86"), 2),
    ("What is 131 minus 98?", ("38", "33", "34", "31"), 1),
    ("Calculate 115 multiplied by 62.", ("7130", "7140", "7120", "7150"), 0),
    ("What is 1056 divided by 132?", ("9", "6", "13", "8"), 3),
    ("What is 37 percent of 12?", ("2.4400000000000004", "9.440000000000001", "4.44", "5.44"), 2),
    ("What is 29 + 66?", ("100", "95", "96", "93"), 1),
    ("What is 58 minus 46?", ("12", "22", "2", "32"), 0),
    ("Calculate 63 multiplied by 41.", ("2584", "2581", "2588", "2583"), 3),
    ("What is 5600 divided by 80?", ("68", "75", "70", "71"), 2),
    ("What is 16 percent of 97?", ("20.52", "15.52", "16.52", "13.52"), 1),
    ("What is 114 + 45?", ("159", "169", "149", "179"), 0),
    ("What is 205 minus 131?", ("75", "72", "79", "74"), 3),
    ("Calculate 11 multiplied by 20.", ("218", "225", "220", "221"), 2),
    ("What is 1372 divided by 28?", ("54", "49", "50", "47"), 1),
    ("What is 78 percent of 45?", ("35.1", "45.1", "25.1", "55.1"), 0),
    ("What is 62 + 24?", ("87", "84", "91", "86"), 3),
    ("What is 132 minus 79?", ("51", "58", "53", "54"), 2),
    ("Calculate 96 multiplied by 82.", ("7877", "7872", "7873", "7870"), 1),
    ("What is 3164 divided by 113?", ("28", "38", "18", "48"), 0),
    ("What is 57 percent of 130?", ("75.1", "72.1", "79.1", "74.1"), 3),
    ("What is 147 + 3?", ("148", "155", "150", "151"), 2),
    ("What is 59 minus 27?", ("37", "32", "33", "30"), 1),
    ("Calculate 44 multiplied by 61.", ("2684", "2694", "2674", "2704"), 0),
    ("What is 427 divided by 61?", ("8", "5", "12", "7"), 3),
    ("What is 36 percent of 78?", ("26.08", "33.08", "28.08", "29.08"), 2),
    ("What is 95 + 65?", ("165", "160", "161", "158"), 1),
    ("What is 123 minus 112?", ("11", "21", "1", "31"), 0),
    ("Calculate 129 multiplied by 40.", ("5161", "5158", "5165", "5160"), 3),
    ("What is 10074 divided by 146?", ("67", "74", "69", "70"), 2),
    ("What is 15 percent of 26?", ("8.9", "3.9", "4.9", "1.9"), 1),
    ("What is 43 + 44?", ("87", "97", "77", "107"), 0),
    ("What is 133 minus 60?", ("74", "71", "78", "73"), 3),
    ("Calculate 77 multiplied by 19.", ("1461", "1468", "1463", "1464"), 2),
    ("What is 4512 divided by 94?", ("53", "48", "49", "46"), 1),
    ("What is 77 percent of 111?", ("85.47", "95.47", "75.47", "105.47"), 0),
    ("What is 128 + 23?", ("152", "149", "156", "151"), 3),
    ("What is 197 minus 145?", ("50", "57", "52", "53"), 2),
    ("Calculate 25 multiplied by 81.", ("2030", "2025", "2026", "2023"), 1),
    ("What is 1134 divided by 42?", ("27", "37", "17", "47"), 0),
    ("What is 56 percent of 59?", ("34.04", "31.04", "38.04", "33.04"), 3),
    ("What is 76 + 85?", ("159", "166", "161", "162"), 2),
    ("What is 124 minus 93?", ("36", "31", "32", "29"), 1),
    ("Calculate 110 multiplied by 60.", ("6600", "6610", "6590", "6620"), 0),
    ("What is 762 divided by 127?", ("7", "4", "11", "6"), 3),
    ("What is 35 percent of 144?", ("48.4", "55.4", "50.4", "51.4"), 2),
    ("What is 24 + 64?", ("93", "88", "89", "86"), 1),
    ("What is 51 minus 41?", ("10", "20", "0", "30"), 0),
    ("Calculate 58 multiplied by 39.", ("2263", "2260", "2267", "2262"), 3),
    ("What is 5100 divided by 75?", ("66", "73", "68", "69"), 2),
    ("What is 14 percent of 92?", ("17.880000000000003", "12.88", "13.88", "10.88"), 1),
    ("What is 109 + 43?", ("152", "162", "142", "172"), 0),
    ("What is 198 minus 126?", ("73", "70", "77", "72"), 3),
    ("Calculate 143 multiplied by 18.", ("2572", "2579", "2574", "2575"), 2),
    ("What is 1081 divided by 23?", ("52", "47", "48", "45"), 1),
    ("What is 76 percent of 40?", ("30.4", "40.4", "20.4", "50.4"), 0),
    ("What is 57 + 22?", ("80", "77", "84", "79"), 3),
    ("What is 125 minus 74?", ("49", "56", "51", "52"), 2),
    ("Calculate 91 multiplied by 80.", ("7285", "7280", "7281", "7278"), 1),
    ("What is 2808 divided by 108?", ("26", "36", "16", "46"), 0),
    ("What is 55 percent of 125?", ("69.75", "66.75", "73.75", "68.75"), 3),
    ("What is 142 + 84?", ("224", "231", "226", "227"), 2),
    ("What is 52 minus 22?", ("35", "30", "31", "28"), 1),
    ("Calculate 39 multiplied by 59.", ("2301", "2311", "2291", "2321"), 0),
    ("What is 280 divided by 56?", ("6", "3", "10", "5"), 3),
    ("What is 34 percent of 73?", ("22.82", "29.82", "24.82", "25.82"), 2),
    ("What is 90 + 63?", ("158", "153", "154", "151"), 1),
    ("What is 116 minus 107?", ("9", "19", "0", "29"), 0),
    ("Calculate 124 multiplied by 38.", ("4713", "4710", "4717", "4712"), 3),
    ("What is 9447 divided by 141?", ("65", "72", "67", "68"), 2),
    ("What is 13 percent of 21?", ("7.73", "2.73", "3.73", "0.73"), 1),
    ("What is 38 + 42?", ("80", "90", "70", "100"), 0),
    ("What is 126 minus 55?", ("72", "69", "76", "71"), 3),
    ("Calculate 72 multiplied by 17.", ("1222", "1229", "1224", "1225"), 2),
    ("What is 4094 divided by 89?", ("51", "46", "47", "44"), 1),
    ("What is 75 percent of 106?", ("79.5", "89.5", "69.5", "99.5"), 0),
    ("What is 123 + 21?", ("145", "142", "149", "144"), 3),
    ("What is 190 minus 140?", ("48", "55", "50", "51"), 2),
    ("Calculate 20 multiplied by 79.", ("1585", "1580", "1581", "1578"), 1),
    ("What is 925 divided by 37?", ("25", "35", "15", "45"), 0),
    ("What is 54 percent of 54?", ("30.16", "27.16", "34.16", "29.16"), 3),
    ("What is 71 + 83?", ("152", "159", "154", "155"), 2),
    ("What is 117 minus 88?", ("34", "29", "30", "27"), 1),
    ("Calculate 105 multiplied by 58.", ("6090", "6100", "6080", "6110"), 0),
    ("What is 488 divided by 122?", ("5", "2", "9", "4"), 3),
    ("What is 33 percent of 139?", ("43.87", "50.87", "45.87", "46.87"), 2),
    ("What is 19 + 62?", ("86", "81", "82", "79"), 1),
    ("What is 44 minus 36?", ("8", "18", "0", "28"), 0),
    ("Calculate 53 multiplied by 37.", ("1962", "1959", "1966", "1961"), 3),
    ("What is 4620 divided by 70?", ("64", "71", "66", "67"), 2),
    ("What is 12 percent of 87?", ("15.44", "10.44", "11.44", "8.44"), 1),
    ("What is 104 + 41?", ("145", "155", "135", "165"), 0),
    ("What is 191 minus 121?", ("71", "68", "75", "70"), 3),
    ("Calculate 138 multiplied by 16.", ("2206", "2213", "2208", "2209"), 2),
    ("What is 810 divided by 18?", ("50", "45", "46", "43"), 1),
    ("What is 74 percent of 35?", ("25.9", "35.9", "15.899999999999999", "45.9"), 0),
    ("What is 52 + 20?", ("73", "70", "77", "72"), 3),
    ("What is 118 minus 69?", ("47", "54", "49", "50"), 2),
    ("Calculate 86 multiplied by 78.", ("6713", "6708", "6709", "6706"), 1),
    ("What is 2472 divided by 103?", ("24", "34", "14", "44"), 0),
    ("What is 53 percent of 120?", ("64.6", "61.6", "68.6", "63.6"), 3),
    ("What is 137 + 82?", ("217", "224", "219", "220"), 2),
    ("What is 45 minus 17?", ("33", "28", "29", "26"), 1),
    ("Calculate 34 multiplied by 57.", ("1938", "1948", "1928", "1958"), 0),
    ("What is 153 divided by 51?", ("4", "1", "8", "3"), 3),
    ("What is 32 percent of 68?", ("19.76", "26.76", "21.76", "22.76"), 2),
    ("What is 85 + 61?", ("151", "146", "147", "144"), 1),
    ("What is 109 minus 102?", ("7", "17", "0", "27"), 0),
    ("Calculate 119 multiplied by 36.", ("4285", "4282", "4289", "4284"), 3),
    ("What is 8840 divided by 136?", ("63", "70", "65", "66"), 2),
    ("What is 11 percent of 16?", ("6.76", "1.76", "2.76", "-0.24"), 1),
    ("What is 33 + 40?", ("73", "83", "63", "93"), 0),
    ("What is 119 minus 50?", ("70", "67", "74", "69"), 3),
    ("Calculate 67 multiplied by 15.", ("1003", "1010", "1005", "1006"), 2),
    ("What is 3696 divided by 84?", ("49", "44", "45", "42"), 1),
    ("What is 73 percent of 101?", ("73.73", "83.73", "63.730000000000004", "93.73"), 0),
    ("What is 118 + 19?", ("138", "135", "142", "137"), 3),
    ("What is 183 minus 135?", ("46", "53", "48", "49"), 2),
    ("Calculate 15 multiplied by 77.", ("1160", "1155", "1156", "1153"), 1),
    ("What is 736 divided by 32?", ("23", "33", "13", "43"), 0),
    ("What is 52 percent of 49?", ("26.48", "23.48", "30.48", "25.48"), 3),
    ("What is 66 + 81?", ("145", "152", "147", "148"), 2),
    ("What is 110 minus 83?", ("32", "27", "28", "25"), 1),
    ("Calculate 100 multiplied by 56.", ("5600", "5610", "5590", "5620"), 0),
    ("What is 9945 divided by 117?", ("86", "83", "90", "85"), 3),
    ("What is 31 percent of 134?", ("39.54", "46.54", "41.54", "42.54"), 2),
    ("What is 14 + 60?", ("79", "74", "75", "72"), 1),
    ("What is 37 minus 31?", ("6", "16", "0", "26"), 0),
    ("Calculate 48 multiplied by 35.", ("1681", "1678", "1685", "1680"), 3),
    ("What is 4160 divided by 65?", ("62", "69", "64", "65"), 2),
    ("What is 10 percent of 82?", ("13.2", "8.2", "9.2", "6.199999999999999"), 1),
    ("What is 99 + 39?", ("138", "148", "128", "158"), 0),
    ("What is 184 minus 116?", ("69", "66", "73", "68"), 3),
    ("Calculate 133 multiplied by 14.", ("1860", "1867", "1862", "1863"), 2),
    ("What is 559 divided by 13?", ("48", "43", "44", "41"), 1),
    ("What is 72 percent of 30?", ("21.6", "31.6", "11.600000000000001", "41.6"), 0),
    ("What is 47 + 18?", ("66", "63", "70", "65"), 3),
    ("What is 111 minus 64?", ("45", "52", "47", "48"), 2),
    ("Calculate 81 multiplied by 76.", ("6161", "6156", "6157", "6154"), 1),
    ("What is 2156 divided by 98?", ("22", "32", "12", "42"), 0),
    ("What is 51 percent of 115?", ("59.65", "56.65", "63.65", "58.65"), 3),
    ("What is 132 + 80?", ("210", "217", "212", "213"), 2),
    ("What is 38 minus 12?", ("31", "26", "27", "24"), 1),
    ("Calculate 29 multiplied by 55.", ("1595", "1605", "1585", "1615"), 0),
    ("What is 3864 divided by 46?", ("85", "82", "89", "84"), 3),
    ("What is 30 percent of 63?", ("16.9", "23.9", "18.9", "19.9"), 2),
    ("What is 80 + 59?", ("144", "139", "140", "137"), 1),
    ("What is 102 minus 97?", ("5", "15", "0", "25"), 0),
    ("Calculate 114 multiplied by 34.", ("3877", "3874", "3881", "3876"), 3),
    ("What is 8253 divided by 131?", ("61", "68", "63", "64"), 2),
    ("What is 9 percent of 11?", ("5.99", "0.99", "1.99", "-1.01"), 1),
    ("What is 28 + 38?", ("66", "76", "56", "86"), 0),
    ("What is 112 minus 45?", ("68", "65", "72", "67"), 3),
    ("Calculate 62 multiplied by 13.", ("804", "811", "806", "807"), 2),
    ("What is 3318 divided by 79?", ("47", "42", "43", "40"), 1),
    ("What is 71 percent of 96?", ("68.16", "78.16", "58.16", "88.16"), 0),
    ("What is 113 + 17?", ("131", "128", "135", "130"), 3),
    ("What is 176 minus 130?", ("44", "51", "46", "47"), 2),
    ("Calculate 147 multiplied by 75.", ("11030", "11025", "11026", "11023"), 1),
    ("What is 567 divided by 27?", ("21", "31", "11", "41"), 0),
    ("What is 50 percent of 44?", ("23", "20", "27", "22"), 3),
    ("What is 61 + 79?", ("138", "145", "140", "141"), 2),
    ("What is 103 minus 78?", ("30", "25", "26", "23"), 1),
    ("Calculate 95 multiplied by 54.", ("5130", "5140", "5120", "5150"), 0),
    ("What is 9296 divided by 112?", ("84", "81", "88", "83"), 3),
    ("What is 29 percent of 129?", ("35.41", "42.41", "37.41", "38.41"), 2),
    ("What is 146 + 58?", ("209", "204", "205", "202"), 1),
    ("What is 30 minus 26?", ("4", "14", "0", "24"), 0),
    ("Calculate 43 multiplied by 33.", ("1420", "1417", "1424", "1419"), 3),
    ("What is 3720 divided by 60?", ("60", "67", "62", "63"), 2),
    ("What is 8 percent of 77?", ("11.16", "6.16", "7.16", "4.16"), 1),
    ("What is 94 + 37?", ("131", "141", "121", "151"), 0),
    ("What is 177 minus 111?", ("67", "64", "71", "66"), 3),
    ("Calculate 128 multiplied by 12.", ("1534", "1541", "1536", "1537"), 2),
    ("What is 5945 divided by 145?", ("46", "41", "42", "39"), 1),
    ("What is 70 percent of 25?", ("17.5", "27.5", "7.5", "37.5"), 0),
    ("What is 42 + 16?", ("59", "56", "63", "58"), 3),
    ("What is 104 minus 59?", ("43", "50", "45", "46"), 2),
    ("Calculate 76 multiplied by 74.", ("5629", "5624", "5625", "5622"), 1),
    ("What is 1860 divided by 93?", ("20", "30", "10", "40"), 0),
    ("What is 49 percent of 110?", ("54.9", "51.9", "58.9", "53.9"), 3),
    ("What is 127 + 78?", ("203", "210", "205", "206"), 2),
    ("What is 168 minus 144?", ("29", "24", "25", "22"), 1),
    ("Calculate 24 multiplied by 53.", ("1272", "1282", "1262", "1292"), 0),
    ("What is 3362 divided by 41?", ("83", "80", "87", "82"), 3),
    ("What is 28 percent of 58?", ("14.239999999999998", "21.24", "16.24", "17.24"), 2),
    ("What is 75 + 57?", ("137", "132", "133", "130"), 1),
    ("What is 95 minus 92?", ("3", "13", "0", "23"), 0),
    ("Calculate 109 multiplied by 32.", ("3489", "3486", "3493", "3488"), 3),
    ("What is 7686 divided by 126?", ("59", "66", "61", "62"), 2),
    ("What is 7 percent of 143?", ("15.01", "10.01", "11.01", "8.01"), 1),
    ("What is 23 + 36?", ("59", "69", "49", "79"), 0),
)

def get_questions(limit=20):
    import random
    pool=list(QUESTIONS_EN)
    random.shuffle(pool)
    return pool[:max(1,min(100,int(limit)))]

def validate_question_bank():
    return [(i,"invalid") for i,(question,options,answer) in enumerate(QUESTIONS_EN) if not question or len(options)!=4 or len(set(options))!=4 or answer not in range(4)]

TRIVIA = QUESTIONS


# ===== INLINE: game_center.py =====
"""Lightweight, safe mini-games with persistent leaderboards."""
import random
import secrets
import discord
from discord import app_commands

DDL="""
CREATE TABLE IF NOT EXISTS gc_scores(
 guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,game TEXT NOT NULL,
 played INTEGER NOT NULL DEFAULT 0,wins INTEGER NOT NULL DEFAULT 0,points INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(guild_id,user_id,game)
);
CREATE TABLE IF NOT EXISTS gc_sessions(
 token TEXT PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
 game TEXT NOT NULL,payload JSONB NOT NULL,expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS gc_score_rank ON gc_scores(guild_id,game,points DESC);
"""

def register_game_center(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="oyun",description="Mini oyunlar ve oyun sıralaması")

    def score(guild_id,user_id,game,won,points):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO gc_scores(guild_id,user_id,game,played,wins,points) VALUES(%s,%s,%s,1,%s,%s) ON CONFLICT(guild_id,user_id,game) DO UPDATE SET played=gc_scores.played+1,wins=gc_scores.wins+EXCLUDED.wins,points=gc_scores.points+EXCLUDED.points",(guild_id,user_id,game,int(won),points))

    class TriviaView(discord.ui.View):
        def __init__(self,owner_id,question,options,answer):
            super().__init__(timeout=45)
            self.owner_id=owner_id; self.answer=answer; self.done=False
            for i,label in enumerate(options):
                button=discord.ui.Button(label=label,style=discord.ButtonStyle.secondary,row=i//2)
                button.callback=self.callback_for(i)
                self.add_item(button)
        def callback_for(self,index):
            async def callback(interaction):
                if interaction.user.id!=self.owner_id:
                    return await interaction.response.send_message("Bu soruyu başka biri başlattı.",ephemeral=True)
                if self.done: return await interaction.response.send_message("Bu tur tamamlandı.",ephemeral=True)
                self.done=True; won=index==self.answer
                score(interaction.guild_id,interaction.user.id,"trivia",won,10 if won else 0)
                for child in self.children: child.disabled=True
                result="✅ Doğru cevap! 10 puan kazandın." if won else f"❌ Doğru cevap: {self.children[self.answer].label}"
                await interaction.response.edit_message(content=result,view=self)
            return callback
        async def on_timeout(self):
            for child in self.children: child.disabled=True

    @group.command(name="bilgi",description="Genel kültür ve teknoloji sorusu çöz.")
    async def trivia(interaction:discord.Interaction):
        locale=str(interaction.locale).lower().split('-')[0]
        bank=QUESTIONS_AZ if locale=='az' else QUESTIONS_EN if locale=='en' else TRIVIA
        q,opts,answer=random.choice(bank)
        view=TriviaView(interaction.user.id,q,opts,answer)
        await interaction.response.send_message(f"🧠 **Soru:** {q}\n45 saniye içinde cevapla.",view=view,ephemeral=True)

    @group.command(name="sayi",description="1-100 arasındaki sayıyı tahmin et.")
    async def number(interaction:discord.Interaction,tahmin:app_commands.Range[int,1,100]):
        secret=random.randint(1,100)
        won=tahmin==secret
        points=20 if won else 0
        score(interaction.guild_id or 0,interaction.user.id,"number",won,points)
        if won: msg="🎯 Tam isabet! 20 puan kazandın."
        elif tahmin<secret: msg="Daha büyük bir sayı dene. Bu tur için puan verilmedi."
        else: msg="Daha küçük bir sayı dene. Bu tur için puan verilmedi."
        await interaction.response.send_message(msg,ephemeral=True)

    @group.command(name="tas_kagit_makas",description="Botla taş-kağıt-makas oyna.")
    async def rps(interaction:discord.Interaction,secim:str):
        choices={"taş":"taş","tas":"taş","kağıt":"kağıt","kagit":"kağıt","makas":"makas"}
        user=choices.get(secim.casefold())
        if not user: return await interaction.response.send_message("Taş, kağıt veya makas yaz.",ephemeral=True)
        bot=random.choice(["taş","kağıt","makas"])
        won=user!=bot and (user,bot) in {("taş","makas"),("kağıt","taş"),("makas","kağıt")}
        draw=user==bot
        score(interaction.guild_id or 0,interaction.user.id,"rps",won,5 if won else 1 if draw else 0)
        result="Berabere! 1 puan." if draw else "Kazandın! 5 puan." if won else "Bu turu bot kazandı."
        await interaction.response.send_message(f"Sen: **{user}** · Bot: **{bot}**\n{result}",ephemeral=True)

    @group.command(name="siralama",description="Oyun puanı sıralamasını göster.")
    async def leaderboard(interaction:discord.Interaction,oyun_adi:str="trivia"):
        if oyun_adi not in {"trivia","number","rps"}:
            return await interaction.response.send_message("Oyun adı trivia, number veya rps olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,points,wins,played FROM gc_scores WHERE guild_id=%s AND game=%s ORDER BY points DESC,wins DESC LIMIT 10",(interaction.guild_id or 0,oyun_adi))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bu oyunda henüz puan yok.",ephemeral=True)
        lines=[]
        for i,(uid,pts,wins,played) in enumerate(rows,1):
            member=interaction.guild.get_member(uid) if interaction.guild else None
            lines.append(f"**{i}.** {member.display_name if member else uid} — {pts} puan · {wins}/{played} galibiyet")
        await interaction.response.send_message("🏆 **"+oyun_adi+" sıralaması**\n"+"\n".join(lines))

    @group.command(name="istatistik",description="Oyun istatistiklerini göster.")
    async def stats(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT game,played,wins,points FROM gc_scores WHERE guild_id=%s AND user_id=%s ORDER BY points DESC",(interaction.guild_id or 0,target.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz oyun istatistiği yok.",ephemeral=True)
        embed=discord.Embed(title=f"🎮 {target.display_name} oyun istatistikleri",color=discord.Color.blurple())
        for game,played,wins,points in rows:
            embed.add_field(name=game,value=f"{points} puan\n{wins}/{played} galibiyet",inline=True)
        embed.set_thumbnail(url=target.display_avatar.url)
        await interaction.response.send_message(embed=embed)

    tree.add_command(group)
    return True


# ===== INLINE: game_extensions.py =====
"""Additional mini-games attached to the existing game command group."""
import random
import discord
from discord import app_commands

WORDS=("discord","python","community","friendship","developer","database","calendar","achievement","profile","festival","keyboard","galaxy","rainbow","library","challenge","creative","network","interface","function","variable","algorithm","message","channel","server","member","activity","leaderboard","economy","inventory","collection","bookmark","reminder","schedule","birthday","reaction","suggestion","poll","event","reward","streak")
RIDDLES=(
("Kanadı var uçamaz, sayfaları var konuşamaz. Nedir?","kitap"),
("Ne kadar çok alırsan o kadar büyür. Nedir?","çukur"),
("Her gün gelir ama asla bugün olmaz. Nedir?","yarın"),
("Dili vardır konuşmaz, yatağı vardır uyumaz. Nedir?","nehir"),
("Kırılmadan kullanılamayan şey nedir?","yumurta"),
("Şehirleri var evleri yok, nehirleri var suyu yok. Nedir?","harita"),
("Ne kadar kurursa o kadar ıslanır. Nedir?","havlu"),
("Bir odada dört köşe var, her köşede bir kedi. Kaç kedi?","dört"),
("Sana ait ama başkaları daha çok kullanır. Nedir?","adın"),
("Yükselir ama hiç aşağı inmez. Nedir?","yaş"),
)
def register_game_extensions(tree,client,db_cursor):
    group=tree.get_command("oyun")
    if group is None: raise RuntimeError("oyun komut grubu bulunamadı")
    @group.command(name="kelime",description="Karışık harflerden kelimeyi bul.")
    async def word_game(interaction:discord.Interaction):
        word=random.choice(WORDS)
        scrambled="".join(random.sample(word,len(word)))
        if scrambled==word: scrambled=scrambled[1:]+scrambled[0]
        view=WordAnswerView(interaction.user.id,word)
        await interaction.response.send_message(f"🔤 Bu harfleri düzelt: **{scrambled.upper()}**",view=view,ephemeral=True)
    @group.command(name="bilmece",description="Bir bilmece çöz.")
    async def riddle(interaction:discord.Interaction):
        question,answer=random.choice(RIDDLES)
        view=RiddleView(interaction.user.id,answer)
        await interaction.response.send_message(f"🧩 **Bilmece:** {question}\nYanıtını butona basarak gönder.",view=view,ephemeral=True)
    @group.command(name="zar",description="Bir veya iki zar at.")
    async def dice(interaction:discord.Interaction,zar_sayisi:app_commands.Range[int,1,2]=1):
        values=[random.randint(1,6) for _ in range(zar_sayisi)]
        total=sum(values)
        await interaction.response.send_message(f"🎲 {' + '.join(map(str,values))} = **{total}**",ephemeral=True)
    @group.command(name="yazi_tura",description="Yazı veya tura at.")
    async def coin(interaction:discord.Interaction):
        result=random.choice(("Yazı","Tura"))
        await interaction.response.send_message(f"🪙 Sonuç: **{result}**",ephemeral=True)
    @group.command(name="rastgele",description="Belirttiğin aralıktan rastgele sayı üret.")
    async def random_number(interaction:discord.Interaction,minimum:int,maximum:int):
        if minimum>=maximum or maximum-minimum>1000000:
            return await interaction.response.send_message("Geçerli ve en fazla 1.000.000 genişliğinde aralık gir.",ephemeral=True)
        await interaction.response.send_message(f"🎯 Sonuç: **{random.randint(minimum,maximum)}**",ephemeral=True)
    return True

class WordAnswerView(discord.ui.View):
    def __init__(self,owner_id,answer):
        super().__init__(timeout=45)
        self.owner_id=owner_id
        self.answer=answer
    @discord.ui.button(label="Cevap ver",style=discord.ButtonStyle.primary)
    async def answer_button(self,interaction,button):
        modal=WordAnswerModal(self.answer)
        await interaction.response.send_modal(modal)
    async def interaction_check(self,interaction):
        if interaction.user.id!=self.owner_id:
            await interaction.response.send_message("Bu oyunu yalnızca başlatan kişi oynayabilir.",ephemeral=True)
            return False
        return True

class WordAnswerModal(discord.ui.Modal,title="Kelime cevabı"):
    answer=discord.ui.TextInput(label="Kelime",max_length=40)
    def __init__(self,correct):
        super().__init__(timeout=60)
        self.correct=correct
    async def on_submit(self,interaction):
        if str(self.answer.value).strip().casefold()==self.correct:
            await interaction.response.send_message("🎉 Doğru bildin!",ephemeral=True)
        else:
            await interaction.response.send_message(f"Bu sefer olmadı. Doğru kelime: **{self.correct}**",ephemeral=True)

class RiddleView(discord.ui.View):
    def __init__(self,owner_id,answer):
        super().__init__(timeout=60)
        self.owner_id=owner_id
        self.answer=answer
    @discord.ui.button(label="Cevapla",style=discord.ButtonStyle.primary)
    async def answer_button(self,interaction,button):
        modal=RiddleAnswerModal(self.answer)
        await interaction.response.send_modal(modal)
    async def interaction_check(self,interaction):
        if interaction.user.id!=self.owner_id:
            await interaction.response.send_message("Bu bilmeceyi yalnızca başlatan kişi cevaplayabilir.",ephemeral=True)
            return False
        return True

class RiddleAnswerModal(discord.ui.Modal,title="Bilmece cevabı"):
    answer=discord.ui.TextInput(label="Cevabın",max_length=80)
    def __init__(self,correct):
        super().__init__(timeout=60)
        self.correct=correct
    async def on_submit(self,interaction):
        if str(self.answer.value).strip().casefold()==self.correct:
            await interaction.response.send_message("✨ Bildin! Tebrikler.",ephemeral=True)
        else:
            await interaction.response.send_message(f"Doğru cevap: **{self.correct}**",ephemeral=True)


# ===== INLINE: guild_backup.py =====
"""Portable JSON backup and restore for configurable bot settings."""
import json
from datetime import datetime,timezone
FORMAT_VERSION=1
def create_guild_backup(db_cursor,guild_id):
    payload=export_settings(db_cursor,guild_id)
    payload["format"]="discord-bot-guild-settings"
    payload["version"]=FORMAT_VERSION
    payload["created_at"]=datetime.now(timezone.utc).isoformat()
    return payload
def serialize_backup(payload):
    return json.dumps(payload,ensure_ascii=False,indent=2,sort_keys=True)
def parse_backup(text):
    try: payload=json.loads(text)
    except (ValueError,TypeError) as exc: raise ValueError("Yedek JSON biçiminde değil.") from exc
    if not isinstance(payload,dict): raise ValueError("Yedek bir JSON nesnesi olmalı.")
    if payload.get("format")!="discord-bot-guild-settings": raise ValueError("Yedek biçimi tanınmıyor.")
    if payload.get("version")!=FORMAT_VERSION: raise ValueError("Yedek sürümü desteklenmiyor.")
    if not isinstance(payload.get("settings"),dict): raise ValueError("Yedek ayarları eksik.")
    return payload
def preview_backup(payload):
    settings=payload.get("settings",{})
    return {"version":payload.get("version"),"created_at":payload.get("created_at"),"setting_count":len(settings),"keys":sorted(settings)}
def restore_guild_backup(db_cursor,guild_id,payload,actor_id=None,dry_run=True):
    clean=parse_backup(serialize_backup(payload) if isinstance(payload,dict) else payload)
    if dry_run: return {"restored":False,"keys":preview_backup(clean)["keys"]}
    updated=import_settings(db_cursor,guild_id,clean,actor_id)
    return {"restored":True,"keys":updated}
def backup_filename(guild_id,created_at=None):
    stamp=(created_at or datetime.now(timezone.utc)).strftime("%Y%m%d_%H%M%S")
    return f"guild_{int(guild_id)}_{stamp}.json"
def compare_backups(left,right):
    a=left.get("settings",{}); b=right.get("settings",{})
    keys=set(a)|set(b)
    return {key:{"before":a.get(key),"after":b.get(key),"changed":a.get(key)!=b.get(key)} for key in sorted(keys) if a.get(key)!=b.get(key)}
def validate_backup_size(text,maximum=500000):
    if len(text)>maximum: raise ValueError("Yedek dosyası boyut sınırını aşıyor.")
    return text


# ===== INLINE: guild_birthday_announcer.py =====
"""Daily birthday announcements using opt-in birthday records."""
import asyncio
from datetime import datetime,timezone
import discord
DDL="""
CREATE TABLE IF NOT EXISTS gba_config(guild_id BIGINT PRIMARY KEY,channel_id BIGINT NOT NULL,enabled BOOLEAN NOT NULL DEFAULT TRUE);
CREATE TABLE IF NOT EXISTS gba_sent(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,year INTEGER NOT NULL,sent_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,user_id,year));
"""
def register_birthday_announcer(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @_client_listen("on_ready")
    async def _birthday_worker_start():
        if getattr(client,"_birthday_worker_started",False): return
        client._birthday_worker_started=True
        async def worker():
            await client.wait_until_ready()
            last_run=None
            while not client.is_closed():
                now=datetime.now(timezone.utc)
                if now.hour==9 and (last_run is None or last_run.date()!=now.date()):
                    last_run=now
                    try:
                        with db_cursor() as (_,cur):
                            cur.execute("SELECT b.guild_id,b.user_id,c.channel_id,b.year FROM ce_birthdays b JOIN gba_config c ON c.guild_id=b.guild_id AND c.enabled=TRUE LEFT JOIN gba_sent s ON s.guild_id=b.guild_id AND s.user_id=b.user_id AND s.year=%s WHERE b.month=%s AND b.day=%s AND s.user_id IS NULL",(now.year,now.month,now.day))
                            rows=cur.fetchall()
                            for guild_id,user_id,channel_id,year in rows:
                                cur.execute("INSERT INTO gba_sent(guild_id,user_id,year) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",(guild_id,user_id,year))
                        for guild_id,user_id,channel_id,year in rows:
                            channel=client.get_channel(channel_id)
                            if channel:
                                try: await channel.send(f"🎂 <@{user_id}> doğum günün kutlu olsun!",allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
                                except (discord.Forbidden,discord.HTTPException): pass
                    except Exception as exc:
                        print(f"[birthday] announcement error: {type(exc).__name__}")
                await asyncio.sleep(60)
        client.loop.create_task(worker())
    return True


# ===== INLINE: guild_digest.py =====
"""Daily community digest data collection and optional channel delivery."""
import asyncio
from datetime import datetime,timezone
import discord
DDL="""
CREATE TABLE IF NOT EXISTS gd_config(guild_id BIGINT PRIMARY KEY,channel_id BIGINT NOT NULL,enabled BOOLEAN NOT NULL DEFAULT TRUE,hour_utc INTEGER NOT NULL DEFAULT 8);
CREATE TABLE IF NOT EXISTS gd_sent(guild_id BIGINT NOT NULL,day DATE NOT NULL,message_id BIGINT,PRIMARY KEY(guild_id,day));
"""
def register_guild_digest(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @_client_listen("on_ready")
    async def _start_digest():
        if getattr(client,"_guild_digest_started",False): return
        client._guild_digest_started=True
        async def worker():
            await client.wait_until_ready()
            while not client.is_closed():
                now=datetime.now(timezone.utc)
                if now.minute==0:
                    with db_cursor() as (_,cur):
                        cur.execute("SELECT guild_id,channel_id FROM gd_config WHERE enabled=TRUE AND hour_utc=%s",(now.hour,))
                        configs=cur.fetchall()
                    for guild_id,channel_id in configs:
                        with db_cursor() as (_,cur):
                            cur.execute("INSERT INTO gd_sent(guild_id,day) VALUES(%s,CURRENT_DATE) ON CONFLICT DO NOTHING RETURNING guild_id",(guild_id,))
                            claim=cur.fetchone()
                        if not claim: continue
                        guild=client.get_guild(guild_id)
                        channel=client.get_channel(channel_id)
                        if not guild or not channel: continue
                        with db_cursor() as (_,cur):
                            cur.execute("SELECT COALESCE(SUM(message_count),0),COUNT(DISTINCT user_id) FROM si_message_daily WHERE guild_id=%s AND day=CURRENT_DATE-1",(guild_id,))
                            messages,active=cur.fetchone()
                            cur.execute("SELECT COUNT(*) FROM ce_events WHERE guild_id=%s AND starts_at>=NOW() AND starts_at<NOW()+INTERVAL '24 hours'",(guild_id,))
                            events=cur.fetchone()[0]
                        embed=discord.Embed(title=f"📰 {guild.name} günlük özeti",color=discord.Color.blurple())
                        embed.add_field(name="Dünkü mesaj",value=str(messages))
                        embed.add_field(name="Aktif üye",value=str(active))
                        embed.add_field(name="Yaklaşan etkinlik",value=str(events))
                        try:
                            sent=await channel.send(embed=embed)
                            with db_cursor() as (_,cur): cur.execute("UPDATE gd_sent SET message_id=%s WHERE guild_id=%s AND day=CURRENT_DATE",(sent.id,guild_id))
                        except (discord.Forbidden,discord.HTTPException): pass
                await asyncio.sleep(60)
        client.loop.create_task(worker())
    return True
def configure_digest(db_cursor,guild_id,channel_id,enabled=True,hour_utc=8):
    hour=max(0,min(23,int(hour_utc)))
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO gd_config(guild_id,channel_id,enabled,hour_utc) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id) DO UPDATE SET channel_id=EXCLUDED.channel_id,enabled=EXCLUDED.enabled,hour_utc=EXCLUDED.hour_utc",(guild_id,channel_id,bool(enabled),hour))
def get_digest_config(db_cursor,guild_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT channel_id,enabled,hour_utc FROM gd_config WHERE guild_id=%s",(guild_id,))
        return cur.fetchone()


# ===== INLINE: interaction_views.py =====
"""Reusable interactive Discord views with owner guards and pagination."""
import discord
class OwnerView(discord.ui.View):
    def __init__(self,owner_id,timeout=120):
        super().__init__(timeout=timeout)
        self.owner_id=int(owner_id)
    async def interaction_check(self,interaction):
        if interaction.user.id!=self.owner_id:
            await interaction.response.send_message("Bu etkileşimi yalnızca başlatan kişi kullanabilir.",ephemeral=True)
            return False
        return True
class ConfirmActionView(OwnerView):
    def __init__(self,owner_id,timeout=45):
        super().__init__(owner_id,timeout)
        self.confirmed=None
    @discord.ui.button(label="Onayla",style=discord.ButtonStyle.success)
    async def confirm(self,interaction,button):
        self.confirmed=True
        for child in self.children: child.disabled=True
        await interaction.response.edit_message(content="İşlem onaylandı.",view=self)
        self.stop()
    @discord.ui.button(label="İptal",style=discord.ButtonStyle.danger)
    async def cancel(self,interaction,button):
        self.confirmed=False
        for child in self.children: child.disabled=True
        await interaction.response.edit_message(content="İşlem iptal edildi.",view=self)
        self.stop()
class PagedEmbedView(OwnerView):
    def __init__(self,owner_id,pages,timeout=120):
        super().__init__(owner_id,timeout)
        self.pages=list(pages) or [discord.Embed(description="Gösterilecek veri yok.")]
        self.index=0
        self._sync()
    def _sync(self):
        self.previous.disabled=self.index<=0
        self.next.disabled=self.index>=len(self.pages)-1
    @discord.ui.button(label="◀",style=discord.ButtonStyle.secondary)
    async def previous(self,interaction,button):
        self.index=max(0,self.index-1)
        self._sync()
        await interaction.response.edit_message(embed=self.pages[self.index],view=self)
    @discord.ui.button(label="▶",style=discord.ButtonStyle.primary)
    async def next(self,interaction,button):
        self.index=min(len(self.pages)-1,self.index+1)
        self._sync()
        await interaction.response.edit_message(embed=self.pages[self.index],view=self)
    async def on_timeout(self):
        for child in self.children: child.disabled=True
class SelectCallbackView(OwnerView):
    def __init__(self,owner_id,options,callback,placeholder="Seçim yap"):
        super().__init__(owner_id)
        self.callback_fn=callback
        select=discord.ui.Select(placeholder=placeholder[:150],options=options[:25],min_values=1,max_values=1)
        select.callback=self._selected
        self.add_item(select)
    async def _selected(self,interaction):
        select=self.children[0]
        await self.callback_fn(interaction,select.values[0])
class TextEntryModal(discord.ui.Modal):
    def __init__(self,title,label,callback,placeholder="",maximum=1000):
        super().__init__(title=title[:45],timeout=180)
        self.callback_fn=callback
        self.value=discord.ui.TextInput(label=label[:45],placeholder=placeholder[:100],max_length=max(1,min(4000,maximum)))
        self.add_item(self.value)
    async def on_submit(self,interaction):
        await self.callback_fn(interaction,str(self.value.value))
class RolePickerView(OwnerView):
    def __init__(self,owner_id,roles):
        super().__init__(owner_id,timeout=180)
        self.roles={str(role.id):role for role in roles[:25]}
        options=[discord.SelectOption(label=role.name[:100],value=str(role.id)) for role in roles[:25]]
        select=discord.ui.Select(placeholder="Rol seç",options=options,min_values=1,max_values=1)
        select.callback=self._select_role
        self.add_item(select)
    async def _select_role(self,interaction):
        role=self.roles.get(self.children[0].values[0])
        if role is None: return await interaction.response.send_message("Rol bulunamadı.",ephemeral=True)
        guild=interaction.guild
        me=guild.me
        if not me or not me.guild_permissions.manage_roles or role>=me.top_role:
            return await interaction.response.send_message("Bot bu rolü atayamıyor.",ephemeral=True)
        if role in interaction.user.roles:
            await interaction.user.remove_roles(role,reason="Role picker")
            await interaction.response.send_message(f"{role.name} rolünü bıraktın.",ephemeral=True)
        else:
            await interaction.user.add_roles(role,reason="Role picker")
            await interaction.response.send_message(f"{role.name} rolünü aldın.",ephemeral=True)
class ToggleView(OwnerView):
    def __init__(self,owner_id,initial=False,callback=None):
        super().__init__(owner_id)
        self.enabled=bool(initial)
        self.callback_fn=callback
        self._sync()
    def _sync(self):
        self.toggle.label="Açık" if self.enabled else "Kapalı"
        self.toggle.style=discord.ButtonStyle.success if self.enabled else discord.ButtonStyle.secondary
    @discord.ui.button(label="Kapalı",style=discord.ButtonStyle.secondary)
    async def toggle(self,interaction,button):
        self.enabled=not self.enabled
        self._sync()
        if self.callback_fn: await self.callback_fn(interaction,self.enabled)
        else: await interaction.response.edit_message(content=f"Durum: {'Açık' if self.enabled else 'Kapalı'}",view=self)
class RatingView(OwnerView):
    def __init__(self,owner_id,callback):
        super().__init__(owner_id,timeout=120)
        self.callback_fn=callback
        for rating in range(1,6):
            button=discord.ui.Button(label=str(rating),style=discord.ButtonStyle.primary,custom_id=f"rating:{rating}")
            button.callback=self._make_callback(rating)
            self.add_item(button)
    def _make_callback(self,rating):
        async def callback(interaction):
            await self.callback_fn(interaction,rating)
            for child in self.children: child.disabled=True
            if not interaction.response.is_done(): await interaction.response.edit_message(view=self)
        return callback
class ActionMenu(discord.ui.View):
    def __init__(self,actions,timeout=120):
        super().__init__(timeout=timeout)
        self.actions=actions
        options=[discord.SelectOption(label=str(label)[:100],value=str(key)[:100]) for key,label in list(actions.items())[:25]]
        select=discord.ui.Select(placeholder="İşlem seç",options=options)
        select.callback=self._dispatch
        self.add_item(select)
    async def _dispatch(self,interaction):
        key=self.children[0].values[0]
        callback=self.actions.get(key)
        if callback is None: return await interaction.response.send_message("İşlem artık mevcut değil.",ephemeral=True)
        await callback(interaction)
class DisableOnTimeoutView(discord.ui.View):
    async def on_timeout(self):
        for item in self.children: item.disabled=True
class LinkButtonView(discord.ui.View):
    def __init__(self,label,url):
        super().__init__(timeout=None)
        self.add_item(discord.ui.Button(label=label[:80],url=url))
class MultiPageTextView(OwnerView):
    def __init__(self,owner_id,pages):
        super().__init__(owner_id)
        self.pages=list(pages) or ["Boş"]
        self.index=0
    @discord.ui.button(label="Önceki",style=discord.ButtonStyle.secondary)
    async def previous(self,interaction,button):
        self.index=max(0,self.index-1)
        self._update()
        await interaction.response.edit_message(content=self.pages[self.index],view=self)
    @discord.ui.button(label="Sonraki",style=discord.ButtonStyle.primary)
    async def next(self,interaction,button):
        self.index=min(len(self.pages)-1,self.index+1)
        self._update()
        await interaction.response.edit_message(content=self.pages[self.index],view=self)
    def _update(self):
        self.previous.disabled=self.index==0
        self.next.disabled=self.index>=len(self.pages)-1
    async def on_timeout(self):
        for child in self.children: child.disabled=True


# ===== INLINE: localization.py =====
"""Small localization catalog for bot responses."""
CATALOG={
"tr":{
"generic.error":"Bir hata oluştu.",
"generic.no_permission":"Bu işlemi yapmaya yetkin yok.",
"generic.guild_only":"Bu komut yalnızca sunucuda kullanılabilir.",
"generic.not_found":"Kayıt bulunamadı.",
"generic.saved":"Değişiklikler kaydedildi.",
"generic.deleted":"Kayıt silindi.",
"generic.cancelled":"İşlem iptal edildi.",
"generic.confirm":"Onaylıyor musun?",
"economy.balance":"Bakiye",
"economy.daily_claimed":"Günlük ödülünü aldın.",
"economy.daily_wait":"Günlük ödülünü daha önce aldın.",
"economy.insufficient":"Yeterli bakiyen yok.",
"economy.transfer_done":"Transfer tamamlandı.",
"poll.closed":"Bu anket kapalı.",
"poll.vote_saved":"Oyun kaydedildi.",
"poll.no_vote":"Bu ankette oyun yok.",
"event.created":"Etkinlik takvime eklendi.",
"event.not_found":"Etkinlik bulunamadı.",
"event.rsvp_saved":"Katılım tercihin kaydedildi.",
"profile.updated":"Profilin güncellendi.",
"profile.no_data":"Henüz profil verisi yok.",
"reminder.created":"Hatırlatıcı oluşturuldu.",
"reminder.deleted":"Hatırlatıcı silindi.",
"task.completed":"Görev tamamlandı.",
"task.not_found":"Görev bulunamadı.",
"market.listed":"İlan oluşturuldu.",
"market.closed":"İlan kapatıldı.",
"market.offer_sent":"Teklif gönderildi.",
"game.correct":"Doğru cevap!",
"game.wrong":"Yanlış cevap.",
"privacy.updated":"Gizlilik tercihin güncellendi.",
"birthday.saved":"Doğum günün kaydedildi.",
"feedback.saved":"Geri bildirimin kaydedildi."
},
"az":{
"generic.error":"Xəta baş verdi.",
"generic.no_permission":"Bu əməliyyat üçün icazən yoxdur.",
"generic.guild_only":"Bu əmr yalnız serverdə işləyir.",
"generic.not_found":"Qeyd tapılmadı.",
"generic.saved":"Dəyişikliklər yadda saxlanıldı.",
"generic.deleted":"Qeyd silindi.",
"generic.cancelled":"Əməliyyat ləğv edildi.",
"generic.confirm":"Təsdiq edirsən?",
"economy.balance":"Balans",
"economy.daily_claimed":"Gündəlik mükafatı aldın.",
"economy.daily_wait":"Gündəlik mükafatı artıq almısan.",
"economy.insufficient":"Balansın kifayət etmir.",
"economy.transfer_done":"Köçürmə tamamlandı.",
"poll.closed":"Bu sorğu bağlıdır.",
"poll.vote_saved":"Səsin yadda saxlanıldı.",
"poll.no_vote":"Bu sorğuda səsin yoxdur.",
"event.created":"Tədbir təqvimə əlavə edildi.",
"event.not_found":"Tədbir tapılmadı.",
"event.rsvp_saved":"İştirak seçimin yadda saxlanıldı.",
"profile.updated":"Profilin yeniləndi.",
"profile.no_data":"Hələ profil məlumatı yoxdur.",
"reminder.created":"Xatırlatma yaradıldı.",
"reminder.deleted":"Xatırlatma silindi.",
"task.completed":"Tapşırıq tamamlandı.",
"task.not_found":"Tapşırıq tapılmadı.",
"market.listed":"Elan yaradıldı.",
"market.closed":"Elan bağlandı.",
"market.offer_sent":"Təklif göndərildi.",
"game.correct":"Düz cavab!",
"game.wrong":"Yanlış cavab.",
"privacy.updated":"Məxfilik seçimin yeniləndi.",
"birthday.saved":"Ad günün yadda saxlanıldı.",
"feedback.saved":"Rəyin yadda saxlanıldı."
},
"en":{
"generic.error":"Something went wrong.",
"generic.no_permission":"You do not have permission to do that.",
"generic.guild_only":"This command is only available in a server.",
"generic.not_found":"Record not found.",
"generic.saved":"Changes saved.",
"generic.deleted":"Record deleted.",
"generic.cancelled":"Operation cancelled.",
"generic.confirm":"Do you want to continue?",
"economy.balance":"Balance",
"economy.daily_claimed":"Daily reward claimed.",
"economy.daily_wait":"You have already claimed today's reward.",
"economy.insufficient":"You do not have enough balance.",
"economy.transfer_done":"Transfer completed.",
"poll.closed":"This poll is closed.",
"poll.vote_saved":"Your vote was saved.",
"poll.no_vote":"You have not voted in this poll.",
"event.created":"Event added to the calendar.",
"event.not_found":"Event not found.",
"event.rsvp_saved":"Your RSVP was saved.",
"profile.updated":"Your profile was updated.",
"profile.no_data":"No profile data yet.",
"reminder.created":"Reminder created.",
"reminder.deleted":"Reminder deleted.",
"task.completed":"Task completed.",
"task.not_found":"Task not found.",
"market.listed":"Listing created.",
"market.closed":"Listing closed.",
"market.offer_sent":"Offer sent.",
"game.correct":"Correct answer!",
"game.wrong":"Incorrect answer.",
"privacy.updated":"Privacy preference updated.",
"birthday.saved":"Birthday saved.",
"feedback.saved":"Feedback saved."
}}
def normalize_locale(locale):
    value=str(locale or "tr").lower().replace("_","-")
    return value if value in CATALOG else value.split("-",1)[0] if value.split("-",1)[0] in CATALOG else "tr"
def translate(key,locale="tr",default=None,**values):
    lang=normalize_locale(locale)
    message=CATALOG.get(lang,{}).get(key)
    if message is None: message=CATALOG["tr"].get(key,default or key)
    try: return message.format(**values)
    except (KeyError,ValueError): return message
def get_locale_catalog(locale="tr"):
    return dict(CATALOG.get(normalize_locale(locale),CATALOG["tr"]))
def add_translation(locale,key,value):
    lang=normalize_locale(locale)
    if lang not in CATALOG: CATALOG[lang]={}
    CATALOG[lang][str(key)]=str(value)
def missing_translations(locale):
    lang=normalize_locale(locale)
    base=set(CATALOG["tr"])
    return sorted(base-set(CATALOG.get(lang,{})))
def validate_catalog():
    keys=set(CATALOG["tr"])
    return {locale:{"missing":sorted(keys-set(messages)),"extra":sorted(set(messages)-keys)} for locale,messages in CATALOG.items()}
def supported_locales():
    return sorted(CATALOG)


# ===== INLINE: market_tools.py =====
"""Extra marketplace tools attached to the existing market command group."""
import discord
from discord import app_commands
def register_market_tools(tree,client,db_cursor):
    group=tree.get_command("pazar")
    if group is None: raise RuntimeError("pazar komut grubu bulunamadı")
    @group.command(name="ilan_duzenle",description="Kendi ilanının açıklamasını ve fiyatını değiştir.")
    async def edit_listing(interaction:discord.Interaction,ilan_id:int,aciklama:str,fiyat:app_commands.Range[int,0,1000000]):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE cm_listings SET description=%s,price=%s WHERE id=%s AND guild_id=%s AND seller_id=%s AND active=TRUE RETURNING title",(aciklama[:800],fiyat,ilan_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message(f"{row[0]} ilanı güncellendi." if row else "Aktif ilan bulunamadı.",ephemeral=True)
    @group.command(name="ilanim_sil",description="Kendi ilanını kalıcı olarak sil.")
    async def delete_listing(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM cm_listings WHERE id=%s AND guild_id=%s AND seller_id=%s RETURNING id",(ilan_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("İlan silindi." if row else "İlan bulunamadı.",ephemeral=True)
    @group.command(name="teklif_iptal",description="Gönderdiğin bekleyen teklifi iptal et.")
    async def cancel_offer(interaction:discord.Interaction,teklif_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE cm_orders SET status='cancelled' WHERE id=%s AND buyer_id=%s AND status='requested' RETURNING id",(teklif_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Teklif iptal edildi." if row else "Bekleyen teklif bulunamadı.",ephemeral=True)
    @group.command(name="ilan_detay",description="Bir ilan hakkında ayrıntı göster.")
    async def listing_detail(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT seller_id,title,description,price,active,created_at FROM cm_listings WHERE id=%s AND guild_id=%s",(ilan_id,interaction.guild_id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("İlan bulunamadı.",ephemeral=True)
        seller,title,description,price,active,created=row
        embed=discord.Embed(title=title,description=description,color=discord.Color.green() if active else discord.Color.greyple())
        embed.add_field(name="Fiyat",value=f"{price} jeton")
        embed.add_field(name="Satıcı",value=f"<@{seller}>")
        embed.add_field(name="Durum",value="Aktif" if active else "Kapalı")
        embed.add_field(name="Tarih",value=discord.utils.format_dt(created,style="D"))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    return True


# ===== INLINE: member_badges.py =====
"""Manual and automatic member badge catalog."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS mb_badges(guild_id BIGINT NOT NULL,badge_key TEXT NOT NULL,title TEXT NOT NULL,description TEXT NOT NULL,emoji TEXT NOT NULL DEFAULT '🏅',PRIMARY KEY(guild_id,badge_key));
CREATE TABLE IF NOT EXISTS mb_awards(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,badge_key TEXT NOT NULL,awarded_by BIGINT,awarded_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,user_id,badge_key),FOREIGN KEY(guild_id,badge_key) REFERENCES mb_badges(guild_id,badge_key) ON DELETE CASCADE);
"""
def ensure_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
def award_badge(db_cursor,guild_id,user_id,badge_key,actor_id=None):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO mb_awards(guild_id,user_id,badge_key,awarded_by) SELECT %s,%s,badge_key,%s FROM mb_badges WHERE guild_id=%s AND badge_key=%s ON CONFLICT DO NOTHING RETURNING badge_key",(guild_id,user_id,actor_id,guild_id,badge_key))
        return cur.fetchone() is not None
def revoke_badge(db_cursor,guild_id,user_id,badge_key):
    with db_cursor() as (_,cur):
        cur.execute("DELETE FROM mb_awards WHERE guild_id=%s AND user_id=%s AND badge_key=%s RETURNING badge_key",(guild_id,user_id,badge_key))
        return cur.fetchone() is not None
def list_badges(db_cursor,guild_id,user_id=None):
    with db_cursor() as (_,cur):
        if user_id is None:
            cur.execute("SELECT badge_key,title,description,emoji FROM mb_badges WHERE guild_id=%s ORDER BY title",(guild_id,))
        else:
            cur.execute("SELECT b.badge_key,b.title,b.description,b.emoji,a.awarded_at FROM mb_awards a JOIN mb_badges b ON b.guild_id=a.guild_id AND b.badge_key=a.badge_key WHERE a.guild_id=%s AND a.user_id=%s ORDER BY a.awarded_at DESC",(guild_id,user_id))
        return cur.fetchall()
def register_member_badges(tree,client,db_cursor):
    ensure_schema(db_cursor)
    group=tree.get_command("itibar")
    if group is None: raise RuntimeError("itibar grubu bulunamadı")
    @group.command(name="rozetler",description="Kendi rozet koleksiyonunu göster.")
    async def badges(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        rows=list_badges(db_cursor,interaction.guild_id,target.id)
        if not rows: return await interaction.response.send_message("Bu üyede henüz rozet yok.",ephemeral=True)
        lines=[f"{emoji} **{title}** — {description}" for key,title,description,emoji,awarded in rows]
        await interaction.response.send_message(f"🏅 {target.display_name} rozetleri\n"+"\n".join(lines),ephemeral=True)
    @group.command(name="rozet_ver",description="Bir üyeye katalogdan rozet ver.")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def give(interaction:discord.Interaction,uye:discord.Member,rozet_kodu:str):
        ok=award_badge(db_cursor,interaction.guild_id,uye.id,rozet_kodu,interaction.user.id)
        await interaction.response.send_message("Rozet verildi." if ok else "Rozet kodu bulunamadı veya üye rozete zaten sahip.",ephemeral=True)
    @group.command(name="rozet_olustur",description="Sunucu rozet kataloğuna rozet ekle.")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def create(interaction:discord.Interaction,kod:str,baslik:str,aciklama:str,emoji:str="🏅"):
        key=kod.lower()
        if not key.replace("_","").isalnum() or len(key)>32: return await interaction.response.send_message("Rozet kodu geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mb_badges(guild_id,badge_key,title,description,emoji) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(guild_id,badge_key) DO UPDATE SET title=EXCLUDED.title,description=EXCLUDED.description,emoji=EXCLUDED.emoji",(interaction.guild_id,key,baslik[:80],aciklama[:180],emoji[:20]))
        await interaction.response.send_message("Rozet kataloğa eklendi.",ephemeral=True)
    return True


# ===== INLINE: member_challenges.py =====
"""Opt-in personal challenges with progress and completion rewards."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS mc_definitions(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,title TEXT NOT NULL,description TEXT NOT NULL,target INTEGER NOT NULL CHECK(target>0),reward INTEGER NOT NULL DEFAULT 0,metric TEXT NOT NULL,active BOOLEAN NOT NULL DEFAULT TRUE,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE TABLE IF NOT EXISTS mc_entries(challenge_id BIGINT NOT NULL REFERENCES mc_definitions(id) ON DELETE CASCADE,user_id BIGINT NOT NULL,progress INTEGER NOT NULL DEFAULT 0,completed BOOLEAN NOT NULL DEFAULT FALSE,joined_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(challenge_id,user_id));
"""
def ensure_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
def create_challenge(db_cursor,guild_id,title,description,target,reward,metric):
    if metric not in {"messages","voice_minutes","reputation"}: raise ValueError("Metrik geçersiz.")
    target=max(1,min(1000000,int(target))); reward=max(0,min(100000,int(reward)))
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO mc_definitions(guild_id,title,description,target,reward,metric) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(guild_id,title[:100],description[:800],target,reward,metric))
        return cur.fetchone()[0]
def join_challenge(db_cursor,challenge_id,user_id,guild_id):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO mc_entries(challenge_id,user_id) SELECT id,%s FROM mc_definitions WHERE id=%s AND guild_id=%s AND active=TRUE ON CONFLICT DO NOTHING RETURNING challenge_id",(user_id,challenge_id,guild_id))
        return cur.fetchone() is not None
def update_challenge_progress(db_cursor,challenge_id,user_id,amount):
    with db_cursor() as (_,cur):
        cur.execute("UPDATE mc_entries e SET progress=LEAST(d.target,e.progress+%s),completed=(e.progress+%s)>=d.target FROM mc_definitions d WHERE e.challenge_id=d.id AND e.challenge_id=%s AND e.user_id=%s AND e.completed=FALSE RETURNING e.progress,e.completed,d.target,d.reward",(max(0,int(amount)),max(0,int(amount)),challenge_id,user_id))
        return cur.fetchone()
def list_challenges(db_cursor,guild_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT id,title,description,target,reward,metric FROM mc_definitions WHERE guild_id=%s AND active=TRUE ORDER BY id DESC LIMIT 30",(guild_id,))
        return cur.fetchall()
def challenge_leaderboard(db_cursor,challenge_id,limit=10):
    with db_cursor() as (_,cur):
        cur.execute("SELECT user_id,progress,completed FROM mc_entries WHERE challenge_id=%s ORDER BY completed DESC,progress DESC LIMIT %s",(challenge_id,max(1,min(25,int(limit)))))
        return cur.fetchall()
def register_member_challenges(tree,client,db_cursor):
    ensure_schema(db_cursor)
    group=tree.get_command("itibar")
    if group is None: raise RuntimeError("itibar grubu bulunamadı")
    @group.command(name="meydanokuma",description="Aktif topluluk meydan okumalarını göster.")
    async def challenges(interaction:discord.Interaction):
        rows=list_challenges(db_cursor,interaction.guild_id)
        if not rows: return await interaction.response.send_message("Aktif meydan okuma yok.",ephemeral=True)
        embed=discord.Embed(title="🏁 Topluluk meydan okumaları",color=discord.Color.gold())
        for cid,title,description,target,reward,metric in rows:
            embed.add_field(name=f"#{cid} {title}",value=f"{description}\nHedef: {target} {metric} · Ödül: {reward} jeton",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="meydanokuma_katil",description="Bir meydan okumaya katıl.")
    async def join(interaction:discord.Interaction,meydan_id:int):
        ok=join_challenge(db_cursor,meydan_id,interaction.user.id,interaction.guild_id)
        await interaction.response.send_message("Meydan okumaya katıldın." if ok else "Meydan okuma bulunamadı veya zaten katıldın.",ephemeral=True)
    return True


# ===== INLINE: member_collection.py =====
"""Personal bookmarks and reusable text snippets."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS mc_bookmarks(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,label TEXT NOT NULL,url TEXT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE TABLE IF NOT EXISTS mc_snippets(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,shortcut TEXT NOT NULL,body TEXT NOT NULL,updated_at TIMESTAMPTZ DEFAULT NOW(),UNIQUE(guild_id,user_id,shortcut));
CREATE INDEX IF NOT EXISTS mc_bookmarks_owner ON mc_bookmarks(guild_id,user_id,id DESC);
"""
def register_member_collection(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="arsivim",description="Kişisel bağlantı ve metin arşivin")
    @group.command(name="baglanti_ekle",description="Arşivine bağlantı kaydet.")
    async def add_link(interaction:discord.Interaction,ad:str,url:str):
        if not url.startswith(("https://","http://")): return await interaction.response.send_message("Geçerli bir http veya https bağlantısı gir.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mc_bookmarks(guild_id,user_id,label,url) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id or 0,interaction.user.id,ad[:80],url[:1000]))
            bid=cur.fetchone()[0]
        await interaction.response.send_message(f"Bağlantı kaydedildi: #{bid}",ephemeral=True)
    @group.command(name="baglantilar",description="Kaydettiğin bağlantıları listeler.")
    async def links(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,label,url FROM mc_bookmarks WHERE guild_id=%s AND user_id=%s ORDER BY id DESC LIMIT 15",(interaction.guild_id or 0,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Arşivinde bağlantı yok.",ephemeral=True)
        await interaction.response.send_message("🔖 Arşivin\n"+"\n".join(f"#{i} {label}\n<{url}>" for i,label,url in rows),ephemeral=True)
    @group.command(name="baglanti_sil",description="Arşivindeki bağlantıyı sil.")
    async def delete_link(interaction:discord.Interaction,baglanti_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM mc_bookmarks WHERE id=%s AND user_id=%s AND guild_id=%s RETURNING id",(baglanti_id,interaction.user.id,interaction.guild_id or 0))
            row=cur.fetchone()
        await interaction.response.send_message("Bağlantı silindi." if row else "Bağlantı bulunamadı.",ephemeral=True)
    @group.command(name="kisayol_kaydet",description="Tekrar kullanmak için metin kısayolu kaydet.")
    async def shortcut_save(interaction:discord.Interaction,kisayol:str,metin:str):
        key=kisayol.strip().lower()
        if not key.replace("_","").isalnum() or len(key)>32: return await interaction.response.send_message("Kısayol harf, rakam ve alt çizgiden oluşmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mc_snippets(guild_id,user_id,shortcut,body) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id,user_id,shortcut) DO UPDATE SET body=EXCLUDED.body,updated_at=NOW()",(interaction.guild_id or 0,interaction.user.id,key,metin[:1800]))
        await interaction.response.send_message(f"Kısayol {key} kaydedildi.",ephemeral=True)
    @group.command(name="kisayol",description="Kayıtlı metin kısayolunu görüntüle.")
    async def shortcut_read(interaction:discord.Interaction,kisayol:str):
        with db_cursor() as (_,cur):
            cur.execute("SELECT body FROM mc_snippets WHERE guild_id=%s AND user_id=%s AND shortcut=%s",(interaction.guild_id or 0,interaction.user.id,kisayol.lower()))
            row=cur.fetchone()
        await interaction.response.send_message(row[0] if row else "Kısayol bulunamadı.",ephemeral=True)
    @group.command(name="kisayollar",description="Kayıtlı metin kısayollarını listeler.")
    async def shortcut_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT shortcut,updated_at FROM mc_snippets WHERE guild_id=%s AND user_id=%s ORDER BY shortcut LIMIT 30",(interaction.guild_id or 0,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Kısayolun yok.",ephemeral=True)
        await interaction.response.send_message("Kısayolların\n"+"\n".join(f"• {k} · {d:%d.%m.%Y}" for k,d in rows),ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: member_favorites.py =====
"""Member favorite lists and pinned profile items."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS mf_favorites(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,item_type TEXT NOT NULL,item_key TEXT NOT NULL,label TEXT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,user_id,item_type,item_key));
"""
def register_member_favorites(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("arsivim")
    if group is None: raise RuntimeError("arsivim grubu bulunamadı")
    @group.command(name="favori_ekle",description="Kişisel favori listene öğe ekle.")
    async def add(interaction:discord.Interaction,tur:str,kod:str,ad:str):
        if tur not in {"oyun","etkinlik","baglanti","diger"}: return await interaction.response.send_message("Tür oyun, etkinlik, baglanti veya diger olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mf_favorites(guild_id,user_id,item_type,item_key,label) VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING RETURNING item_key",(interaction.guild_id or 0,interaction.user.id,tur,kod[:60],ad[:80]))
            row=cur.fetchone()
        await interaction.response.send_message("Favorilere eklendi." if row else "Bu öğe zaten favorilerinde.",ephemeral=True)
    @group.command(name="favorilerim",description="Kişisel favori listeni göster.")
    async def list_favorites(interaction:discord.Interaction,tur:str=""):
        with db_cursor() as (_,cur):
            if tur:
                cur.execute("SELECT item_type,item_key,label FROM mf_favorites WHERE guild_id=%s AND user_id=%s AND item_type=%s ORDER BY created_at DESC LIMIT 30",(interaction.guild_id or 0,interaction.user.id,tur))
            else:
                cur.execute("SELECT item_type,item_key,label FROM mf_favorites WHERE guild_id=%s AND user_id=%s ORDER BY created_at DESC LIMIT 30",(interaction.guild_id or 0,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Favori listen boş.",ephemeral=True)
        await interaction.response.send_message("\n".join(f"• [{kind}] {label} ({key})" for kind,key,label in rows),ephemeral=True)
    @group.command(name="favori_sil",description="Favorilerinden bir öğeyi sil.")
    async def delete_favorite(interaction:discord.Interaction,tur:str,kod:str):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM mf_favorites WHERE guild_id=%s AND user_id=%s AND item_type=%s AND item_key=%s RETURNING item_key",(interaction.guild_id or 0,interaction.user.id,tur,kod))
            row=cur.fetchone()
        await interaction.response.send_message("Favori silindi." if row else "Favori bulunamadı.",ephemeral=True)
    return True


# ===== INLINE: member_gallery.py =====
"""Member-owned gallery of safe external image links."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS mg_gallery_items(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,title TEXT NOT NULL,url TEXT NOT NULL,caption TEXT NOT NULL DEFAULT '',created_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS mg_gallery_owner ON mg_gallery_items(guild_id,user_id,id DESC);
"""
def register_member_gallery(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("arsivim")
    if group is None: raise RuntimeError("arsivim grubu bulunamadı")
    @group.command(name="galeri_ekle",description="Kişisel galerine görsel bağlantısı ekle.")
    async def add(interaction:discord.Interaction,baslik:str,url:str,aciklama:str=""):
        if not url.startswith(("https://","http://")): return await interaction.response.send_message("Görsel URL'si http veya https olmalı.",ephemeral=True)
        if len(url)>1000: return await interaction.response.send_message("URL çok uzun.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mg_gallery_items(guild_id,user_id,title,url,caption) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id or 0,interaction.user.id,baslik[:80],url,aciklama[:250]))
            item_id=cur.fetchone()[0]
        await interaction.response.send_message(f"Görsel galerine eklendi: #{item_id}",ephemeral=True)
    @group.command(name="galerim",description="Kişisel galerindeki görselleri göster.")
    async def gallery(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,url,caption FROM mg_gallery_items WHERE guild_id=%s AND user_id=%s ORDER BY id DESC LIMIT 10",(interaction.guild_id or 0,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Galerin boş.",ephemeral=True)
        embed=discord.Embed(title=f"🖼️ {interaction.user.display_name} galerisi",color=discord.Color.blurple())
        for item_id,title,url,caption in rows:
            embed.add_field(name=f"#{item_id} {title}",value=f"{caption}\n{url}",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="galeri_sil",description="Galerindeki bir görseli sil.")
    async def delete(interaction:discord.Interaction,gorsel_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM mg_gallery_items WHERE id=%s AND guild_id=%s AND user_id=%s RETURNING id",(gorsel_id,interaction.guild_id or 0,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Görsel silindi." if row else "Görsel bulunamadı.",ephemeral=True)
    return True


# ===== INLINE: member_milestones.py =====
"""Automatic milestone announcements for levels and community tenure."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS mm_milestones(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,milestone_key TEXT NOT NULL,announced_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,user_id,milestone_key));
CREATE TABLE IF NOT EXISTS mm_config(guild_id BIGINT PRIMARY KEY,channel_id BIGINT,enabled BOOLEAN NOT NULL DEFAULT TRUE);
"""
MILESTONES=(7,30,100,365)
def register_member_milestones(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @_client_listen("on_member_join")
    async def _check_join_milestone(member):
        days=max(0,(discord.utils.utcnow()-member.created_at).days)
        if days<365: return
        key="account_365"
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mm_milestones(guild_id,user_id,milestone_key) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING user_id",(member.guild.id,member.id,key))
            created=cur.fetchone()
            cur.execute("SELECT channel_id,enabled FROM mm_config WHERE guild_id=%s",(member.guild.id,))
            config=cur.fetchone()
        if not created or not config or not config[1] or not config[0]: return
        channel=client.get_channel(config[0])
        if channel:
            try: await channel.send(f"🎉 {member.mention} hesabı bir yaşını doldurdu!",allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
            except (discord.Forbidden,discord.HTTPException): pass
    return True
def record_milestone(db_cursor,guild_id,user_id,key):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO mm_milestones(guild_id,user_id,milestone_key) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING RETURNING user_id",(guild_id,user_id,str(key)[:60]))
        return cur.fetchone() is not None
def get_milestones(db_cursor,guild_id,user_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT milestone_key,announced_at FROM mm_milestones WHERE guild_id=%s AND user_id=%s ORDER BY announced_at",(guild_id,user_id))
        return cur.fetchall()


# ===== INLINE: member_notifications.py =====
"""Member notification preferences and durable inbox."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS mn_inbox(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,title TEXT NOT NULL,body TEXT NOT NULL,kind TEXT NOT NULL DEFAULT 'info',read_at TIMESTAMPTZ,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS mn_inbox_unread ON mn_inbox(guild_id,user_id,created_at DESC) WHERE read_at IS NULL;
"""
def ensure_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
def create_notification(db_cursor,guild_id,user_id,title,body,kind="info"):
    if kind not in {"info","success","warning","event","reward"}: kind="info"
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO mn_inbox(guild_id,user_id,title,body,kind) VALUES(%s,%s,%s,%s,%s) RETURNING id",(guild_id,user_id,title[:100],body[:1000],kind))
        return cur.fetchone()[0]
def list_notifications(db_cursor,guild_id,user_id,unread_only=False,limit=15):
    limit=max(1,min(50,int(limit)))
    query="SELECT id,title,body,kind,created_at,read_at FROM mn_inbox WHERE guild_id=%s AND user_id=%s"
    args=[guild_id,user_id]
    if unread_only: query+=" AND read_at IS NULL"
    query+=" ORDER BY id DESC LIMIT %s"; args.append(limit)
    with db_cursor() as (_,cur):
        cur.execute(query,tuple(args))
        return cur.fetchall()
def mark_notification_read(db_cursor,guild_id,user_id,notification_id):
    with db_cursor() as (_,cur):
        cur.execute("UPDATE mn_inbox SET read_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s AND read_at IS NULL RETURNING id",(notification_id,guild_id,user_id))
        return cur.fetchone() is not None
def mark_all_read(db_cursor,guild_id,user_id):
    with db_cursor() as (_,cur):
        cur.execute("UPDATE mn_inbox SET read_at=NOW() WHERE guild_id=%s AND user_id=%s AND read_at IS NULL",(guild_id,user_id))
        return cur.rowcount
def unread_count(db_cursor,guild_id,user_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT COUNT(*) FROM mn_inbox WHERE guild_id=%s AND user_id=%s AND read_at IS NULL",(guild_id,user_id))
        return cur.fetchone()[0]
def prune_notifications(db_cursor,days=180):
    days=max(30,min(3650,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("DELETE FROM mn_inbox WHERE created_at<NOW()-(%s * INTERVAL '1 day') AND read_at IS NOT NULL",(days,))
        return cur.rowcount
def register_member_notifications(tree,client,db_cursor):
    ensure_schema(db_cursor)
    group=tree.get_command("arsivim")
    if group is None: raise RuntimeError("arsivim grubu bulunamadı")
    @group.command(name="bildirimlerim",description="Kişisel bildirim kutunu göster.")
    async def inbox(interaction:discord.Interaction):
        rows=list_notifications(db_cursor,interaction.guild_id or 0,interaction.user.id,False,15)
        if not rows: return await interaction.response.send_message("Bildirim kutun boş.",ephemeral=True)
        lines=[]
        for nid,title,body,kind,created,read in rows:
            marker="✓" if read else "●"
            lines.append(f"{marker} **#{nid} {title}**\n{body[:180]}\n{created:%d.%m.%Y %H:%M}")
        await interaction.response.send_message("\n\n".join(lines),ephemeral=True)
    @group.command(name="bildirim_okundu",description="Bir bildirimi okundu olarak işaretle.")
    async def mark_read(interaction:discord.Interaction,bildirim_id:int):
        ok=mark_notification_read(db_cursor,interaction.guild_id or 0,interaction.user.id,bildirim_id)
        await interaction.response.send_message("Bildirim okundu." if ok else "Bildirim bulunamadı veya zaten okunmuş.",ephemeral=True)
    @group.command(name="bildirimleri_temizle",description="Tüm bildirimleri okundu işaretle.")
    async def clear_inbox(interaction:discord.Interaction):
        count=mark_all_read(db_cursor,interaction.guild_id or 0,interaction.user.id)
        await interaction.response.send_message(f"{count} bildirim okundu işaretlendi.",ephemeral=True)
    return True


# ===== INLINE: member_preferences.py =====
"""Member-level language, timezone and notification preferences."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS mp_preferences(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,locale TEXT NOT NULL DEFAULT 'tr',timezone TEXT NOT NULL DEFAULT 'UTC',notifications BOOLEAN NOT NULL DEFAULT TRUE,private_profile BOOLEAN NOT NULL DEFAULT FALSE,updated_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,user_id));
"""
def register_member_preferences(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("arsivim")
    if group is None: raise RuntimeError("arsivim grubu bulunamadı")
    @group.command(name="tercihlerim",description="Kişisel dil ve bildirim tercihlerini göster.")
    async def preferences(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT locale,timezone,notifications,private_profile FROM mp_preferences WHERE guild_id=%s AND user_id=%s",(interaction.guild_id or 0,interaction.user.id))
            row=cur.fetchone()
        locale,zone,notifications,private=row if row else ("tr","UTC",True,False)
        embed=discord.Embed(title="⚙️ Kişisel tercihler",color=discord.Color.blurple())
        embed.add_field(name="Dil",value=locale)
        embed.add_field(name="Saat dilimi",value=zone)
        embed.add_field(name="Bildirimler",value="Açık" if notifications else "Kapalı")
        embed.add_field(name="Profil",value="Gizli" if private else "Açık")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="dil",description="Kişisel yanıt dilini ayarla.")
    async def set_language(interaction:discord.Interaction,dil:str):
        if dil not in {"tr","az","en"}: return await interaction.response.send_message("Dil tr, az veya en olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mp_preferences(guild_id,user_id,locale) VALUES(%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET locale=EXCLUDED.locale,updated_at=NOW()",(interaction.guild_id or 0,interaction.user.id,dil))
        await interaction.response.send_message(f"Dil tercihin {dil} olarak kaydedildi.",ephemeral=True)
    @group.command(name="bildirim",description="Kişisel bildirimleri aç veya kapat.")
    async def set_notifications(interaction:discord.Interaction,durum:bool):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mp_preferences(guild_id,user_id,notifications) VALUES(%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET notifications=EXCLUDED.notifications,updated_at=NOW()",(interaction.guild_id or 0,interaction.user.id,durum))
        await interaction.response.send_message("Bildirim tercihin güncellendi.",ephemeral=True)
    @group.command(name="profil_gizlilik",description="Kişisel profilini gizle veya herkese aç.")
    async def set_privacy(interaction:discord.Interaction,gizli:bool):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mp_preferences(guild_id,user_id,private_profile) VALUES(%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET private_profile=EXCLUDED.private_profile,updated_at=NOW()",(interaction.guild_id or 0,interaction.user.id,gizli))
        await interaction.response.send_message("Profil gizlilik tercihin güncellendi.",ephemeral=True)
    return True


# ===== INLINE: member_statistics.py =====
"""Reusable aggregate queries for member activity."""
def message_totals(db_cursor,guild_id,user_id,days=30):
    days=max(1,min(3650,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT COALESCE(SUM(message_count),0),COUNT(*) FILTER(WHERE message_count>0),COALESCE(MAX(message_count),0) FROM si_message_daily WHERE guild_id=%s AND user_id=%s AND day>=CURRENT_DATE-(%s * INTERVAL '1 day')",(guild_id,user_id,days))
        return cur.fetchone()
def voice_totals(db_cursor,guild_id,user_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT total_seconds,sessions,last_seen FROM vr_totals WHERE guild_id=%s AND user_id=%s",(guild_id,user_id))
        return cur.fetchone() or (0,0,None)
def activity_rank(db_cursor,guild_id,user_id,days=30):
    days=max(1,min(3650,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("WITH ranked AS (SELECT user_id,SUM(message_count) AS total,RANK() OVER(ORDER BY SUM(message_count) DESC) AS position FROM si_message_daily WHERE guild_id=%s AND day>=CURRENT_DATE-(%s * INTERVAL '1 day') GROUP BY user_id) SELECT position,total FROM ranked WHERE user_id=%s",(guild_id,days,user_id))
        return cur.fetchone()
def daily_activity(db_cursor,guild_id,user_id,days=7):
    days=max(1,min(90,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT day,message_count FROM si_message_daily WHERE guild_id=%s AND user_id=%s AND day>=CURRENT_DATE-(%s * INTERVAL '1 day') ORDER BY day",(guild_id,user_id,days))
        return cur.fetchall()
def top_message_members(db_cursor,guild_id,days=7,limit=10):
    days=max(1,min(365,int(days))); limit=max(1,min(25,int(limit)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT user_id,SUM(message_count) AS total FROM si_message_daily WHERE guild_id=%s AND day>=CURRENT_DATE-(%s * INTERVAL '1 day') GROUP BY user_id ORDER BY total DESC LIMIT %s",(guild_id,days,limit))
        return cur.fetchall()
def top_voice_members(db_cursor,guild_id,limit=10):
    limit=max(1,min(25,int(limit)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT user_id,total_seconds,sessions FROM vr_totals WHERE guild_id=%s ORDER BY total_seconds DESC LIMIT %s",(guild_id,limit))
        return cur.fetchall()
def activity_summary(db_cursor,guild_id,days=7):
    days=max(1,min(365,int(days)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT COALESCE(SUM(message_count),0),COUNT(DISTINCT user_id),COUNT(DISTINCT day) FROM si_message_daily WHERE guild_id=%s AND day>=CURRENT_DATE-(%s * INTERVAL '1 day')",(guild_id,days))
        messages,users,active_days=cur.fetchone()
        cur.execute("SELECT COALESCE(SUM(total_seconds),0),COUNT(*) FROM vr_totals WHERE guild_id=%s",(guild_id,))
        voice_seconds,voice_users=cur.fetchone()
    return {"messages":messages,"active_users":users,"active_days":active_days,"voice_seconds":voice_seconds,"voice_users":voice_users}
def activity_summary_embed(guild,summary):
    import discord
    embed=discord.Embed(title=f"{guild.name} aktivite özeti",color=discord.Color.blurple())
    for key,value in summary.items():
        embed.add_field(name=key.replace("_"," ").title(),value=f"{value:,}".replace(",","."),inline=True)
    return embed


# ===== INLINE: member_streaks.py =====
"""Daily participation streak tracking."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ms_streaks(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,current_streak INTEGER NOT NULL DEFAULT 0,best_streak INTEGER NOT NULL DEFAULT 0,last_day DATE,active_days BIGINT NOT NULL DEFAULT 0,PRIMARY KEY(guild_id,user_id));
CREATE INDEX IF NOT EXISTS ms_streak_rank ON ms_streaks(guild_id,current_streak DESC);
"""
def register_member_streaks(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @_client_listen("on_message")
    async def _streak_message(message):
        if not message.guild or message.author.bot: return
        with db_cursor() as (_,cur):
            cur.execute("""
            INSERT INTO ms_streaks(guild_id,user_id,current_streak,best_streak,last_day,active_days)
            VALUES(%s,%s,1,1,CURRENT_DATE,1)
            ON CONFLICT(guild_id,user_id) DO UPDATE SET
              current_streak=CASE
                WHEN ms_streaks.last_day=CURRENT_DATE THEN ms_streaks.current_streak
                WHEN ms_streaks.last_day=CURRENT_DATE-1 THEN ms_streaks.current_streak+1
                ELSE 1 END,
              best_streak=GREATEST(ms_streaks.best_streak,CASE
                WHEN ms_streaks.last_day=CURRENT_DATE THEN ms_streaks.current_streak
                WHEN ms_streaks.last_day=CURRENT_DATE-1 THEN ms_streaks.current_streak+1
                ELSE 1 END),
              active_days=CASE WHEN ms_streaks.last_day=CURRENT_DATE THEN ms_streaks.active_days ELSE ms_streaks.active_days+1 END,
              last_day=CURRENT_DATE
            """,(message.guild.id,message.author.id))
    return True
def get_streak(db_cursor,guild_id,user_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT current_streak,best_streak,active_days,last_day FROM ms_streaks WHERE guild_id=%s AND user_id=%s",(guild_id,user_id))
        return cur.fetchone()
def get_streak_leaderboard(db_cursor,guild_id,limit=10):
    limit=max(1,min(25,int(limit)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT user_id,current_streak,best_streak,active_days FROM ms_streaks WHERE guild_id=%s ORDER BY current_streak DESC,best_streak DESC LIMIT %s",(guild_id,limit))
        return cur.fetchall()


# ===== INLINE: member_tools.py =====
"""Member productivity features: reminders, personal notes, task lists and feedback."""
from datetime import datetime, timezone
import discord
from discord import app_commands

DDL = """
CREATE TABLE IF NOT EXISTS mt_reminders(
 id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
 channel_id BIGINT NOT NULL,body TEXT NOT NULL,due_at TIMESTAMPTZ NOT NULL,
 sent BOOLEAN NOT NULL DEFAULT FALSE,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS mt_notes(
 id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
 title TEXT NOT NULL,body TEXT NOT NULL,updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS mt_tasks(
 id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
 body TEXT NOT NULL,done BOOLEAN NOT NULL DEFAULT FALSE,
 due_at TIMESTAMPTZ,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS mt_feedback(
 id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
 category TEXT NOT NULL,body TEXT NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS mt_due_reminders ON mt_reminders(due_at) WHERE sent=FALSE;
CREATE INDEX IF NOT EXISTS mt_user_tasks ON mt_tasks(guild_id,user_id,done,id);
"""

def register_member_tools(tree, client, db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="kisisel",description="Kişisel not, görev ve hatırlatıcı araçları")

    @group.command(name="hatirlat",description="Kendine tarihli hatırlatıcı oluştur.")
    async def remind(interaction:discord.Interaction,mesaj:str,tarih:str):
        try: due=datetime.fromisoformat(tarih.replace("Z","+00:00"))
        except ValueError: return await interaction.response.send_message("ISO tarih kullan: 2026-12-04T18:30+04:00",ephemeral=True)
        if due.tzinfo is None or due<=datetime.now(timezone.utc):
            return await interaction.response.send_message("Gelecekte ve saat dilimi içeren bir tarih gir.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mt_reminders(guild_id,user_id,channel_id,body,due_at) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id or 0,interaction.user.id,interaction.channel_id,mesaj[:500],due))
            rid=cur.fetchone()[0]
        await interaction.response.send_message(f"⏰ Hatırlatıcı #{rid} kaydedildi: {due.isoformat()}",ephemeral=True)

    @group.command(name="hatirlatmalar",description="Bekleyen hatırlatıcılarını listeler.")
    async def reminders(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,body,due_at FROM mt_reminders WHERE user_id=%s AND sent=FALSE AND due_at>NOW() ORDER BY due_at LIMIT 15",(interaction.user.id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bekleyen hatırlatıcın yok.",ephemeral=True)
        text="\n".join(f"• #{rid} — {body} ({due.isoformat()})" for rid,body,due in rows)
        await interaction.response.send_message("⏰ **Hatırlatıcıların**\n"+text,ephemeral=True)

    @group.command(name="hatirlat_sil",description="Bir hatırlatıcıyı sil.")
    async def reminder_delete(interaction:discord.Interaction,hatirlatma_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM mt_reminders WHERE id=%s AND user_id=%s RETURNING id",(hatirlatma_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Hatırlatıcı silindi." if row else "Hatırlatıcı bulunamadı.",ephemeral=True)

    @group.command(name="not_ekle",description="Kişisel not kaydet.")
    async def note_add(interaction:discord.Interaction,baslik:str,icerik:str):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mt_notes(guild_id,user_id,title,body) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id or 0,interaction.user.id,baslik[:80],icerik[:3000]))
            nid=cur.fetchone()[0]
        await interaction.response.send_message(f"📝 Notun kaydedildi. Not numarası: #{nid}",ephemeral=True)

    @group.command(name="notlarim",description="Kayıtlı notlarını listeler.")
    async def notes(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,updated_at FROM mt_notes WHERE user_id=%s AND guild_id=%s ORDER BY updated_at DESC LIMIT 20",(interaction.user.id,interaction.guild_id or 0))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz notun yok.",ephemeral=True)
        await interaction.response.send_message("📝 **Notların**\n"+"\n".join(f"• #{i} — {t} ({d:%d.%m.%Y})" for i,t,d in rows),ephemeral=True)

    @group.command(name="not_oku",description="Bir notun içeriğini görüntüler.")
    async def note_read(interaction:discord.Interaction,not_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,body FROM mt_notes WHERE id=%s AND user_id=%s AND guild_id=%s",(not_id,interaction.user.id,interaction.guild_id or 0))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Not bulunamadı.",ephemeral=True)
        await interaction.response.send_message(f"**{row[0]}**\n{row[1]}",ephemeral=True)

    @group.command(name="not_sil",description="Bir kişisel notu sil.")
    async def note_delete(interaction:discord.Interaction,not_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM mt_notes WHERE id=%s AND user_id=%s AND guild_id=%s RETURNING id",(not_id,interaction.user.id,interaction.guild_id or 0))
            row=cur.fetchone()
        await interaction.response.send_message("Not silindi." if row else "Not bulunamadı.",ephemeral=True)

    @group.command(name="gorev_ekle",description="Kişisel yapılacaklar listene görev ekle.")
    async def task_add(interaction:discord.Interaction,gorev:str):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mt_tasks(guild_id,user_id,body) VALUES(%s,%s,%s) RETURNING id",(interaction.guild_id or 0,interaction.user.id,gorev[:300]))
            tid=cur.fetchone()[0]
        await interaction.response.send_message(f"✅ Görev eklendi: #{tid}",ephemeral=True)

    @group.command(name="gorevlerim",description="Tamamlanmamış görevlerini listeler.")
    async def tasks(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,body FROM mt_tasks WHERE guild_id=%s AND user_id=%s AND done=FALSE ORDER BY id LIMIT 20",(interaction.guild_id or 0,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Açık görevin yok.",ephemeral=True)
        await interaction.response.send_message("📋 **Görevlerin**\n"+"\n".join(f"• #{i} — {b}" for i,b in rows),ephemeral=True)

    @group.command(name="gorev_tamamla",description="Bir görevi tamamlandı olarak işaretle.")
    async def task_done(interaction:discord.Interaction,gorev_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE mt_tasks SET done=TRUE WHERE id=%s AND user_id=%s AND guild_id=%s AND done=FALSE RETURNING id",(gorev_id,interaction.user.id,interaction.guild_id or 0))
            row=cur.fetchone()
        await interaction.response.send_message("🎉 Görev tamamlandı." if row else "Açık görev bulunamadı.",ephemeral=True)

    @group.command(name="geri_bildirim",description="Bot geliştiricilerine geri bildirim gönder.")
    async def feedback(interaction:discord.Interaction,kategori:str,mesaj:str):
        allowed={"hata","onerı","fikir","diger"}
        key=kategori.casefold()
        if key not in allowed: return await interaction.response.send_message("Kategori: hata, onerı, fikir veya diger.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO mt_feedback(guild_id,user_id,category,body) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id or 0,interaction.user.id,key,mesaj[:1200]))
            fid=cur.fetchone()[0]
        await interaction.response.send_message(f"Teşekkürler! Geri bildirimin #{fid} numarasıyla kaydedildi.",ephemeral=True)

    tree.add_command(group)
    return True


# ===== INLINE: personal_hub.py =====
"""Kisisel topluluk merkezi: ekonomi, gunluk odul, dukkan ve profil unvanlari.
Bu modul mevcut db_cursor context manager'i ile PostgreSQL kullanir.
"""
import random
from datetime import datetime, timezone
import discord
from discord import app_commands


SCHEMA = """
CREATE TABLE IF NOT EXISTS hub_wallets (
    guild_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    coins BIGINT NOT NULL DEFAULT 0 CHECK (coins >= 0),
    total_earned BIGINT NOT NULL DEFAULT 0,
    daily_at TIMESTAMPTZ,
    PRIMARY KEY (guild_id, user_id)
);
CREATE TABLE IF NOT EXISTS hub_items (
    guild_id BIGINT NOT NULL,
    item_key TEXT NOT NULL,
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    price BIGINT NOT NULL CHECK (price >= 0),
    role_id BIGINT,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (guild_id, item_key)
);
CREATE TABLE IF NOT EXISTS hub_inventory (
    guild_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    item_key TEXT NOT NULL,
    quantity INTEGER NOT NULL DEFAULT 1 CHECK (quantity > 0),
    purchased_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (guild_id, user_id, item_key)
);
CREATE TABLE IF NOT EXISTS hub_profiles (
    guild_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    about TEXT NOT NULL DEFAULT '',
    color TEXT NOT NULL DEFAULT 'default',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (guild_id, user_id)
);
CREATE TABLE IF NOT EXISTS hub_transfers (
    id BIGSERIAL PRIMARY KEY,
    guild_id BIGINT NOT NULL,
    sender_id BIGINT NOT NULL,
    receiver_id BIGINT NOT NULL,
    amount BIGINT NOT NULL CHECK (amount > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_hub_wallet_rank ON hub_wallets(guild_id, coins DESC);
CREATE INDEX IF NOT EXISTS idx_hub_inventory_user ON hub_inventory(guild_id, user_id);
"""


def _ensure(db_cursor):
    with db_cursor() as (_, cur):
        cur.execute(SCHEMA)


def _money(value):
    return f"{int(value):,}".replace(",", ".")


def _wallet(db_cursor, guild_id, user_id):
    with db_cursor() as (_, cur):
        cur.execute(
            "INSERT INTO hub_wallets(guild_id,user_id) VALUES(%s,%s) "
            "ON CONFLICT DO NOTHING", (guild_id, user_id)
        )
        cur.execute(
            "SELECT coins,total_earned,daily_at FROM hub_wallets "
            "WHERE guild_id=%s AND user_id=%s", (guild_id, user_id)
        )
        return cur.fetchone()


def register_personal_hub(tree, client, db_cursor):
    _ensure(db_cursor)

    @tree.command(name="cuzdan", description="Sunucu içindeki jeton bakiyeni gösterir.")
    async def cuzdan(interaction: discord.Interaction):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        row = _wallet(db_cursor, interaction.guild_id, interaction.user.id)
        await interaction.response.send_message(
            f"💰 **{interaction.user.display_name}**\nBakiye: **{_money(row[0])}** jeton\n"
            f"Toplam kazanılan: {_money(row[1])} jeton", ephemeral=True
        )

    @tree.command(name="gunluk", description="24 saatte bir günlük jeton ödülünü al.")
    async def gunluk(interaction: discord.Interaction):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        _wallet(db_cursor, interaction.guild_id, interaction.user.id)
        with db_cursor() as (_, cur):
            cur.execute(
                "UPDATE hub_wallets SET coins=coins+100,total_earned=total_earned+100,daily_at=NOW() "
                "WHERE guild_id=%s AND user_id=%s AND (daily_at IS NULL OR daily_at < NOW()-INTERVAL '24 hours') "
                "RETURNING coins", (interaction.guild_id, interaction.user.id)
            )
            result = cur.fetchone()
        if not result:
            return await interaction.response.send_message("Günlük ödülünü zaten aldın. 24 saat dolunca tekrar dene.", ephemeral=True)
        await interaction.response.send_message(
            f"🎁 100 jeton kazandın! Yeni bakiyen: **{_money(result[0])}**", ephemeral=True
        )

    @tree.command(name="dukkan", description="Sunucu jeton dükkanındaki ürünleri gösterir.")
    async def dukkan(interaction: discord.Interaction):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        with db_cursor() as (_, cur):
            cur.execute(
                "SELECT item_key,title,description,price FROM hub_items "
                "WHERE guild_id=%s AND active=TRUE ORDER BY price ASC LIMIT 20",
                (interaction.guild_id,)
            )
            rows = cur.fetchall()
        if not rows:
            return await interaction.response.send_message("Dükkan henüz boş. Yönetici ürün ekleyebilir.", ephemeral=True)
        embed = discord.Embed(title="🛍️ Sunucu Dükkanı", color=discord.Color.blurple())
        for key, title, desc, price in rows:
            embed.add_field(name=f"{title} · {_money(price)} jeton", value=f"{desc or 'Açıklama yok'}\nÜrün kodu: `{key}`", inline=False)
        await interaction.response.send_message(embed=embed, ephemeral=True)

    @tree.command(name="urunekle", description="Dükkana yeni ürün ekler (Yönetici).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def urunekle(interaction: discord.Interaction, kod: str, ad: str, fiyat: app_commands.Range[int, 1, 100000000], aciklama: str = ""):
        kod = kod.strip().lower()
        if not kod.replace("_", "").replace("-", "").isalnum() or len(kod) > 32:
            return await interaction.response.send_message("Ürün kodu harf, rakam, tire veya alt çizgi içermeli (en fazla 32 karakter).", ephemeral=True)
        with db_cursor() as (_, cur):
            cur.execute(
                "INSERT INTO hub_items(guild_id,item_key,title,description,price) VALUES(%s,%s,%s,%s,%s) "
                "ON CONFLICT(guild_id,item_key) DO UPDATE SET title=EXCLUDED.title,description=EXCLUDED.description,price=EXCLUDED.price,active=TRUE",
                (interaction.guild_id, kod, ad[:80], aciklama[:300], fiyat)
            )
        await interaction.response.send_message(f"✅ **{ad[:80]}** dükkana eklendi.", ephemeral=True)

    @tree.command(name="satinal", description="Dükkandaki bir ürünü jetonla satın alır.")
    async def satinal(interaction: discord.Interaction, urun_kodu: str):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        _wallet(db_cursor, interaction.guild_id, interaction.user.id)
        with db_cursor() as (_, cur):
            cur.execute(
                "SELECT price,title FROM hub_items WHERE guild_id=%s AND item_key=%s AND active=TRUE",
                (interaction.guild_id, urun_kodu.lower())
            )
            item = cur.fetchone()
            if not item:
                return await interaction.response.send_message("Bu ürün bulunamadı.", ephemeral=True)
            price, title = item
            cur.execute(
                "UPDATE hub_wallets SET coins=coins-%s WHERE guild_id=%s AND user_id=%s AND coins >= %s RETURNING coins",
                (price, interaction.guild_id, interaction.user.id, price)
            )
            balance = cur.fetchone()
            if not balance:
                return await interaction.response.send_message("Bu ürünü almak için yeterli jetonun yok.", ephemeral=True)
            cur.execute(
                "INSERT INTO hub_inventory(guild_id,user_id,item_key) VALUES(%s,%s,%s) "
                "ON CONFLICT(guild_id,user_id,item_key) DO UPDATE SET quantity=hub_inventory.quantity+1,purchased_at=NOW()",
                (interaction.guild_id, interaction.user.id, urun_kodu.lower())
            )
        await interaction.response.send_message(f"🛒 **{title}** satın alındı. Kalan bakiye: {_money(balance[0])}", ephemeral=True)

    @tree.command(name="sunucuenvanter", description="Satın aldığın sunucu ürünlerini listeler.")
    async def envanter(interaction: discord.Interaction, uye: discord.Member = None):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        target = uye or interaction.user
        with db_cursor() as (_, cur):
            cur.execute(
                "SELECT i.item_key,h.title,i.quantity FROM hub_inventory i "
                "LEFT JOIN hub_items h ON h.guild_id=i.guild_id AND h.item_key=i.item_key "
                "WHERE i.guild_id=%s AND i.user_id=%s ORDER BY i.purchased_at DESC LIMIT 25",
                (interaction.guild_id, target.id)
            )
            rows = cur.fetchall()
        if not rows:
            return await interaction.response.send_message(f"{target.display_name} için envanter boş.", ephemeral=True)
        lines = [f"• **{title or key}** × {qty}" for key, title, qty in rows]
        await interaction.response.send_message(f"🎒 **{target.display_name} envanteri**\n" + "\n".join(lines), ephemeral=True)

    @tree.command(name="jetongonder", description="Başka bir üyeye jeton gönderir.")
    async def jetongonder(interaction: discord.Interaction, uye: discord.Member, miktar: app_commands.Range[int, 1, 1000000]):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        if uye.bot or uye.id == interaction.user.id:
            return await interaction.response.send_message("Kendine veya botlara jeton gönderemezsin.", ephemeral=True)
        _wallet(db_cursor, interaction.guild_id, interaction.user.id)
        _wallet(db_cursor, interaction.guild_id, uye.id)
        with db_cursor() as (_, cur):
            cur.execute(
                "UPDATE hub_wallets SET coins=coins-%s WHERE guild_id=%s AND user_id=%s AND coins >= %s RETURNING coins",
                (miktar, interaction.guild_id, interaction.user.id, miktar)
            )
            sender = cur.fetchone()
            if not sender:
                return await interaction.response.send_message("Yeterli jetonun yok.", ephemeral=True)
            cur.execute(
                "UPDATE hub_wallets SET coins=coins+%s,total_earned=total_earned+%s WHERE guild_id=%s AND user_id=%s",
                (miktar, miktar, interaction.guild_id, uye.id)
            )
            cur.execute(
                "INSERT INTO hub_transfers(guild_id,sender_id,receiver_id,amount) VALUES(%s,%s,%s,%s)",
                (interaction.guild_id, interaction.user.id, uye.id, miktar)
            )
        await interaction.response.send_message(f"💸 {uye.mention} kullanıcısına {_money(miktar)} jeton gönderdin.")

    @tree.command(name="jetonsiralama", description="Sunucunun jeton zenginlerini listeler.")
    async def jetonsiralama(interaction: discord.Interaction):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        with db_cursor() as (_, cur):
            cur.execute(
                "SELECT user_id,coins FROM hub_wallets WHERE guild_id=%s ORDER BY coins DESC LIMIT 10",
                (interaction.guild_id,)
            )
            rows = cur.fetchall()
        if not rows:
            return await interaction.response.send_message("Henüz ekonomi verisi yok.", ephemeral=True)
        lines = []
        for pos, (uid, coins) in enumerate(rows, 1):
            member = interaction.guild.get_member(uid)
            name = member.display_name if member else f"Üye {uid}"
            lines.append(f"**{pos}.** {name} — {_money(coins)} jeton")
        embed = discord.Embed(title="🏆 Jeton Sıralaması", description="\n".join(lines), color=discord.Color.gold())
        await interaction.response.send_message(embed=embed)

    @tree.command(name="profilduzenle", description="Profil açıklamanı veya unvanını ayarlar.")
    async def profilduzenle(interaction: discord.Interaction, unvan: str = "", hakkinda: str = ""):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        title = unvan.strip()[:40]
        about = hakkinda.strip()[:180]
        with db_cursor() as (_, cur):
            cur.execute(
                "INSERT INTO hub_profiles(guild_id,user_id,title,about) VALUES(%s,%s,%s,%s) "
                "ON CONFLICT(guild_id,user_id) DO UPDATE SET title=EXCLUDED.title,about=EXCLUDED.about,updated_at=NOW()",
                (interaction.guild_id, interaction.user.id, title, about)
            )
        await interaction.response.send_message("✅ Profilin güncellendi.", ephemeral=True)

    @tree.command(name="profilim", description="Sunucu kişisel profil kartını gösterir.")
    async def profilim(interaction: discord.Interaction, uye: discord.Member = None):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        target = uye or interaction.user
        wallet = _wallet(db_cursor, interaction.guild_id, target.id)
        with db_cursor() as (_, cur):
            cur.execute(
                "SELECT title,about FROM hub_profiles WHERE guild_id=%s AND user_id=%s",
                (interaction.guild_id, target.id)
            )
            profile = cur.fetchone()
        title, about = profile if profile else ("", "")
        embed = discord.Embed(title=f"👤 {target.display_name}", description=about or "Henüz açıklama eklenmemiş.", color=discord.Color.blurple())
        embed.add_field(name="Unvan", value=title or "Yok", inline=True)
        embed.add_field(name="Jeton", value=_money(wallet[0]), inline=True)
        embed.set_thumbnail(url=target.display_avatar.url)
        embed.set_footer(text=f"Üye ID: {target.id}")
        await interaction.response.send_message(embed=embed)

    @tree.command(name="jetonbonus", description="Sunucu etkinliği için yönetici jeton bonusu verir.")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def jetonbonus(interaction: discord.Interaction, uye: discord.Member, miktar: app_commands.Range[int, 1, 50000], sebep: str = "Etkinlik ödülü"):
        _wallet(db_cursor, interaction.guild_id, uye.id)
        with db_cursor() as (_, cur):
            cur.execute(
                "UPDATE hub_wallets SET coins=coins+%s,total_earned=total_earned+%s WHERE guild_id=%s AND user_id=%s RETURNING coins",
                (miktar, miktar, interaction.guild_id, uye.id)
            )
            balance = cur.fetchone()[0]
        await interaction.response.send_message(f"🎉 {uye.mention} kullanıcısına {_money(miktar)} jeton verildi. Sebep: {sebep[:120]}. Yeni bakiye: {_money(balance)}")

    return True


# ===== INLINE: poll_admin.py =====
"""Extra poll management subcommands for the existing poll group."""
import discord
from discord import app_commands
def register_poll_admin(tree,client,db_cursor):
    group=tree.get_command("anketler")
    if group is None: raise RuntimeError("anket komut grubu bulunamadı")
    @group.command(name="oyum",description="Bir anketteki mevcut oyunu göster.")
    async def my_vote(interaction:discord.Interaction,anket_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT v.option_index,p.options,p.question FROM ce_votes v JOIN ce_polls p ON p.id=v.poll_id WHERE v.poll_id=%s AND v.user_id=%s AND p.guild_id=%s",(anket_id,interaction.user.id,interaction.guild_id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Bu ankette henüz oyun yok.",ephemeral=True)
        await interaction.response.send_message(f"**{row[2]}**\nOyun: {row[1][row[0]]}",ephemeral=True)
    @group.command(name="sil",description="Kendi anketini sil.")
    async def delete_poll(interaction:discord.Interaction,anket_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM ce_polls WHERE id=%s AND guild_id=%s AND (owner_id=%s OR %s=TRUE) RETURNING id",(anket_id,interaction.guild_id,interaction.user.id,interaction.user.guild_permissions.manage_guild))
            row=cur.fetchone()
        await interaction.response.send_message("Anket silindi." if row else "Anket bulunamadı veya yetkin yok.",ephemeral=True)
    @group.command(name="oylarim",description="Bir anketteki toplam oy sayını göster.")
    async def vote_count(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM ce_votes v JOIN ce_polls p ON p.id=v.poll_id WHERE p.guild_id=%s AND v.user_id=%s",(interaction.guild_id,interaction.user.id))
            count=cur.fetchone()[0]
        await interaction.response.send_message(f"Bu sunucuda toplam **{count}** anket oyun var.",ephemeral=True)
    return True


# ===== INLINE: poll_scheduler.py =====
"""Automatic poll closing and final result publishing."""
import asyncio
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ps_close_log(poll_id BIGINT PRIMARY KEY,closed_at TIMESTAMPTZ DEFAULT NOW(),result_message_id BIGINT);
"""
def register_poll_scheduler(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @_client_listen("on_ready")
    async def _start_poll_scheduler():
        if getattr(client,"_poll_scheduler_started",False): return
        client._poll_scheduler_started=True
        async def worker():
            await client.wait_until_ready()
            while not client.is_closed():
                try:
                    with db_cursor() as (_,cur):
                        cur.execute("SELECT p.id,p.guild_id,p.channel_id,p.message_id,p.question,p.options FROM ce_polls p LEFT JOIN ps_close_log l ON l.poll_id=p.id WHERE p.closed=FALSE AND p.closes_at IS NOT NULL AND p.closes_at<=NOW() AND l.poll_id IS NULL ORDER BY p.closes_at LIMIT 25 FOR UPDATE OF p SKIP LOCKED")
                        rows=cur.fetchall()
                        for row in rows:
                            cur.execute("UPDATE ce_polls SET closed=TRUE WHERE id=%s",(row[0],))
                            cur.execute("INSERT INTO ps_close_log(poll_id) VALUES(%s) ON CONFLICT DO NOTHING",(row[0],))
                    for pid,gid,cid,mid,question,options in rows:
                        channel=client.get_channel(cid)
                        if channel is None: continue
                        with db_cursor() as (_,cur):
                            cur.execute("SELECT option_index,COUNT(*) FROM ce_votes WHERE poll_id=%s GROUP BY option_index",(pid,))
                            counts=dict(cur.fetchall())
                        total=sum(counts.values())
                        lines=[f"{index+1}. {option}: {counts.get(index,0)} oy" for index,option in enumerate(options)]
                        embed=discord.Embed(title=f"📊 Anket sona erdi: {question}",description="\n".join(lines),color=discord.Color.gold())
                        embed.set_footer(text=f"Toplam {total} oy")
                        try:
                            message=await channel.send(embed=embed)
                            with db_cursor() as (_,cur): cur.execute("UPDATE ps_close_log SET result_message_id=%s WHERE poll_id=%s",(message.id,pid))
                        except (discord.Forbidden,discord.HTTPException): pass
                    await asyncio.sleep(30)
                except asyncio.CancelledError: raise
                except Exception as exc:
                    print(f"[poll scheduler] {type(exc).__name__}")
                    await asyncio.sleep(30)
        client.loop.create_task(worker())
    return True


# ===== INLINE: role_panels.py =====
"""Persistent self-service role panel management."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS rp_panels(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,channel_id BIGINT NOT NULL,message_id BIGINT,title TEXT NOT NULL,description TEXT NOT NULL,created_by BIGINT NOT NULL,active BOOLEAN NOT NULL DEFAULT TRUE,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE TABLE IF NOT EXISTS rp_options(panel_id BIGINT NOT NULL REFERENCES rp_panels(id) ON DELETE CASCADE,role_id BIGINT NOT NULL,label TEXT NOT NULL,emoji TEXT,PRIMARY KEY(panel_id,role_id));
"""
def register_role_panels(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("ozelrol")
    if group is None: raise RuntimeError("ozelrol grubu bulunamadı")
    @group.command(name="panel_olustur",description="Seçilebilir roller için kalıcı panel oluştur.")
    @app_commands.checks.has_permissions(manage_roles=True)
    async def create_panel(interaction:discord.Interaction,kanal:discord.TextChannel,baslik:str,aciklama:str):
        if not kanal.permissions_for(interaction.guild.me).send_messages:
            return await interaction.response.send_message("Botun bu kanala mesaj gönderme izni yok.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO rp_panels(guild_id,channel_id,title,description,created_by) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,kanal.id,baslik[:100],aciklama[:800],interaction.user.id))
            panel_id=cur.fetchone()[0]
        embed=discord.Embed(title=baslik[:100],description=aciklama[:800],color=discord.Color.blurple())
        embed.set_footer(text=f"Rol paneli #{panel_id} • Yönetici rol ekleyebilir")
        message=await kanal.send(embed=embed)
        with db_cursor() as (_,cur): cur.execute("UPDATE rp_panels SET message_id=%s WHERE id=%s",(message.id,panel_id))
        await interaction.response.send_message(f"Panel oluşturuldu: #{panel_id}",ephemeral=True)
    @group.command(name="panel_rol_ekle",description="Bir panele seçilebilir rol ekle.")
    @app_commands.checks.has_permissions(manage_roles=True)
    async def add_panel_role(interaction:discord.Interaction,panel_id:int,rol:discord.Role,etiket:str,emoji:str=""):
        if not rol_is_assignable(interaction.guild,rol):
            return await interaction.response.send_message("Bot bu rolü yönetemiyor.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id FROM rp_panels WHERE id=%s AND guild_id=%s AND active=TRUE",(panel_id,interaction.guild_id))
            if not cur.fetchone(): return await interaction.response.send_message("Panel bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO rp_options(panel_id,role_id,label,emoji) VALUES(%s,%s,%s,%s) ON CONFLICT(panel_id,role_id) DO UPDATE SET label=EXCLUDED.label,emoji=EXCLUDED.emoji",(panel_id,rol.id,etiket[:80],emoji[:20] or None))
        await interaction.response.send_message("Rol panele eklendi.",ephemeral=True)
    @group.command(name="panel_yenile",description="Paneli rol seçenekleriyle güncelle.")
    @app_commands.checks.has_permissions(manage_roles=True)
    async def refresh_panel(interaction:discord.Interaction,panel_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT channel_id,message_id,title,description FROM rp_panels WHERE id=%s AND guild_id=%s AND active=TRUE",(panel_id,interaction.guild_id))
            panel=cur.fetchone()
            cur.execute("SELECT role_id,label,emoji FROM rp_options WHERE panel_id=%s ORDER BY label",(panel_id,))
            options=cur.fetchall()
        if not panel: return await interaction.response.send_message("Panel bulunamadı.",ephemeral=True)
        channel_id,message_id,title,description=panel
        channel=client.get_channel(channel_id)
        if not channel: return await interaction.response.send_message("Panel kanalı bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=title,description=description,color=discord.Color.blurple())
        for role_id,label,emoji in options:
            role=interaction.guild.get_role(role_id)
            embed.add_field(name=f"{emoji or '🎨'} {label}",value=role.mention if role else "Rol artık mevcut değil.",inline=True)
        try:
            message=await channel.fetch_message(message_id)
            await message.edit(embed=embed)
        except discord.HTTPException:
            return await interaction.response.send_message("Panel mesajı güncellenemedi.",ephemeral=True)
        await interaction.response.send_message("Panel güncellendi.",ephemeral=True)
    return True

def rol_is_assignable(guild,role):
    me=guild.me
    return bool(me and me.guild_permissions.manage_roles and role<me.top_role and not role.managed and not role.is_default())


# ===== INLINE: server_config.py =====
"""Typed per-guild feature settings with defaults and validation."""
import json
import re
from dataclasses import dataclass

DDL="""
CREATE TABLE IF NOT EXISTS bot_guild_settings(
 guild_id BIGINT NOT NULL,setting_key TEXT NOT NULL,setting_value JSONB NOT NULL,
 updated_by BIGINT,updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 PRIMARY KEY(guild_id,setting_key)
);
CREATE INDEX IF NOT EXISTS bot_guild_settings_updated ON bot_guild_settings(updated_at DESC);
"""
@dataclass(frozen=True)
class SettingSpec:
    key:str
    default:object
    kind:type
    description:str
    minimum:object=None
    maximum:object=None

SPECS={
 "language":SettingSpec("language","tr",str,"Sunucu dili"),
 "timezone":SettingSpec("timezone","UTC",str,"Sunucu saat dilimi"),
 "welcome_enabled":SettingSpec("welcome_enabled",False,bool,"Hoş geldin mesajları"),
 "welcome_channel_id":SettingSpec("welcome_channel_id",None,int,"Hoş geldin kanalı"),
 "welcome_message":SettingSpec("welcome_message","Hoş geldin {user}!",str,"Hoş geldin metni"),
 "birthday_enabled":SettingSpec("birthday_enabled",False,bool,"Doğum günü duyuruları"),
 "birthday_channel_id":SettingSpec("birthday_channel_id",None,int,"Doğum günü kanalı"),
 "event_reminders":SettingSpec("event_reminders",True,bool,"Etkinlik hatırlatmaları"),
 "economy_enabled":SettingSpec("economy_enabled",True,bool,"Jeton ekonomisi"),
 "reputation_enabled":SettingSpec("reputation_enabled",True,bool,"İtibar sistemi"),
 "profile_cards_enabled":SettingSpec("profile_cards_enabled",True,bool,"Profil kartları"),
 "anonymous_suggestions":SettingSpec("anonymous_suggestions",False,bool,"Anonim öneriler"),
 "daily_reward":SettingSpec("daily_reward",100,int,"Günlük jeton ödülü",0,100000),
 "message_reward":SettingSpec("message_reward",1,int,"Mesaj başına jeton",0,1000),
 "voice_reward_per_minute":SettingSpec("voice_reward_per_minute",1,int,"Ses dakikası ödülü",0,1000),
 "suggestion_channel_id":SettingSpec("suggestion_channel_id",None,int,"Öneri kanalı"),
 "announcement_channel_id":SettingSpec("announcement_channel_id",None,int,"Duyuru kanalı"),
 "log_channel_id":SettingSpec("log_channel_id",None,int,"İşlem günlüğü kanalı"),
}
def ensure_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
def validate_value(spec,value):
    if value is None:
        if spec.default is None: return None
        raise ValueError(f"{spec.key} boş olamaz.")
    if spec.kind is bool:
        if isinstance(value,bool): return value
        if str(value).lower() in {"true","1","yes","on","evet"}: return True
        if str(value).lower() in {"false","0","no","off","hayir"}: return False
        raise ValueError("Boolean değer bekleniyor.")
    if spec.kind is int:
        result=int(value)
        if spec.minimum is not None and result<spec.minimum: raise ValueError("Değer alt sınırın altında.")
        if spec.maximum is not None and result>spec.maximum: raise ValueError("Değer üst sınırı aşıyor.")
        return result
    result=str(value).strip()
    if len(result)>1000: raise ValueError("Ayar değeri çok uzun.")
    if spec.key=="language" and not re.fullmatch(r"[a-z]{2}(-[a-z]{2})?",result): raise ValueError("Dil kodu geçersiz.")
    if spec.key=="timezone" and not re.fullmatch(r"[A-Za-z0-9_+./-]{1,64}",result): raise ValueError("Saat dilimi geçersiz.")
    return result
def get_setting(db_cursor,guild_id,key):
    spec=SPECS.get(key)
    if not spec: raise KeyError(key)
    with db_cursor() as (_,cur):
        cur.execute("SELECT setting_value FROM bot_guild_settings WHERE guild_id=%s AND setting_key=%s",(int(guild_id),key))
        row=cur.fetchone()
    if not row: return spec.default
    raw=row[0]
    if isinstance(raw,str):
        try: raw=json.loads(raw)
        except ValueError: pass
    return validate_value(spec,raw)
def set_setting(db_cursor,guild_id,key,value,actor_id=None):
    spec=SPECS.get(key)
    if not spec: raise KeyError(key)
    clean=validate_value(spec,value)
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO bot_guild_settings(guild_id,setting_key,setting_value,updated_by) VALUES(%s,%s,%s::jsonb,%s) ON CONFLICT(guild_id,setting_key) DO UPDATE SET setting_value=EXCLUDED.setting_value,updated_by=EXCLUDED.updated_by,updated_at=NOW() RETURNING updated_at",(int(guild_id),key,json.dumps(clean,ensure_ascii=False),actor_id))
        return cur.fetchone()[0]
def reset_setting(db_cursor,guild_id,key):
    if key not in SPECS: raise KeyError(key)
    with db_cursor() as (_,cur):
        cur.execute("DELETE FROM bot_guild_settings WHERE guild_id=%s AND setting_key=%s RETURNING setting_key",(int(guild_id),key))
        return cur.fetchone() is not None
def get_all_settings(db_cursor,guild_id):
    values={key:spec.default for key,spec in SPECS.items()}
    with db_cursor() as (_,cur):
        cur.execute("SELECT setting_key,setting_value FROM bot_guild_settings WHERE guild_id=%s",(int(guild_id),))
        rows=cur.fetchall()
    for key,value in rows:
        if key in SPECS:
            if isinstance(value,str):
                try: value=json.loads(value)
                except ValueError: pass
            try: values[key]=validate_value(SPECS[key],value)
            except (ValueError,TypeError): continue
    return values
def export_settings(db_cursor,guild_id):
    return {"guild_id":int(guild_id),"settings":get_all_settings(db_cursor,guild_id)}
def import_settings(db_cursor,guild_id,payload,actor_id=None):
    if not isinstance(payload,dict) or not isinstance(payload.get("settings"),dict): raise ValueError("Ayar paketi biçimi geçersiz.")
    updated=[]
    for key,value in payload["settings"].items():
        if key not in SPECS: continue
        set_setting(db_cursor,guild_id,key,value,actor_id)
        updated.append(key)
    return updated
def describe_settings():
    return [{"key":spec.key,"default":spec.default,"type":spec.kind.__name__,"description":spec.description} for spec in SPECS.values()]
def settings_summary(db_cursor,guild_id):
    values=get_all_settings(db_cursor,guild_id)
    return {key:{"value":value,"description":SPECS[key].description} for key,value in values.items()}


# ===== INLINE: server_dashboard.py =====
"""Interactive dashboard summaries built from existing bot data."""
import discord
from discord import app_commands
def register_server_dashboard(tree,client,db_cursor):
    group=tree.get_command("istatistik")
    if group is None: raise RuntimeError("istatistik komut grubu bulunamadı")
    @group.command(name="ozet",description="Sunucu etkinlik ve ekonomi özetini göster.")
    async def overview(interaction:discord.Interaction):
        guild=interaction.guild
        if guild is None: return await interaction.response.send_message("Sunucuda kullanılabilir.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COALESCE(SUM(message_count),0) FROM si_message_daily WHERE guild_id=%s AND day>=CURRENT_DATE-6",(guild.id,))
            msg_count,weekly_messages=cur.fetchone()
            cur.execute("SELECT COUNT(*),COALESCE(SUM(total_seconds),0) FROM vr_totals WHERE guild_id=%s",(guild.id,))
            voice_users,voice_seconds=cur.fetchone()
            cur.execute("SELECT COUNT(*) FROM hub_wallets WHERE guild_id=%s",(guild.id,))
            wallet_users=cur.fetchone()[0]
            cur.execute("SELECT COALESCE(SUM(coins),0) FROM hub_wallets WHERE guild_id=%s",(guild.id,))
            total_coins=cur.fetchone()[0]
        embed=discord.Embed(title=f"📊 {guild.name} topluluk özeti",color=discord.Color.blurple())
        embed.add_field(name="Üye",value=str(guild.member_count or len(guild.members)),inline=True)
        embed.add_field(name="Son 7 gün mesaj",value=f"{weekly_messages:,}".replace(",","."),inline=True)
        embed.add_field(name="Ses kaydı olan üye",value=str(voice_users),inline=True)
        embed.add_field(name="Toplam kayıtlı ses",value=f"{voice_seconds//3600} saat",inline=True)
        embed.add_field(name="Ekonomi kullanıcısı",value=str(wallet_users),inline=True)
        embed.add_field(name="Dolaşımdaki jeton",value=f"{total_coins:,}".replace(",","."),inline=True)
        embed.set_thumbnail(url=guild.icon.url if guild.icon else interaction.client.user.display_avatar.url)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="komutlar",description="Botun kayıtlı üst seviye komutlarını listeler.")
    async def command_catalog(interaction:discord.Interaction):
        commands=sorted(interaction.client.tree.get_commands(),key=lambda command:command.name)
        lines=[]
        for command in commands:
            description=getattr(command,"description","") or "Açıklama yok"
            lines.append(f"• /{command.name} — {description[:90]}")
        embed=discord.Embed(title=f"🤖 Komut kataloğu ({len(commands)})",description="\n".join(lines[:50]),color=discord.Color.blurple())
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="botdurum",description="Bot bağlantı ve veritabanı durumunu göster.")
    async def bot_status(interaction:discord.Interaction):
        import time
        started=time.perf_counter()
        try:
            with db_cursor() as (_,cur): cur.execute("SELECT 1")
            db_ok=True
        except Exception: db_ok=False
        db_ms=(time.perf_counter()-started)*1000
        embed=discord.Embed(title="🩺 Bot durum raporu",color=discord.Color.green() if db_ok else discord.Color.red())
        embed.add_field(name="Gateway",value="Hazır" if client.is_ready() else "Bağlanıyor")
        embed.add_field(name="Gecikme",value=f"{client.latency*1000:.0f} ms")
        embed.add_field(name="Veritabanı",value="Bağlı" if db_ok else "Hata")
        embed.add_field(name="DB sorgusu",value=f"{db_ms:.1f} ms")
        embed.add_field(name="Sunucu sayısı",value=str(len(client.guilds)))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    return True


# ===== INLINE: server_faq.py =====
"""Guild FAQ entries with searchable answers."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS sf_faq(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,question TEXT NOT NULL,answer TEXT NOT NULL,created_by BIGINT NOT NULL,updated_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS sf_faq_search ON sf_faq(guild_id);
"""
def register_server_faq(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("sablon")
    if group is None: raise RuntimeError("sablon grubu bulunamadı")
    @group.command(name="sss_ekle",description="Sunucu sık sorulan sorularına kayıt ekle.")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def add(interaction:discord.Interaction,soru:str,cevap:str):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO sf_faq(guild_id,question,answer,created_by) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,soru[:180],cevap[:1500],interaction.user.id))
            faq_id=cur.fetchone()[0]
        await interaction.response.send_message(f"SSS kaydı eklendi: #{faq_id}",ephemeral=True)
    @group.command(name="sss",description="Sunucunun sık sorulan sorularında ara.")
    async def search(interaction:discord.Interaction,kelime:str=""):
        with db_cursor() as (_,cur):
            if kelime:
                term="%"+kelime.replace("%","").replace("_","")[:60]+"%"
                cur.execute("SELECT id,question,answer FROM sf_faq WHERE guild_id=%s AND (question ILIKE %s OR answer ILIKE %s) ORDER BY id DESC LIMIT 10",(interaction.guild_id,term,term))
            else:
                cur.execute("SELECT id,question,answer FROM sf_faq WHERE guild_id=%s ORDER BY id DESC LIMIT 10",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen SSS kaydı yok.",ephemeral=True)
        embed=discord.Embed(title="❓ Sık sorulan sorular",color=discord.Color.blurple())
        for faq_id,question,answer in rows: embed.add_field(name=f"#{faq_id} {question}",value=answer,inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="sss_sil",description="Bir SSS kaydını sil.")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def delete(interaction:discord.Interaction,sss_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM sf_faq WHERE id=%s AND guild_id=%s RETURNING id",(sss_id,interaction.guild_id))
            row=cur.fetchone()
        await interaction.response.send_message("SSS kaydı silindi." if row else "Kayıt bulunamadı.",ephemeral=True)
    return True


# ===== INLINE: server_insights.py =====
"""Server insight dashboards and opt-in member statistics."""
from datetime import datetime, timezone, timedelta
import discord
from discord import app_commands

DDL="""
CREATE TABLE IF NOT EXISTS si_message_daily(
 guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,day DATE NOT NULL,
 message_count INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(guild_id,user_id,day)
);
CREATE TABLE IF NOT EXISTS si_voice_daily(
 guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,day DATE NOT NULL,
 seconds BIGINT NOT NULL DEFAULT 0,PRIMARY KEY(guild_id,user_id,day)
);
CREATE TABLE IF NOT EXISTS si_optouts(
 guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 PRIMARY KEY(guild_id,user_id)
);
CREATE INDEX IF NOT EXISTS si_msg_day ON si_message_daily(guild_id,day);
CREATE INDEX IF NOT EXISTS si_voice_day ON si_voice_daily(guild_id,day);
"""

def register_server_insights(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="istatistik",description="Sunucu ve üye etkinlik raporları")

    @group.command(name="sunucu",description="Sunucuya ait genel bilgileri göster.")
    async def server(interaction:discord.Interaction):
        g=interaction.guild
        if not g: return await interaction.response.send_message("Sunucuda kullanılabilir.",ephemeral=True)
        embed=discord.Embed(title=f"📈 {g.name} sunucu özeti",color=discord.Color.blurple())
        embed.add_field(name="Üyeler",value=str(g.member_count or len(g.members)),inline=True)
        embed.add_field(name="Kanallar",value=str(len(g.channels)),inline=True)
        embed.add_field(name="Roller",value=str(len(g.roles)),inline=True)
        embed.add_field(name="Emojiler",value=str(len(g.emojis)),inline=True)
        embed.add_field(name="Oluşturulma",value=discord.utils.format_dt(g.created_at,style="D"),inline=True)
        embed.add_field(name="Boost",value=f"Seviye {g.premium_tier} · {g.premium_subscription_count or 0} boost",inline=True)
        if g.icon: embed.set_thumbnail(url=g.icon.url)
        await interaction.response.send_message(embed=embed)

    @group.command(name="kanallar",description="Kanal türlerine göre sunucu dağılımını göster.")
    async def channels(interaction:discord.Interaction):
        g=interaction.guild
        if not g: return await interaction.response.send_message("Sunucuda kullanılabilir.",ephemeral=True)
        counts={}
        for channel in g.channels:
            key=str(channel.type)
            counts[key]=counts.get(key,0)+1
        lines=[f"• {name}: **{count}**" for name,count in sorted(counts.items())]
        await interaction.response.send_message("🗂️ **Kanal dağılımı**\n"+"\n".join(lines),ephemeral=True)

    @group.command(name="roller",description="Sunucudaki en kalabalık rolleri listeler.")
    async def roles(interaction:discord.Interaction):
        g=interaction.guild
        if not g: return await interaction.response.send_message("Sunucuda kullanılabilir.",ephemeral=True)
        rows=sorted(((r,len(r.members)) for r in g.roles if not r.is_default()),key=lambda x:x[1],reverse=True)[:12]
        if not rows: return await interaction.response.send_message("Listelenecek rol yok.",ephemeral=True)
        await interaction.response.send_message("🎭 **Rol dağılımı**\n"+"\n".join(f"• {role.mention}: {count}" for role,count in rows),ephemeral=True)

    @group.command(name="katilim",description="Üyenin sunucuya katılım ve hesap yaşını göster.")
    async def join_info(interaction:discord.Interaction,uye:discord.Member=None):
        member=uye or interaction.user
        if not isinstance(member,discord.Member):
            return await interaction.response.send_message("Üye bilgisi alınamadı.",ephemeral=True)
        embed=discord.Embed(title=f"👋 {member.display_name}",color=member.color)
        embed.add_field(name="Sunucuya katılım",value=discord.utils.format_dt(member.joined_at,style="R") if member.joined_at else "Bilinmiyor")
        embed.add_field(name="Hesap oluşturma",value=discord.utils.format_dt(member.created_at,style="R"))
        embed.add_field(name="Rol sayısı",value=str(max(0,len(member.roles)-1)))
        embed.set_thumbnail(url=member.display_avatar.url)
        await interaction.response.send_message(embed=embed,ephemeral=True)

    @group.command(name="gizlilik",description="İstatistik kayıtlarından çık veya tekrar katıl.")
    async def privacy(interaction:discord.Interaction,tercih:str):
        if tercih not in {"katil","cik"}:
            return await interaction.response.send_message("Tercih katil veya cik olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            if tercih=="cik":
                cur.execute("INSERT INTO si_optouts(guild_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(interaction.guild_id,interaction.user.id))
            else:
                cur.execute("DELETE FROM si_optouts WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
        await interaction.response.send_message("İstatistik tercihin güncellendi.",ephemeral=True)

    @group.command(name="aktiflik",description="Son 7 günün kayıtlı mesaj aktivitesini özetle.")
    async def activity(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT COALESCE(SUM(message_count),0) FROM si_message_daily WHERE guild_id=%s AND user_id=%s AND day>=CURRENT_DATE-6",(interaction.guild_id,target.id))
            count=cur.fetchone()[0]
        await interaction.response.send_message(f"📊 {target.mention} için son 7 günde kaydedilen mesaj: **{count}**",ephemeral=True)

    @_client_listen("on_message")
    async def _record_server_insights_message(message):
        await record_message(db_cursor, message)

    tree.add_command(group)
    return True

async def record_message(db_cursor,message):
    if not message.guild or message.author.bot: return False
    with db_cursor() as (_,cur):
        cur.execute("SELECT 1 FROM si_optouts WHERE guild_id=%s AND user_id=%s",(message.guild.id,message.author.id))
        if cur.fetchone(): return False
        cur.execute("INSERT INTO si_message_daily(guild_id,user_id,day,message_count) VALUES(%s,%s,CURRENT_DATE,1) ON CONFLICT(guild_id,user_id,day) DO UPDATE SET message_count=si_message_daily.message_count+1",(message.guild.id,message.author.id))
    return True

async def record_voice_seconds(db_cursor,guild_id,user_id,seconds):
    if seconds<=0: return False
    with db_cursor() as (_,cur):
        cur.execute("SELECT 1 FROM si_optouts WHERE guild_id=%s AND user_id=%s",(guild_id,user_id))
        if cur.fetchone(): return False
        cur.execute("INSERT INTO si_voice_daily(guild_id,user_id,day,seconds) VALUES(%s,%s,CURRENT_DATE,%s) ON CONFLICT(guild_id,user_id,day) DO UPDATE SET seconds=si_voice_daily.seconds+EXCLUDED.seconds",(guild_id,user_id,int(seconds)))
    return True


# ===== INLINE: server_resources.py =====
"""Shared resource directory for useful server links and documents."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS sr_resources(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,title TEXT NOT NULL,url TEXT NOT NULL,description TEXT NOT NULL DEFAULT '',category TEXT NOT NULL DEFAULT 'Genel',created_by BIGINT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS sr_resources_category ON sr_resources(guild_id,category);
"""
def register_server_resources(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("sablon")
    if group is None: raise RuntimeError("sablon grubu bulunamadı")
    @group.command(name="kaynak_ekle",description="Sunucunun ortak kaynak listesine bağlantı ekle.")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def add(interaction:discord.Interaction,baslik:str,url:str,kategori:str="Genel",aciklama:str=""):
        if not url.startswith(("https://","http://")): return await interaction.response.send_message("Geçerli bir URL gir.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO sr_resources(guild_id,title,url,description,category,created_by) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,baslik[:100],url[:1000],aciklama[:300],kategori[:40],interaction.user.id))
            rid=cur.fetchone()[0]
        await interaction.response.send_message(f"Kaynak eklendi: #{rid}",ephemeral=True)
    @group.command(name="kaynaklar",description="Ortak kaynak listesini görüntüle.")
    async def list_resources(interaction:discord.Interaction,kategori:str=""):
        with db_cursor() as (_,cur):
            if kategori:
                cur.execute("SELECT id,title,url,description,category FROM sr_resources WHERE guild_id=%s AND category ILIKE %s ORDER BY id DESC LIMIT 20",(interaction.guild_id,"%"+kategori[:40]+"%"))
            else:
                cur.execute("SELECT id,title,url,description,category FROM sr_resources WHERE guild_id=%s ORDER BY category,title LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Kaynak bulunamadı.",ephemeral=True)
        embed=discord.Embed(title="📚 Sunucu kaynakları",color=discord.Color.blurple())
        for rid,title,url,desc,cat in rows: embed.add_field(name=f"#{rid} {title} · {cat}",value=f"{desc}\n{url}",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    return True


# ===== INLINE: server_templates.py =====
"""Reusable server message templates and announcement composer."""
import discord
from discord import app_commands
DDL="CREATE TABLE IF NOT EXISTS st_templates(guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,template_key TEXT NOT NULL,title TEXT NOT NULL,body TEXT NOT NULL,updated_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,owner_id,template_key));"
def register_server_templates(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="sablon",description="Tekrar kullanılabilir mesaj şablonları")
    @group.command(name="kaydet",description="Mesaj şablonu kaydet.")
    async def save(interaction:discord.Interaction,anahtar:str,baslik:str,metin:str):
        key=anahtar.strip().lower()
        if not key.replace("_","").isalnum() or len(key)>30: return await interaction.response.send_message("Anahtar harf, rakam ve alt çizgiden oluşmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO st_templates(guild_id,owner_id,template_key,title,body) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(guild_id,owner_id,template_key) DO UPDATE SET title=EXCLUDED.title,body=EXCLUDED.body,updated_at=NOW()",(interaction.guild_id or 0,interaction.user.id,key,baslik[:120],metin[:3000]))
        await interaction.response.send_message(f"Şablon {key} kaydedildi.",ephemeral=True)
    @group.command(name="liste",description="Kayıtlı mesaj şablonlarını listele.")
    async def list_templates(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT template_key,title FROM st_templates WHERE guild_id=%s AND owner_id=%s ORDER BY template_key",(interaction.guild_id or 0,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Kayıtlı şablon yok.",ephemeral=True)
        await interaction.response.send_message("Şablonların\n"+"\n".join(f"• {k} — {t}" for k,t in rows),ephemeral=True)
    @group.command(name="goster",description="Şablon içeriğini göster.")
    async def show_template(interaction:discord.Interaction,anahtar:str):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,body FROM st_templates WHERE guild_id=%s AND owner_id=%s AND template_key=%s",(interaction.guild_id or 0,interaction.user.id,anahtar.lower()))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Şablon bulunamadı.",ephemeral=True)
        await interaction.response.send_message(f"**{row[0]}**\n{row[1]}",ephemeral=True)
    @group.command(name="sil",description="Bir mesaj şablonunu sil.")
    async def delete_template(interaction:discord.Interaction,anahtar:str):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM st_templates WHERE guild_id=%s AND owner_id=%s AND template_key=%s RETURNING template_key",(interaction.guild_id or 0,interaction.user.id,anahtar.lower()))
            row=cur.fetchone()
        await interaction.response.send_message("Şablon silindi." if row else "Şablon bulunamadı.",ephemeral=True)
    @group.command(name="duyuru",description="Bir kanala embed duyurusu gönder.")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def announce(interaction:discord.Interaction,kanal:discord.TextChannel,baslik:str,metin:str):
        perms=kanal.permissions_for(interaction.guild.me)
        if not perms.send_messages or not perms.embed_links: return await interaction.response.send_message("Botun bu kanalda mesaj ve embed izni yok.",ephemeral=True)
        embed=discord.Embed(title=baslik[:256],description=metin[:4000],color=discord.Color.blurple())
        embed.set_footer(text=f"{interaction.guild.name} • Duyuru")
        await kanal.send(embed=embed,allowed_mentions=discord.AllowedMentions.none())
        await interaction.response.send_message(f"Duyuru {kanal.mention} kanalına gönderildi.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: voice_cards.py =====
"""Custom member card settings and stat aggregation."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS vc_card_settings(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,background_url TEXT,color INTEGER NOT NULL DEFAULT 5793266,title TEXT NOT NULL DEFAULT '',updated_at TIMESTAMPTZ DEFAULT NOW(),PRIMARY KEY(guild_id,user_id));
"""
def register_voice_cards(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=tree.get_command("istatistik")
    if group is None: raise RuntimeError("istatistik komut grubu bulunamadı")
    @group.command(name="karttema",description="Kişisel istatistik kartının renk ve arka planını ayarla.")
    async def card_theme(interaction:discord.Interaction,renk:str="#5865F2",arka_plan:str="",unvan:str=""):
        raw=renk.strip().lstrip("#")
        try:
            if len(raw)!=6: raise ValueError()
            color=int(raw,16)
        except ValueError: return await interaction.response.send_message("Renk #RRGGBB biçiminde olmalı.",ephemeral=True)
        if arka_plan and not arka_plan.startswith(("https://","http://")):
            return await interaction.response.send_message("Arka plan bağlantısı http veya https olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO vc_card_settings(guild_id,user_id,background_url,color,title) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET background_url=EXCLUDED.background_url,color=EXCLUDED.color,title=EXCLUDED.title,updated_at=NOW()",(interaction.guild_id,interaction.user.id,arka_plan[:1000] or None,color,unvan[:40]))
        await interaction.response.send_message("Kart teman kaydedildi.",ephemeral=True)
    @group.command(name="kartim",description="Kişisel aktivite kartını göster.")
    async def card(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT COALESCE(message_count,0) FROM si_message_daily WHERE guild_id=%s AND user_id=%s AND day>=CURRENT_DATE-29",(interaction.guild_id,target.id))
            message_rows=cur.fetchall()
            cur.execute("SELECT COALESCE(total_seconds,0) FROM vr_totals WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,target.id))
            voice=cur.fetchone()
            cur.execute("SELECT title,color FROM vc_card_settings WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,target.id))
            settings=cur.fetchone()
        messages=sum(row[0] for row in message_rows)
        seconds=voice[0] if voice else 0
        title,color=settings if settings else ("",0x5865F2)
        embed=discord.Embed(title=f"🏅 {target.display_name} {title}".strip(),color=discord.Color(color))
        embed.set_thumbnail(url=target.display_avatar.url)
        embed.add_field(name="Son 30 gün mesaj",value=f"{messages:,}".replace(",","."),inline=True)
        embed.add_field(name="Toplam ses",value=f"{seconds//3600} saat {(seconds%3600)//60} dakika",inline=True)
        embed.set_footer(text="İstatistik kartı • Kayıtlı veriler")
        await interaction.response.send_message(embed=embed)
    @group.command(name="karttemasifirla",description="Kart temanı varsayılana döndür.")
    async def reset_card(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM vc_card_settings WHERE guild_id=%s AND user_id=%s RETURNING user_id",(interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Kart teman sıfırlandı." if row else "Özel teman zaten yok.",ephemeral=True)
    return True


# ===== INLINE: voice_rewards.py =====
"""Voice session accounting, opt-out and voice activity rankings."""
from datetime import datetime, timezone
import discord
from discord import app_commands

DDL="""
CREATE TABLE IF NOT EXISTS vr_sessions(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,channel_id BIGINT NOT NULL,joined_at TIMESTAMPTZ NOT NULL,PRIMARY KEY(guild_id,user_id));
CREATE TABLE IF NOT EXISTS vr_totals(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,total_seconds BIGINT NOT NULL DEFAULT 0,sessions BIGINT NOT NULL DEFAULT 0,last_seen TIMESTAMPTZ,PRIMARY KEY(guild_id,user_id));
CREATE TABLE IF NOT EXISTS vr_optouts(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,PRIMARY KEY(guild_id,user_id));
CREATE INDEX IF NOT EXISTS vr_rank ON vr_totals(guild_id,total_seconds DESC);
"""
def register_voice_rewards(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @tree.command(name="sesprofil",description="Ses kanalı toplam süreni göster.")
    async def voice_profile(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT total_seconds,sessions,last_seen FROM vr_totals WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,target.id))
            row=cur.fetchone()
            cur.execute("SELECT joined_at FROM vr_sessions WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,target.id))
            active=cur.fetchone()
        total=int(row[0]) if row else 0
        if active: total+=max(0,int((datetime.now(timezone.utc)-active[0]).total_seconds()))
        hours,rem=divmod(total,3600); minutes=rem//60
        embed=discord.Embed(title=f"🎙️ {target.display_name} ses profili",color=discord.Color.blurple())
        embed.add_field(name="Toplam süre",value=f"{hours} saat {minutes} dakika")
        embed.add_field(name="Oturum",value=str(row[1] if row else 0))
        embed.add_field(name="Durum",value="Şu anda ses kanalında" if active else "Ses kanalında değil")
        if row and row[2]: embed.add_field(name="Son aktivite",value=discord.utils.format_dt(row[2],style="R"),inline=False)
        embed.set_thumbnail(url=target.display_avatar.url)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @tree.command(name="seslider",description="Sunucunun ses süresi sıralamasını göster.")
    async def voice_leaderboard(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,total_seconds FROM vr_totals WHERE guild_id=%s ORDER BY total_seconds DESC LIMIT 10",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz ses istatistiği yok.",ephemeral=True)
        lines=[]
        for pos,(uid,seconds) in enumerate(rows,1):
            member=interaction.guild.get_member(uid)
            label=member.display_name if member else f"Üye {uid}"
            h,m=divmod(int(seconds)//60,60)
            lines.append(f"{pos}. {label} — {h}s {m}dk")
        await interaction.response.send_message("🎧 **Ses sıralaması**\n"+"\n".join(lines))
    @tree.command(name="sesgizlilik",description="Ses süresi kaydını aç veya kapat.")
    async def voice_privacy(interaction:discord.Interaction,tercih:str):
        if tercih not in {"ac","kapat"}: return await interaction.response.send_message("Tercih ac veya kapat olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            if tercih=="kapat":
                cur.execute("INSERT INTO vr_optouts(guild_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(interaction.guild_id,interaction.user.id))
                cur.execute("DELETE FROM vr_sessions WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            else: cur.execute("DELETE FROM vr_optouts WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
        await interaction.response.send_message("Ses gizlilik tercihin güncellendi.",ephemeral=True)
    @_client_listen("on_voice_state_update")
    async def on_voice_state_update(member,before,after):
        if member.bot or not member.guild: return
        old=before.channel.id if before.channel else None
        new=after.channel.id if after.channel else None
        if old==new: return
        now=datetime.now(timezone.utc)
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM vr_optouts WHERE guild_id=%s AND user_id=%s",(member.guild.id,member.id))
            if cur.fetchone(): return
            if old:
                cur.execute("SELECT joined_at FROM vr_sessions WHERE guild_id=%s AND user_id=%s",(member.guild.id,member.id))
                session=cur.fetchone()
                if session:
                    seconds=max(0,int((now-session[0]).total_seconds()))
                    cur.execute("INSERT INTO vr_totals(guild_id,user_id,total_seconds,sessions,last_seen) VALUES(%s,%s,%s,1,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET total_seconds=vr_totals.total_seconds+EXCLUDED.total_seconds,sessions=vr_totals.sessions+1,last_seen=EXCLUDED.last_seen",(member.guild.id,member.id,seconds,now))
                cur.execute("DELETE FROM vr_sessions WHERE guild_id=%s AND user_id=%s",(member.guild.id,member.id))
            if new:
                cur.execute("INSERT INTO vr_sessions(guild_id,user_id,channel_id,joined_at) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET channel_id=EXCLUDED.channel_id,joined_at=EXCLUDED.joined_at",(member.guild.id,member.id,new,now))
    return True



# ===== INLINE: habit_tracker.py =====
"""Kişisel alışkanlık takibi ve günlük ilerleme."""
from datetime import date, timedelta

def register_habit_tracker(tree, db_cursor):
    with db_cursor() as (_, cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS habit_items(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(80) NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                active BOOLEAN NOT NULL DEFAULT TRUE
            );
            CREATE INDEX IF NOT EXISTS habit_items_owner ON habit_items(guild_id,user_id,active);
            CREATE TABLE IF NOT EXISTS habit_checkins(
                habit_id BIGINT NOT NULL REFERENCES habit_items(id) ON DELETE CASCADE,
                guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,checkin_day DATE NOT NULL,
                note VARCHAR(180) NOT NULL DEFAULT '',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(habit_id,checkin_day)
            );
            CREATE INDEX IF NOT EXISTS habit_checkins_user ON habit_checkins(guild_id,user_id,checkin_day DESC);
        """)
    group=app_commands.Group(name="aliskanlik",description="Kişisel alışkanlık ve günlük hedef takibi")

    @group.command(name="ekle",description="Takip etmek istediğin yeni bir alışkanlık oluştur.")
    async def habit_add(interaction:discord.Interaction,ad:str):
        title=" ".join(ad.split()).strip()
        if not title or len(title)>80:
            return await interaction.response.send_message("Alışkanlık adı 1-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM habit_items WHERE guild_id=%s AND user_id=%s AND active=TRUE",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=12:
                return await interaction.response.send_message("En fazla 12 aktif alışkanlık takip edebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO habit_items(guild_id,user_id,title) VALUES(%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title))
            hid=cur.fetchone()[0]
        await interaction.response.send_message(f"Alışkanlık oluşturuldu: {title} (no: {hid})",ephemeral=True)

    @group.command(name="liste",description="Alışkanlıklarını ve bugünkü durumlarını göster.")
    async def habit_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("""
                SELECT h.id,h.title,EXISTS(SELECT 1 FROM habit_checkins c WHERE c.habit_id=h.id AND c.checkin_day=%s),
                (SELECT COUNT(*) FROM habit_checkins c WHERE c.habit_id=h.id)
                FROM habit_items h WHERE h.guild_id=%s AND h.user_id=%s AND h.active=TRUE ORDER BY h.id
            """,(date.today(),interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows:
            return await interaction.response.send_message("Henüz alışkanlık eklemedin.",ephemeral=True)
        lines=[f"{'✅' if done else '⬜'} #{hid} {title} — {total} tamamlanma" for hid,title,done,total in rows]
        await interaction.response.send_message("Alışkanlıkların\n"+"\n".join(lines),ephemeral=True)

    @group.command(name="isaretle",description="Bir alışkanlığı bugün tamamlandı olarak işaretle.")
    async def habit_checkin(interaction:discord.Interaction,aliskanlik_id:int,not_:str=""):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title FROM habit_items WHERE id=%s AND guild_id=%s AND user_id=%s AND active=TRUE",(aliskanlik_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
            if not row:
                return await interaction.response.send_message("Aktif alışkanlık bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO habit_checkins(habit_id,guild_id,user_id,checkin_day,note) VALUES(%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                        (aliskanlik_id,interaction.guild_id,interaction.user.id,date.today(),(not_ or "")[:180]))
            created=cur.rowcount>0
        await interaction.response.send_message(f"{row[0]} bugün tamamlandı." if created else "Bugün zaten işaretlenmiş.",ephemeral=True)

    @group.command(name="istatistik",description="Bir alışkanlığın toplam ve devam eden gün sayısını göster.")
    async def habit_stats(interaction:discord.Interaction,aliskanlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title FROM habit_items WHERE id=%s AND guild_id=%s AND user_id=%s",(aliskanlik_id,interaction.guild_id,interaction.user.id))
            habit=cur.fetchone()
            if not habit:
                return await interaction.response.send_message("Alışkanlık bulunamadı.",ephemeral=True)
            cur.execute("SELECT checkin_day FROM habit_checkins WHERE habit_id=%s ORDER BY checkin_day DESC LIMIT 400",(aliskanlik_id,))
            days=[x[0] for x in cur.fetchall()]
        day_set=set(days); streak=0; cursor_day=date.today()
        if cursor_day not in day_set: cursor_day-=timedelta(days=1)
        while cursor_day in day_set:
            streak+=1; cursor_day-=timedelta(days=1)
        embed=discord.Embed(title=f"İlerleme: {habit[0]}",color=discord.Color.green())
        embed.add_field(name="Toplam",value=str(len(days)))
        embed.add_field(name="Mevcut seri",value=f"{streak} gün")
        embed.add_field(name="Son kayıt",value=days[0].strftime("%d.%m.%Y") if days else "Yok")
        await interaction.response.send_message(embed=embed,ephemeral=True)

    @group.command(name="sil",description="Kendi alışkanlığını arşivle.")
    async def habit_delete(interaction:discord.Interaction,aliskanlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE habit_items SET active=FALSE WHERE id=%s AND guild_id=%s AND user_id=%s AND active=TRUE",(aliskanlik_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Alışkanlık arşivlendi." if changed else "Alışkanlık bulunamadı.",ephemeral=True)

    @group.command(name="siralama",description="Son 30 günde en çok alışkanlık tamamlayan üyeleri göster.")
    async def habit_rank(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,COUNT(*) FROM habit_checkins WHERE guild_id=%s AND checkin_day>=CURRENT_DATE-INTERVAL '30 days' GROUP BY user_id ORDER BY COUNT(*) DESC LIMIT 10",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows:
            return await interaction.response.send_message("Son 30 günde kayıt yok.",ephemeral=True)
        lines=[]
        for pos,(uid,total) in enumerate(rows,1):
            member=interaction.guild.get_member(uid)
            lines.append(f"{pos}. {member.display_name if member else 'Üye'} — {total}")
        await interaction.response.send_message("Son 30 gün alışkanlık sıralaması\n"+"\n".join(lines))
    tree.add_command(group)
    return True


# ===== INLINE: reading_library.py =====
"""Kitap, makale ve kurs takip listesi."""
def register_reading_library(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS reading_library(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(140) NOT NULL,author VARCHAR(100) NOT NULL DEFAULT '',
                kind VARCHAR(20) NOT NULL DEFAULT 'kitap',status VARCHAR(20) NOT NULL DEFAULT 'bekliyor',
                rating SMALLINT,note VARCHAR(500) NOT NULL DEFAULT '',
                added_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(kind IN ('kitap','makale','kurs','diger')),
                CHECK(status IN ('bekliyor','okunuyor','tamamlandi'))
            );
            CREATE INDEX IF NOT EXISTS reading_library_owner ON reading_library(guild_id,user_id,status,added_at DESC);
        """)
    group=app_commands.Group(name="okuma",description="Kitap, makale ve kurs takip listeni yönet")

    @group.command(name="ekle",description="Okuma veya öğrenme listene kaynak ekle.")
    async def reading_add(interaction:discord.Interaction,baslik:str,tur:str="kitap",yazar:str=""):
        title=" ".join(baslik.split()).strip(); kind=tur.strip().lower()
        if not title or len(title)>140 or kind not in {"kitap","makale","kurs","diger"}:
            return await interaction.response.send_message("Başlık 1-140 karakter; tür kitap, makale, kurs veya diger olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM reading_library WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=100:
                return await interaction.response.send_message("Listende en fazla 100 kaynak tutabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO reading_library(guild_id,user_id,title,author,kind) VALUES(%s,%s,%s,%s,%s) RETURNING id",
                        (interaction.guild_id,interaction.user.id,title,(yazar or "")[:100],kind))
            item_id=cur.fetchone()[0]
        await interaction.response.send_message(f"Kaynak eklendi: {title} (no: {item_id})",ephemeral=True)

    @group.command(name="liste",description="Kaynaklarını durumlarına göre göster.")
    async def reading_list(interaction:discord.Interaction,durum:str="hepsi"):
        if durum not in {"hepsi","bekliyor","okunuyor","tamamlandi"}:
            return await interaction.response.send_message("Durum hepsi, bekliyor, okunuyor veya tamamlandi olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            if durum=="hepsi":
                cur.execute("SELECT id,title,author,kind,status,rating FROM reading_library WHERE guild_id=%s AND user_id=%s ORDER BY updated_at DESC LIMIT 20",(interaction.guild_id,interaction.user.id))
            else:
                cur.execute("SELECT id,title,author,kind,status,rating FROM reading_library WHERE guild_id=%s AND user_id=%s AND status=%s ORDER BY updated_at DESC LIMIT 20",(interaction.guild_id,interaction.user.id,durum))
            rows=cur.fetchall()
        if not rows:
            return await interaction.response.send_message("Bu filtrede kaynak bulunamadı.",ephemeral=True)
        labels={"bekliyor":"Bekliyor","okunuyor":"Devam ediyor","tamamlandi":"Tamamlandı"}
        lines=[f"#{rid} {title}"+(f" — {author}" if author else "")+f"\n{kind.title()} · {labels[status]}"+(f" · {rating}/5" if rating else "") for rid,title,author,kind,status,rating in rows]
        await interaction.response.send_message("Okuma listem\n"+"\n".join(lines),ephemeral=True)

    @group.command(name="durum",description="Bir kaynağın okuma durumunu güncelle.")
    async def reading_status(interaction:discord.Interaction,kayit_id:int,durum:str):
        if durum not in {"bekliyor","okunuyor","tamamlandi"}:
            return await interaction.response.send_message("Durum bekliyor, okunuyor veya tamamlandi olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE reading_library SET status=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(durum,kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Durum güncellendi." if changed else "Kayıt bulunamadı.",ephemeral=True)

    @group.command(name="puanla",description="Bir kaynağa 1-5 arası puan ver.")
    async def reading_rate(interaction:discord.Interaction,kayit_id:int,puan:app_commands.Range[int,1,5],yorum:str=""):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE reading_library SET rating=%s,note=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(puan,(yorum or "")[:500],kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Puan kaydedildi." if changed else "Kayıt bulunamadı.",ephemeral=True)

    @group.command(name="sil",description="Kendi listenden bir kaydı sil.")
    async def reading_remove(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM reading_library WHERE id=%s AND guild_id=%s AND user_id=%s",(kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kayıt silindi." if changed else "Kayıt bulunamadı.",ephemeral=True)

    @group.command(name="istatistik",description="Okuma listendeki ilerlemeyi özetle.")
    async def reading_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("""
                SELECT COUNT(*),COUNT(*) FILTER(WHERE status='bekliyor'),
                COUNT(*) FILTER(WHERE status='okunuyor'),COUNT(*) FILTER(WHERE status='tamamlandi'),
                ROUND(AVG(rating)::numeric,1)
                FROM reading_library WHERE guild_id=%s AND user_id=%s
            """,(interaction.guild_id,interaction.user.id))
            total,waiting,active,done,average=cur.fetchone()
        embed=discord.Embed(title="Okuma istatistiklerin",color=discord.Color.blurple())
        for label,value in [("Toplam",total),("Bekleyen",waiting),("Devam eden",active),("Tamamlanan",done),("Ortalama puan",f"{average}/5" if average is not None else "Henüz yok")]:
            embed.add_field(name=label,value=str(value))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# Yeni moderasyon dışı özelliklerin kaydı.
register_habit_tracker(tree,db_cursor)
register_reading_library(tree,db_cursor)



# ===== INLINE: community_question_board.py =====
"""Üyelerin birbirine soru sorup yanıtlayabildiği bilgi panosu."""
def register_question_board(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_questions(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,body VARCHAR(1600) NOT NULL,
                category VARCHAR(40) NOT NULL DEFAULT 'genel',status VARCHAR(16) NOT NULL DEFAULT 'acik',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),closed_at TIMESTAMPTZ
            );
            CREATE INDEX IF NOT EXISTS community_questions_feed ON community_questions(guild_id,status,created_at DESC);
            CREATE TABLE IF NOT EXISTS community_answers(
                id BIGSERIAL PRIMARY KEY,question_id BIGINT NOT NULL REFERENCES community_questions(id) ON DELETE CASCADE,
                guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,body VARCHAR(1600) NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS community_answers_question ON community_answers(question_id,created_at);
        """)
    group=app_commands.Group(name="soru",description="Topluluk soru-cevap ve bilgi paylaşım panosu")
    @group.command(name="sor",description="Sunucuya yeni bir soru gönder.")
    async def ask(interaction:discord.Interaction,baslik:str,aciklama:str,kategori:str="genel"):
        title=" ".join(baslik.split()).strip(); body=aciklama.strip()
        if not title or len(title)>120 or not body or len(body)>1600:
            return await interaction.response.send_message("Başlık en fazla 120, açıklama 1-1600 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_questions WHERE guild_id=%s AND user_id=%s AND created_at>NOW()-INTERVAL '1 hour'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=5:
                return await interaction.response.send_message("Saatte en fazla 5 soru açabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_questions(guild_id,user_id,title,body,category) VALUES(%s,%s,%s,%s,%s) RETURNING id",
                        (interaction.guild_id,interaction.user.id,title,body," ".join(kategori.split())[:40] or "genel"))
            qid=cur.fetchone()[0]
        await interaction.response.send_message(f"Sorun panoya eklendi. Soru no: {qid}",ephemeral=True)
    @group.command(name="liste",description="Açık topluluk sorularını göster.")
    async def question_list(interaction:discord.Interaction,kategori:str=""):
        with db_cursor() as (_,cur):
            if kategori.strip():
                cur.execute("SELECT id,title,category,user_id FROM community_questions WHERE guild_id=%s AND status='acik' AND LOWER(category)=LOWER(%s) ORDER BY created_at DESC LIMIT 12",(interaction.guild_id,kategori.strip()[:40]))
            else:
                cur.execute("SELECT id,title,category,user_id FROM community_questions WHERE guild_id=%s AND status='acik' ORDER BY created_at DESC LIMIT 12",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Açık soru bulunamadı.",ephemeral=True)
        lines=[f"#{qid} **{title}** · {category} · <@{uid}>" for qid,title,category,uid in rows]
        await interaction.response.send_message("Açık sorular\n"+"\n".join(lines),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="detay",description="Bir sorunun açıklamasını ve yanıtlarını görüntüle.")
    async def question_detail(interaction:discord.Interaction,soru_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,title,body,category,status FROM community_questions WHERE id=%s AND guild_id=%s",(soru_id,interaction.guild_id))
            q=cur.fetchone()
            if not q: return await interaction.response.send_message("Soru bulunamadı.",ephemeral=True)
            cur.execute("SELECT id,user_id,body FROM community_answers WHERE question_id=%s ORDER BY created_at LIMIT 8",(soru_id,))
            answers=cur.fetchall()
        embed=discord.Embed(title=q[1],description=q[2],color=discord.Color.blurple())
        embed.add_field(name="Kategori",value=q[3]); embed.add_field(name="Durum",value=q[4])
        embed.add_field(name="Soruyu soran",value=f"<@{q[0]}>")
        answer_text="\n\n".join(f"Yanıt #{aid} · <@{uid}>\n{body}" for aid,uid,body in answers) or "Henüz yanıt yok."
        embed.add_field(name="Yanıtlar",value=answer_text[:1024],inline=False)
        await interaction.response.send_message(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="yanitla",description="Açık bir soruya yanıt gönder.")
    async def question_answer(interaction:discord.Interaction,soru_id:int,yanit:str):
        body=yanit.strip()
        if not body or len(body)>1600: return await interaction.response.send_message("Yanıt 1-1600 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT status FROM community_questions WHERE id=%s AND guild_id=%s",(soru_id,interaction.guild_id))
            q=cur.fetchone()
            if not q or q[0]!="acik": return await interaction.response.send_message("Soru bulunamadı veya kapalı.",ephemeral=True)
            cur.execute("INSERT INTO community_answers(question_id,guild_id,user_id,body) VALUES(%s,%s,%s,%s) RETURNING id",(soru_id,interaction.guild_id,interaction.user.id,body))
            aid=cur.fetchone()[0]
        await interaction.response.send_message(f"Yanıtın eklendi. Yanıt no: {aid}",ephemeral=True)
    @group.command(name="cozuldu",description="Kendi sorunu çözüldü olarak işaretle.")
    async def question_solved(interaction:discord.Interaction,soru_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE community_questions SET status='cozuldu',closed_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s AND status='acik'",(soru_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Soru çözüldü olarak işaretlendi." if changed else "Yalnızca kendi açık sorunu kapatabilirsin.",ephemeral=True)
    @group.command(name="yeniden_ac",description="Kendi çözülen sorunu tekrar aç.")
    async def question_reopen(interaction:discord.Interaction,soru_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE community_questions SET status='acik',closed_at=NULL WHERE id=%s AND guild_id=%s AND user_id=%s AND status='cozuldu'",(soru_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Soru tekrar açıldı." if changed else "Yeniden açılabilecek sorun bulunamadı.",ephemeral=True)
    @group.command(name="sil",description="Kendi sorunu ve yanıtlarını sil.")
    async def question_delete(interaction:discord.Interaction,soru_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM community_questions WHERE id=%s AND guild_id=%s AND user_id=%s",(soru_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Soru silindi." if changed else "Soru bulunamadı veya sana ait değil.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: community_team_finder.py =====
"""Oyun, çalışma ve ortak ilgi alanları için ekip bulma."""
def register_team_finder(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_teams(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,
                name VARCHAR(70) NOT NULL,topic VARCHAR(120) NOT NULL,description VARCHAR(500) NOT NULL DEFAULT '',
                capacity SMALLINT NOT NULL DEFAULT 5,status VARCHAR(12) NOT NULL DEFAULT 'open',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),UNIQUE(guild_id,name)
            );
            CREATE TABLE IF NOT EXISTS community_team_members(
                team_id BIGINT NOT NULL REFERENCES community_teams(id) ON DELETE CASCADE,
                guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(team_id,user_id)
            );
            CREATE INDEX IF NOT EXISTS community_team_feed ON community_teams(guild_id,status,created_at DESC);
        """)
    group=app_commands.Group(name="ekip",description="Oyun, çalışma ve ilgi alanı ekipleri")
    @group.command(name="olustur",description="Yeni bir topluluk ekibi oluştur.")
    async def team_create(interaction:discord.Interaction,ad:str,konu:str,kapasite:app_commands.Range[int,2,20]=5,aciklama:str=""):
        name=" ".join(ad.split()).strip(); topic=" ".join(konu.split()).strip()
        if not name or len(name)>70 or not topic or len(topic)>120:
            return await interaction.response.send_message("Ekip adı 1-70, konu 1-120 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_teams WHERE guild_id=%s AND owner_id=%s AND status='open'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=3: return await interaction.response.send_message("En fazla 3 açık ekip oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_teams(guild_id,owner_id,name,topic,description,capacity) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,name,topic,(aciklama or "")[:500],kapasite))
            tid=cur.fetchone()[0]
            cur.execute("INSERT INTO community_team_members(team_id,guild_id,user_id) VALUES(%s,%s,%s)",(tid,interaction.guild_id,interaction.user.id))
        await interaction.response.send_message(f"Ekip oluşturuldu: {name} (no: {tid})",ephemeral=True)
    @group.command(name="liste",description="Katılıma açık ekipleri listele.")
    async def team_list(interaction:discord.Interaction,konu:str=""):
        with db_cursor() as (_,cur):
            if konu.strip():
                cur.execute("SELECT t.id,t.name,t.topic,t.owner_id,t.capacity,COUNT(m.user_id) FROM community_teams t LEFT JOIN community_team_members m ON m.team_id=t.id WHERE t.guild_id=%s AND t.status='open' AND LOWER(t.topic) LIKE LOWER(%s) GROUP BY t.id ORDER BY t.created_at DESC LIMIT 15",(interaction.guild_id,f"%{konu.strip()[:60]}%"))
            else:
                cur.execute("SELECT t.id,t.name,t.topic,t.owner_id,t.capacity,COUNT(m.user_id) FROM community_teams t LEFT JOIN community_team_members m ON m.team_id=t.id WHERE t.guild_id=%s AND t.status='open' GROUP BY t.id ORDER BY t.created_at DESC LIMIT 15",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Katılıma açık ekip yok.",ephemeral=True)
        lines=[f"#{tid} **{name}** · {topic} · {count}/{capacity} · lider <@{owner}>" for tid,name,topic,owner,capacity,count in rows]
        await interaction.response.send_message("Açık ekipler\n"+"\n".join(lines),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="katil",description="Kontenjanı olan açık bir ekibe katıl.")
    async def team_join(interaction:discord.Interaction,ekip_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT capacity,status FROM community_teams WHERE id=%s AND guild_id=%s FOR UPDATE",(ekip_id,interaction.guild_id))
            team=cur.fetchone()
            if not team or team[1]!="open": return await interaction.response.send_message("Açık ekip bulunamadı.",ephemeral=True)
            cur.execute("SELECT COUNT(*) FROM community_team_members WHERE team_id=%s",(ekip_id,))
            if cur.fetchone()[0]>=team[0]: return await interaction.response.send_message("Kontenjan dolmuş.",ephemeral=True)
            cur.execute("INSERT INTO community_team_members(team_id,guild_id,user_id) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",(ekip_id,interaction.guild_id,interaction.user.id))
            joined=cur.rowcount>0
        await interaction.response.send_message("Ekibe katıldın." if joined else "Zaten ekip üyesisin.",ephemeral=True)
    @group.command(name="ayril",description="Üyesi olduğun ekipten ayrıl.")
    async def team_leave(interaction:discord.Interaction,ekip_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT owner_id FROM community_teams WHERE id=%s AND guild_id=%s",(ekip_id,interaction.guild_id))
            team=cur.fetchone()
            if not team: return await interaction.response.send_message("Ekip bulunamadı.",ephemeral=True)
            if team[0]==interaction.user.id: return await interaction.response.send_message("Ekip lideri ayrılamaz; ekibi kapatabilir.",ephemeral=True)
            cur.execute("DELETE FROM community_team_members WHERE team_id=%s AND user_id=%s",(ekip_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Ekipten ayrıldın." if changed else "Bu ekibin üyesi değilsin.",ephemeral=True)
    @group.command(name="uyeler",description="Bir ekibin üyelerini görüntüle.")
    async def team_members(interaction:discord.Interaction,ekip_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT t.name,t.topic,t.owner_id,t.description,m.user_id FROM community_teams t LEFT JOIN community_team_members m ON m.team_id=t.id WHERE t.id=%s AND t.guild_id=%s ORDER BY m.joined_at",(ekip_id,interaction.guild_id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Ekip bulunamadı.",ephemeral=True)
        name,topic,owner,description,_=rows[0]
        members=[f"• <@{r[4]}>" for r in rows if r[4] is not None]
        embed=discord.Embed(title=name,description=description or "Açıklama yok.",color=discord.Color.blurple())
        embed.add_field(name="Konu",value=topic); embed.add_field(name="Lider",value=f"<@{owner}>")
        embed.add_field(name=f"Üyeler ({len(members)})",value="\n".join(members)[:1024] or "Henüz üye yok.")
        await interaction.response.send_message(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="kapat",description="Kendi oluşturduğun ekibi katılıma kapat.")
    async def team_close(interaction:discord.Interaction,ekip_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE community_teams SET status='closed' WHERE id=%s AND guild_id=%s AND owner_id=%s AND status='open'",(ekip_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Ekip kapatıldı." if changed else "Açık ekibin bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_question_board(tree,db_cursor)
register_team_finder(tree,db_cursor)



# ===== INLINE: focus_sessions.py =====
"""Ders ve çalışma oturumları için kişisel odak takip sistemi."""
from datetime import datetime, timezone

def register_focus_sessions(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS focus_active(
                guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,started_at TIMESTAMPTZ NOT NULL,
                target_minutes SMALLINT NOT NULL DEFAULT 25,topic VARCHAR(100) NOT NULL DEFAULT '',
                PRIMARY KEY(guild_id,user_id)
            );
            CREATE TABLE IF NOT EXISTS focus_history(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                started_at TIMESTAMPTZ NOT NULL,ended_at TIMESTAMPTZ NOT NULL,
                duration_seconds INTEGER NOT NULL,topic VARCHAR(100) NOT NULL DEFAULT ''
            );
            CREATE INDEX IF NOT EXISTS focus_history_user ON focus_history(guild_id,user_id,ended_at DESC);
        """)
    group=app_commands.Group(name="odak",description="Ders ve çalışma sürelerini takip et")
    @group.command(name="baslat",description="Yeni bir odak oturumu başlat.")
    async def focus_start(interaction:discord.Interaction,dakika:app_commands.Range[int,5,180]=25,konu:str=""):
        now=datetime.now(timezone.utc); topic=" ".join(konu.split()).strip()[:100]
        with db_cursor() as (_,cur):
            cur.execute("SELECT started_at FROM focus_active WHERE guild_id=%s AND user_id=%s FOR UPDATE",(interaction.guild_id,interaction.user.id))
            active=cur.fetchone()
            if active:
                elapsed=max(0,int((now-active[0]).total_seconds()//60))
                return await interaction.response.send_message(f"Zaten açık bir oturumun var. Şu ana kadar {elapsed} dakika geçti.",ephemeral=True)
            cur.execute("INSERT INTO focus_active(guild_id,user_id,started_at,target_minutes,topic) VALUES(%s,%s,%s,%s,%s)",(interaction.guild_id,interaction.user.id,now,dakika,topic))
        await interaction.response.send_message(f"Odak oturumu başladı: {dakika} dakika hedef. Konu: {topic or 'Belirtilmedi'}",ephemeral=True)
    @group.command(name="bitir",description="Açık odak oturumunu tamamla ve kaydet.")
    async def focus_finish(interaction:discord.Interaction):
        now=datetime.now(timezone.utc)
        with db_cursor() as (_,cur):
            cur.execute("SELECT started_at,topic,target_minutes FROM focus_active WHERE guild_id=%s AND user_id=%s FOR UPDATE",(interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
            if not row: return await interaction.response.send_message("Açık odak oturumun yok.",ephemeral=True)
            seconds=max(0,int((now-row[0]).total_seconds()))
            cur.execute("DELETE FROM focus_active WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            cur.execute("INSERT INTO focus_history(guild_id,user_id,started_at,ended_at,duration_seconds,topic) VALUES(%s,%s,%s,%s,%s,%s)",(interaction.guild_id,interaction.user.id,row[0],now,seconds,row[1]))
        minutes=seconds//60; target_met=seconds>=row[2]*60
        await interaction.response.send_message(f"Oturum kaydedildi: {minutes} dakika. "+("Hedefini tamamladın!" if target_met else f"Hedefin {row[2]} dakikaydı."),ephemeral=True)
    @group.command(name="durum",description="Devam eden odak oturumunun durumunu göster.")
    async def focus_status(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT started_at,target_minutes,topic FROM focus_active WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Şu anda açık bir odak oturumun yok.",ephemeral=True)
        elapsed=max(0,int((datetime.now(timezone.utc)-row[0]).total_seconds()//60))
        await interaction.response.send_message(f"Odak süren: {elapsed} dakika. Hedef: {row[1]} dakika. Konu: {row[2] or 'Belirtilmedi'}",ephemeral=True)
    @group.command(name="istatistik",description="Toplam çalışma süreni ve oturum sayını göster.")
    async def focus_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COALESCE(SUM(duration_seconds),0),COALESCE(AVG(duration_seconds),0) FROM focus_history WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            count,total,average=cur.fetchone()
            cur.execute("SELECT topic,COUNT(*),SUM(duration_seconds) FROM focus_history WHERE guild_id=%s AND user_id=%s AND topic<>'' GROUP BY topic ORDER BY SUM(duration_seconds) DESC LIMIT 5",(interaction.guild_id,interaction.user.id))
            topics=cur.fetchall()
        embed=discord.Embed(title="Odak istatistiklerin",color=discord.Color.blurple())
        embed.add_field(name="Oturum",value=str(count))
        embed.add_field(name="Toplam süre",value=f"{int(total)//3600} saat {int(total)%3600//60} dakika")
        embed.add_field(name="Ortalama oturum",value=f"{int(average)//60} dakika")
        if topics:
            embed.add_field(name="En çok çalıştığın konular",value="\n".join(f"{name}: {int(seconds)//60} dk ({n} oturum)" for name,n,seconds in topics)[:1024],inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="siralama",description="Sunucunun son 30 günlük odak süresi sıralamasını göster.")
    async def focus_rank(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,SUM(duration_seconds) FROM focus_history WHERE guild_id=%s AND ended_at>NOW()-INTERVAL '30 days' GROUP BY user_id ORDER BY SUM(duration_seconds) DESC LIMIT 10",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Son 30 günde çalışma oturumu yok.",ephemeral=True)
        lines=[]
        for pos,(uid,seconds) in enumerate(rows,1):
            member=interaction.guild.get_member(uid); mins=int(seconds)//60
            lines.append(f"{pos}. {member.display_name if member else 'Üye'} — {mins//60}s {mins%60}dk")
        await interaction.response.send_message("Son 30 gün odak sıralaması\n"+"\n".join(lines))
    @group.command(name="gecmis",description="Son çalışma oturumlarını listele.")
    async def focus_history(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT topic,duration_seconds,ended_at FROM focus_history WHERE guild_id=%s AND user_id=%s ORDER BY ended_at DESC LIMIT 10",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz çalışma oturumun yok.",ephemeral=True)
        lines=[f"{ended.strftime('%d.%m %H:%M')} · {int(seconds)//60} dk · {topic or 'Konu belirtilmedi'}" for topic,seconds,ended in rows]
        await interaction.response.send_message("Son odak oturumların\n"+"\n".join(lines),ephemeral=True)
    tree.add_command(group)
    return True


register_focus_sessions(tree,db_cursor)



# ===== INLINE: personal_notebook.py =====
"""Kullanıcıların kendi özel notlarını sunucu içinde saklaması."""
def register_personal_notebook(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_notes(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(100) NOT NULL,body TEXT NOT NULL,tag VARCHAR(40) NOT NULL DEFAULT '',
                pinned BOOLEAN NOT NULL DEFAULT FALSE,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS personal_notes_owner ON personal_notes(guild_id,user_id,updated_at DESC);
        """)
    group=app_commands.Group(name="notdefteri",description="Kişisel notlarını özel olarak sakla ve düzenle")
    @group.command(name="ekle",description="Yeni bir özel not oluştur.")
    async def note_add(interaction:discord.Interaction,baslik:str,icerik:str,etiket:str=""):
        title=" ".join(baslik.split()).strip(); body=icerik.strip()
        if not title or len(title)>100 or not body or len(body)>4000:
            return await interaction.response.send_message("Başlık 1-100, içerik 1-4000 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_notes WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=100: return await interaction.response.send_message("En fazla 100 not saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_notes(guild_id,user_id,title,body,tag) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,body,(etiket or "")[:40]))
            nid=cur.fetchone()[0]
        await interaction.response.send_message(f"Notun kaydedildi. Not no: {nid}",ephemeral=True)
    @group.command(name="liste",description="Kendi notlarını listele.")
    async def note_list(interaction:discord.Interaction,etiket:str=""):
        with db_cursor() as (_,cur):
            if etiket.strip():
                cur.execute("SELECT id,title,tag,pinned,updated_at FROM personal_notes WHERE guild_id=%s AND user_id=%s AND LOWER(tag)=LOWER(%s) ORDER BY pinned DESC,updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id,etiket.strip()[:40]))
            else:
                cur.execute("SELECT id,title,tag,pinned,updated_at FROM personal_notes WHERE guild_id=%s AND user_id=%s ORDER BY pinned DESC,updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Not bulunamadı.",ephemeral=True)
        lines=[f"{'📌 ' if pin else ''}#{nid} **{title}**"+(f" · {tag}" if tag else "")+f" · {updated:%d.%m.%Y}" for nid,title,tag,pin,updated in rows]
        await interaction.response.send_message("Not defterin\n"+"\n".join(lines),ephemeral=True)
    @group.command(name="oku",description="Bir notunun içeriğini göster.")
    async def note_read(interaction:discord.Interaction,not_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,body,tag,pinned,updated_at FROM personal_notes WHERE id=%s AND guild_id=%s AND user_id=%s",(not_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Not bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1][:4000],color=discord.Color.blurple())
        embed.add_field(name="Etiket",value=row[2] or "Yok"); embed.add_field(name="Sabit",value="Evet" if row[3] else "Hayır")
        embed.set_footer(text=f"Güncellendi: {row[4].strftime('%d.%m.%Y %H:%M')}")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="duzenle",description="Bir notunun başlığını veya içeriğini güncelle.")
    async def note_edit(interaction:discord.Interaction,not_id:int,baslik:str,icerik:str):
        title=" ".join(baslik.split()).strip(); body=icerik.strip()
        if not title or len(title)>100 or not body or len(body)>4000: return await interaction.response.send_message("Başlık veya içerik uzunluğu geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_notes SET title=%s,body=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(title,body,not_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Not güncellendi." if changed else "Not bulunamadı.",ephemeral=True)
    @group.command(name="sabitle",description="Notunu listenin üstüne sabitle veya sabitlemeyi kaldır.")
    async def note_pin(interaction:discord.Interaction,not_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_notes SET pinned=NOT pinned,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s RETURNING pinned",(not_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message(("Not sabitlendi." if row[0] else "Sabitleme kaldırıldı.") if row else "Not bulunamadı.",ephemeral=True)
    @group.command(name="ara",description="Notlarında başlık veya içerik içinde arama yap.")
    async def note_search(interaction:discord.Interaction,kelime:str):
        term=kelime.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,tag FROM personal_notes WHERE guild_id=%s AND user_id=%s AND (title ILIKE %s OR body ILIKE %s) ORDER BY updated_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id,f"%{term}%",f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen not yok.",ephemeral=True)
        await interaction.response.send_message("Arama sonuçları\n"+"\n".join(f"#{i} {t} · {tag or 'Etiketsiz'}" for i,t,tag in rows),ephemeral=True)
    @group.command(name="sil",description="Kendi notunu sil.")
    async def note_delete(interaction:discord.Interaction,not_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_notes WHERE id=%s AND guild_id=%s AND user_id=%s",(not_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Not silindi." if changed else "Not bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Not defterinin özetini göster.")
    async def note_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(*) FILTER(WHERE pinned),COUNT(DISTINCT tag) FILTER(WHERE tag<>''),MAX(updated_at) FROM personal_notes WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            total,pinned,tags,last=cur.fetchone()
        embed=discord.Embed(title="Not defteri özeti",color=discord.Color.blurple())
        embed.add_field(name="Toplam not",value=str(total)); embed.add_field(name="Sabit not",value=str(pinned)); embed.add_field(name="Etiket",value=str(tags))
        embed.add_field(name="Son güncelleme",value=last.strftime("%d.%m.%Y") if last else "Henüz yok")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: personal_goals.py =====
"""Kişisel hedefler, ölçülebilir ilerleme ve tamamlanma geçmişi."""
def register_personal_goals(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_goals(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,description VARCHAR(500) NOT NULL DEFAULT '',
                target NUMERIC(12,2) NOT NULL DEFAULT 100,current NUMERIC(12,2) NOT NULL DEFAULT 0,
                unit VARCHAR(24) NOT NULL DEFAULT 'puan',status VARCHAR(16) NOT NULL DEFAULT 'aktif',
                due_date DATE,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(target>0),CHECK(current>=0),CHECK(status IN ('aktif','tamamlandi','iptal'))
            );
            CREATE INDEX IF NOT EXISTS personal_goals_owner ON personal_goals(guild_id,user_id,status,due_date);
            CREATE TABLE IF NOT EXISTS personal_goal_logs(
                id BIGSERIAL PRIMARY KEY,goal_id BIGINT NOT NULL REFERENCES personal_goals(id) ON DELETE CASCADE,
                amount NUMERIC(12,2) NOT NULL,note VARCHAR(180) NOT NULL DEFAULT '',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
        """)
    group=app_commands.Group(name="hedefler",description="Kendi hedeflerini oluştur ve ilerlemeni takip et")
    @group.command(name="ekle",description="Yeni ölçülebilir hedef oluştur.")
    async def goal_add(interaction:discord.Interaction,baslik:str,hedef:app_commands.Range[float,0.01,100000000],birim:str="puan",aciklama:str="",son_tarih:str=""):
        title=" ".join(baslik.split()).strip(); unit=" ".join(birim.split()).strip()[:24]
        if not title or len(title)>120: return await interaction.response.send_message("Başlık 1-120 karakter olmalı.",ephemeral=True)
        due=None
        if son_tarih:
            try: due=date.fromisoformat(son_tarih)
            except ValueError: return await interaction.response.send_message("Tarih YYYY-AA-GG biçiminde olmalı.",ephemeral=True)
            if due<date.today(): return await interaction.response.send_message("Geçmiş tarih seçemezsin.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_goals WHERE guild_id=%s AND user_id=%s AND status='aktif'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=20: return await interaction.response.send_message("En fazla 20 aktif hedefin olabilir.",ephemeral=True)
            cur.execute("INSERT INTO personal_goals(guild_id,user_id,title,description,target,unit,due_date) VALUES(%s,%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,(aciklama or "")[:500],hedef,unit or "puan",due))
            gid=cur.fetchone()[0]
        await interaction.response.send_message(f"Hedef oluşturuldu: {title} (no: {gid})",ephemeral=True)
    @group.command(name="liste",description="Aktif hedeflerini ve ilerleme yüzdelerini göster.")
    async def goal_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,current,target,unit,due_date FROM personal_goals WHERE guild_id=%s AND user_id=%s AND status='aktif' ORDER BY due_date NULLS LAST,created_at LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Aktif hedefin yok.",ephemeral=True)
        lines=[]
        for gid,title,current,target,unit,due in rows:
            pct=min(100,float(current)/float(target)*100)
            lines.append(f"#{gid} **{title}** — {current:g}/{target:g} {unit} ({pct:.0f}%)"+(f" · son: {due:%d.%m.%Y}" if due else ""))
        await interaction.response.send_message("Aktif hedeflerin\n"+"\n".join(lines),ephemeral=True)
    @group.command(name="ilerleme",description="Bir hedefe ilerleme miktarı ekle.")
    async def goal_progress(interaction:discord.Interaction,hedef_id:int,miktar:app_commands.Range[float,0.01,100000000],not_:str=""):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,current,target,status,unit FROM personal_goals WHERE id=%s AND guild_id=%s AND user_id=%s FOR UPDATE",(hedef_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
            if not row or row[3]!="aktif": return await interaction.response.send_message("Aktif hedef bulunamadı.",ephemeral=True)
            new_value=min(float(row[2]),float(row[1])+miktar)
            cur.execute("UPDATE personal_goals SET current=%s,status=%s,updated_at=NOW() WHERE id=%s",(new_value,"tamamlandi" if new_value>=float(row[2]) else "aktif",hedef_id))
            cur.execute("INSERT INTO personal_goal_logs(goal_id,amount,note) VALUES(%s,%s,%s)",(hedef_id,miktar,(not_ or "")[:180]))
        pct=min(100,new_value/float(row[2])*100)
        await interaction.response.send_message(f"{row[0]}: {new_value:g}/{row[2]:g} {row[4]} (%{pct:.0f}). "+("Hedef tamamlandı!" if new_value>=float(row[2]) else "İlerlemen kaydedildi."),ephemeral=True)
    @group.command(name="duzenle",description="Hedef başlığını, açıklamasını veya son tarihini değiştir.")
    async def goal_edit(interaction:discord.Interaction,hedef_id:int,baslik:str,aciklama:str="",son_tarih:str=""):
        title=" ".join(baslik.split()).strip(); due=None
        if not title or len(title)>120: return await interaction.response.send_message("Başlık 1-120 karakter olmalı.",ephemeral=True)
        if son_tarih:
            try: due=date.fromisoformat(son_tarih)
            except ValueError: return await interaction.response.send_message("Tarih YYYY-AA-GG biçiminde olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_goals SET title=%s,description=%s,due_date=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s AND status='aktif'",(title,(aciklama or "")[:500],due,hedef_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Hedef güncellendi." if changed else "Aktif hedef bulunamadı.",ephemeral=True)
    @group.command(name="gecmis",description="Tamamlanan hedeflerini görüntüle.")
    async def goal_history(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,target,unit,updated_at FROM personal_goals WHERE guild_id=%s AND user_id=%s AND status='tamamlandi' ORDER BY updated_at DESC LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz tamamlanan hedef yok.",ephemeral=True)
        await interaction.response.send_message("Tamamlanan hedeflerin\n"+"\n".join(f"#{i} {t} — {v:g} {u} · {d:%d.%m.%Y}" for i,t,v,u,d in rows),ephemeral=True)
    @group.command(name="detay",description="Hedefinin ilerleme kayıtlarını ve açıklamasını göster.")
    async def goal_detail(interaction:discord.Interaction,hedef_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,description,current,target,unit,status,due_date FROM personal_goals WHERE id=%s AND guild_id=%s AND user_id=%s",(hedef_id,interaction.guild_id,interaction.user.id))
            goal=cur.fetchone()
            if not goal: return await interaction.response.send_message("Hedef bulunamadı.",ephemeral=True)
            cur.execute("SELECT amount,note,created_at FROM personal_goal_logs WHERE goal_id=%s ORDER BY created_at DESC LIMIT 8",(hedef_id,))
            logs=cur.fetchall()
        embed=discord.Embed(title=goal[0],description=goal[1] or "Açıklama yok.",color=discord.Color.green())
        embed.add_field(name="İlerleme",value=f"{goal[2]:g}/{goal[3]:g} {goal[4]}")
        embed.add_field(name="Durum",value=goal[5]); embed.add_field(name="Son tarih",value=goal[6].strftime("%d.%m.%Y") if goal[6] else "Belirtilmedi")
        embed.add_field(name="Son kayıtlar",value="\n".join(f"+{a:g} · {n or 'Not yok'} · {d:%d.%m}" for a,n,d in logs)[:1024] or "Kayıt yok.",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="iptal",description="Aktif hedefini iptal et.")
    async def goal_cancel(interaction:discord.Interaction,hedef_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_goals SET status='iptal',updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s AND status='aktif'",(hedef_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Hedef iptal edildi." if changed else "Aktif hedef bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Hedef başarı oranını ve toplam ilerlemeni göster.")
    async def goal_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(*) FILTER(WHERE status='aktif'),COUNT(*) FILTER(WHERE status='tamamlandi'),COUNT(*) FILTER(WHERE status='iptal'),COALESCE(SUM(current),0) FROM personal_goals WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            total,active,done,cancelled,progress=cur.fetchone()
        embed=discord.Embed(title="Hedef istatistiklerin",color=discord.Color.green())
        for name,val in [("Toplam",total),("Aktif",active),("Tamamlanan",done),("İptal",cancelled),("Toplam ilerleme",f"{progress:g}")]:
            embed.add_field(name=name,value=str(val))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: vocabulary_trainer.py =====
"""Kullanıcıların kişisel kelime kartları ve tekrar listesi."""
def register_vocabulary_trainer(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS vocabulary_cards(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                term VARCHAR(100) NOT NULL,meaning VARCHAR(500) NOT NULL,example VARCHAR(500) NOT NULL DEFAULT '',
                language VARCHAR(40) NOT NULL DEFAULT '',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(guild_id,user_id,term,language)
            );
            CREATE INDEX IF NOT EXISTS vocabulary_owner ON vocabulary_cards(guild_id,user_id,language);
            CREATE TABLE IF NOT EXISTS vocabulary_reviews(
                card_id BIGINT NOT NULL REFERENCES vocabulary_cards(id) ON DELETE CASCADE,
                reviewed_day DATE NOT NULL,quality SMALLINT NOT NULL CHECK(quality BETWEEN 1 AND 5),
                PRIMARY KEY(card_id,reviewed_day)
            );
        """)
    group=app_commands.Group(name="kelime",description="Kendi kelime kartlarını oluştur ve tekrar et")
    @group.command(name="ekle",description="Yeni kelime ve anlamını kaydet.")
    async def vocab_add(interaction:discord.Interaction,kelime:str,anlam:str,dil:str="",ornek:str=""):
        term=" ".join(kelime.split()).strip(); meaning=anlam.strip()
        if not term or len(term)>100 or not meaning or len(meaning)>500: return await interaction.response.send_message("Kelime 1-100, anlam 1-500 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM vocabulary_cards WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=300: return await interaction.response.send_message("En fazla 300 kelime kartı tutabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO vocabulary_cards(guild_id,user_id,term,meaning,example,language) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(guild_id,user_id,term,language) DO UPDATE SET meaning=EXCLUDED.meaning,example=EXCLUDED.example RETURNING id",(interaction.guild_id,interaction.user.id,term,meaning,(ornek or "")[:500],(dil or "")[:40]))
            cid=cur.fetchone()[0]
        await interaction.response.send_message(f"Kelime kartı kaydedildi. No: {cid}",ephemeral=True)
    @group.command(name="liste",description="Kelime kartlarını listeler.")
    async def vocab_list(interaction:discord.Interaction,dil:str=""):
        with db_cursor() as (_,cur):
            if dil.strip():
                cur.execute("SELECT id,term,meaning,language FROM vocabulary_cards WHERE guild_id=%s AND user_id=%s AND LOWER(language)=LOWER(%s) ORDER BY term LIMIT 30",(interaction.guild_id,interaction.user.id,dil.strip()[:40]))
            else:
                cur.execute("SELECT id,term,meaning,language FROM vocabulary_cards WHERE guild_id=%s AND user_id=%s ORDER BY created_at DESC LIMIT 30",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Kelime kartı bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Kelime kartların\n"+"\n".join(f"#{i} **{t}** — {m[:140]}"+(f" ({l})" if l else "") for i,t,m,l in rows),ephemeral=True)
    @group.command(name="kart",description="Bir kelime kartının tüm ayrıntılarını göster.")
    async def vocab_card(interaction:discord.Interaction,kart_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT term,meaning,example,language FROM vocabulary_cards WHERE id=%s AND guild_id=%s AND user_id=%s",(kart_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Kart bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1],color=discord.Color.teal())
        embed.add_field(name="Dil",value=row[3] or "Belirtilmedi"); embed.add_field(name="Örnek",value=row[2] or "Yok",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ara",description="Kelime veya anlam içinde arama yap.")
    async def vocab_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,term,meaning FROM vocabulary_cards WHERE guild_id=%s AND user_id=%s AND (term ILIKE %s OR meaning ILIKE %s) ORDER BY term LIMIT 15",(interaction.guild_id,interaction.user.id,f"%{term}%",f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşme bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Kelime araması\n"+"\n".join(f"#{i} {t} — {m[:120]}" for i,t,m in rows),ephemeral=True)
    @group.command(name="tekrar",description="Rastgele bir kelime kartını kendini test etmek için göster.")
    async def vocab_review(interaction:discord.Interaction,dil:str=""):
        with db_cursor() as (_,cur):
            if dil.strip():
                cur.execute("SELECT id,term,meaning,example FROM vocabulary_cards WHERE guild_id=%s AND user_id=%s AND LOWER(language)=LOWER(%s) ORDER BY RANDOM() LIMIT 1",(interaction.guild_id,interaction.user.id,dil.strip()[:40]))
            else:
                cur.execute("SELECT id,term,meaning,example FROM vocabulary_cards WHERE guild_id=%s AND user_id=%s ORDER BY RANDOM() LIMIT 1",(interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Tekrar edilecek kelime bulunamadı.",ephemeral=True)
        view=discord.ui.View(timeout=180)
        reveal=discord.ui.Button(label="Anlamı göster",style=discord.ButtonStyle.primary)
        async def reveal_callback(btn_interaction):
            embed=discord.Embed(title=row[1],description=row[2],color=discord.Color.teal())
            if row[3]: embed.add_field(name="Örnek",value=row[3],inline=False)
            await btn_interaction.response.edit_message(embed=embed,view=None)
        reveal.callback=reveal_callback; view.add_item(reveal)
        await interaction.response.send_message(f"**{row[1]}**\nAnlamını hatırlamaya çalış. Hazır olduğunda düğmeye bas.",view=view,ephemeral=True)
    @group.command(name="puanla",description="Bugünkü tekrarını 1-5 arasında değerlendir.")
    async def vocab_rate(interaction:discord.Interaction,kart_id:int,puan:app_commands.Range[int,1,5]):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id FROM vocabulary_cards WHERE id=%s AND guild_id=%s AND user_id=%s",(kart_id,interaction.guild_id,interaction.user.id))
            if not cur.fetchone(): return await interaction.response.send_message("Kart bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO vocabulary_reviews(card_id,reviewed_day,quality) VALUES(%s,%s,%s) ON CONFLICT(card_id,reviewed_day) DO UPDATE SET quality=EXCLUDED.quality",(kart_id,date.today(),puan))
        await interaction.response.send_message(f"Bugünkü tekrar puanın kaydedildi: {puan}/5",ephemeral=True)
    @group.command(name="sil",description="Kelime kartını sil.")
    async def vocab_delete(interaction:discord.Interaction,kart_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM vocabulary_cards WHERE id=%s AND guild_id=%s AND user_id=%s",(kart_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kart silindi." if changed else "Kart bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Kelime kartı ve tekrar istatistiklerini göster.")
    async def vocab_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM vocabulary_cards WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            total=cur.fetchone()[0]
            cur.execute("SELECT COUNT(*),ROUND(AVG(r.quality)::numeric,1) FROM vocabulary_reviews r JOIN vocabulary_cards c ON c.id=r.card_id WHERE c.guild_id=%s AND c.user_id=%s",(interaction.guild_id,interaction.user.id))
            reviews,avg=cur.fetchone()
            cur.execute("SELECT language,COUNT(*) FROM vocabulary_cards WHERE guild_id=%s AND user_id=%s AND language<>'' GROUP BY language ORDER BY COUNT(*) DESC LIMIT 5",(interaction.guild_id,interaction.user.id))
            langs=cur.fetchall()
        embed=discord.Embed(title="Kelime çalışma istatistikleri",color=discord.Color.teal())
        embed.add_field(name="Kart",value=str(total)); embed.add_field(name="Tekrar",value=str(reviews)); embed.add_field(name="Ortalama puan",value=f"{avg}/5" if avg else "Yok")
        if langs: embed.add_field(name="Dillere göre",value="\n".join(f"{l}: {n}" for l,n in langs),inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: watchlist_manager.py =====
"""Film, dizi ve belgesel izleme listesi."""
def register_watchlist_manager(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_watchlist(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(140) NOT NULL,kind VARCHAR(16) NOT NULL DEFAULT 'film',
                status VARCHAR(16) NOT NULL DEFAULT 'izlenecek',rating SMALLINT,note VARCHAR(400) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(kind IN ('film','dizi','belgesel','anime','diger')),
                CHECK(status IN ('izlenecek','izleniyor','tamamlandi'))
            );
            CREATE INDEX IF NOT EXISTS personal_watchlist_owner ON personal_watchlist(guild_id,user_id,status,updated_at DESC);
        """)
    group=app_commands.Group(name="izleme",description="Film ve dizi izleme listeni yönet")
    @group.command(name="ekle",description="İzleme listene film, dizi veya belgesel ekle.")
    async def watch_add(interaction:discord.Interaction,baslik:str,tur:str="film",not_:str=""):
        title=" ".join(baslik.split()).strip(); kind=tur.strip().lower()
        if not title or len(title)>140 or kind not in {"film","dizi","belgesel","anime","diger"}:
            return await interaction.response.send_message("Başlık 1-140; tür film, dizi, belgesel, anime veya diger olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_watchlist WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=150: return await interaction.response.send_message("En fazla 150 içerik ekleyebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_watchlist(guild_id,user_id,title,kind,note) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,kind,(not_ or "")[:400]))
            wid=cur.fetchone()[0]
        await interaction.response.send_message(f"İzleme listene eklendi: {title} (no: {wid})",ephemeral=True)
    @group.command(name="liste",description="İzleme listeni filtreleyerek göster.")
    async def watch_list(interaction:discord.Interaction,durum:str="hepsi"):
        if durum not in {"hepsi","izlenecek","izleniyor","tamamlandi"}: return await interaction.response.send_message("Durum hepsi, izlenecek, izleniyor veya tamamlandi olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            if durum=="hepsi": cur.execute("SELECT id,title,kind,status,rating FROM personal_watchlist WHERE guild_id=%s AND user_id=%s ORDER BY updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            else: cur.execute("SELECT id,title,kind,status,rating FROM personal_watchlist WHERE guild_id=%s AND user_id=%s AND status=%s ORDER BY updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id,durum))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bu listede içerik yok.",ephemeral=True)
        status_names={"izlenecek":"İzlenecek","izleniyor":"İzleniyor","tamamlandi":"Tamamlandı"}
        await interaction.response.send_message("İzleme listen\n"+"\n".join(f"#{i} **{t}** · {k} · {status_names[s]}"+(f" · {r}/10" if r else "") for i,t,k,s,r in rows),ephemeral=True)
    @group.command(name="durum",description="Bir içeriğin izleme durumunu değiştir.")
    async def watch_status(interaction:discord.Interaction,icerik_id:int,durum:str):
        if durum not in {"izlenecek","izleniyor","tamamlandi"}: return await interaction.response.send_message("Geçerli durum: izlenecek, izleniyor, tamamlandi.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_watchlist SET status=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(durum,icerik_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Durum güncellendi." if changed else "İçerik bulunamadı.",ephemeral=True)
    @group.command(name="puanla",description="Tamamladığın içeriğe 1-10 arası puan ver.")
    async def watch_rate(interaction:discord.Interaction,icerik_id:int,puan:app_commands.Range[int,1,10],yorum:str=""):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_watchlist SET rating=%s,note=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(puan,(yorum or "")[:400],icerik_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Puan ve yorum kaydedildi." if changed else "İçerik bulunamadı.",ephemeral=True)
    @group.command(name="detay",description="Bir içeriğin notunu ve puanını görüntüle.")
    async def watch_detail(interaction:discord.Interaction,icerik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,kind,status,rating,note,updated_at FROM personal_watchlist WHERE id=%s AND guild_id=%s AND user_id=%s",(icerik_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("İçerik bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[4] or "Not eklenmemiş.",color=discord.Color.purple())
        embed.add_field(name="Tür",value=row[1]); embed.add_field(name="Durum",value=row[2]); embed.add_field(name="Puan",value=f"{row[3]}/10" if row[3] else "Yok")
        embed.set_footer(text=f"Son güncelleme: {row[5]:%d.%m.%Y}")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ara",description="İzleme listende başlığa göre ara.")
    async def watch_search(interaction:discord.Interaction,baslik:str):
        term=baslik.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,kind,status FROM personal_watchlist WHERE guild_id=%s AND user_id=%s AND title ILIKE %s ORDER BY updated_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id,f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen içerik bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Arama sonuçları\n"+"\n".join(f"#{i} {t} · {k} · {s}" for i,t,k,s in rows),ephemeral=True)
    @group.command(name="sil",description="İzleme listenden bir içeriği sil.")
    async def watch_delete(interaction:discord.Interaction,icerik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_watchlist WHERE id=%s AND guild_id=%s AND user_id=%s",(icerik_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("İçerik silindi." if changed else "İçerik bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="İzleme alışkanlıklarının özetini göster.")
    async def watch_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(*) FILTER(WHERE status='izlenecek'),COUNT(*) FILTER(WHERE status='izleniyor'),COUNT(*) FILTER(WHERE status='tamamlandi'),ROUND(AVG(rating)::numeric,1) FROM personal_watchlist WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            total,waiting,active,done,avg=cur.fetchone()
            cur.execute("SELECT kind,COUNT(*) FROM personal_watchlist WHERE guild_id=%s AND user_id=%s GROUP BY kind ORDER BY COUNT(*) DESC",(interaction.guild_id,interaction.user.id))
            kinds=cur.fetchall()
        embed=discord.Embed(title="İzleme istatistiklerin",color=discord.Color.purple())
        for name,val in [("Toplam",total),("İzlenecek",waiting),("İzleniyor",active),("Tamamlandı",done),("Ortalama puan",f"{avg}/10" if avg else "Yok")]:
            embed.add_field(name=name,value=str(val))
        if kinds: embed.add_field(name="Türlere göre",value="\n".join(f"{k}: {n}" for k,n in kinds),inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


register_personal_notebook(tree,db_cursor)
register_personal_goals(tree,db_cursor)
register_vocabulary_trainer(tree,db_cursor)
register_watchlist_manager(tree,db_cursor)



# ===== INLINE: link_vault.py =====
"""Kişisel bağlantı arşivi ve etiketli arama."""
def register_link_vault(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_links(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,url VARCHAR(1000) NOT NULL,description VARCHAR(400) NOT NULL DEFAULT '',
                tag VARCHAR(40) NOT NULL DEFAULT '',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(guild_id,user_id,url)
            );
            CREATE INDEX IF NOT EXISTS personal_links_owner ON personal_links(guild_id,user_id,created_at DESC);
        """)
    group=app_commands.Group(name="linklerim",description="Bağlantılarını kişisel arşivinde sakla")
    @group.command(name="ekle",description="Bir bağlantıyı arşivine ekle.")
    async def link_add(interaction:discord.Interaction,baslik:str,url:str,etiket:str="",aciklama:str=""):
        import re
        title=" ".join(baslik.split()).strip(); target=url.strip()
        if not title or len(title)>120 or len(target)>1000 or not re.match(r"^https?://",target,re.I):
            return await interaction.response.send_message("Başlık 1-120 karakter ve geçerli http/https bağlantısı gerekli.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_links WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=200: return await interaction.response.send_message("En fazla 200 bağlantı saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_links(guild_id,user_id,title,url,description,tag) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(guild_id,user_id,url) DO UPDATE SET title=EXCLUDED.title,description=EXCLUDED.description,tag=EXCLUDED.tag RETURNING id",(interaction.guild_id,interaction.user.id,title,target,(aciklama or "")[:400],(etiket or "")[:40]))
            lid=cur.fetchone()[0]
        await interaction.response.send_message(f"Bağlantı kaydedildi. No: {lid}",ephemeral=True)
    @group.command(name="liste",description="Kaydettiğin bağlantıları göster.")
    async def link_list(interaction:discord.Interaction,etiket:str=""):
        with db_cursor() as (_,cur):
            if etiket.strip(): cur.execute("SELECT id,title,url,tag FROM personal_links WHERE guild_id=%s AND user_id=%s AND LOWER(tag)=LOWER(%s) ORDER BY created_at DESC LIMIT 20",(interaction.guild_id,interaction.user.id,etiket.strip()[:40]))
            else: cur.execute("SELECT id,title,url,tag FROM personal_links WHERE guild_id=%s AND user_id=%s ORDER BY created_at DESC LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bağlantı bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Bağlantı arşivin\n"+"\n".join(f"#{i} **{t}** · <{u}>"+(f" · {tag}" if tag else "") for i,t,u,tag in rows),ephemeral=True)
    @group.command(name="ara",description="Başlık, açıklama veya etikette bağlantı ara.")
    async def link_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,url FROM personal_links WHERE guild_id=%s AND user_id=%s AND (title ILIKE %s OR description ILIKE %s OR tag ILIKE %s) ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id,*([f"%{term}%"]*3)))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen bağlantı yok.",ephemeral=True)
        await interaction.response.send_message("Arama sonuçları\n"+"\n".join(f"#{i} {t} · <{u}>" for i,t,u in rows),ephemeral=True)
    @group.command(name="detay",description="Bağlantı açıklamasını görüntüle.")
    async def link_detail(interaction:discord.Interaction,link_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,url,description,tag,created_at FROM personal_links WHERE id=%s AND guild_id=%s AND user_id=%s",(link_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Bağlantı bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],url=row[1],description=row[2] or "Açıklama yok.",color=discord.Color.blue())
        embed.add_field(name="Etiket",value=row[3] or "Yok"); embed.set_footer(text=f"Eklendi: {row[4]:%d.%m.%Y}")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="sil",description="Arşivinden bir bağlantıyı sil.")
    async def link_delete(interaction:discord.Interaction,link_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_links WHERE id=%s AND guild_id=%s AND user_id=%s",(link_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Bağlantı silindi." if changed else "Bağlantı bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Bağlantı arşivinin özetini göster.")
    async def link_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(DISTINCT tag) FILTER(WHERE tag<>''),MAX(created_at) FROM personal_links WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            total,tags,last=cur.fetchone()
        embed=discord.Embed(title="Bağlantı arşivi",color=discord.Color.blue())
        embed.add_field(name="Bağlantı",value=str(total)); embed.add_field(name="Etiket",value=str(tags))
        embed.add_field(name="Son ekleme",value=last.strftime("%d.%m.%Y") if last else "Yok")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: recipe_book.py =====
"""Kullanıcıların kendi tariflerini ve malzeme listelerini saklaması."""
def register_recipe_book(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_recipes(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,ingredients TEXT NOT NULL,steps TEXT NOT NULL,
                category VARCHAR(40) NOT NULL DEFAULT 'genel',prep_minutes SMALLINT,
                servings SMALLINT NOT NULL DEFAULT 1,note VARCHAR(400) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS personal_recipes_owner ON personal_recipes(guild_id,user_id,category,title);
        """)
    group=app_commands.Group(name="tariflerim",description="Kendi tarif defterini oluştur")
    @group.command(name="ekle",description="Yeni bir tarif kaydet.")
    async def recipe_add(interaction:discord.Interaction,baslik:str,malzemeler:str,adimlar:str,kategori:str="genel",sure:app_commands.Range[int,1,1440]=30,porsiyon:app_commands.Range[int,1,50]=2):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120 or not malzemeler.strip() or len(malzemeler)>1800 or not adimlar.strip() or len(adimlar)>2500:
            return await interaction.response.send_message("Başlık, malzeme veya adım bilgileri geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_recipes WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=80: return await interaction.response.send_message("En fazla 80 tarif saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_recipes(guild_id,user_id,title,ingredients,steps,category,prep_minutes,servings) VALUES(%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,malzemeler.strip(),adimlar.strip(),(kategori or "genel")[:40],sure,porsiyon))
            rid=cur.fetchone()[0]
        await interaction.response.send_message(f"Tarif kaydedildi: {title} (no: {rid})",ephemeral=True)
    @group.command(name="liste",description="Tariflerini kategoriye göre listele.")
    async def recipe_list(interaction:discord.Interaction,kategori:str=""):
        with db_cursor() as (_,cur):
            if kategori.strip(): cur.execute("SELECT id,title,category,prep_minutes,servings FROM personal_recipes WHERE guild_id=%s AND user_id=%s AND LOWER(category)=LOWER(%s) ORDER BY title LIMIT 25",(interaction.guild_id,interaction.user.id,kategori.strip()[:40]))
            else: cur.execute("SELECT id,title,category,prep_minutes,servings FROM personal_recipes WHERE guild_id=%s AND user_id=%s ORDER BY updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Tarif bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Tarif defterin\n"+"\n".join(f"#{i} **{t}** · {c} · {m or '?'} dk · {p} porsiyon" for i,t,c,m,p in rows),ephemeral=True)
    @group.command(name="detay",description="Tarifin malzemelerini ve yapılışını göster.")
    async def recipe_detail(interaction:discord.Interaction,tarif_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,ingredients,steps,category,prep_minutes,servings,note FROM personal_recipes WHERE id=%s AND guild_id=%s AND user_id=%s",(tarif_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Tarif bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],color=discord.Color.orange())
        embed.add_field(name="Malzemeler",value=row[1][:1024],inline=False)
        embed.add_field(name="Yapılış",value=row[2][:1024],inline=False)
        embed.add_field(name="Kategori / süre",value=f"{row[3]} · {row[4] or '?'} dakika")
        embed.add_field(name="Porsiyon",value=str(row[5]))
        if row[6]: embed.add_field(name="Not",value=row[6][:1024],inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="duzenle",description="Tarifinin içeriğini güncelle.")
    async def recipe_edit(interaction:discord.Interaction,tarif_id:int,baslik:str,malzemeler:str,adimlar:str):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120 or not malzemeler.strip() or len(malzemeler)>1800 or not adimlar.strip() or len(adimlar)>2500:
            return await interaction.response.send_message("Tarif bilgileri geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_recipes SET title=%s,ingredients=%s,steps=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(title,malzemeler.strip(),adimlar.strip(),tarif_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Tarif güncellendi." if changed else "Tarif bulunamadı.",ephemeral=True)
    @group.command(name="ara",description="Tarif başlığı veya malzemelerinde ara.")
    async def recipe_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,category FROM personal_recipes WHERE guild_id=%s AND user_id=%s AND (title ILIKE %s OR ingredients ILIKE %s) ORDER BY title LIMIT 15",(interaction.guild_id,interaction.user.id,f"%{term}%",f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen tarif bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Tarif araması\n"+"\n".join(f"#{i} {t} · {c}" for i,t,c in rows),ephemeral=True)
    @group.command(name="sil",description="Tarifini defterinden sil.")
    async def recipe_delete(interaction:discord.Interaction,tarif_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_recipes WHERE id=%s AND guild_id=%s AND user_id=%s",(tarif_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Tarif silindi." if changed else "Tarif bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Tarif defterinin özetini göster.")
    async def recipe_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(DISTINCT category),ROUND(AVG(prep_minutes)) FROM personal_recipes WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            total,categories,avg=cur.fetchone()
            cur.execute("SELECT category,COUNT(*) FROM personal_recipes WHERE guild_id=%s AND user_id=%s GROUP BY category ORDER BY COUNT(*) DESC LIMIT 5",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        embed=discord.Embed(title="Tarif defteri istatistikleri",color=discord.Color.orange())
        embed.add_field(name="Tarif",value=str(total)); embed.add_field(name="Kategori",value=str(categories)); embed.add_field(name="Ortalama süre",value=f"{avg} dk" if avg else "Yok")
        if rows: embed.add_field(name="Kategoriler",value="\n".join(f"{c}: {n}" for c,n in rows),inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: idea_journal.py =====
"""Fikirleri özel olarak kaydetme, durumlandırma ve arşivleme."""
def register_idea_journal(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_ideas(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,body VARCHAR(1800) NOT NULL DEFAULT '',
                category VARCHAR(40) NOT NULL DEFAULT 'genel',status VARCHAR(16) NOT NULL DEFAULT 'yeni',
                priority SMALLINT NOT NULL DEFAULT 2,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(status IN ('yeni','gelistiriliyor','uygulandi','arsiv')),
                CHECK(priority BETWEEN 1 AND 3)
            );
            CREATE INDEX IF NOT EXISTS personal_ideas_owner ON personal_ideas(guild_id,user_id,status,priority DESC,updated_at DESC);
        """)
    group=app_commands.Group(name="fikirlerim",description="Fikirlerini kaydet, sırala ve takip et")
    @group.command(name="ekle",description="Yeni bir fikir kaydet.")
    async def idea_add(interaction:discord.Interaction,baslik:str,aciklama:str="",kategori:str="genel",oncelik:app_commands.Range[int,1,3]=2):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120 or len(aciklama)>1800: return await interaction.response.send_message("Başlık 1-120, açıklama en fazla 1800 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_ideas WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=200: return await interaction.response.send_message("En fazla 200 fikir saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_ideas(guild_id,user_id,title,body,category,priority) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,(aciklama or "")[:1800],(kategori or "genel")[:40],oncelik))
            iid=cur.fetchone()[0]
        await interaction.response.send_message(f"Fikir kaydedildi. No: {iid}",ephemeral=True)
    @group.command(name="liste",description="Fikirlerini durum ve önceliğe göre listele.")
    async def idea_list(interaction:discord.Interaction,durum:str="hepsi"):
        if durum not in {"hepsi","yeni","gelistiriliyor","uygulandi","arsiv"}: return await interaction.response.send_message("Geçersiz durum filtresi.",ephemeral=True)
        with db_cursor() as (_,cur):
            if durum=="hepsi": cur.execute("SELECT id,title,category,status,priority FROM personal_ideas WHERE guild_id=%s AND user_id=%s ORDER BY priority DESC,updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            else: cur.execute("SELECT id,title,category,status,priority FROM personal_ideas WHERE guild_id=%s AND user_id=%s AND status=%s ORDER BY priority DESC,updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id,durum))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Fikir bulunamadı.",ephemeral=True)
        priority_names={1:"Düşük",2:"Normal",3:"Yüksek"}
        await interaction.response.send_message("Fikir defterin\n"+"\n".join(f"#{i} **{t}** · {c} · {s} · {priority_names[p]}" for i,t,c,s,p in rows),ephemeral=True)
    @group.command(name="durum",description="Bir fikrinin durumunu değiştir.")
    async def idea_status(interaction:discord.Interaction,fikir_id:int,durum:str):
        if durum not in {"yeni","gelistiriliyor","uygulandi","arsiv"}: return await interaction.response.send_message("Durum yeni, gelistiriliyor, uygulandi veya arsiv olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_ideas SET status=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(durum,fikir_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Fikir durumu güncellendi." if changed else "Fikir bulunamadı.",ephemeral=True)
    @group.command(name="detay",description="Fikrinin açıklamasını ve durumunu göster.")
    async def idea_detail(interaction:discord.Interaction,fikir_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,body,category,status,priority,created_at,updated_at FROM personal_ideas WHERE id=%s AND guild_id=%s AND user_id=%s",(fikir_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Fikir bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1] or "Açıklama yok.",color=discord.Color.gold())
        embed.add_field(name="Kategori",value=row[2]); embed.add_field(name="Durum",value=row[3]); embed.add_field(name="Öncelik",value=str(row[4]))
        embed.set_footer(text=f"Oluşturuldu {row[5]:%d.%m.%Y} · Güncellendi {row[6]:%d.%m.%Y}")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="duzenle",description="Fikrinin başlığını ve açıklamasını düzenle.")
    async def idea_edit(interaction:discord.Interaction,fikir_id:int,baslik:str,aciklama:str):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120 or len(aciklama)>1800: return await interaction.response.send_message("Başlık veya açıklama uzunluğu geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_ideas SET title=%s,body=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(title,aciklama,fikir_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Fikir güncellendi." if changed else "Fikir bulunamadı.",ephemeral=True)
    @group.command(name="ara",description="Fikirlerinde kelime ara.")
    async def idea_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,status FROM personal_ideas WHERE guild_id=%s AND user_id=%s AND (title ILIKE %s OR body ILIKE %s OR category ILIKE %s) ORDER BY updated_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id,*([f"%{term}%"]*3)))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen fikir yok.",ephemeral=True)
        await interaction.response.send_message("Fikir araması\n"+"\n".join(f"#{i} {t} · {s}" for i,t,s in rows),ephemeral=True)
    @group.command(name="sil",description="Bir fikrini sil.")
    async def idea_delete(interaction:discord.Interaction,fikir_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_ideas WHERE id=%s AND guild_id=%s AND user_id=%s",(fikir_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Fikir silindi." if changed else "Fikir bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Fikirlerinin durum dağılımını göster.")
    async def idea_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(*) FILTER(WHERE status='yeni'),COUNT(*) FILTER(WHERE status='gelistiriliyor'),COUNT(*) FILTER(WHERE status='uygulandi'),COUNT(*) FILTER(WHERE status='arsiv') FROM personal_ideas WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            values=cur.fetchone()
        embed=discord.Embed(title="Fikir istatistiklerin",color=discord.Color.gold())
        for name,value in zip(("Toplam","Yeni","Geliştiriliyor","Uygulandı","Arşiv"),values): embed.add_field(name=name,value=str(value))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: gratitude_journal.py =====
"""Kişisel günlük notları ve olumlu anı arşivi."""
def register_gratitude_journal(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_journal(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                entry_day DATE NOT NULL,title VARCHAR(100) NOT NULL,body VARCHAR(1800) NOT NULL,
                mood VARCHAR(24) NOT NULL DEFAULT 'normal',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(guild_id,user_id,entry_day)
            );
            CREATE INDEX IF NOT EXISTS personal_journal_owner ON personal_journal(guild_id,user_id,entry_day DESC);
        """)
    group=app_commands.Group(name="gunlugum",description="Kendi günlük kayıtlarını özel olarak tut")
    @group.command(name="yaz",description="Bugün için günlük kaydı oluştur.")
    async def journal_write(interaction:discord.Interaction,baslik:str,metin:str,ruh_hali:str="normal"):
        title=" ".join(baslik.split()).strip(); body=metin.strip()
        if not title or len(title)>100 or not body or len(body)>1800: return await interaction.response.send_message("Başlık 1-100, metin 1-1800 karakter olmalı.",ephemeral=True)
        if ruh_hali not in {"harika","iyi","normal","yorgun","stresli"}: return await interaction.response.send_message("Ruh hali harika, iyi, normal, yorgun veya stresli olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO personal_journal(guild_id,user_id,entry_day,title,body,mood) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(guild_id,user_id,entry_day) DO UPDATE SET title=EXCLUDED.title,body=EXCLUDED.body,mood=EXCLUDED.mood,created_at=NOW() RETURNING id",(interaction.guild_id,interaction.user.id,date.today(),title,body,ruh_hali))
            jid=cur.fetchone()[0]
        await interaction.response.send_message(f"Günlük kaydın kaydedildi. No: {jid}",ephemeral=True)
    @group.command(name="bugun",description="Bugünkü günlük kaydını görüntüle.")
    async def journal_today(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,body,mood,created_at FROM personal_journal WHERE guild_id=%s AND user_id=%s AND entry_day=%s",(interaction.guild_id,interaction.user.id,date.today()))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Bugün için kayıt yok.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1],color=discord.Color.teal())
        embed.add_field(name="Ruh hali",value=row[2]); embed.set_footer(text=row[3].strftime("%d.%m.%Y %H:%M"))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="gecmis",description="Son günlük kayıtlarını listele.")
    async def journal_history(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,entry_day,title,mood FROM personal_journal WHERE guild_id=%s AND user_id=%s ORDER BY entry_day DESC LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz günlük kaydın yok.",ephemeral=True)
        await interaction.response.send_message("Günlük geçmişin\n"+"\n".join(f"#{i} · {d:%d.%m.%Y} · **{t}** · {m}" for i,d,t,m in rows),ephemeral=True)
    @group.command(name="oku",description="Bir günlük kaydını görüntüle.")
    async def journal_read(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT entry_day,title,body,mood FROM personal_journal WHERE id=%s AND guild_id=%s AND user_id=%s",(kayit_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Kayıt bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[1],description=row[2],color=discord.Color.teal())
        embed.add_field(name="Tarih",value=row[0].strftime("%d.%m.%Y")); embed.add_field(name="Ruh hali",value=row[3])
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="sil",description="Bir günlük kaydını sil.")
    async def journal_delete(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_journal WHERE id=%s AND guild_id=%s AND user_id=%s",(kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kayıt silindi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Günlük yazdığın gün sayısını göster.")
    async def journal_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),MIN(entry_day),MAX(entry_day),COUNT(*) FILTER(WHERE mood='iyi' OR mood='harika') FROM personal_journal WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            total,first,last,positive=cur.fetchone()
        embed=discord.Embed(title="Günlük istatistiklerin",color=discord.Color.teal())
        embed.add_field(name="Kayıt günü",value=str(total)); embed.add_field(name="İyi/harika gün",value=str(positive))
        embed.add_field(name="İlk kayıt",value=first.strftime("%d.%m.%Y") if first else "Yok")
        embed.add_field(name="Son kayıt",value=last.strftime("%d.%m.%Y") if last else "Yok")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


register_link_vault(tree,db_cursor)
register_recipe_book(tree,db_cursor)
register_idea_journal(tree,db_cursor)
register_gratitude_journal(tree,db_cursor)



# ===== INLINE: task_planner.py =====
"""Kullanıcıların yapılacaklar listesi ve son tarih planlayıcısı."""
def register_task_planner(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_tasks(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(140) NOT NULL,details VARCHAR(600) NOT NULL DEFAULT '',
                priority SMALLINT NOT NULL DEFAULT 2,status VARCHAR(16) NOT NULL DEFAULT 'bekliyor',
                due_date DATE,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(priority BETWEEN 1 AND 3),CHECK(status IN ('bekliyor','devam','tamamlandi','iptal'))
            );
            CREATE INDEX IF NOT EXISTS personal_tasks_due ON personal_tasks(guild_id,user_id,status,due_date);
        """)
    group=app_commands.Group(name="gorevlerim",description="Kişisel yapılacaklar listeni yönet")
    @group.command(name="ekle",description="Yeni bir görev oluştur.")
    async def task_add(interaction:discord.Interaction,baslik:str,aciklama:str="",oncelik:app_commands.Range[int,1,3]=2,son_tarih:str=""):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>140 or len(aciklama)>600: return await interaction.response.send_message("Başlık 1-140, açıklama en fazla 600 karakter olmalı.",ephemeral=True)
        due=None
        if son_tarih:
            try: due=date.fromisoformat(son_tarih)
            except ValueError: return await interaction.response.send_message("Tarih YYYY-AA-GG biçiminde olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_tasks WHERE guild_id=%s AND user_id=%s AND status IN ('bekliyor','devam')",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=60: return await interaction.response.send_message("En fazla 60 açık görevin olabilir.",ephemeral=True)
            cur.execute("INSERT INTO personal_tasks(guild_id,user_id,title,details,priority,due_date) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,(aciklama or "")[:600],oncelik,due))
            tid=cur.fetchone()[0]
        await interaction.response.send_message(f"Görev eklendi. No: {tid}",ephemeral=True)
    @group.command(name="liste",description="Görevlerini durumuna göre listele.")
    async def task_list(interaction:discord.Interaction,durum:str="acik"):
        if durum not in {"acik","bekliyor","devam","tamamlandi","iptal","hepsi"}: return await interaction.response.send_message("Geçersiz durum filtresi.",ephemeral=True)
        with db_cursor() as (_,cur):
            if durum=="acik": cur.execute("SELECT id,title,priority,status,due_date FROM personal_tasks WHERE guild_id=%s AND user_id=%s AND status IN ('bekliyor','devam') ORDER BY priority DESC,due_date NULLS LAST LIMIT 25",(interaction.guild_id,interaction.user.id))
            elif durum=="hepsi": cur.execute("SELECT id,title,priority,status,due_date FROM personal_tasks WHERE guild_id=%s AND user_id=%s ORDER BY updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            else: cur.execute("SELECT id,title,priority,status,due_date FROM personal_tasks WHERE guild_id=%s AND user_id=%s AND status=%s ORDER BY updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id,durum))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Görev bulunamadı.",ephemeral=True)
        p={1:"Düşük",2:"Normal",3:"Yüksek"}
        await interaction.response.send_message("Görev listen\n"+"\n".join(f"#{i} **{t}** · {s} · {p[pr]}"+(f" · {d:%d.%m.%Y}" if d else "") for i,t,pr,s,d in rows),ephemeral=True)
    @group.command(name="durum",description="Bir görevin durumunu güncelle.")
    async def task_status(interaction:discord.Interaction,gorev_id:int,durum:str):
        if durum not in {"bekliyor","devam","tamamlandi","iptal"}: return await interaction.response.send_message("Durum bekliyor, devam, tamamlandi veya iptal olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_tasks SET status=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(durum,gorev_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Görev güncellendi." if changed else "Görev bulunamadı.",ephemeral=True)
    @group.command(name="detay",description="Görev açıklamasını ve tarihini göster.")
    async def task_detail(interaction:discord.Interaction,gorev_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,details,priority,status,due_date,created_at,updated_at FROM personal_tasks WHERE id=%s AND guild_id=%s AND user_id=%s",(gorev_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Görev bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1] or "Açıklama yok.",color=discord.Color.blurple())
        embed.add_field(name="Öncelik",value=str(row[2])); embed.add_field(name="Durum",value=row[3])
        embed.add_field(name="Son tarih",value=row[4].strftime("%d.%m.%Y") if row[4] else "Yok")
        embed.set_footer(text=f"Oluşturma: {row[5]:%d.%m.%Y} · Güncelleme: {row[6]:%d.%m.%Y}")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="sil",description="Kendi görevini sil.")
    async def task_delete(interaction:discord.Interaction,gorev_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_tasks WHERE id=%s AND guild_id=%s AND user_id=%s",(gorev_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Görev silindi." if changed else "Görev bulunamadı.",ephemeral=True)
    @group.command(name="bugun",description="Bugün ve geçmiş tarihe düşen açık görevleri göster.")
    async def task_today(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,due_date,priority FROM personal_tasks WHERE guild_id=%s AND user_id=%s AND status IN ('bekliyor','devam') AND (due_date IS NULL OR due_date<=CURRENT_DATE) ORDER BY due_date NULLS LAST,priority DESC LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bugün için vadesi gelen açık görev yok.",ephemeral=True)
        await interaction.response.send_message("Bugün ilgilenebileceğin görevler\n"+"\n".join(f"#{i} {t} · {d:%d.%m.%Y}" if d else f"#{i} {t} · Tarih yok" for i,t,d,p in rows),ephemeral=True)
    @group.command(name="istatistik",description="Görev tamamlama istatistiklerini göster.")
    async def task_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(*) FILTER(WHERE status='bekliyor'),COUNT(*) FILTER(WHERE status='devam'),COUNT(*) FILTER(WHERE status='tamamlandi'),COUNT(*) FILTER(WHERE due_date<CURRENT_DATE AND status IN ('bekliyor','devam')) FROM personal_tasks WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            values=cur.fetchone()
        embed=discord.Embed(title="Görev istatistiklerin",color=discord.Color.blurple())
        for label,value in zip(("Toplam","Bekliyor","Devam ediyor","Tamamlandı","Tarihi geçmiş"),values): embed.add_field(name=label,value=str(value))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: game_backlog.py =====
"""Oyun kütüphanesi ve oynama listesi."""
def register_game_backlog(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_games(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(140) NOT NULL,platform VARCHAR(50) NOT NULL DEFAULT '',
                status VARCHAR(16) NOT NULL DEFAULT 'oynanacak',rating SMALLINT,note VARCHAR(400) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(status IN ('oynanacak','oynaniyor','tamamlandi','birakildi'))
            );
            CREATE INDEX IF NOT EXISTS personal_games_owner ON personal_games(guild_id,user_id,status,updated_at DESC);
        """)
    group=app_commands.Group(name="oyunlarim",description="Oyun kütüphaneni ve oynama sıranı yönet")
    @group.command(name="ekle",description="Oyun kütüphanene yeni oyun ekle.")
    async def game_add(interaction:discord.Interaction,ad:str,platform:str="",not_:str=""):
        title=" ".join(ad.split()).strip()
        if not title or len(title)>140 or len(platform)>50: return await interaction.response.send_message("Oyun adı 1-140, platform en fazla 50 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_games WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=200: return await interaction.response.send_message("En fazla 200 oyun saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_games(guild_id,user_id,title,platform,note) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,(platform or "")[:50],(not_ or "")[:400]))
            gid=cur.fetchone()[0]
        await interaction.response.send_message(f"Oyun eklendi. No: {gid}",ephemeral=True)
    @group.command(name="liste",description="Oyunlarını durumuna göre listele.")
    async def game_list(interaction:discord.Interaction,durum:str="hepsi"):
        if durum not in {"hepsi","oynanacak","oynaniyor","tamamlandi","birakildi"}: return await interaction.response.send_message("Geçersiz durum filtresi.",ephemeral=True)
        with db_cursor() as (_,cur):
            if durum=="hepsi": cur.execute("SELECT id,title,platform,status,rating FROM personal_games WHERE guild_id=%s AND user_id=%s ORDER BY updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            else: cur.execute("SELECT id,title,platform,status,rating FROM personal_games WHERE guild_id=%s AND user_id=%s AND status=%s ORDER BY updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id,durum))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Oyun bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Oyun kütüphanen\n"+"\n".join(f"#{i} **{t}** · {p or 'Platform yok'} · {s}"+(f" · {r}/10" if r else "") for i,t,p,s,r in rows),ephemeral=True)
    @group.command(name="durum",description="Bir oyunun durumunu güncelle.")
    async def game_status(interaction:discord.Interaction,oyun_id:int,durum:str):
        if durum not in {"oynanacak","oynaniyor","tamamlandi","birakildi"}: return await interaction.response.send_message("Geçersiz oyun durumu.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_games SET status=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(durum,oyun_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Oyun durumu güncellendi." if changed else "Oyun bulunamadı.",ephemeral=True)
    @group.command(name="puanla",description="Tamamladığın oyuna 1-10 arası puan ver.")
    async def game_rate(interaction:discord.Interaction,oyun_id:int,puan:app_commands.Range[int,1,10],yorum:str=""):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_games SET rating=%s,note=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(puan,(yorum or "")[:400],oyun_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Puan kaydedildi." if changed else "Oyun bulunamadı.",ephemeral=True)
    @group.command(name="detay",description="Bir oyunun notunu ve puanını görüntüle.")
    async def game_detail(interaction:discord.Interaction,oyun_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,platform,status,rating,note,updated_at FROM personal_games WHERE id=%s AND guild_id=%s AND user_id=%s",(oyun_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Oyun bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[4] or "Not yok.",color=discord.Color.dark_teal())
        embed.add_field(name="Platform",value=row[1] or "Yok"); embed.add_field(name="Durum",value=row[2]); embed.add_field(name="Puan",value=f"{row[3]}/10" if row[3] else "Yok")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ara",description="Oyun kütüphanende ada göre ara.")
    async def game_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,platform,status FROM personal_games WHERE guild_id=%s AND user_id=%s AND title ILIKE %s ORDER BY title LIMIT 15",(interaction.guild_id,interaction.user.id,f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen oyun yok.",ephemeral=True)
        await interaction.response.send_message("Oyun araması\n"+"\n".join(f"#{i} {t} · {p or 'Platform yok'} · {s}" for i,t,p,s in rows),ephemeral=True)
    @group.command(name="sil",description="Oyun kütüphanenden bir oyunu sil.")
    async def game_delete(interaction:discord.Interaction,oyun_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_games WHERE id=%s AND guild_id=%s AND user_id=%s",(oyun_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Oyun silindi." if changed else "Oyun bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Oyun kütüphanenin istatistiklerini göster.")
    async def game_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(*) FILTER(WHERE status='oynanacak'),COUNT(*) FILTER(WHERE status='oynaniyor'),COUNT(*) FILTER(WHERE status='tamamlandi'),COUNT(*) FILTER(WHERE status='birakildi'),ROUND(AVG(rating)::numeric,1) FROM personal_games WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            values=cur.fetchone()
        embed=discord.Embed(title="Oyun istatistiklerin",color=discord.Color.dark_teal())
        for label,value in zip(("Toplam","Oynanacak","Oynanıyor","Tamamlandı","Bırakıldı","Ortalama puan"),values): embed.add_field(name=label,value=f"{value}/10" if label=="Ortalama puan" and value else str(value or 0))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: personal_collections.py =====
"""Kullanıcıların koleksiyon parçalarını kategorili olarak takip etmesi."""
def register_personal_collections(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_collections(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                name VARCHAR(120) NOT NULL,category VARCHAR(50) NOT NULL DEFAULT 'genel',
                description VARCHAR(500) NOT NULL DEFAULT '',quantity INTEGER NOT NULL DEFAULT 1,
                condition VARCHAR(24) NOT NULL DEFAULT 'iyi',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CHECK(quantity BETWEEN 1 AND 100000)
            );
            CREATE INDEX IF NOT EXISTS personal_collections_owner ON personal_collections(guild_id,user_id,category,name);
        """)
    group=app_commands.Group(name="koleksiyonum",description="Kişisel koleksiyon parçalarını takip et")
    @group.command(name="ekle",description="Koleksiyonuna yeni parça ekle.")
    async def collection_add(interaction:discord.Interaction,ad:str,kategori:str="genel",adet:app_commands.Range[int,1,100000]=1,aciklama:str="",durum:str="iyi"):
        name=" ".join(ad.split()).strip()
        if not name or len(name)>120 or len(aciklama)>500 or durum not in {"yeni","iyi","kullanilmis","onarim_gerekli"}:
            return await interaction.response.send_message("Ad, açıklama veya durum bilgisi geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_collections WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=300: return await interaction.response.send_message("En fazla 300 koleksiyon kaydı tutabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_collections(guild_id,user_id,name,category,description,quantity,condition) VALUES(%s,%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,name,(kategori or "genel")[:50],(aciklama or "")[:500],adet,durum))
            cid=cur.fetchone()[0]
        await interaction.response.send_message(f"Koleksiyon kaydı eklendi. No: {cid}",ephemeral=True)
    @group.command(name="liste",description="Koleksiyonunu kategoriye göre listele.")
    async def collection_list(interaction:discord.Interaction,kategori:str=""):
        with db_cursor() as (_,cur):
            if kategori.strip(): cur.execute("SELECT id,name,category,quantity,condition FROM personal_collections WHERE guild_id=%s AND user_id=%s AND LOWER(category)=LOWER(%s) ORDER BY name LIMIT 30",(interaction.guild_id,interaction.user.id,kategori.strip()[:50]))
            else: cur.execute("SELECT id,name,category,quantity,condition FROM personal_collections WHERE guild_id=%s AND user_id=%s ORDER BY category,name LIMIT 30",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Koleksiyon kaydı bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Koleksiyonun\n"+"\n".join(f"#{i} **{n}** · {c} · x{q} · {cond}" for i,n,c,q,cond in rows),ephemeral=True)
    @group.command(name="duzenle",description="Koleksiyon parçasının adet ve açıklamasını değiştir.")
    async def collection_edit(interaction:discord.Interaction,kayit_id:int,adet:app_commands.Range[int,1,100000],aciklama:str=""):
        if len(aciklama)>500: return await interaction.response.send_message("Açıklama en fazla 500 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_collections SET quantity=%s,description=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(adet,(aciklama or "")[:500],kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Koleksiyon kaydı güncellendi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    @group.command(name="durum",description="Koleksiyon parçasının fiziksel durumunu güncelle.")
    async def collection_condition(interaction:discord.Interaction,kayit_id:int,durum:str):
        if durum not in {"yeni","iyi","kullanilmis","onarim_gerekli"}: return await interaction.response.send_message("Durum yeni, iyi, kullanilmis veya onarim_gerekli olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_collections SET condition=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(durum,kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Durum güncellendi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    @group.command(name="ara",description="Koleksiyon parçalarında isim veya açıklama ara.")
    async def collection_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,name,category,quantity FROM personal_collections WHERE guild_id=%s AND user_id=%s AND (name ILIKE %s OR description ILIKE %s) ORDER BY name LIMIT 20",(interaction.guild_id,interaction.user.id,f"%{term}%",f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen kayıt yok.",ephemeral=True)
        await interaction.response.send_message("Koleksiyon araması\n"+"\n".join(f"#{i} {n} · {c} · x{q}" for i,n,c,q in rows),ephemeral=True)
    @group.command(name="sil",description="Koleksiyonundan bir kaydı sil.")
    async def collection_delete(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_collections WHERE id=%s AND guild_id=%s AND user_id=%s",(kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kayıt silindi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Koleksiyonundaki toplam adet ve kategorileri göster.")
    async def collection_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COALESCE(SUM(quantity),0),COUNT(DISTINCT category) FROM personal_collections WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            total,quantity,categories=cur.fetchone()
            cur.execute("SELECT category,COUNT(*),SUM(quantity) FROM personal_collections WHERE guild_id=%s AND user_id=%s GROUP BY category ORDER BY COUNT(*) DESC LIMIT 8",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        embed=discord.Embed(title="Koleksiyon istatistikleri",color=discord.Color.gold())
        embed.add_field(name="Kayıt",value=str(total)); embed.add_field(name="Toplam adet",value=str(quantity)); embed.add_field(name="Kategori",value=str(categories))
        if rows: embed.add_field(name="Dağılım",value="\n".join(f"{c}: {n} kayıt / {q} adet" for c,n,q in rows),inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: trip_wishlist.py =====
"""Kullanıcıların görmek istediği yerleri ve gezi notlarını saklaması."""
def register_trip_wishlist(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_trip_places(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                place VARCHAR(120) NOT NULL,city VARCHAR(80) NOT NULL DEFAULT '',
                country VARCHAR(80) NOT NULL DEFAULT '',note VARCHAR(500) NOT NULL DEFAULT '',
                status VARCHAR(16) NOT NULL DEFAULT 'gitmek_istiyorum',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(status IN ('gitmek_istiyorum','planlandi','gidildi'))
            );
            CREATE INDEX IF NOT EXISTS personal_trip_owner ON personal_trip_places(guild_id,user_id,status,created_at DESC);
        """)
    group=app_commands.Group(name="gezi_listem",description="Gezmek istediğin yerleri kaydet ve takip et")
    @group.command(name="ekle",description="Gezilecek yerler listene bir yer ekle.")
    async def trip_add(interaction:discord.Interaction,yer:str,sehir:str="",ulke:str="",not_:str=""):
        place=" ".join(yer.split()).strip()
        if not place or len(place)>120 or len(sehir)>80 or len(ulke)>80 or len(not_)>500: return await interaction.response.send_message("Yer veya konum bilgileri geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_trip_places WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=150: return await interaction.response.send_message("En fazla 150 yer kaydedebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_trip_places(guild_id,user_id,place,city,country,note) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,place,(sehir or "")[:80],(ulke or "")[:80],(not_ or "")[:500]))
            pid=cur.fetchone()[0]
        await interaction.response.send_message(f"Gezi listene eklendi. No: {pid}",ephemeral=True)
    @group.command(name="liste",description="Gezilecek yerlerini durumuna göre listele.")
    async def trip_list(interaction:discord.Interaction,durum:str="hepsi"):
        if durum not in {"hepsi","gitmek_istiyorum","planlandi","gidildi"}: return await interaction.response.send_message("Geçersiz durum filtresi.",ephemeral=True)
        with db_cursor() as (_,cur):
            if durum=="hepsi": cur.execute("SELECT id,place,city,country,status FROM personal_trip_places WHERE guild_id=%s AND user_id=%s ORDER BY created_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            else: cur.execute("SELECT id,place,city,country,status FROM personal_trip_places WHERE guild_id=%s AND user_id=%s AND status=%s ORDER BY created_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id,durum))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Gezi listende yer yok.",ephemeral=True)
        await interaction.response.send_message("Gezilecek yerler\n"+"\n".join(f"#{i} **{p}** · {', '.join(x for x in (c,u) if x)} · {s}" for i,p,c,u,s in rows),ephemeral=True)
    @group.command(name="durum",description="Bir yerin gezi durumunu güncelle.")
    async def trip_status(interaction:discord.Interaction,yer_id:int,durum:str):
        if durum not in {"gitmek_istiyorum","planlandi","gidildi"}: return await interaction.response.send_message("Durum gitmek_istiyorum, planlandi veya gidildi olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_trip_places SET status=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(durum,yer_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Gezi durumu güncellendi." if changed else "Yer bulunamadı.",ephemeral=True)
    @group.command(name="detay",description="Bir gezi kaydının notunu görüntüle.")
    async def trip_detail(interaction:discord.Interaction,yer_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT place,city,country,note,status,created_at FROM personal_trip_places WHERE id=%s AND guild_id=%s AND user_id=%s",(yer_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Yer bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[3] or "Not yok.",color=discord.Color.green())
        embed.add_field(name="Konum",value=", ".join(x for x in (row[1],row[2]) if x) or "Belirtilmedi")
        embed.add_field(name="Durum",value=row[4]); embed.set_footer(text=f"Eklendi: {row[5]:%d.%m.%Y}")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ara",description="Gezilecek yerlerinde isim veya şehir ara.")
    async def trip_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,place,city,country,status FROM personal_trip_places WHERE guild_id=%s AND user_id=%s AND (place ILIKE %s OR city ILIKE %s OR country ILIKE %s) ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id,*([f"%{term}%"]*3)))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen yer bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Gezi araması\n"+"\n".join(f"#{i} {p} · {c}, {u} · {s}" for i,p,c,u,s in rows),ephemeral=True)
    @group.command(name="sil",description="Gezi listenden bir yeri sil.")
    async def trip_delete(interaction:discord.Interaction,yer_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_trip_places WHERE id=%s AND guild_id=%s AND user_id=%s",(yer_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Yer silindi." if changed else "Yer bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Gezi listendeki yerlerin özetini göster.")
    async def trip_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(*) FILTER(WHERE status='gitmek_istiyorum'),COUNT(*) FILTER(WHERE status='planlandi'),COUNT(*) FILTER(WHERE status='gidildi'),COUNT(DISTINCT country) FILTER(WHERE country<>'') FROM personal_trip_places WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            values=cur.fetchone()
        embed=discord.Embed(title="Gezi listesi istatistikleri",color=discord.Color.green())
        for label,value in zip(("Toplam yer","İstek listesi","Planlandı","Gidildi","Ülke"),values): embed.add_field(name=label,value=str(value))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


register_task_planner(tree,db_cursor)
register_game_backlog(tree,db_cursor)
register_personal_collections(tree,db_cursor)
register_trip_wishlist(tree,db_cursor)



# ===== INLINE: expense_ledger.py =====
"""Kişisel harcama kayıtları ve dönem özeti; finansal tavsiye vermez."""
def register_expense_ledger(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_expenses(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                amount NUMERIC(12,2) NOT NULL CHECK(amount>0),currency VARCHAR(8) NOT NULL DEFAULT 'TRY',
                category VARCHAR(40) NOT NULL DEFAULT 'genel',description VARCHAR(180) NOT NULL DEFAULT '',
                expense_day DATE NOT NULL DEFAULT CURRENT_DATE,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS personal_expenses_owner ON personal_expenses(guild_id,user_id,expense_day DESC);
        """)
    group=app_commands.Group(name="harcamalarim",description="Kendi harcamalarını kaydet ve özetini gör")
    @group.command(name="ekle",description="Yeni bir harcama kaydı oluştur.")
    async def expense_add(interaction:discord.Interaction,tutar:app_commands.Range[float,0.01,100000000],para_birimi:str="TRY",kategori:str="genel",aciklama:str=""):
        currency=para_birimi.strip().upper()
        if currency not in {"TRY","AZN","USD","EUR","GBP"} or len(kategori)>40 or len(aciklama)>180: return await interaction.response.send_message("Para birimi TRY, AZN, USD, EUR veya GBP olmalı; kategori/açıklama çok uzun.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_expenses WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=2000: return await interaction.response.send_message("En fazla 2000 kayıt saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_expenses(guild_id,user_id,amount,currency,category,description) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,tutar,currency,(kategori or "genel")[:40],(aciklama or "")[:180]))
            eid=cur.fetchone()[0]
        await interaction.response.send_message(f"Harcama kaydedildi. No: {eid}",ephemeral=True)
    @group.command(name="liste",description="Son harcamalarını göster.")
    async def expense_list(interaction:discord.Interaction,para_birimi:str=""):
        with db_cursor() as (_,cur):
            if para_birimi.strip(): cur.execute("SELECT id,amount,currency,category,description,expense_day FROM personal_expenses WHERE guild_id=%s AND user_id=%s AND currency=%s ORDER BY expense_day DESC,id DESC LIMIT 20",(interaction.guild_id,interaction.user.id,para_birimi.strip().upper()))
            else: cur.execute("SELECT id,amount,currency,category,description,expense_day FROM personal_expenses WHERE guild_id=%s AND user_id=%s ORDER BY expense_day DESC,id DESC LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Harcama kaydı bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Son harcamaların\n"+"\n".join(f"#{i} {a:.2f} {c} · {cat} · {d:%d.%m.%Y}"+(f" · {desc}" if desc else "") for i,a,c,cat,desc,d in rows),ephemeral=True)
    @group.command(name="ozet",description="Bu ayki harcamalarını para birimine göre özetle.")
    async def expense_summary(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT currency,SUM(amount),COUNT(*) FROM personal_expenses WHERE guild_id=%s AND user_id=%s AND expense_day>=DATE_TRUNC('month',CURRENT_DATE)::date GROUP BY currency ORDER BY currency",(interaction.guild_id,interaction.user.id))
            totals=cur.fetchall()
            cur.execute("SELECT currency,category,SUM(amount) FROM personal_expenses WHERE guild_id=%s AND user_id=%s AND expense_day>=DATE_TRUNC('month',CURRENT_DATE)::date GROUP BY currency,category ORDER BY currency,SUM(amount) DESC",(interaction.guild_id,interaction.user.id))
            cats=cur.fetchall()
        if not totals: return await interaction.response.send_message("Bu ay kayıtlı harcaman yok.",ephemeral=True)
        embed=discord.Embed(title="Bu ayın harcama özeti",description="Yalnızca girdiğin kayıtların toplamıdır; finansal tavsiye değildir.",color=discord.Color.orange())
        for currency,total,count in totals: embed.add_field(name=currency,value=f"{total:.2f} · {count} kayıt")
        if cats:
            lines=[f"{currency} · {category}: {amount:.2f}" for currency,category,amount in cats[:12]]
            embed.add_field(name="Kategori dağılımı",value="\n".join(lines)[:1024],inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ara",description="Açıklama veya kategoride harcama ara.")
    async def expense_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,amount,currency,category,expense_day FROM personal_expenses WHERE guild_id=%s AND user_id=%s AND (category ILIKE %s OR description ILIKE %s) ORDER BY expense_day DESC LIMIT 15",(interaction.guild_id,interaction.user.id,f"%{term}%",f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen harcama yok.",ephemeral=True)
        await interaction.response.send_message("Harcama araması\n"+"\n".join(f"#{i} {a:.2f} {c} · {cat} · {d:%d.%m.%Y}" for i,a,c,cat,d in rows),ephemeral=True)
    @group.command(name="sil",description="Kendi harcama kaydını sil.")
    async def expense_delete(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_expenses WHERE id=%s AND guild_id=%s AND user_id=%s",(kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kayıt silindi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Tüm kayıtlarının toplam ve günlük ortalamasını göster.")
    async def expense_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT currency,SUM(amount),COUNT(*),MIN(expense_day),MAX(expense_day) FROM personal_expenses WHERE guild_id=%s AND user_id=%s GROUP BY currency ORDER BY currency",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz harcama kaydın yok.",ephemeral=True)
        embed=discord.Embed(title="Harcama kayıt istatistikleri",color=discord.Color.orange())
        for currency,total,count,first,last in rows:
            embed.add_field(name=currency,value=f"Toplam: {total:.2f}\nKayıt: {count}\nAralık: {first:%d.%m.%Y} - {last:%d.%m.%Y}",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: quote_library.py =====
"""Kullanıcıların kendi alıntılarını ve kısa sözlerini saklaması."""
def register_quote_library(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_quotes(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                quote TEXT NOT NULL,author VARCHAR(100) NOT NULL DEFAULT '',
                source VARCHAR(120) NOT NULL DEFAULT '',tag VARCHAR(40) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS personal_quotes_owner ON personal_quotes(guild_id,user_id,created_at DESC);
        """)
    group=app_commands.Group(name="sozlerim",description="Kendi alıntı ve söz arşivini oluştur")
    @group.command(name="ekle",description="Bir alıntı kaydet.")
    async def quote_add(interaction:discord.Interaction,metin:str,yazar:str="",kaynak:str="",etiket:str=""):
        quote=metin.strip()
        if not quote or len(quote)>1200 or len(yazar)>100 or len(kaynak)>120 or len(etiket)>40: return await interaction.response.send_message("Alıntı 1-1200 karakter olmalı; diğer alanlar da sınırları aşmamalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_quotes WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=500: return await interaction.response.send_message("En fazla 500 alıntı saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_quotes(guild_id,user_id,quote,author,source,tag) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,quote,(yazar or "")[:100],(kaynak or "")[:120],(etiket or "")[:40]))
            qid=cur.fetchone()[0]
        await interaction.response.send_message(f"Alıntı kaydedildi. No: {qid}",ephemeral=True)
    @group.command(name="liste",description="Kayıtlı alıntılarını göster.")
    async def quote_list(interaction:discord.Interaction,etiket:str=""):
        with db_cursor() as (_,cur):
            if etiket.strip(): cur.execute("SELECT id,quote,author FROM personal_quotes WHERE guild_id=%s AND user_id=%s AND LOWER(tag)=LOWER(%s) ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id,etiket.strip()[:40]))
            else: cur.execute("SELECT id,quote,author FROM personal_quotes WHERE guild_id=%s AND user_id=%s ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Alıntı bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Alıntı arşivin\n"+"\n\n".join(f"#{i} “{q[:220]}”"+(f"\n— {a}" if a else "") for i,q,a in rows),ephemeral=True)
    @group.command(name="rastgele",description="Arşivinden rastgele bir alıntı seç.")
    async def quote_random(interaction:discord.Interaction,etiket:str=""):
        with db_cursor() as (_,cur):
            if etiket.strip(): cur.execute("SELECT id,quote,author,source FROM personal_quotes WHERE guild_id=%s AND user_id=%s AND LOWER(tag)=LOWER(%s) ORDER BY RANDOM() LIMIT 1",(interaction.guild_id,interaction.user.id,etiket.strip()[:40]))
            else: cur.execute("SELECT id,quote,author,source FROM personal_quotes WHERE guild_id=%s AND user_id=%s ORDER BY RANDOM() LIMIT 1",(interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Rastgele seçilecek alıntı yok.",ephemeral=True)
        embed=discord.Embed(description=f"“{row[1]}”",color=discord.Color.gold())
        if row[2]: embed.set_author(name=row[2])
        if row[3]: embed.set_footer(text=row[3])
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ara",description="Alıntı metni veya yazar adına göre ara.")
    async def quote_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,quote,author FROM personal_quotes WHERE guild_id=%s AND user_id=%s AND (quote ILIKE %s OR author ILIKE %s OR source ILIKE %s) ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id,*([f"%{term}%"]*3)))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen alıntı yok.",ephemeral=True)
        await interaction.response.send_message("Alıntı araması\n"+"\n".join(f"#{i} {q[:180]} · {a or 'Yazar yok'}" for i,q,a in rows),ephemeral=True)
    @group.command(name="detay",description="Alıntının kaynak ve etiket bilgilerini göster.")
    async def quote_detail(interaction:discord.Interaction,alinti_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT quote,author,source,tag,created_at FROM personal_quotes WHERE id=%s AND guild_id=%s AND user_id=%s",(alinti_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Alıntı bulunamadı.",ephemeral=True)
        embed=discord.Embed(description=row[0],color=discord.Color.gold())
        embed.add_field(name="Yazar",value=row[1] or "Belirtilmedi"); embed.add_field(name="Kaynak",value=row[2] or "Belirtilmedi"); embed.add_field(name="Etiket",value=row[3] or "Yok")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="sil",description="Bir alıntını sil.")
    async def quote_delete(interaction:discord.Interaction,alinti_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_quotes WHERE id=%s AND guild_id=%s AND user_id=%s",(alinti_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Alıntı silindi." if changed else "Alıntı bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Alıntı arşivinin özetini göster.")
    async def quote_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(DISTINCT tag) FILTER(WHERE tag<>''),COUNT(DISTINCT author) FILTER(WHERE author<> '') FROM personal_quotes WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            total,tags,authors=cur.fetchone()
        embed=discord.Embed(title="Alıntı arşivi istatistikleri",color=discord.Color.gold())
        embed.add_field(name="Alıntı",value=str(total)); embed.add_field(name="Etiket",value=str(tags)); embed.add_field(name="Yazar",value=str(authors))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: quiz_deck.py =====
"""Kişisel soru kartları ve cevap kontrolü."""
def register_quiz_deck(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_quiz_cards(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                question VARCHAR(500) NOT NULL,answer VARCHAR(500) NOT NULL,
                category VARCHAR(40) NOT NULL DEFAULT 'genel',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS personal_quiz_owner ON personal_quiz_cards(guild_id,user_id,category);
            CREATE TABLE IF NOT EXISTS personal_quiz_attempts(
                id BIGSERIAL PRIMARY KEY,card_id BIGINT NOT NULL REFERENCES personal_quiz_cards(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,correct BOOLEAN NOT NULL,attempted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
        """)
    group=app_commands.Group(name="kartquiz",description="Kendi soru-cevap kartlarını oluştur ve kendini dene")
    @group.command(name="ekle",description="Bir soru ve doğru cevabını kaydet.")
    async def quiz_add(interaction:discord.Interaction,soru:str,cevap:str,kategori:str="genel"):
        q=soru.strip(); a=cevap.strip()
        if not q or len(q)>500 or not a or len(a)>500: return await interaction.response.send_message("Soru ve cevap 1-500 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_quiz_cards WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=300: return await interaction.response.send_message("En fazla 300 soru kartı oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_quiz_cards(guild_id,user_id,question,answer,category) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,q,a,(kategori or "genel")[:40]))
            qid=cur.fetchone()[0]
        await interaction.response.send_message(f"Soru kartı oluşturuldu. No: {qid}",ephemeral=True)
    @group.command(name="liste",description="Soru kartlarını kategoriye göre listele.")
    async def quiz_list(interaction:discord.Interaction,kategori:str=""):
        with db_cursor() as (_,cur):
            if kategori.strip(): cur.execute("SELECT id,question,category FROM personal_quiz_cards WHERE guild_id=%s AND user_id=%s AND LOWER(category)=LOWER(%s) ORDER BY id DESC LIMIT 25",(interaction.guild_id,interaction.user.id,kategori.strip()[:40]))
            else: cur.execute("SELECT id,question,category FROM personal_quiz_cards WHERE guild_id=%s AND user_id=%s ORDER BY id DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Soru kartı bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Soru kartların\n"+"\n".join(f"#{i} {q[:180]} · {c}" for i,q,c in rows),ephemeral=True)
    @group.command(name="sor",description="Rastgele bir kart seç ve cevabını kontrol et.")
    async def quiz_random(interaction:discord.Interaction,kategori:str=""):
        with db_cursor() as (_,cur):
            if kategori.strip(): cur.execute("SELECT id,question,answer FROM personal_quiz_cards WHERE guild_id=%s AND user_id=%s AND LOWER(category)=LOWER(%s) ORDER BY RANDOM() LIMIT 1",(interaction.guild_id,interaction.user.id,kategori.strip()[:40]))
            else: cur.execute("SELECT id,question,answer FROM personal_quiz_cards WHERE guild_id=%s AND user_id=%s ORDER BY RANDOM() LIMIT 1",(interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Sorulacak kart bulunamadı.",ephemeral=True)
        view=discord.ui.View(timeout=180)
        reveal=discord.ui.Button(label="Cevabı göster",style=discord.ButtonStyle.primary)
        async def reveal_callback(btn_interaction):
            embed=discord.Embed(title="Cevap",description=row[2],color=discord.Color.teal())
            await btn_interaction.response.edit_message(embed=embed,view=None)
        reveal.callback=reveal_callback; view.add_item(reveal)
        await interaction.response.send_message(f"**Soru:** {row[1]}\nCevabını düşün, hazır olunca düğmeye bas.",view=view,ephemeral=True)
    @group.command(name="detay",description="Bir soru kartının cevabını görüntüle.")
    async def quiz_detail(interaction:discord.Interaction,kart_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT question,answer,category FROM personal_quiz_cards WHERE id=%s AND guild_id=%s AND user_id=%s",(kart_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Kart bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1],color=discord.Color.teal())
        embed.add_field(name="Kategori",value=row[2])
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="sil",description="Bir soru kartını sil.")
    async def quiz_delete(interaction:discord.Interaction,kart_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_quiz_cards WHERE id=%s AND guild_id=%s AND user_id=%s",(kart_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kart silindi." if changed else "Kart bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Kart sayısı ve kategori dağılımını göster.")
    async def quiz_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(DISTINCT category) FROM personal_quiz_cards WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            total,categories=cur.fetchone()
            cur.execute("SELECT category,COUNT(*) FROM personal_quiz_cards WHERE guild_id=%s AND user_id=%s GROUP BY category ORDER BY COUNT(*) DESC LIMIT 8",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        embed=discord.Embed(title="Quiz kartı istatistikleri",color=discord.Color.teal())
        embed.add_field(name="Soru kartı",value=str(total)); embed.add_field(name="Kategori",value=str(categories))
        if rows: embed.add_field(name="Dağılım",value="\n".join(f"{c}: {n}" for c,n in rows),inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


register_expense_ledger(tree,db_cursor)
register_quote_library(tree,db_cursor)
register_quiz_deck(tree,db_cursor)



# ===== INLINE: reminder_board.py =====
"""Kişisel hatırlatıcı kayıtları; otomatik DM gönderimi iddiası olmadan listeleme."""
def register_reminder_board(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_reminders(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(140) NOT NULL,details VARCHAR(500) NOT NULL DEFAULT '',
                remind_at TIMESTAMPTZ NOT NULL,status VARCHAR(16) NOT NULL DEFAULT 'bekliyor',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),completed_at TIMESTAMPTZ,
                CHECK(status IN ('bekliyor','tamamlandi','iptal'))
            );
            CREATE INDEX IF NOT EXISTS personal_reminders_due ON personal_reminders(guild_id,user_id,status,remind_at);
        """)
    group=app_commands.Group(name="hatirlaticilarim",description="Kişisel hatırlatıcılarını tarih ve saatle kaydet")
    @group.command(name="ekle",description="Hatırlatıcı kaydet. Saat dilimi UTC olarak yorumlanır.")
    async def reminder_add(interaction:discord.Interaction,baslik:str,tarih_saat:str,aciklama:str=""):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>140 or len(aciklama)>500: return await interaction.response.send_message("Başlık 1-140, açıklama en fazla 500 karakter olmalı.",ephemeral=True)
        try:
            from datetime import datetime, timezone
            due=datetime.fromisoformat(tarih_saat.replace("Z","+00:00"))
            if due.tzinfo is None: due=due.replace(tzinfo=timezone.utc)
            due=due.astimezone(timezone.utc)
        except ValueError: return await interaction.response.send_message("Tarih ISO biçiminde olmalı: 2026-12-25T18:30:00+03:00",ephemeral=True)
        from datetime import datetime, timezone
        if due<=datetime.now(timezone.utc): return await interaction.response.send_message("Gelecekte bir tarih seç.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_reminders WHERE guild_id=%s AND user_id=%s AND status='bekliyor'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=100: return await interaction.response.send_message("En fazla 100 bekleyen hatırlatıcı tutabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_reminders(guild_id,user_id,title,details,remind_at) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,(aciklama or "")[:500],due))
            rid=cur.fetchone()[0]
        await interaction.response.send_message(f"Hatırlatıcı kaydedildi. No: {rid}. Bu özellik şu anda otomatik DM göndermez; tarihini listeden kontrol edebilirsin.",ephemeral=True)
    @group.command(name="liste",description="Bekleyen hatırlatıcılarını göster.")
    async def reminder_list(interaction:discord.Interaction,durum:str="bekliyor"):
        if durum not in {"bekliyor","tamamlandi","iptal","hepsi"}: return await interaction.response.send_message("Geçersiz durum filtresi.",ephemeral=True)
        with db_cursor() as (_,cur):
            if durum=="hepsi": cur.execute("SELECT id,title,remind_at,status FROM personal_reminders WHERE guild_id=%s AND user_id=%s ORDER BY remind_at LIMIT 30",(interaction.guild_id,interaction.user.id))
            else: cur.execute("SELECT id,title,remind_at,status FROM personal_reminders WHERE guild_id=%s AND user_id=%s AND status=%s ORDER BY remind_at LIMIT 30",(interaction.guild_id,interaction.user.id,durum))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Hatırlatıcı bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Hatırlatıcıların (saatler UTC)\n"+"\n".join(f"#{i} **{t}** · {d:%d.%m.%Y %H:%M} UTC · {s}" for i,t,d,s in rows),ephemeral=True)
    @group.command(name="detay",description="Hatırlatıcı açıklamasını görüntüle.")
    async def reminder_detail(interaction:discord.Interaction,hatirlatici_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,details,remind_at,status,created_at FROM personal_reminders WHERE id=%s AND guild_id=%s AND user_id=%s",(hatirlatici_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Hatırlatıcı bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1] or "Açıklama yok.",color=discord.Color.orange())
        embed.add_field(name="Zaman (UTC)",value=row[2].strftime("%d.%m.%Y %H:%M")); embed.add_field(name="Durum",value=row[3])
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="tamamla",description="Hatırlatıcıyı tamamlandı olarak işaretle.")
    async def reminder_done(interaction:discord.Interaction,hatirlatici_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_reminders SET status='tamamlandi',completed_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s AND status='bekliyor'",(hatirlatici_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Hatırlatıcı tamamlandı." if changed else "Bekleyen hatırlatıcı bulunamadı.",ephemeral=True)
    @group.command(name="iptal",description="Hatırlatıcıyı iptal et.")
    async def reminder_cancel(interaction:discord.Interaction,hatirlatici_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_reminders SET status='iptal' WHERE id=%s AND guild_id=%s AND user_id=%s AND status='bekliyor'",(hatirlatici_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Hatırlatıcı iptal edildi." if changed else "Bekleyen hatırlatıcı bulunamadı.",ephemeral=True)
    @group.command(name="sil",description="Hatırlatıcı kaydını tamamen sil.")
    async def reminder_delete(interaction:discord.Interaction,hatirlatici_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_reminders WHERE id=%s AND guild_id=%s AND user_id=%s",(hatirlatici_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Hatırlatıcı silindi." if changed else "Hatırlatıcı bulunamadı.",ephemeral=True)
    @group.command(name="gecenler",description="Zamanı geçmiş bekleyen hatırlatıcılarını göster.")
    async def reminder_overdue(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,remind_at FROM personal_reminders WHERE guild_id=%s AND user_id=%s AND status='bekliyor' AND remind_at<=NOW() ORDER BY remind_at LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Zamanı geçmiş bekleyen hatırlatıcı yok.",ephemeral=True)
        await interaction.response.send_message("Kontrol etmen gereken hatırlatıcılar (UTC)\n"+"\n".join(f"#{i} {t} · {d:%d.%m.%Y %H:%M}" for i,t,d in rows),ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: resource_shelf.py =====
"""Ders, proje ve topluluk kaynakları için kişisel kaynak rafı."""
def register_resource_shelf(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_resources(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,url VARCHAR(1000) NOT NULL,kind VARCHAR(24) NOT NULL DEFAULT 'diger',
                subject VARCHAR(60) NOT NULL DEFAULT '',summary VARCHAR(500) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(kind IN ('video','ders','dokuman','site','podcast','diger'))
            );
            CREATE INDEX IF NOT EXISTS personal_resources_owner ON personal_resources(guild_id,user_id,kind,created_at DESC);
        """)
    group=app_commands.Group(name="kaynaklarim",description="Faydalı öğrenme ve proje kaynaklarını sakla")
    @group.command(name="ekle",description="Bir öğrenme kaynağını rafına ekle.")
    async def resource_add(interaction:discord.Interaction,baslik:str,url:str,tur:str="diger",konu:str="",ozet:str=""):
        import re
        title=" ".join(baslik.split()).strip(); target=url.strip()
        if not title or len(title)>120 or len(target)>1000 or not re.match(r"^https?://",target,re.I): return await interaction.response.send_message("Başlık ve geçerli http/https bağlantısı gerekli.",ephemeral=True)
        if tur not in {"video","ders","dokuman","site","podcast","diger"} or len(konu)>60 or len(ozet)>500: return await interaction.response.send_message("Tür veya açıklama alanı geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_resources WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=200: return await interaction.response.send_message("En fazla 200 kaynak saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_resources(guild_id,user_id,title,url,kind,subject,summary) VALUES(%s,%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,target,tur,(konu or "")[:60],(ozet or "")[:500]))
            rid=cur.fetchone()[0]
        await interaction.response.send_message(f"Kaynak eklendi. No: {rid}",ephemeral=True)
    @group.command(name="liste",description="Kaynaklarını türe veya konuya göre listele.")
    async def resource_list(interaction:discord.Interaction,tur:str=""):
        with db_cursor() as (_,cur):
            if tur.strip(): cur.execute("SELECT id,title,url,kind,subject FROM personal_resources WHERE guild_id=%s AND user_id=%s AND kind=%s ORDER BY created_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id,tur.strip()[:24]))
            else: cur.execute("SELECT id,title,url,kind,subject FROM personal_resources WHERE guild_id=%s AND user_id=%s ORDER BY created_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Kaynak bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Kaynak rafın\n"+"\n".join(f"#{i} **{t}** · {k} · {s or 'Konu yok'} · <{u}>" for i,t,u,k,s in rows),ephemeral=True)
    @group.command(name="detay",description="Kaynak özetini ve bağlantısını görüntüle.")
    async def resource_detail(interaction:discord.Interaction,kaynak_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,url,kind,subject,summary,created_at FROM personal_resources WHERE id=%s AND guild_id=%s AND user_id=%s",(kaynak_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Kaynak bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],url=row[1],description=row[4] or "Özet yok.",color=discord.Color.blue())
        embed.add_field(name="Tür",value=row[2]); embed.add_field(name="Konu",value=row[3] or "Belirtilmedi")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ara",description="Kaynak başlığı, konu veya özetinde ara.")
    async def resource_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,url,kind FROM personal_resources WHERE guild_id=%s AND user_id=%s AND (title ILIKE %s OR subject ILIKE %s OR summary ILIKE %s) ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id,*([f"%{term}%"]*3)))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen kaynak yok.",ephemeral=True)
        await interaction.response.send_message("Kaynak araması\n"+"\n".join(f"#{i} {t} · {k} · <{u}>" for i,t,u,k in rows),ephemeral=True)
    @group.command(name="sil",description="Kaynak rafından bir öğeyi sil.")
    async def resource_delete(interaction:discord.Interaction,kaynak_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_resources WHERE id=%s AND guild_id=%s AND user_id=%s",(kaynak_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kaynak silindi." if changed else "Kaynak bulunamadı.",ephemeral=True)
    @group.command(name="istatistik",description="Kaynak rafındaki tür dağılımını göster.")
    async def resource_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COUNT(DISTINCT subject) FILTER(WHERE subject<> '') FROM personal_resources WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            total,subjects=cur.fetchone()
            cur.execute("SELECT kind,COUNT(*) FROM personal_resources WHERE guild_id=%s AND user_id=%s GROUP BY kind ORDER BY COUNT(*) DESC",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        embed=discord.Embed(title="Kaynak rafı istatistikleri",color=discord.Color.blue())
        embed.add_field(name="Kaynak",value=str(total)); embed.add_field(name="Konu",value=str(subjects))
        if rows: embed.add_field(name="Tür dağılımı",value="\n".join(f"{k}: {n}" for k,n in rows),inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: server_suggestion_board.py =====
"""Sunucu üyelerinin moderatör olmayan öneri panosu."""
def register_server_suggestion_board(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_ideas(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,body VARCHAR(1200) NOT NULL,
                status VARCHAR(16) NOT NULL DEFAULT 'beklemede',votes INTEGER NOT NULL DEFAULT 0,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(status IN ('beklemede','inceleniyor','kabul','reddedildi','uygulandi'))
            );
            CREATE INDEX IF NOT EXISTS community_ideas_feed ON community_ideas(guild_id,status,created_at DESC);
            CREATE TABLE IF NOT EXISTS community_idea_votes(
                idea_id BIGINT NOT NULL REFERENCES community_ideas(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,vote SMALLINT NOT NULL CHECK(vote IN (-1,1)),
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(idea_id,user_id)
            );
        """)
    group=app_commands.Group(name="topluluk_fikri",description="Sunucu için fikir öner ve oy kullan")
    @group.command(name="gonder",description="Sunucu için yeni bir fikir öner.")
    async def idea_submit(interaction:discord.Interaction,baslik:str,aciklama:str):
        title=" ".join(baslik.split()).strip(); body=aciklama.strip()
        if not title or len(title)>120 or not body or len(body)>1200: return await interaction.response.send_message("Başlık 1-120, açıklama 1-1200 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_ideas WHERE guild_id=%s AND user_id=%s AND created_at>NOW()-INTERVAL '1 day'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=5: return await interaction.response.send_message("Günde en fazla 5 öneri gönderebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_ideas(guild_id,user_id,title,body) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,body))
            iid=cur.fetchone()[0]
        await interaction.response.send_message(f"Önerin panoya eklendi. No: {iid}",ephemeral=True)
    @group.command(name="liste",description="Sunucu önerilerini ve oy sayılarını göster.")
    async def idea_feed(interaction:discord.Interaction,durum:str="beklemede"):
        if durum not in {"beklemede","inceleniyor","kabul","reddedildi","uygulandi","hepsi"}: return await interaction.response.send_message("Geçersiz durum filtresi.",ephemeral=True)
        with db_cursor() as (_,cur):
            if durum=="hepsi": cur.execute("SELECT id,title,user_id,status,votes FROM community_ideas WHERE guild_id=%s ORDER BY votes DESC,created_at DESC LIMIT 20",(interaction.guild_id,))
            else: cur.execute("SELECT id,title,user_id,status,votes FROM community_ideas WHERE guild_id=%s AND status=%s ORDER BY votes DESC,created_at DESC LIMIT 20",(interaction.guild_id,durum))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bu durumda öneri yok.",ephemeral=True)
        await interaction.response.send_message("Topluluk önerileri\n"+"\n".join(f"#{i} **{t}** · {s} · {v} oy · <@{u}>" for i,t,u,s,v in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="detay",description="Bir önerinin açıklamasını ve oylarını görüntüle.")
    async def idea_view(interaction:discord.Interaction,oneri_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,body,user_id,status,votes,created_at FROM community_ideas WHERE id=%s AND guild_id=%s",(oneri_id,interaction.guild_id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Öneri bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1],color=discord.Color.blurple())
        embed.add_field(name="Gönderen",value=f"<@{row[2]}>"); embed.add_field(name="Durum",value=row[3]); embed.add_field(name="Oy",value=str(row[4]))
        embed.set_footer(text=row[5].strftime("%d.%m.%Y"))
        await interaction.response.send_message(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="oy",description="Bir öneriyi destekle veya karşı oy ver.")
    async def idea_vote(interaction:discord.Interaction,oneri_id:int,oy:str):
        if oy not in {"destek","karsi"}: return await interaction.response.send_message("Oy destek veya karsi olmalı.",ephemeral=True)
        value=1 if oy=="destek" else -1
        with db_cursor() as (_,cur):
            cur.execute("SELECT status,user_id FROM community_ideas WHERE id=%s AND guild_id=%s",(oneri_id,interaction.guild_id))
            idea=cur.fetchone()
            if not idea or idea[0] in {"reddedildi","uygulandi"}: return await interaction.response.send_message("Bu öneri artık oylanamıyor.",ephemeral=True)
            if idea[1]==interaction.user.id: return await interaction.response.send_message("Kendi önerine oy veremezsin.",ephemeral=True)
            cur.execute("INSERT INTO community_idea_votes(idea_id,user_id,vote) VALUES(%s,%s,%s) ON CONFLICT(idea_id,user_id) DO UPDATE SET vote=EXCLUDED.vote,created_at=NOW()",(oneri_id,interaction.user.id,value))
            cur.execute("UPDATE community_ideas SET votes=(SELECT COALESCE(SUM(vote),0) FROM community_idea_votes WHERE idea_id=%s),updated_at=NOW() WHERE id=%s",(oneri_id,oneri_id))
        await interaction.response.send_message("Oyun kaydedildi.",ephemeral=True)
    @group.command(name="sil",description="Kendi önerini sil.")
    async def idea_remove(interaction:discord.Interaction,oneri_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM community_ideas WHERE id=%s AND guild_id=%s AND user_id=%s",(oneri_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Önerin silindi." if changed else "Öneri bulunamadı veya sana ait değil.",ephemeral=True)
    tree.add_command(group)
    return True


register_reminder_board(tree,db_cursor)
register_resource_shelf(tree,db_cursor)
register_server_suggestion_board(tree,db_cursor)



# ===== INLINE: shared_project_board.py =====
"""Sunucu üyeleri için ortak proje kartları ve görev atamaları."""
def register_shared_project_board(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS shared_projects(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,description VARCHAR(1000) NOT NULL DEFAULT '',
                status VARCHAR(16) NOT NULL DEFAULT 'acik',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(status IN ('acik','tamamlandi','arsiv'))
            );
            CREATE TABLE IF NOT EXISTS shared_project_members(
                project_id BIGINT NOT NULL REFERENCES shared_projects(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,role VARCHAR(40) NOT NULL DEFAULT 'uye',
                joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(project_id,user_id)
            );
            CREATE TABLE IF NOT EXISTS shared_project_tasks(
                id BIGSERIAL PRIMARY KEY,project_id BIGINT NOT NULL REFERENCES shared_projects(id) ON DELETE CASCADE,
                title VARCHAR(140) NOT NULL,assignee_id BIGINT,status VARCHAR(16) NOT NULL DEFAULT 'bekliyor',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CHECK(status IN ('bekliyor','devam','tamamlandi'))
            );
            CREATE INDEX IF NOT EXISTS shared_projects_feed ON shared_projects(guild_id,status,created_at DESC);
        """)
    group=app_commands.Group(name="projeler",description="Sunucu içinde ortak projeler oluştur ve takip et")
    @group.command(name="olustur",description="Yeni bir ortak proje başlat.")
    async def project_create(interaction:discord.Interaction,baslik:str,aciklama:str=""):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120 or len(aciklama)>1000: return await interaction.response.send_message("Başlık 1-120, açıklama en fazla 1000 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM shared_projects WHERE guild_id=%s AND owner_id=%s AND status='acik'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=5: return await interaction.response.send_message("En fazla 5 açık proje yönetebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO shared_projects(guild_id,owner_id,title,description) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,(aciklama or "")[:1000]))
            pid=cur.fetchone()[0]
            cur.execute("INSERT INTO shared_project_members(project_id,user_id,role) VALUES(%s,%s,'lider')",(pid,interaction.user.id))
        await interaction.response.send_message(f"Proje oluşturuldu. No: {pid}",ephemeral=True)
    @group.command(name="liste",description="Sunucudaki açık projeleri listele.")
    async def project_list(interaction:discord.Interaction,durum:str="acik"):
        if durum not in {"acik","tamamlandi","arsiv","hepsi"}: return await interaction.response.send_message("Geçersiz durum filtresi.",ephemeral=True)
        with db_cursor() as (_,cur):
            if durum=="hepsi": cur.execute("SELECT p.id,p.title,p.owner_id,p.status,COUNT(m.user_id) FROM shared_projects p LEFT JOIN shared_project_members m ON m.project_id=p.id WHERE p.guild_id=%s GROUP BY p.id ORDER BY p.created_at DESC LIMIT 20",(interaction.guild_id,))
            else: cur.execute("SELECT p.id,p.title,p.owner_id,p.status,COUNT(m.user_id) FROM shared_projects p LEFT JOIN shared_project_members m ON m.project_id=p.id WHERE p.guild_id=%s AND p.status=%s GROUP BY p.id ORDER BY p.created_at DESC LIMIT 20",(interaction.guild_id,durum))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Proje bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Projeler\n"+"\n".join(f"#{i} **{t}** · {s} · {n} üye · lider <@{o}>" for i,t,o,s,n in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="katil",description="Açık bir projeye katıl.")
    async def project_join(interaction:discord.Interaction,proje_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT status FROM shared_projects WHERE id=%s AND guild_id=%s",(proje_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[0]!="acik": return await interaction.response.send_message("Açık proje bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO shared_project_members(project_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(proje_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Projeye katıldın." if changed else "Zaten proje üyesisin.",ephemeral=True)
    @group.command(name="ayril",description="Bir projeden ayrıl.")
    async def project_leave(interaction:discord.Interaction,proje_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT owner_id FROM shared_projects WHERE id=%s AND guild_id=%s",(proje_id,interaction.guild_id))
            row=cur.fetchone()
            if not row: return await interaction.response.send_message("Proje bulunamadı.",ephemeral=True)
            if row[0]==interaction.user.id: return await interaction.response.send_message("Proje lideri projeyi arşivlemeli.",ephemeral=True)
            cur.execute("DELETE FROM shared_project_members WHERE project_id=%s AND user_id=%s",(proje_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Projeden ayrıldın." if changed else "Proje üyesi değilsin.",ephemeral=True)
    @group.command(name="gorev_ekle",description="Üyesi olduğun projeye görev ekle.")
    async def project_task_add(interaction:discord.Interaction,proje_id:int,baslik:str,atanan:discord.Member=None):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>140: return await interaction.response.send_message("Görev başlığı 1-140 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT p.owner_id FROM shared_projects p JOIN shared_project_members m ON m.project_id=p.id WHERE p.id=%s AND p.guild_id=%s AND m.user_id=%s AND p.status='acik'",(proje_id,interaction.guild_id,interaction.user.id))
            project=cur.fetchone()
            if not project: return await interaction.response.send_message("Bu açık projenin üyesi değilsin.",ephemeral=True)
            if atanan:
                cur.execute("SELECT 1 FROM shared_project_members WHERE project_id=%s AND user_id=%s",(proje_id,atanan.id))
                if not cur.fetchone(): return await interaction.response.send_message("Görev yalnızca proje üyesine atanabilir.",ephemeral=True)
            cur.execute("INSERT INTO shared_project_tasks(project_id,title,assignee_id) VALUES(%s,%s,%s) RETURNING id",(proje_id,title,atanan.id if atanan else None))
            tid=cur.fetchone()[0]
        await interaction.response.send_message(f"Görev eklendi. No: {tid}",ephemeral=True)
    @group.command(name="gorevler",description="Bir projenin görevlerini listele.")
    async def project_tasks(interaction:discord.Interaction,proje_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT p.title FROM shared_projects p JOIN shared_project_members m ON m.project_id=p.id WHERE p.id=%s AND p.guild_id=%s AND m.user_id=%s",(proje_id,interaction.guild_id,interaction.user.id))
            project=cur.fetchone()
            if not project: return await interaction.response.send_message("Proje üyesi değilsin.",ephemeral=True)
            cur.execute("SELECT id,title,assignee_id,status FROM shared_project_tasks WHERE project_id=%s ORDER BY id DESC LIMIT 20",(proje_id,))
            rows=cur.fetchall()
        await interaction.response.send_message(f"**{project[0]} — görevler**\n"+"\n".join(f"#{i} {t} · {s}"+(f" · <@{u}>" if u else "") for i,t,u,s in rows) if rows else "Bu projede görev yok.",allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="gorev_durum",description="Proje görev durumunu güncelle.")
    async def project_task_status(interaction:discord.Interaction,gorev_id:int,durum:str):
        if durum not in {"bekliyor","devam","tamamlandi"}: return await interaction.response.send_message("Durum bekliyor, devam veya tamamlandi olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE shared_project_tasks t SET status=%s FROM shared_project_members m WHERE t.id=%s AND m.project_id=t.project_id AND m.user_id=%s AND m.project_id IN (SELECT id FROM shared_projects WHERE guild_id=%s) ",(durum,gorev_id,interaction.user.id,interaction.guild_id))
            changed=cur.rowcount
        await interaction.response.send_message("Görev güncellendi." if changed else "Görev bulunamadı veya proje üyesi değilsin.",ephemeral=True)
    @group.command(name="arsivle",description="Kendi projenin durumunu tamamlandı veya arşiv yap.")
    async def project_archive(interaction:discord.Interaction,proje_id:int,durum:str="arsiv"):
        if durum not in {"tamamlandi","arsiv"}: return await interaction.response.send_message("Durum tamamlandi veya arsiv olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE shared_projects SET status=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND owner_id=%s AND status='acik'",(durum,proje_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Proje güncellendi." if changed else "Açık projen bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: member_introductions.py =====
"""Sunucu üyeleri için gönüllü tanışma kartları."""
def register_member_introductions(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS member_introductions(
                guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                about VARCHAR(500) NOT NULL DEFAULT '',interests VARCHAR(300) NOT NULL DEFAULT '',
                favorite_topic VARCHAR(100) NOT NULL DEFAULT '',updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(guild_id,user_id)
            );
        """)
    group=app_commands.Group(name="tanitimim",description="Kendi isteğinle sunucu tanıtım kartı oluştur")
    @group.command(name="duzenle",description="Tanıtım kartını oluştur veya güncelle.")
    async def intro_edit(interaction:discord.Interaction,hakkimda:str,ilgi_alanlari:str="",favori_konu:str=""):
        if len(hakkimda)>500 or len(ilgi_alanlari)>300 or len(favori_konu)>100: return await interaction.response.send_message("Hakkımda 500, ilgi alanları 300, favori konu 100 karakteri aşamaz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO member_introductions(guild_id,user_id,about,interests,favorite_topic) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET about=EXCLUDED.about,interests=EXCLUDED.interests,favorite_topic=EXCLUDED.favorite_topic,updated_at=NOW()",(interaction.guild_id,interaction.user.id,hakkimda,(ilgi_alanlari or "")[:300],(favori_konu or "")[:100]))
        await interaction.response.send_message("Tanıtım kartın kaydedildi.",ephemeral=True)
    @group.command(name="goster",description="Kendi tanıtım kartını görüntüle.")
    async def intro_show(interaction:discord.Interaction,uye:discord.Member=None):
        member=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT about,interests,favorite_topic,updated_at FROM member_introductions WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,member.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Bu üyenin paylaşılmış tanıtım kartı yok.",ephemeral=True)
        embed=discord.Embed(title=f"{member.display_name} — tanıtım",description=row[0] or "Hakkımda bilgisi yok.",color=discord.Color.blurple())
        embed.set_thumbnail(url=member.display_avatar.url)
        embed.add_field(name="İlgi alanları",value=row[1] or "Belirtilmedi",inline=False)
        embed.add_field(name="Favori konu",value=row[2] or "Belirtilmedi")
        embed.set_footer(text=f"Son güncelleme: {row[3]:%d.%m.%Y}")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="kesfet",description="Tanıtım kartı paylaşan sunucu üyelerini keşfet.")
    async def intro_discover(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,interests,favorite_topic FROM member_introductions WHERE guild_id=%s ORDER BY updated_at DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz tanıtım kartı paylaşılmamış.",ephemeral=True)
        lines=[]
        for uid,interests,topic in rows:
            member=interaction.guild.get_member(uid)
            if member: lines.append(f"**{member.display_name}** · {interests or 'İlgi alanı yok'} · {topic or 'Favori konu yok'}")
        await interaction.response.send_message("Tanıtım kartları\n"+"\n".join(lines) if lines else "Görüntülenecek üye bulunamadı.",ephemeral=True)
    @group.command(name="sil",description="Tanıtım kartını kaldır.")
    async def intro_delete(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM member_introductions WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Tanıtım kartın kaldırıldı." if changed else "Tanıtım kartın yok.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: study_groups.py =====
"""Ortak çalışma oturumları için küçük çalışma grupları."""
def register_study_groups(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS study_groups(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,
                name VARCHAR(80) NOT NULL,subject VARCHAR(100) NOT NULL,description VARCHAR(400) NOT NULL DEFAULT '',
                capacity SMALLINT NOT NULL DEFAULT 6,status VARCHAR(12) NOT NULL DEFAULT 'open',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CHECK(status IN ('open','closed'))
            );
            CREATE TABLE IF NOT EXISTS study_group_members(
                group_id BIGINT NOT NULL REFERENCES study_groups(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(group_id,user_id)
            );
            CREATE TABLE IF NOT EXISTS study_group_sessions(
                id BIGSERIAL PRIMARY KEY,group_id BIGINT NOT NULL REFERENCES study_groups(id) ON DELETE CASCADE,
                host_id BIGINT NOT NULL,topic VARCHAR(120) NOT NULL,starts_at TIMESTAMPTZ NOT NULL,
                duration_minutes SMALLINT NOT NULL DEFAULT 45,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS study_groups_feed ON study_groups(guild_id,status,created_at DESC);
        """)
    group=app_commands.Group(name="calisma_grubu",description="Birlikte ders veya proje çalışmak için grup kur")
    @group.command(name="olustur",description="Yeni bir çalışma grubu oluştur.")
    async def study_create(interaction:discord.Interaction,ad:str,konu:str,kapasite:app_commands.Range[int,2,25]=6,aciklama:str=""):
        name=" ".join(ad.split()).strip(); subject=" ".join(konu.split()).strip()
        if not name or len(name)>80 or not subject or len(subject)>100 or len(aciklama)>400: return await interaction.response.send_message("Grup adı, konu veya açıklama uzunluğu geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM study_groups WHERE guild_id=%s AND owner_id=%s AND status='open'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=3: return await interaction.response.send_message("En fazla 3 açık çalışma grubu oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO study_groups(guild_id,owner_id,name,subject,description,capacity) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,name,subject,(aciklama or "")[:400],kapasite))
            gid=cur.fetchone()[0]
            cur.execute("INSERT INTO study_group_members(group_id,user_id) VALUES(%s,%s)",(gid,interaction.user.id))
        await interaction.response.send_message(f"Çalışma grubu oluşturuldu. No: {gid}",ephemeral=True)
    @group.command(name="liste",description="Açık çalışma gruplarını listele.")
    async def study_list(interaction:discord.Interaction,konu:str=""):
        with db_cursor() as (_,cur):
            if konu.strip(): cur.execute("SELECT g.id,g.name,g.subject,g.owner_id,g.capacity,COUNT(m.user_id) FROM study_groups g LEFT JOIN study_group_members m ON m.group_id=g.id WHERE g.guild_id=%s AND g.status='open' AND LOWER(g.subject) LIKE LOWER(%s) GROUP BY g.id ORDER BY g.created_at DESC LIMIT 15",(interaction.guild_id,f"%{konu.strip()[:60]}%"))
            else: cur.execute("SELECT g.id,g.name,g.subject,g.owner_id,g.capacity,COUNT(m.user_id) FROM study_groups g LEFT JOIN study_group_members m ON m.group_id=g.id WHERE g.guild_id=%s AND g.status='open' GROUP BY g.id ORDER BY g.created_at DESC LIMIT 15",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Açık çalışma grubu yok.",ephemeral=True)
        await interaction.response.send_message("Çalışma grupları\n"+"\n".join(f"#{i} **{n}** · {s} · {c}/{cap} · <@{o}>" for i,n,s,o,cap,c in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="katil",description="Kontenjanı olan bir çalışma grubuna katıl.")
    async def study_join(interaction:discord.Interaction,grup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT capacity,status FROM study_groups WHERE id=%s AND guild_id=%s FOR UPDATE",(grup_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[1]!="open": return await interaction.response.send_message("Açık grup bulunamadı.",ephemeral=True)
            cur.execute("SELECT COUNT(*) FROM study_group_members WHERE group_id=%s",(grup_id,))
            if cur.fetchone()[0]>=row[0]: return await interaction.response.send_message("Grup kontenjanı dolu.",ephemeral=True)
            cur.execute("INSERT INTO study_group_members(group_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(grup_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Gruba katıldın." if changed else "Zaten grup üyesisin.",ephemeral=True)
    @group.command(name="oturum",description="Üyesi olduğun grup için çalışma oturumu planla.")
    async def study_session(interaction:discord.Interaction,grup_id:int,konu:str,tarih_saat:str,dakika:app_commands.Range[int,15,240]=45):
        topic=" ".join(konu.split()).strip()
        if not topic or len(topic)>120: return await interaction.response.send_message("Konu 1-120 karakter olmalı.",ephemeral=True)
        try:
            from datetime import datetime,timezone
            starts=datetime.fromisoformat(tarih_saat.replace("Z","+00:00"))
            if starts.tzinfo is None: starts=starts.replace(tzinfo=timezone.utc)
            starts=starts.astimezone(timezone.utc)
        except ValueError: return await interaction.response.send_message("Tarih ISO biçiminde olmalı.",ephemeral=True)
        from datetime import datetime,timezone
        if starts<=datetime.now(timezone.utc): return await interaction.response.send_message("Gelecekte bir zaman seç.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM study_group_members WHERE group_id=%s AND user_id=%s",(grup_id,interaction.user.id))
            if not cur.fetchone(): return await interaction.response.send_message("Bu grubun üyesi değilsin.",ephemeral=True)
            cur.execute("INSERT INTO study_group_sessions(group_id,host_id,topic,starts_at,duration_minutes) VALUES(%s,%s,%s,%s,%s) RETURNING id",(grup_id,interaction.user.id,topic,starts,dakika))
            sid=cur.fetchone()[0]
        await interaction.response.send_message(f"Çalışma oturumu kaydedildi. No: {sid} · {starts:%d.%m.%Y %H:%M} UTC",ephemeral=True)
    @group.command(name="oturumlar",description="Grubun yaklaşan çalışma oturumlarını listele.")
    async def study_sessions(interaction:discord.Interaction,grup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM study_group_members WHERE group_id=%s AND user_id=%s",(grup_id,interaction.user.id))
            if not cur.fetchone(): return await interaction.response.send_message("Bu grubun üyesi değilsin.",ephemeral=True)
            cur.execute("SELECT id,topic,starts_at,duration_minutes FROM study_group_sessions WHERE group_id=%s AND starts_at>NOW() ORDER BY starts_at LIMIT 10",(grup_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Yaklaşan oturum yok.",ephemeral=True)
        await interaction.response.send_message("Yaklaşan çalışma oturumları (UTC)\n"+"\n".join(f"#{i} {t} · {d:%d.%m.%Y %H:%M} · {m} dk" for i,t,d,m in rows),ephemeral=True)
    @group.command(name="kapat",description="Kendi çalışma grubunu kapat.")
    async def study_close(interaction:discord.Interaction,grup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE study_groups SET status='closed' WHERE id=%s AND guild_id=%s AND owner_id=%s AND status='open'",(grup_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Çalışma grubu kapatıldı." if changed else "Açık grubun bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_shared_project_board(tree,db_cursor)
register_member_introductions(tree,db_cursor)
register_study_groups(tree,db_cursor)



# ===== INLINE: appreciation_wall.py =====
"""Üyelerin birbirine teşekkür mesajı bırakabildiği topluluk panosu."""
def register_appreciation_wall(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_appreciations(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,sender_id BIGINT NOT NULL,
                recipient_id BIGINT NOT NULL,message VARCHAR(500) NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(sender_id<>recipient_id)
            );
            CREATE INDEX IF NOT EXISTS community_appreciations_feed ON community_appreciations(guild_id,recipient_id,created_at DESC);
        """)
    group=app_commands.Group(name="tesekkur",description="Sunucudaki bir üyeye teşekkür mesajı gönder")
    @group.command(name="gonder",description="Bir üyeye nazik bir teşekkür mesajı bırak.")
    async def thanks_send(interaction:discord.Interaction,uye:discord.Member,mesaj:str):
        body=mesaj.strip()
        if uye.bot or uye.id==interaction.user.id: return await interaction.response.send_message("Kendine veya botlara teşekkür kaydı gönderemezsin.",ephemeral=True)
        if not body or len(body)>500: return await interaction.response.send_message("Mesaj 1-500 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_appreciations WHERE guild_id=%s AND sender_id=%s AND created_at>NOW()-INTERVAL '1 hour'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=10: return await interaction.response.send_message("Saatte en fazla 10 teşekkür gönderebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_appreciations(guild_id,sender_id,recipient_id,message) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,uye.id,body))
            aid=cur.fetchone()[0]
        await interaction.response.send_message(f"Teşekkürün kaydedildi. No: {aid}",ephemeral=True)
    @group.command(name="gelen",description="Sana gönderilen teşekkürleri görüntüle.")
    async def thanks_received(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT sender_id,message,created_at FROM community_appreciations WHERE guild_id=%s AND recipient_id=%s ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz teşekkür mesajın yok.",ephemeral=True)
        await interaction.response.send_message("Sana gelen teşekkürler\n"+"\n\n".join(f"<@{uid}> · {d:%d.%m.%Y}\n{msg}" for uid,msg,d in rows),ephemeral=True,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="gonderdiklerim",description="Gönderdiğin teşekkürleri listele.")
    async def thanks_sent(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,recipient_id,message,created_at FROM community_appreciations WHERE guild_id=%s AND sender_id=%s ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Gönderdiğin teşekkür yok.",ephemeral=True)
        await interaction.response.send_message("Gönderdiğin teşekkürler\n"+"\n".join(f"#{i} → <@{uid}> · {d:%d.%m.%Y} · {msg[:140]}" for i,uid,msg,d in rows),ephemeral=True,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="sil",description="Kendi gönderdiğin teşekkür kaydını sil.")
    async def thanks_delete(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM community_appreciations WHERE id=%s AND guild_id=%s AND sender_id=%s",(kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Teşekkür kaydı silindi." if changed else "Kayıt bulunamadı veya sana ait değil.",ephemeral=True)
    @group.command(name="istatistik",description="En çok teşekkür alan üyeleri göster.")
    async def thanks_stats(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT recipient_id,COUNT(*) FROM community_appreciations WHERE guild_id=%s AND created_at>NOW()-INTERVAL '30 days' GROUP BY recipient_id ORDER BY COUNT(*) DESC LIMIT 10",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz teşekkür kaydı yok.",ephemeral=True)
        await interaction.response.send_message("Son 30 gün teşekkür panosu\n"+"\n".join(f"{i}. <@{uid}> — {n} teşekkür" for i,(uid,n) in enumerate(rows,1)),allowed_mentions=discord.AllowedMentions.none())
    tree.add_command(group)
    return True


# ===== INLINE: feedback_inbox.py =====
"""Bot ve sunucu deneyimi için özel geri bildirim kutusu."""
def register_feedback_inbox(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_feedback(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                category VARCHAR(24) NOT NULL,subject VARCHAR(120) NOT NULL,body VARCHAR(1600) NOT NULL,
                status VARCHAR(16) NOT NULL DEFAULT 'alindi',staff_note VARCHAR(500) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(category IN ('oneri','hata','fikir','diger')),
                CHECK(status IN ('alindi','inceleniyor','cozuldu','kapatildi'))
            );
            CREATE INDEX IF NOT EXISTS community_feedback_feed ON community_feedback(guild_id,status,created_at DESC);
        """)
    group=app_commands.Group(name="geribildirim",description="Sunucu veya bot hakkında geri bildirim gönder")
    @group.command(name="gonder",description="Geliştirme ekibine geri bildirim bırak.")
    async def feedback_send(interaction:discord.Interaction,konu:str,mesaj:str,tur:str="oneri"):
        subject=" ".join(konu.split()).strip(); body=mesaj.strip()
        if tur not in {"oneri","hata","fikir","diger"} or not subject or len(subject)>120 or not body or len(body)>1600:
            return await interaction.response.send_message("Tür oneri, hata, fikir veya diger olmalı; konu 1-120, mesaj 1-1600 karakter.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_feedback WHERE guild_id=%s AND user_id=%s AND created_at>NOW()-INTERVAL '1 day'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=5: return await interaction.response.send_message("Günde en fazla 5 geri bildirim gönderebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_feedback(guild_id,user_id,category,subject,body) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,tur,subject,body))
            fid=cur.fetchone()[0]
        await interaction.response.send_message(f"Geri bildirimin kaydedildi. Takip no: {fid}",ephemeral=True)
    @group.command(name="durum",description="Kendi geri bildiriminin durumunu kontrol et.")
    async def feedback_status(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT category,subject,body,status,staff_note,created_at,updated_at FROM community_feedback WHERE id=%s AND guild_id=%s AND user_id=%s",(kayit_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Geri bildirim bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[1],description=row[2],color=discord.Color.blurple())
        embed.add_field(name="Tür",value=row[0]); embed.add_field(name="Durum",value=row[3])
        if row[4]: embed.add_field(name="Yetkili notu",value=row[4],inline=False)
        embed.set_footer(text=f"Gönderildi: {row[5]:%d.%m.%Y} · Güncellendi: {row[6]:%d.%m.%Y}")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="liste",description="Kendi gönderdiğin geri bildirimleri listele.")
    async def feedback_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,subject,category,status,created_at FROM community_feedback WHERE guild_id=%s AND user_id=%s ORDER BY created_at DESC LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Geri bildirim kaydın yok.",ephemeral=True)
        await interaction.response.send_message("Geri bildirim geçmişin\n"+"\n".join(f"#{i} **{s}** · {c} · {st} · {d:%d.%m.%Y}" for i,s,c,st,d in rows),ephemeral=True)
    @group.command(name="sil",description="Kendi geri bildirimin henüz alınmış durumdaysa silebilirsin.")
    async def feedback_delete(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM community_feedback WHERE id=%s AND guild_id=%s AND user_id=%s AND status='alindi'",(kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Geri bildirim silindi." if changed else "Kayıt bulunamadı veya artık silinemiyor.",ephemeral=True)
    @group.command(name="yonet",description="Geri bildirim durumunu güncelle (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def feedback_manage(interaction:discord.Interaction,kayit_id:int,durum:str,not_:str=""):
        if durum not in {"alindi","inceleniyor","cozuldu","kapatildi"} or len(not_)>500: return await interaction.response.send_message("Durum veya not geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE community_feedback SET status=%s,staff_note=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s",(durum,(not_ or "")[:500],kayit_id,interaction.guild_id))
            changed=cur.rowcount
        await interaction.response.send_message("Geri bildirim güncellendi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    @group.command(name="bekleyen",description="İncelenmeyi bekleyen geri bildirimleri göster (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def feedback_pending(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,user_id,category,subject,created_at FROM community_feedback WHERE guild_id=%s AND status IN ('alindi','inceleniyor') ORDER BY created_at LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bekleyen geri bildirim yok.",ephemeral=True)
        await interaction.response.send_message("Bekleyen geri bildirimler\n"+"\n".join(f"#{i} <@{u}> · {c} · **{s}** · {d:%d.%m.%Y}" for i,u,c,s,d in rows),ephemeral=True,allowed_mentions=discord.AllowedMentions.none())
    tree.add_command(group)
    return True


# ===== INLINE: daily_prompt.py =====
"""Günlük düşünce soruları ve gönüllü yanıt arşivi."""
def register_daily_prompt(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS daily_prompts(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,question VARCHAR(300) NOT NULL,
                active BOOLEAN NOT NULL DEFAULT TRUE,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS daily_prompt_answers(
                id BIGSERIAL PRIMARY KEY,prompt_id BIGINT NOT NULL REFERENCES daily_prompts(id) ON DELETE CASCADE,
                guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,answer VARCHAR(700) NOT NULL,
                answer_day DATE NOT NULL DEFAULT CURRENT_DATE,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(prompt_id,user_id,answer_day)
            );
            CREATE INDEX IF NOT EXISTS daily_prompt_feed ON daily_prompts(guild_id,active,created_at DESC);
        """)
    group=app_commands.Group(name="gunluk_soru",description="Topluluk için günlük sohbet soruları")
    @group.command(name="ekle",description="Yeni bir günlük sohbet sorusu öner (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def prompt_add(interaction:discord.Interaction,soru:str):
        question=soru.strip()
        if not question or len(question)>300: return await interaction.response.send_message("Soru 1-300 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE daily_prompts SET active=FALSE WHERE guild_id=%s",(interaction.guild_id,))
            cur.execute("INSERT INTO daily_prompts(guild_id,question) VALUES(%s,%s) RETURNING id",(interaction.guild_id,question))
            pid=cur.fetchone()[0]
        await interaction.response.send_message(f"Günlük soru ayarlandı. No: {pid}")
    @group.command(name="goster",description="Sunucunun aktif günlük sorusunu göster.")
    async def prompt_show(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,question,created_at FROM daily_prompts WHERE guild_id=%s AND active=TRUE ORDER BY created_at DESC LIMIT 1",(interaction.guild_id,))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Henüz günlük soru belirlenmemiş.",ephemeral=True)
        embed=discord.Embed(title="Günün sorusu",description=row[1],color=discord.Color.blurple())
        embed.set_footer(text=f"Soru no: {row[0]} · {row[2]:%d.%m.%Y}")
        await interaction.response.send_message(embed=embed)
    @group.command(name="yanitla",description="Günün sorusuna kendi yanıtını kaydet.")
    async def prompt_answer(interaction:discord.Interaction,yanit:str):
        answer=yanit.strip()
        if not answer or len(answer)>700: return await interaction.response.send_message("Yanıt 1-700 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id FROM daily_prompts WHERE guild_id=%s AND active=TRUE ORDER BY created_at DESC LIMIT 1",(interaction.guild_id,))
            prompt=cur.fetchone()
            if not prompt: return await interaction.response.send_message("Aktif günlük soru yok.",ephemeral=True)
            cur.execute("INSERT INTO daily_prompt_answers(prompt_id,guild_id,user_id,answer) VALUES(%s,%s,%s,%s) ON CONFLICT(prompt_id,user_id,answer_day) DO UPDATE SET answer=EXCLUDED.answer,created_at=NOW()",(prompt[0],interaction.guild_id,interaction.user.id,answer))
        await interaction.response.send_message("Yanıtın kaydedildi.",ephemeral=True)
    @group.command(name="yanitim",description="Günün sorusuna verdiğin yanıtı özel olarak gör.")
    async def prompt_my_answer(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT p.question,a.answer,a.created_at FROM daily_prompt_answers a JOIN daily_prompts p ON p.id=a.prompt_id WHERE a.guild_id=%s AND a.user_id=%s AND a.answer_day=CURRENT_DATE ORDER BY a.created_at DESC LIMIT 1",(interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Bugün henüz yanıt vermedin.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1],color=discord.Color.blurple())
        embed.set_footer(text=row[2].strftime("%d.%m.%Y %H:%M"))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="katilim",description="Günün sorusuna kaç kişinin yanıt verdiğini göster.")
    async def prompt_participation(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT p.id,p.question,COUNT(a.id) FROM daily_prompts p LEFT JOIN daily_prompt_answers a ON a.prompt_id=p.id AND a.answer_day=CURRENT_DATE WHERE p.guild_id=%s AND p.active=TRUE GROUP BY p.id LIMIT 1",(interaction.guild_id,))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Aktif günlük soru yok.",ephemeral=True)
        await interaction.response.send_message(f"**{row[1]}**\nBugünkü yanıt sayısı: {row[2]}")
    tree.add_command(group)
    return True


register_appreciation_wall(tree,db_cursor)
register_feedback_inbox(tree,db_cursor)
register_daily_prompt(tree,db_cursor)



# ===== INLINE: checklist_manager.py =====
"""Kişisel kontrol listeleri ve madde takibi."""
def register_checklist_manager(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_checklists(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS personal_checklist_items(
                id BIGSERIAL PRIMARY KEY,checklist_id BIGINT NOT NULL REFERENCES personal_checklists(id) ON DELETE CASCADE,
                body VARCHAR(300) NOT NULL,done BOOLEAN NOT NULL DEFAULT FALSE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),done_at TIMESTAMPTZ
            );
            CREATE INDEX IF NOT EXISTS personal_checklists_owner ON personal_checklists(guild_id,user_id,created_at DESC);
        """)
    group=app_commands.Group(name="listelerim",description="Kendi kontrol listelerini oluştur ve maddeleri işaretle")
    @group.command(name="olustur",description="Yeni bir kontrol listesi oluştur.")
    async def checklist_create(interaction:discord.Interaction,baslik:str):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120: return await interaction.response.send_message("Başlık 1-120 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_checklists WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=40: return await interaction.response.send_message("En fazla 40 liste oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_checklists(guild_id,user_id,title) VALUES(%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title))
            lid=cur.fetchone()[0]
        await interaction.response.send_message(f"Kontrol listesi oluşturuldu. No: {lid}",ephemeral=True)
    @group.command(name="liste",description="Kontrol listelerini göster.")
    async def checklist_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT l.id,l.title,COUNT(i.id),COUNT(i.id) FILTER(WHERE i.done) FROM personal_checklists l LEFT JOIN personal_checklist_items i ON i.checklist_id=l.id WHERE l.guild_id=%s AND l.user_id=%s GROUP BY l.id ORDER BY l.created_at DESC LIMIT 30",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz kontrol listen yok.",ephemeral=True)
        await interaction.response.send_message("Kontrol listelerin\n"+"\n".join(f"#{i} **{t}** · {done}/{total} tamamlandı" for i,t,total,done in rows),ephemeral=True)
    @group.command(name="madde_ekle",description="Bir kontrol listesine madde ekle.")
    async def checklist_item_add(interaction:discord.Interaction, liste_id:int, madde:str):
        body=madde.strip()
        if not body or len(body)>300: return await interaction.response.send_message("Madde 1-300 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id FROM personal_checklists WHERE id=%s AND guild_id=%s AND user_id=%s",(liste_id,interaction.guild_id,interaction.user.id))
            if not cur.fetchone(): return await interaction.response.send_message("Liste bulunamadı.",ephemeral=True)
            cur.execute("SELECT COUNT(*) FROM personal_checklist_items WHERE checklist_id=%s",(liste_id,))
            if cur.fetchone()[0]>=100: return await interaction.response.send_message("Bir listede en fazla 100 madde olabilir.",ephemeral=True)
            cur.execute("INSERT INTO personal_checklist_items(checklist_id,body) VALUES(%s,%s) RETURNING id",(liste_id,body))
            item=cur.fetchone()[0]
        await interaction.response.send_message(f"Madde eklendi. No: {item}",ephemeral=True)
    @group.command(name="goster",description="Bir kontrol listesinin maddelerini göster.")
    async def checklist_show(interaction:discord.Interaction,liste_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title FROM personal_checklists WHERE id=%s AND guild_id=%s AND user_id=%s",(liste_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
            if not row: return await interaction.response.send_message("Liste bulunamadı.",ephemeral=True)
            cur.execute("SELECT id,body,done FROM personal_checklist_items WHERE checklist_id=%s ORDER BY id LIMIT 40",(liste_id,))
            items=cur.fetchall()
        await interaction.response.send_message(f"**{row[0]}**\n"+"\n".join(f"{'☑' if done else '☐'} #{i} {body}" for i,body,done in items) if items else f"**{row[0]}**\nHenüz madde yok.",ephemeral=True)
    @group.command(name="isaretle",description="Bir maddeyi tamamlandı veya bekliyor olarak değiştir.")
    async def checklist_toggle(interaction:discord.Interaction,madde_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_checklist_items i SET done=NOT done,done_at=CASE WHEN NOT done THEN NOW() ELSE NULL END FROM personal_checklists l WHERE i.id=%s AND l.id=i.checklist_id AND l.guild_id=%s AND l.user_id=%s RETURNING i.done",(madde_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message(("Madde tamamlandı." if row[0] else "Madde yeniden bekliyor.") if row else "Madde bulunamadı.",ephemeral=True)
    @group.command(name="madde_sil",description="Bir kontrol listesi maddesini sil.")
    async def checklist_item_delete(interaction:discord.Interaction,madde_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_checklist_items i USING personal_checklists l WHERE i.id=%s AND l.id=i.checklist_id AND l.guild_id=%s AND l.user_id=%s",(madde_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Madde silindi." if changed else "Madde bulunamadı.",ephemeral=True)
    @group.command(name="sil",description="Kontrol listesini ve maddelerini sil.")
    async def checklist_delete(interaction:discord.Interaction,liste_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_checklists WHERE id=%s AND guild_id=%s AND user_id=%s",(liste_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Liste silindi." if changed else "Liste bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: phrasebook.py =====
"""Dil öğrenenler için kişisel ifade ve cümle defteri."""
def register_phrasebook(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_phrases(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                phrase VARCHAR(300) NOT NULL,translation VARCHAR(500) NOT NULL,
                language VARCHAR(40) NOT NULL DEFAULT '',example VARCHAR(500) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS personal_phrases_owner ON personal_phrases(guild_id,user_id,language);
        """)
    group=app_commands.Group(name="ifadelerim",description="Yabancı dil ifadelerini ve çevirilerini sakla")
    @group.command(name="ekle",description="Yeni bir ifade ve çevirisini kaydet.")
    async def phrase_add(interaction:discord.Interaction,ifade:str,ceviri:str,dil:str="",ornek:str=""):
        phrase=ifade.strip(); translation=ceviri.strip()
        if not phrase or len(phrase)>300 or not translation or len(translation)>500 or len(ornek)>500: return await interaction.response.send_message("İfade, çeviri veya örnek uzunluğu geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_phrases WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=300: return await interaction.response.send_message("En fazla 300 ifade saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_phrases(guild_id,user_id,phrase,translation,language,example) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,phrase,translation,(dil or "")[:40],(ornek or "")[:500]))
            pid=cur.fetchone()[0]
        await interaction.response.send_message(f"İfade kaydedildi. No: {pid}",ephemeral=True)
    @group.command(name="liste",description="İfadelerini dile göre listele.")
    async def phrase_list(interaction:discord.Interaction,dil:str=""):
        with db_cursor() as (_,cur):
            if dil.strip(): cur.execute("SELECT id,phrase,translation,language FROM personal_phrases WHERE guild_id=%s AND user_id=%s AND LOWER(language)=LOWER(%s) ORDER BY id DESC LIMIT 25",(interaction.guild_id,interaction.user.id,dil.strip()[:40]))
            else: cur.execute("SELECT id,phrase,translation,language FROM personal_phrases WHERE guild_id=%s AND user_id=%s ORDER BY id DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("İfade bulunamadı.",ephemeral=True)
        await interaction.response.send_message("İfade defterin\n"+"\n".join(f"#{i} **{p}** → {t} · {l or 'Dil yok'}" for i,p,t,l in rows),ephemeral=True)
    @group.command(name="kart",description="Bir ifade kartının örnek cümlesini göster.")
    async def phrase_card(interaction:discord.Interaction,ifade_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT phrase,translation,language,example FROM personal_phrases WHERE id=%s AND guild_id=%s AND user_id=%s",(ifade_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("İfade bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1],color=discord.Color.teal())
        embed.add_field(name="Dil",value=row[2] or "Belirtilmedi"); embed.add_field(name="Örnek",value=row[3] or "Yok",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ara",description="İfade veya çeviride arama yap.")
    async def phrase_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,phrase,translation FROM personal_phrases WHERE guild_id=%s AND user_id=%s AND (phrase ILIKE %s OR translation ILIKE %s) ORDER BY id DESC LIMIT 15",(interaction.guild_id,interaction.user.id,f"%{term}%",f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen ifade yok.",ephemeral=True)
        await interaction.response.send_message("İfade araması\n"+"\n".join(f"#{i} {p} → {t[:180]}" for i,p,t in rows),ephemeral=True)
    @group.command(name="rastgele",description="İfade defterinden rastgele bir kart seç.")
    async def phrase_random(interaction:discord.Interaction,dil:str=""):
        with db_cursor() as (_,cur):
            if dil.strip(): cur.execute("SELECT phrase,translation,language FROM personal_phrases WHERE guild_id=%s AND user_id=%s AND LOWER(language)=LOWER(%s) ORDER BY RANDOM() LIMIT 1",(interaction.guild_id,interaction.user.id,dil.strip()[:40]))
            else: cur.execute("SELECT phrase,translation,language FROM personal_phrases WHERE guild_id=%s AND user_id=%s ORDER BY RANDOM() LIMIT 1",(interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Rastgele seçilecek ifade yok.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1],color=discord.Color.teal())
        embed.set_footer(text=row[2] or "Dil belirtilmedi")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="sil",description="İfade kartını sil.")
    async def phrase_delete(interaction:discord.Interaction,ifade_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_phrases WHERE id=%s AND guild_id=%s AND user_id=%s",(ifade_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("İfade silindi." if changed else "İfade bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: channel_bookmarks.py =====
"""Kullanıcıların kanal ve mesaj bağlantılarını özel yer imlerine kaydetmesi."""
def register_channel_bookmarks(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_bookmarks(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,url VARCHAR(1000) NOT NULL,note VARCHAR(300) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS personal_bookmarks_owner ON personal_bookmarks(guild_id,user_id,created_at DESC);
        """)
    group=app_commands.Group(name="yerimlerim",description="Discord kanal ve mesaj bağlantılarını kaydet")
    @group.command(name="ekle",description="Bir Discord bağlantısını yer imlerine ekle.")
    async def bookmark_add(interaction:discord.Interaction,baslik:str,url:str,not_:str=""):
        import re
        title=" ".join(baslik.split()).strip(); target=url.strip()
        if not title or len(title)>120 or len(target)>1000 or not re.match(r"^https://(discord\.com|discordapp\.com)/",target,re.I): return await interaction.response.send_message("Başlık ve geçerli Discord bağlantısı gerekli.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_bookmarks WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=150: return await interaction.response.send_message("En fazla 150 yer imi saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_bookmarks(guild_id,user_id,title,url,note) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,target,(not_ or "")[:300]))
            bid=cur.fetchone()[0]
        await interaction.response.send_message(f"Yer imi kaydedildi. No: {bid}",ephemeral=True)
    @group.command(name="liste",description="Kaydettiğin yer imlerini listele.")
    async def bookmark_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,url,note,created_at FROM personal_bookmarks WHERE guild_id=%s AND user_id=%s ORDER BY created_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Yer imi bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Yer imlerin\n"+"\n".join(f"#{i} **{t}** · <{u}>"+(f" · {n}" if n else "") for i,t,u,n,d in rows),ephemeral=True)
    @group.command(name="detay",description="Bir yer iminin notunu ve tarihini görüntüle.")
    async def bookmark_detail(interaction:discord.Interaction,yer_imi_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,url,note,created_at FROM personal_bookmarks WHERE id=%s AND guild_id=%s AND user_id=%s",(yer_imi_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Yer imi bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],url=row[1],description=row[2] or "Not yok.",color=discord.Color.blue())
        embed.set_footer(text=row[3].strftime("%d.%m.%Y %H:%M"))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ara",description="Yer imlerinde başlığa veya notlara göre ara.")
    async def bookmark_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,url FROM personal_bookmarks WHERE guild_id=%s AND user_id=%s AND (title ILIKE %s OR note ILIKE %s) ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,interaction.user.id,f"%{term}%",f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen yer imi yok.",ephemeral=True)
        await interaction.response.send_message("Yer imi araması\n"+"\n".join(f"#{i} {t} · <{u}>" for i,t,u in rows),ephemeral=True)
    @group.command(name="sil",description="Yer imini sil.")
    async def bookmark_delete(interaction:discord.Interaction,yer_imi_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_bookmarks WHERE id=%s AND guild_id=%s AND user_id=%s",(yer_imi_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Yer imi silindi." if changed else "Yer imi bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_checklist_manager(tree,db_cursor)
register_phrasebook(tree,db_cursor)
register_channel_bookmarks(tree,db_cursor)



# ===== INLINE: countdown_manager.py =====
"""Kişisel etkinlik ve hedef geri sayımları."""
def register_countdown_manager(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_countdowns(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,target_at TIMESTAMPTZ NOT NULL,
                note VARCHAR(300) NOT NULL DEFAULT '',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS personal_countdowns_owner ON personal_countdowns(guild_id,user_id,target_at);
        """)
    group=app_commands.Group(name="sayaclarim",description="Önemli tarihler için geri sayım oluştur")
    @group.command(name="ekle",description="Bir tarih için geri sayım oluştur.")
    async def countdown_add(interaction:discord.Interaction,baslik:str,tarih_saat:str,not_:str=""):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120 or len(not_)>300: return await interaction.response.send_message("Başlık 1-120, not en fazla 300 karakter olmalı.",ephemeral=True)
        try:
            from datetime import datetime,timezone
            target=datetime.fromisoformat(tarih_saat.replace("Z","+00:00"))
            if target.tzinfo is None: target=target.replace(tzinfo=timezone.utc)
            target=target.astimezone(timezone.utc)
        except ValueError: return await interaction.response.send_message("Tarih ISO biçiminde olmalı.",ephemeral=True)
        from datetime import datetime,timezone
        if target<=datetime.now(timezone.utc): return await interaction.response.send_message("Gelecekte bir tarih seç.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_countdowns WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=50: return await interaction.response.send_message("En fazla 50 geri sayım tutabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_countdowns(guild_id,user_id,title,target_at,note) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,target,(not_ or "")[:300]))
            cid=cur.fetchone()[0]
        await interaction.response.send_message(f"Geri sayım oluşturuldu. No: {cid}",ephemeral=True)
    @group.command(name="liste",description="Geri sayımlarını sırayla göster.")
    async def countdown_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,target_at,note FROM personal_countdowns WHERE guild_id=%s AND user_id=%s ORDER BY target_at LIMIT 25",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Geri sayımın yok.",ephemeral=True)
        await interaction.response.send_message("Geri sayımların (UTC)\n"+"\n".join(f"#{i} **{t}** · {d:%d.%m.%Y %H:%M}"+(f" · {n}" if n else "") for i,t,d,n in rows),ephemeral=True)
    @group.command(name="durum",description="Bir geri sayımın kalan süresini göster.")
    async def countdown_status(interaction:discord.Interaction,sayac_id:int):
        from datetime import datetime,timezone
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,target_at,note FROM personal_countdowns WHERE id=%s AND guild_id=%s AND user_id=%s",(sayac_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Geri sayım bulunamadı.",ephemeral=True)
        seconds=int((row[1]-datetime.now(timezone.utc)).total_seconds())
        if seconds<=0: text_value="Tarih geldi."
        else:
            days,rem=divmod(seconds,86400); hours,rem=divmod(rem,3600); minutes=rem//60
            text_value=f"{days} gün, {hours} saat, {minutes} dakika kaldı."
        embed=discord.Embed(title=row[0],description=text_value,color=discord.Color.blurple())
        if row[2]: embed.add_field(name="Not",value=row[2])
        embed.set_footer(text=f"Hedef zaman (UTC): {row[1]:%d.%m.%Y %H:%M}")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="sil",description="Bir geri sayımı sil.")
    async def countdown_delete(interaction:discord.Interaction,sayac_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_countdowns WHERE id=%s AND guild_id=%s AND user_id=%s",(sayac_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Geri sayım silindi." if changed else "Geri sayım bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: creative_challenges.py =====
"""Sunucuda gönüllü yaratıcı ve öğrenme meydan okumaları."""
def register_creative_challenges(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS creative_challenges(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,creator_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,description VARCHAR(800) NOT NULL,
                active BOOLEAN NOT NULL DEFAULT TRUE,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS creative_challenge_entries(
                id BIGSERIAL PRIMARY KEY,challenge_id BIGINT NOT NULL REFERENCES creative_challenges(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,entry VARCHAR(1200) NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(challenge_id,user_id)
            );
            CREATE INDEX IF NOT EXISTS creative_challenges_feed ON creative_challenges(guild_id,active,created_at DESC);
        """)
    group=app_commands.Group(name="meydan_okuma",description="Yaratıcı ve öğrenme odaklı topluluk etkinlikleri")
    @group.command(name="olustur",description="Yeni bir yaratıcı meydan okuma başlat.")
    async def challenge_create(interaction:discord.Interaction,baslik:str,aciklama:str):
        title=" ".join(baslik.split()).strip(); body=aciklama.strip()
        if not title or len(title)>120 or not body or len(body)>800: return await interaction.response.send_message("Başlık 1-120, açıklama 1-800 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM creative_challenges WHERE guild_id=%s AND creator_id=%s AND active=TRUE",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=3: return await interaction.response.send_message("En fazla 3 aktif meydan okuma oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO creative_challenges(guild_id,creator_id,title,description) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,body))
            cid=cur.fetchone()[0]
        await interaction.response.send_message(f"Meydan okuma oluşturuldu. No: {cid}")
    @group.command(name="liste",description="Aktif meydan okumaları listele.")
    async def challenge_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT c.id,c.title,c.creator_id,COUNT(e.id) FROM creative_challenges c LEFT JOIN creative_challenge_entries e ON e.challenge_id=c.id WHERE c.guild_id=%s AND c.active=TRUE GROUP BY c.id ORDER BY c.created_at DESC LIMIT 15",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Aktif meydan okuma yok.",ephemeral=True)
        await interaction.response.send_message("Aktif meydan okumalar\n"+"\n".join(f"#{i} **{t}** · {n} katılım · <@{u}>" for i,t,u,n in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="detay",description="Meydan okuma açıklamasını ve katılım sayısını göster.")
    async def challenge_detail(interaction:discord.Interaction,meydan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,description,creator_id,active FROM creative_challenges WHERE id=%s AND guild_id=%s",(meydan_id,interaction.guild_id))
            row=cur.fetchone()
            if not row: return await interaction.response.send_message("Meydan okuma bulunamadı.",ephemeral=True)
            cur.execute("SELECT COUNT(*) FROM creative_challenge_entries WHERE challenge_id=%s",(meydan_id,))
            count=cur.fetchone()[0]
        embed=discord.Embed(title=row[0],description=row[1],color=discord.Color.purple())
        embed.add_field(name="Oluşturan",value=f"<@{row[2]}>"); embed.add_field(name="Durum",value="Aktif" if row[3] else "Kapalı"); embed.add_field(name="Katılım",value=str(count))
        await interaction.response.send_message(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="katil",description="Meydan okumaya kendi yanıtınla katıl.")
    async def challenge_join(interaction:discord.Interaction,meydan_id:int,yanit:str):
        body=yanit.strip()
        if not body or len(body)>1200: return await interaction.response.send_message("Yanıt 1-1200 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT active FROM creative_challenges WHERE id=%s AND guild_id=%s",(meydan_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or not row[0]: return await interaction.response.send_message("Aktif meydan okuma bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO creative_challenge_entries(challenge_id,user_id,entry) VALUES(%s,%s,%s) ON CONFLICT(challenge_id,user_id) DO UPDATE SET entry=EXCLUDED.entry,created_at=NOW()",(meydan_id,interaction.user.id,body))
        await interaction.response.send_message("Katılımın kaydedildi.",ephemeral=True)
    @group.command(name="katilimlar",description="Meydan okumaya verilen yanıtları listele.")
    async def challenge_entries(interaction:discord.Interaction,meydan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM creative_challenges WHERE id=%s AND guild_id=%s",(meydan_id,interaction.guild_id))
            if not cur.fetchone(): return await interaction.response.send_message("Meydan okuma bulunamadı.",ephemeral=True)
            cur.execute("SELECT user_id,entry,created_at FROM creative_challenge_entries WHERE challenge_id=%s ORDER BY created_at DESC LIMIT 15",(meydan_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz katılım yok.",ephemeral=True)
        await interaction.response.send_message("Katılımlar\n"+"\n\n".join(f"<@{u}> · {d:%d.%m.%Y}\n{e[:500]}" for u,e,d in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="kapat",description="Kendi meydan okumanı kapat.")
    async def challenge_close(interaction:discord.Interaction,meydan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE creative_challenges SET active=FALSE WHERE id=%s AND guild_id=%s AND creator_id=%s AND active=TRUE",(meydan_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Meydan okuma kapatıldı." if changed else "Aktif meydan okuman bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: server_milestones.py =====
"""Sunucunun üye ve etkinlik kilometre taşlarını elle kaydetme."""
def register_server_milestones(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS server_milestones(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,creator_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,description VARCHAR(600) NOT NULL DEFAULT '',
                milestone_day DATE NOT NULL DEFAULT CURRENT_DATE,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS server_milestones_guild ON server_milestones(guild_id,milestone_day DESC);
        """)
    group=app_commands.Group(name="kilometre_taslari",description="Sunucunun önemli anlarını topluluk arşivine ekle")
    @group.command(name="ekle",description="Bir topluluk kilometre taşını kaydet (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def milestone_add(interaction:discord.Interaction,baslik:str,tarih:str,aciklama:str=""):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120 or len(aciklama)>600: return await interaction.response.send_message("Başlık 1-120, açıklama en fazla 600 karakter olmalı.",ephemeral=True)
        try: day=date.fromisoformat(tarih)
        except ValueError: return await interaction.response.send_message("Tarih YYYY-AA-GG biçiminde olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO server_milestones(guild_id,creator_id,title,description,milestone_day) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,(aciklama or "")[:600],day))
            mid=cur.fetchone()[0]
        await interaction.response.send_message(f"Kilometre taşı kaydedildi. No: {mid}")
    @group.command(name="liste",description="Sunucunun geçmiş kilometre taşlarını göster.")
    async def milestone_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,description,milestone_day FROM server_milestones WHERE guild_id=%s ORDER BY milestone_day DESC LIMIT 25",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz kilometre taşı kaydedilmemiş.",ephemeral=True)
        await interaction.response.send_message("Sunucu kilometre taşları\n"+"\n".join(f"#{i} **{t}** · {d:%d.%m.%Y}"+(f" · {desc[:120]}" if desc else "") for i,t,desc,d in rows))
    @group.command(name="detay",description="Bir kilometre taşının ayrıntılarını görüntüle.")
    async def milestone_detail(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,description,milestone_day,creator_id FROM server_milestones WHERE id=%s AND guild_id=%s",(kayit_id,interaction.guild_id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Kayıt bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1] or "Açıklama yok.",color=discord.Color.gold())
        embed.add_field(name="Tarih",value=row[2].strftime("%d.%m.%Y")); embed.add_field(name="Ekleyen",value=f"<@{row[3]}>")
        await interaction.response.send_message(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="sil",description="Bir kilometre taşını sil (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def milestone_delete(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM server_milestones WHERE id=%s AND guild_id=%s",(kayit_id,interaction.guild_id))
            changed=cur.rowcount
        await interaction.response.send_message("Kayıt silindi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_countdown_manager(tree,db_cursor)
register_creative_challenges(tree,db_cursor)
register_server_milestones(tree,db_cursor)



# ===== INLINE: weekly_schedule.py =====
"""Kişisel haftalık program ve ders/etkinlik planı."""
def register_weekly_schedule(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_schedule(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                weekday SMALLINT NOT NULL,title VARCHAR(100) NOT NULL,start_time TIME NOT NULL,
                end_time TIME NOT NULL,location VARCHAR(100) NOT NULL DEFAULT '',
                note VARCHAR(250) NOT NULL DEFAULT '',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(weekday BETWEEN 0 AND 6),CHECK(end_time>start_time)
            );
            CREATE INDEX IF NOT EXISTS personal_schedule_owner ON personal_schedule(guild_id,user_id,weekday,start_time);
        """)
    group=app_commands.Group(name="programim",description="Kişisel haftalık programını düzenle")
    @group.command(name="ekle",description="Haftalık programına yeni bir zaman aralığı ekle.")
    async def schedule_add(interaction:discord.Interaction,gun:app_commands.Range[int,0,6],baslik:str,baslangic:str,bitis:str,yer:str="",not_:str=""):
        title=" ".join(baslik.split()).strip()
        try:
            start=datetime.strptime(baslangic,"%H:%M").time(); end=datetime.strptime(bitis,"%H:%M").time()
        except ValueError: return await interaction.response.send_message("Saatler SS:DD biçiminde olmalı.",ephemeral=True)
        if not title or len(title)>100 or len(yer)>100 or len(not_)>250 or end<=start: return await interaction.response.send_message("Başlık veya saat bilgileri geçersiz; bitiş başlangıçtan sonra olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_schedule WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=100: return await interaction.response.send_message("En fazla 100 program kaydı tutabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_schedule(guild_id,user_id,weekday,title,start_time,end_time,location,note) VALUES(%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,gun,title,start,end,(yer or "")[:100],(not_ or "")[:250]))
            sid=cur.fetchone()[0]
        await interaction.response.send_message(f"Program kaydı eklendi. No: {sid}",ephemeral=True)
    @group.command(name="hafta",description="Haftalık programını gün gün göster.")
    async def schedule_week(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,weekday,title,start_time,end_time,location FROM personal_schedule WHERE guild_id=%s AND user_id=%s ORDER BY weekday,start_time",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Haftalık programın boş.",ephemeral=True)
        days=["Pazartesi","Salı","Çarşamba","Perşembe","Cuma","Cumartesi","Pazar"]
        lines=[]
        for i,day,title,start,end,location in rows: lines.append(f"**{days[day]}** · {start:%H:%M}-{end:%H:%M} · {title}"+(f" · {location}" if location else "")+f" (#{i})")
        await interaction.response.send_message("Haftalık programın\n"+"\n".join(lines),ephemeral=True)
    @group.command(name="bugun",description="Bugünün program kayıtlarını göster.")
    async def schedule_today(interaction:discord.Interaction):
        weekday=date.today().weekday()
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,start_time,end_time,location FROM personal_schedule WHERE guild_id=%s AND user_id=%s AND weekday=%s ORDER BY start_time",(interaction.guild_id,interaction.user.id,weekday))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bugün için program kaydı yok.",ephemeral=True)
        await interaction.response.send_message("Bugünkü programın\n"+"\n".join(f"{s:%H:%M}-{e:%H:%M} · **{t}**"+(f" · {l}" if l else "") for t,s,e,l in rows),ephemeral=True)
    @group.command(name="duzenle",description="Bir program kaydının başlık ve saatlerini değiştir.")
    async def schedule_edit(interaction:discord.Interaction,kayit_id:int,baslik:str,baslangic:str,bitis:str):
        title=" ".join(baslik.split()).strip()
        try: start=datetime.strptime(baslangic,"%H:%M").time(); end=datetime.strptime(bitis,"%H:%M").time()
        except ValueError: return await interaction.response.send_message("Saatler SS:DD biçiminde olmalı.",ephemeral=True)
        if not title or len(title)>100 or end<=start: return await interaction.response.send_message("Başlık veya saat aralığı geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_schedule SET title=%s,start_time=%s,end_time=%s WHERE id=%s AND guild_id=%s AND user_id=%s",(title,start,end,kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Program güncellendi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    @group.command(name="sil",description="Haftalık programından bir kaydı sil.")
    async def schedule_delete(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_schedule WHERE id=%s AND guild_id=%s AND user_id=%s",(kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Program kaydı silindi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: text_snippets.py =====
"""Sık kullanılan metinleri özel şablon olarak saklama."""
def register_text_snippets(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS personal_snippets(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                name VARCHAR(80) NOT NULL,content VARCHAR(1800) NOT NULL,category VARCHAR(40) NOT NULL DEFAULT 'genel',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(guild_id,user_id,name)
            );
            CREATE INDEX IF NOT EXISTS personal_snippets_owner ON personal_snippets(guild_id,user_id,category);
        """)
    group=app_commands.Group(name="sablonlarim",description="Sık kullandığın metinleri kişisel şablon olarak sakla")
    @group.command(name="ekle",description="Yeni bir metin şablonu oluştur.")
    async def snippet_add(interaction:discord.Interaction,ad:str,icerik:str,kategori:str="genel"):
        name=" ".join(ad.split()).strip(); body=icerik.strip()
        if not name or len(name)>80 or not body or len(body)>1800 or len(kategori)>40: return await interaction.response.send_message("Ad 1-80, içerik 1-1800 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM personal_snippets WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=100: return await interaction.response.send_message("En fazla 100 şablon saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO personal_snippets(guild_id,user_id,name,content,category) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(guild_id,user_id,name) DO UPDATE SET content=EXCLUDED.content,category=EXCLUDED.category,updated_at=NOW() RETURNING id",(interaction.guild_id,interaction.user.id,name,body,(kategori or "genel")[:40]))
            sid=cur.fetchone()[0]
        await interaction.response.send_message(f"Şablon kaydedildi. No: {sid}",ephemeral=True)
    @group.command(name="liste",description="Şablonlarını kategoriye göre listele.")
    async def snippet_list(interaction:discord.Interaction,kategori:str=""):
        with db_cursor() as (_,cur):
            if kategori.strip(): cur.execute("SELECT id,name,category,updated_at FROM personal_snippets WHERE guild_id=%s AND user_id=%s AND LOWER(category)=LOWER(%s) ORDER BY updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id,kategori.strip()[:40]))
            else: cur.execute("SELECT id,name,category,updated_at FROM personal_snippets WHERE guild_id=%s AND user_id=%s ORDER BY updated_at DESC LIMIT 25",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Şablon bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Metin şablonların\n"+"\n".join(f"#{i} **{n}** · {c} · {d:%d.%m.%Y}" for i,n,c,d in rows),ephemeral=True)
    @group.command(name="kullan",description="Bir şablonun metnini özel olarak görüntüle.")
    async def snippet_use(interaction:discord.Interaction,sablon_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT name,content,category FROM personal_snippets WHERE id=%s AND guild_id=%s AND user_id=%s",(sablon_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Şablon bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1],color=discord.Color.blurple())
        embed.set_footer(text=row[2])
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="duzenle",description="Bir şablonun içeriğini güncelle.")
    async def snippet_edit(interaction:discord.Interaction,sablon_id:int,icerik:str):
        body=icerik.strip()
        if not body or len(body)>1800: return await interaction.response.send_message("İçerik 1-1800 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE personal_snippets SET content=%s,updated_at=NOW() WHERE id=%s AND guild_id=%s AND user_id=%s",(body,sablon_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Şablon güncellendi." if changed else "Şablon bulunamadı.",ephemeral=True)
    @group.command(name="ara",description="Şablon adında veya içeriğinde ara.")
    async def snippet_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,name,category FROM personal_snippets WHERE guild_id=%s AND user_id=%s AND (name ILIKE %s OR content ILIKE %s) ORDER BY name LIMIT 15",(interaction.guild_id,interaction.user.id,f"%{term}%",f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen şablon yok.",ephemeral=True)
        await interaction.response.send_message("Şablon araması\n"+"\n".join(f"#{i} {n} · {c}" for i,n,c in rows),ephemeral=True)
    @group.command(name="sil",description="Bir şablonu sil.")
    async def snippet_delete(interaction:discord.Interaction,sablon_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM personal_snippets WHERE id=%s AND guild_id=%s AND user_id=%s",(sablon_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Şablon silindi." if changed else "Şablon bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: skill_directory.py =====
"""Gönüllü üye yetenek ve ilgi alanı rehberi."""
def register_skill_directory(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS member_skills(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                skill VARCHAR(80) NOT NULL,level VARCHAR(20) NOT NULL DEFAULT 'baslangic',
                description VARCHAR(300) NOT NULL DEFAULT '',visible BOOLEAN NOT NULL DEFAULT TRUE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(guild_id,user_id,skill)
            );
            CREATE INDEX IF NOT EXISTS member_skills_lookup ON member_skills(guild_id,visible,skill);
        """)
    group=app_commands.Group(name="yeteneklerim",description="Gönüllü yeteneklerini rehbere ekle")
    @group.command(name="ekle",description="Bir yeteneğini rehbere ekle.")
    async def skill_add(interaction:discord.Interaction,yetenek:str,seviye:str="baslangic",aciklama:str=""):
        skill=" ".join(yetenek.split()).strip()
        if not skill or len(skill)>80 or seviye not in {"baslangic","orta","ileri"} or len(aciklama)>300: return await interaction.response.send_message("Yetenek, seviye veya açıklama bilgisi geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM member_skills WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=20: return await interaction.response.send_message("En fazla 20 yetenek ekleyebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO member_skills(guild_id,user_id,skill,level,description) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(guild_id,user_id,skill) DO UPDATE SET level=EXCLUDED.level,description=EXCLUDED.description,visible=TRUE RETURNING id",(interaction.guild_id,interaction.user.id,skill,seviye,(aciklama or "")[:300]))
            sid=cur.fetchone()[0]
        await interaction.response.send_message(f"Yetenek rehbere eklendi. No: {sid}",ephemeral=True)
    @group.command(name="ara",description="Sunucuda bir yetenek veya ilgi alanı ara.")
    async def skill_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,skill,level,description FROM member_skills WHERE guild_id=%s AND visible=TRUE AND skill ILIKE %s ORDER BY skill LIMIT 25",(interaction.guild_id,f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bu konuda görünür yetenek kaydı yok.",ephemeral=True)
        await interaction.response.send_message("Yetenek rehberi\n"+"\n".join(f"<@{u}> · **{s}** · {l}"+(f" · {d}" if d else "") for u,s,l,d in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="liste",description="Kendi yetenek kayıtlarını göster.")
    async def skill_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,skill,level,visible FROM member_skills WHERE guild_id=%s AND user_id=%s ORDER BY skill",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz yetenek eklemedin.",ephemeral=True)
        await interaction.response.send_message("Yeteneklerin\n"+"\n".join(f"#{i} **{s}** · {l} · {'Görünür' if v else 'Gizli'}" for i,s,l,v in rows),ephemeral=True)
    @group.command(name="gorunurluk",description="Bir yetenek kaydını rehberde göster veya gizle.")
    async def skill_visibility(interaction:discord.Interaction,yetenek_id:int,gorunur:bool):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE member_skills SET visible=%s WHERE id=%s AND guild_id=%s AND user_id=%s",(gorunur,yetenek_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Görünürlük güncellendi." if changed else "Yetenek kaydı bulunamadı.",ephemeral=True)
    @group.command(name="sil",description="Yetenek kaydını kaldır.")
    async def skill_delete(interaction:discord.Interaction,yetenek_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM member_skills WHERE id=%s AND guild_id=%s AND user_id=%s",(yetenek_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Yetenek silindi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_weekly_schedule(tree,db_cursor)
register_text_snippets(tree,db_cursor)
register_skill_directory(tree,db_cursor)



# ===== INLINE: book_club.py =====
"""Topluluk kitap kulübü: kitap seçimi, üyelik ve yorumlar."""
def register_book_club(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_book_clubs(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,
                name VARCHAR(100) NOT NULL,book_title VARCHAR(140) NOT NULL,author VARCHAR(100) NOT NULL DEFAULT '',
                description VARCHAR(500) NOT NULL DEFAULT '',status VARCHAR(16) NOT NULL DEFAULT 'open',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CHECK(status IN ('open','closed'))
            );
            CREATE TABLE IF NOT EXISTS community_book_members(
                club_id BIGINT NOT NULL REFERENCES community_book_clubs(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(club_id,user_id)
            );
            CREATE TABLE IF NOT EXISTS community_book_reviews(
                id BIGSERIAL PRIMARY KEY,club_id BIGINT NOT NULL REFERENCES community_book_clubs(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,review VARCHAR(900) NOT NULL,rating SMALLINT CHECK(rating BETWEEN 1 AND 5),
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),UNIQUE(club_id,user_id)
            );
        """)
    group=app_commands.Group(name="kitap_kulubu",description="Sunucuda kitap kulübü oluştur ve tartışmalara katıl")
    @group.command(name="olustur",description="Bir kitap için okuma kulübü oluştur.")
    async def club_create(interaction:discord.Interaction,ad:str,kitap:str,yazar:str="",aciklama:str=""):
        name=" ".join(ad.split()).strip(); title=" ".join(kitap.split()).strip()
        if not name or len(name)>100 or not title or len(title)>140 or len(yazar)>100 or len(aciklama)>500: return await interaction.response.send_message("Kulüp, kitap veya açıklama bilgileri geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_book_clubs WHERE guild_id=%s AND owner_id=%s AND status='open'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=3: return await interaction.response.send_message("En fazla 3 açık kitap kulübü oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_book_clubs(guild_id,owner_id,name,book_title,author,description) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,name,title,(yazar or "")[:100],(aciklama or "")[:500]))
            cid=cur.fetchone()[0]
            cur.execute("INSERT INTO community_book_members(club_id,user_id) VALUES(%s,%s)",(cid,interaction.user.id))
        await interaction.response.send_message(f"Kitap kulübü oluşturuldu. No: {cid}")
    @group.command(name="liste",description="Açık kitap kulüplerini listele.")
    async def club_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT c.id,c.name,c.book_title,c.author,c.owner_id,COUNT(m.user_id) FROM community_book_clubs c LEFT JOIN community_book_members m ON m.club_id=c.id WHERE c.guild_id=%s AND c.status='open' GROUP BY c.id ORDER BY c.created_at DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Açık kitap kulübü yok.",ephemeral=True)
        await interaction.response.send_message("Kitap kulüpleri\n"+"\n".join(f"#{i} **{n}** · {b}"+(f" — {a}" if a else "")+f" · {count} üye · <@{o}>" for i,n,b,a,o,count in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="katil",description="Açık kitap kulübüne katıl.")
    async def club_join(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT status FROM community_book_clubs WHERE id=%s AND guild_id=%s",(kulup_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[0]!="open": return await interaction.response.send_message("Açık kulüp bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO community_book_members(club_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(kulup_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kitap kulübüne katıldın." if changed else "Zaten kulüp üyesisin.",ephemeral=True)
    @group.command(name="yorum",description="Üyesi olduğun kitap kulübüne yorum ve puan bırak.")
    async def club_review(interaction:discord.Interaction,kulup_id:int,yorum:str,puan:app_commands.Range[int,1,5]=5):
        body=yorum.strip()
        if not body or len(body)>900: return await interaction.response.send_message("Yorum 1-900 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM community_book_members WHERE club_id=%s AND user_id=%s",(kulup_id,interaction.user.id))
            if not cur.fetchone(): return await interaction.response.send_message("Yorum bırakmak için kulüp üyesi olmalısın.",ephemeral=True)
            cur.execute("INSERT INTO community_book_reviews(club_id,user_id,review,rating) VALUES(%s,%s,%s,%s) ON CONFLICT(club_id,user_id) DO UPDATE SET review=EXCLUDED.review,rating=EXCLUDED.rating,created_at=NOW()",(kulup_id,interaction.user.id,body,puan))
        await interaction.response.send_message("Kitap yorumun kaydedildi.",ephemeral=True)
    @group.command(name="yorumlar",description="Kitap kulübü üyelerinin yorumlarını gör.")
    async def club_reviews(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM community_book_clubs WHERE id=%s AND guild_id=%s",(kulup_id,interaction.guild_id))
            if not cur.fetchone(): return await interaction.response.send_message("Kulüp bulunamadı.",ephemeral=True)
            cur.execute("SELECT user_id,review,rating FROM community_book_reviews WHERE club_id=%s ORDER BY created_at DESC LIMIT 12",(kulup_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz yorum yok.",ephemeral=True)
        await interaction.response.send_message("Kitap kulübü yorumları\n"+"\n\n".join(f"<@{u}> · {r}/5\n{v}" for u,v,r in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="kapat",description="Kendi kitap kulübünü kapat.")
    async def club_close(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE community_book_clubs SET status='closed' WHERE id=%s AND guild_id=%s AND owner_id=%s AND status='open'",(kulup_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kitap kulübü kapatıldı." if changed else "Açık kulübün bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: community_showcase.py =====
"""Üyelerin proje, sanat ve üretim bağlantılarını gönüllü paylaşma alanı."""
def register_community_showcase(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_showcase(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,description VARCHAR(700) NOT NULL DEFAULT '',
                url VARCHAR(1000) NOT NULL,category VARCHAR(32) NOT NULL DEFAULT 'diger',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS community_showcase_feed ON community_showcase(guild_id,category,created_at DESC);
        """)
    group=app_commands.Group(name="sergim",description="Projelerini ve çalışmalarını toplulukla paylaş")
    @group.command(name="paylas",description="Bir çalışmanı veya proje bağlantını paylaş.")
    async def showcase_submit(interaction:discord.Interaction,baslik:str,url:str,aciklama:str="",kategori:str="diger"):
        import re
        title=" ".join(baslik.split()).strip(); target=url.strip()
        if not title or len(title)>120 or len(target)>1000 or not re.match(r"^https?://",target,re.I) or len(aciklama)>700: return await interaction.response.send_message("Başlık, bağlantı veya açıklama geçersiz.",ephemeral=True)
        if kategori not in {"tasarim","yazilim","yazi","fotograf","proje","diger"}: return await interaction.response.send_message("Kategori tasarim, yazilim, yazi, fotograf, proje veya diger olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_showcase WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=30: return await interaction.response.send_message("En fazla 30 paylaşım yapabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_showcase(guild_id,user_id,title,description,url,category) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,(aciklama or "")[:700],target,kategori))
            sid=cur.fetchone()[0]
        await interaction.response.send_message(f"Paylaşımın sergiye eklendi. No: {sid}")
    @group.command(name="liste",description="Topluluk paylaşımlarını kategoriye göre göster.")
    async def showcase_list(interaction:discord.Interaction,kategori:str=""):
        with db_cursor() as (_,cur):
            if kategori.strip(): cur.execute("SELECT id,title,user_id,url,category FROM community_showcase WHERE guild_id=%s AND category=%s ORDER BY created_at DESC LIMIT 20",(interaction.guild_id,kategori.strip()[:32]))
            else: cur.execute("SELECT id,title,user_id,url,category FROM community_showcase WHERE guild_id=%s ORDER BY created_at DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Paylaşım bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Topluluk sergisi\n"+"\n".join(f"#{i} **{t}** · {c} · <@{u}> · <{url}>" for i,t,u,url,c in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="detay",description="Bir paylaşımın açıklamasını görüntüle.")
    async def showcase_detail(interaction:discord.Interaction,paylasim_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,description,url,category,user_id,created_at FROM community_showcase WHERE id=%s AND guild_id=%s",(paylasim_id,interaction.guild_id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Paylaşım bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],url=row[2],description=row[1] or "Açıklama yok.",color=discord.Color.purple())
        embed.add_field(name="Kategori",value=row[3]); embed.add_field(name="Paylaşan",value=f"<@{row[4]}>")
        embed.set_footer(text=row[5].strftime("%d.%m.%Y"))
        await interaction.response.send_message(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="sil",description="Kendi paylaşımını sergiden kaldır.")
    async def showcase_delete(interaction:discord.Interaction,paylasim_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM community_showcase WHERE id=%s AND guild_id=%s AND user_id=%s",(paylasim_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Paylaşım kaldırıldı." if changed else "Paylaşım bulunamadı veya sana ait değil.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: club_directory.py =====
"""Ortak ilgi alanlarına göre üye kulüpleri rehberi."""
def register_club_directory(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS interest_clubs(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,
                name VARCHAR(90) NOT NULL,topic VARCHAR(100) NOT NULL,description VARCHAR(400) NOT NULL DEFAULT '',
                status VARCHAR(12) NOT NULL DEFAULT 'open',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(status IN ('open','closed'))
            );
            CREATE TABLE IF NOT EXISTS interest_club_members(
                club_id BIGINT NOT NULL REFERENCES interest_clubs(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(club_id,user_id)
            );
            CREATE INDEX IF NOT EXISTS interest_clubs_feed ON interest_clubs(guild_id,status,topic);
        """)
    group=app_commands.Group(name="kulupler",description="Ortak ilgi alanları için küçük topluluk kulüpleri")
    @group.command(name="olustur",description="Yeni bir ilgi alanı kulübü oluştur.")
    async def interest_create(interaction:discord.Interaction,ad:str,konu:str,aciklama:str=""):
        name=" ".join(ad.split()).strip(); topic=" ".join(konu.split()).strip()
        if not name or len(name)>90 or not topic or len(topic)>100 or len(aciklama)>400: return await interaction.response.send_message("Kulüp adı, konu veya açıklama geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM interest_clubs WHERE guild_id=%s AND owner_id=%s AND status='open'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=3: return await interaction.response.send_message("En fazla 3 açık kulüp oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO interest_clubs(guild_id,owner_id,name,topic,description) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,name,topic,(aciklama or "")[:400]))
            cid=cur.fetchone()[0]
            cur.execute("INSERT INTO interest_club_members(club_id,user_id) VALUES(%s,%s)",(cid,interaction.user.id))
        await interaction.response.send_message(f"Kulüp oluşturuldu. No: {cid}")
    @group.command(name="liste",description="Katılıma açık kulüpleri listele.")
    async def interest_list(interaction:discord.Interaction,konu:str=""):
        with db_cursor() as (_,cur):
            if konu.strip(): cur.execute("SELECT c.id,c.name,c.topic,c.owner_id,COUNT(m.user_id) FROM interest_clubs c LEFT JOIN interest_club_members m ON m.club_id=c.id WHERE c.guild_id=%s AND c.status='open' AND LOWER(c.topic) LIKE LOWER(%s) GROUP BY c.id ORDER BY c.created_at DESC LIMIT 20",(interaction.guild_id,f"%{konu.strip()[:60]}%"))
            else: cur.execute("SELECT c.id,c.name,c.topic,c.owner_id,COUNT(m.user_id) FROM interest_clubs c LEFT JOIN interest_club_members m ON m.club_id=c.id WHERE c.guild_id=%s AND c.status='open' GROUP BY c.id ORDER BY c.created_at DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Açık kulüp bulunamadı.",ephemeral=True)
        await interaction.response.send_message("İlgi alanı kulüpleri\n"+"\n".join(f"#{i} **{n}** · {t} · {count} üye · <@{o}>" for i,n,t,o,count in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="katil",description="Açık bir kulübe katıl.")
    async def interest_join(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT status FROM interest_clubs WHERE id=%s AND guild_id=%s",(kulup_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[0]!="open": return await interaction.response.send_message("Açık kulüp bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO interest_club_members(club_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(kulup_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kulübe katıldın." if changed else "Zaten kulüp üyesisin.",ephemeral=True)
    @group.command(name="uyeler",description="Bir kulübün üyelerini görüntüle.")
    async def interest_members(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT c.name,c.topic,c.description,m.user_id FROM interest_clubs c LEFT JOIN interest_club_members m ON m.club_id=c.id WHERE c.id=%s AND c.guild_id=%s ORDER BY m.joined_at",(kulup_id,interaction.guild_id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Kulüp bulunamadı.",ephemeral=True)
        name,topic,desc,_=rows[0]
        members=[f"<@{r[3]}>" for r in rows if r[3] is not None]
        embed=discord.Embed(title=name,description=desc or "Açıklama yok.",color=discord.Color.blurple())
        embed.add_field(name="Konu",value=topic); embed.add_field(name=f"Üyeler ({len(members)})",value=", ".join(members)[:1024] or "Yok",inline=False)
        await interaction.response.send_message(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="ayril",description="Üyesi olduğun kulüpten ayrıl.")
    async def interest_leave(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT owner_id FROM interest_clubs WHERE id=%s AND guild_id=%s",(kulup_id,interaction.guild_id))
            row=cur.fetchone()
            if not row: return await interaction.response.send_message("Kulüp bulunamadı.",ephemeral=True)
            if row[0]==interaction.user.id: return await interaction.response.send_message("Kulüp sahibi önce kulübü kapatmalı.",ephemeral=True)
            cur.execute("DELETE FROM interest_club_members WHERE club_id=%s AND user_id=%s",(kulup_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kulüpten ayrıldın." if changed else "Bu kulübün üyesi değilsin.",ephemeral=True)
    @group.command(name="kapat",description="Kendi kulübünü kapat.")
    async def interest_close(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE interest_clubs SET status='closed' WHERE id=%s AND guild_id=%s AND owner_id=%s AND status='open'",(kulup_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kulüp kapatıldı." if changed else "Açık kulübün bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_book_club(tree,db_cursor)
register_community_showcase(tree,db_cursor)
register_club_directory(tree,db_cursor)



# ===== INLINE: film_club.py =====
"""Sunucu üyeleri için film ve dizi kulübü."""
def register_film_club(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_screening_clubs(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,
                name VARCHAR(100) NOT NULL,content_title VARCHAR(140) NOT NULL,
                description VARCHAR(500) NOT NULL DEFAULT '',status VARCHAR(12) NOT NULL DEFAULT 'open',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CHECK(status IN ('open','closed'))
            );
            CREATE TABLE IF NOT EXISTS screening_club_members(
                club_id BIGINT NOT NULL REFERENCES community_screening_clubs(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(club_id,user_id)
            );
            CREATE TABLE IF NOT EXISTS screening_club_reviews(
                id BIGSERIAL PRIMARY KEY,club_id BIGINT NOT NULL REFERENCES community_screening_clubs(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,review VARCHAR(900) NOT NULL,rating SMALLINT NOT NULL CHECK(rating BETWEEN 1 AND 5),
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),UNIQUE(club_id,user_id)
            );
        """)
    group=app_commands.Group(name="film_kulubu",description="Film ve dizi üzerine topluluk kulüpleri")
    @group.command(name="olustur",description="Bir film veya dizi için kulüp oluştur.")
    async def film_create(interaction:discord.Interaction,ad:str,icerik:str,aciklama:str=""):
        name=" ".join(ad.split()).strip(); title=" ".join(icerik.split()).strip()
        if not name or len(name)>100 or not title or len(title)>140 or len(aciklama)>500: return await interaction.response.send_message("Kulüp veya içerik bilgisi geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_screening_clubs WHERE guild_id=%s AND owner_id=%s AND status='open'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=3: return await interaction.response.send_message("En fazla 3 açık film kulübü oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_screening_clubs(guild_id,owner_id,name,content_title,description) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,name,title,(aciklama or "")[:500]))
            cid=cur.fetchone()[0]
            cur.execute("INSERT INTO screening_club_members(club_id,user_id) VALUES(%s,%s)",(cid,interaction.user.id))
        await interaction.response.send_message(f"Film kulübü oluşturuldu. No: {cid}")
    @group.command(name="liste",description="Açık film kulüplerini listele.")
    async def film_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT c.id,c.name,c.content_title,c.owner_id,COUNT(m.user_id) FROM community_screening_clubs c LEFT JOIN screening_club_members m ON m.club_id=c.id WHERE c.guild_id=%s AND c.status='open' GROUP BY c.id ORDER BY c.created_at DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Açık film kulübü yok.",ephemeral=True)
        await interaction.response.send_message("Film kulüpleri\n"+"\n".join(f"#{i} **{n}** · {t} · {count} üye · <@{o}>" for i,n,t,o,count in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="katil",description="Açık bir film kulübüne katıl.")
    async def film_join(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT status FROM community_screening_clubs WHERE id=%s AND guild_id=%s",(kulup_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[0]!="open": return await interaction.response.send_message("Açık kulüp bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO screening_club_members(club_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(kulup_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Kulübe katıldın." if changed else "Zaten kulüp üyesisin.",ephemeral=True)
    @group.command(name="yorum",description="Üyesi olduğun kulübe yorum ve puan bırak.")
    async def film_review(interaction:discord.Interaction,kulup_id:int,metin:str,puan:app_commands.Range[int,1,5]=5):
        body=metin.strip()
        if not body or len(body)>900: return await interaction.response.send_message("Yorum 1-900 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM screening_club_members WHERE club_id=%s AND user_id=%s",(kulup_id,interaction.user.id))
            if not cur.fetchone(): return await interaction.response.send_message("Kulüp üyesi olmalısın.",ephemeral=True)
            cur.execute("INSERT INTO screening_club_reviews(club_id,user_id,review,rating) VALUES(%s,%s,%s,%s) ON CONFLICT(club_id,user_id) DO UPDATE SET review=EXCLUDED.review,rating=EXCLUDED.rating,created_at=NOW()",(kulup_id,interaction.user.id,body,puan))
        await interaction.response.send_message("Yorumun kaydedildi.",ephemeral=True)
    @group.command(name="yorumlar",description="Kulüp yorumlarını görüntüle.")
    async def film_reviews(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT 1 FROM community_screening_clubs WHERE id=%s AND guild_id=%s",(kulup_id,interaction.guild_id))
            if not cur.fetchone(): return await interaction.response.send_message("Kulüp bulunamadı.",ephemeral=True)
            cur.execute("SELECT user_id,review,rating FROM screening_club_reviews WHERE club_id=%s ORDER BY created_at DESC LIMIT 12",(kulup_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz yorum yok.",ephemeral=True)
        await interaction.response.send_message("Kulüp yorumları\n"+"\n\n".join(f"<@{u}> · {r}/5\n{v}" for u,v,r in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="kapat",description="Kendi film kulübünü kapat.")
    async def film_close(interaction:discord.Interaction,kulup_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE community_screening_clubs SET status='closed' WHERE id=%s AND guild_id=%s AND owner_id=%s AND status='open'",(kulup_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Film kulübü kapatıldı." if changed else "Açık kulübün bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: volunteer_board.py =====
"""Sunucu içinde gönüllü etkinlik ve yardım çağrıları panosu."""
def register_volunteer_board(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS volunteer_posts(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,details VARCHAR(700) NOT NULL,
                status VARCHAR(16) NOT NULL DEFAULT 'open',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(status IN ('open','closed'))
            );
            CREATE TABLE IF NOT EXISTS volunteer_signups(
                post_id BIGINT NOT NULL REFERENCES volunteer_posts(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,note VARCHAR(200) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(post_id,user_id)
            );
            CREATE INDEX IF NOT EXISTS volunteer_posts_feed ON volunteer_posts(guild_id,status,created_at DESC);
        """)
    group=app_commands.Group(name="gonulluluk",description="Topluluk etkinlikleri için gönüllü çağrıları")
    @group.command(name="olustur",description="Gönüllü katılımcı aradığın bir etkinlik ilanı aç.")
    async def volunteer_create(interaction:discord.Interaction,baslik:str,aciklama:str):
        title=" ".join(baslik.split()).strip(); body=aciklama.strip()
        if not title or len(title)>120 or not body or len(body)>700: return await interaction.response.send_message("Başlık 1-120, açıklama 1-700 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM volunteer_posts WHERE guild_id=%s AND owner_id=%s AND status='open'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=5: return await interaction.response.send_message("En fazla 5 açık çağrı oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO volunteer_posts(guild_id,owner_id,title,details) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,body))
            pid=cur.fetchone()[0]
        await interaction.response.send_message(f"Gönüllü çağrısı oluşturuldu. No: {pid}")
    @group.command(name="liste",description="Açık gönüllü çağrılarını göster.")
    async def volunteer_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT p.id,p.title,p.owner_id,COUNT(s.user_id) FROM volunteer_posts p LEFT JOIN volunteer_signups s ON s.post_id=p.id WHERE p.guild_id=%s AND p.status='open' GROUP BY p.id ORDER BY p.created_at DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Açık gönüllü çağrısı yok.",ephemeral=True)
        await interaction.response.send_message("Gönüllü çağrıları\n"+"\n".join(f"#{i} **{t}** · {n} gönüllü · <@{o}>" for i,t,o,n in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="katil",description="Bir gönüllü çağrısına katıl.")
    async def volunteer_join(interaction:discord.Interaction,ilan_id:int,not_:str=""):
        if len(not_)>200: return await interaction.response.send_message("Not en fazla 200 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT status,owner_id FROM volunteer_posts WHERE id=%s AND guild_id=%s",(ilan_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[0]!="open": return await interaction.response.send_message("Açık ilan bulunamadı.",ephemeral=True)
            if row[1]==interaction.user.id: return await interaction.response.send_message("Kendi ilanına katılamazsın.",ephemeral=True)
            cur.execute("INSERT INTO volunteer_signups(post_id,user_id,note) VALUES(%s,%s,%s) ON CONFLICT DO NOTHING",(ilan_id,interaction.user.id,(not_ or "")[:200]))
            changed=cur.rowcount
        await interaction.response.send_message("Gönüllü kaydın alındı." if changed else "Zaten gönüllü olmuşsun.",ephemeral=True)
    @group.command(name="katilimcilar",description="İlanın gönüllülerini göster.")
    async def volunteer_members(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,owner_id FROM volunteer_posts WHERE id=%s AND guild_id=%s",(ilan_id,interaction.guild_id))
            post=cur.fetchone()
            if not post: return await interaction.response.send_message("İlan bulunamadı.",ephemeral=True)
            cur.execute("SELECT user_id,note FROM volunteer_signups WHERE post_id=%s ORDER BY created_at",(ilan_id,))
            rows=cur.fetchall()
        await interaction.response.send_message(f"**{post[0]}**\n"+"\n".join(f"<@{u}>"+(f" · {n}" if n else "") for u,n in rows) if rows else f"**{post[0]}**\nHenüz gönüllü yok.",allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="kapat",description="Kendi gönüllü çağrını kapat.")
    async def volunteer_close(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE volunteer_posts SET status='closed' WHERE id=%s AND guild_id=%s AND owner_id=%s AND status='open'",(ilan_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("İlan kapatıldı." if changed else "Açık ilan bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_film_club(tree,db_cursor)
register_volunteer_board(tree,db_cursor)



# ===== INLINE: reading_challenge.py =====
"""Topluluk için kitap/okuma hedefi ve ilerleme kayıtları."""
def register_reading_challenge(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS reading_challenges(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,target_pages INTEGER NOT NULL,
                status VARCHAR(12) NOT NULL DEFAULT 'open',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(target_pages BETWEEN 1 AND 100000),CHECK(status IN ('open','closed'))
            );
            CREATE TABLE IF NOT EXISTS reading_challenge_progress(
                challenge_id BIGINT NOT NULL REFERENCES reading_challenges(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,pages INTEGER NOT NULL DEFAULT 0,updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(challenge_id,user_id),CHECK(pages>=0)
            );
            CREATE INDEX IF NOT EXISTS reading_challenge_feed ON reading_challenges(guild_id,status,created_at DESC);
        """)
    group=app_commands.Group(name="okuma_meydan",description="Sunucu üyeleriyle ortak okuma hedefleri")
    @group.command(name="olustur",description="Bir okuma hedefi başlat.")
    async def read_create(interaction:discord.Interaction,baslik:str,hedef_sayfa:app_commands.Range[int,1,100000]):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120: return await interaction.response.send_message("Başlık 1-120 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM reading_challenges WHERE guild_id=%s AND owner_id=%s AND status='open'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=3: return await interaction.response.send_message("En fazla 3 açık okuma hedefi oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO reading_challenges(guild_id,owner_id,title,target_pages) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,hedef_sayfa))
            cid=cur.fetchone()[0]
            cur.execute("INSERT INTO reading_challenge_progress(challenge_id,user_id) VALUES(%s,%s)",(cid,interaction.user.id))
        await interaction.response.send_message(f"Okuma hedefi oluşturuldu. No: {cid}")
    @group.command(name="liste",description="Açık okuma hedeflerini listele.")
    async def read_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT c.id,c.title,c.target_pages,c.owner_id,COUNT(p.user_id) FROM reading_challenges c LEFT JOIN reading_challenge_progress p ON p.challenge_id=c.id WHERE c.guild_id=%s AND c.status='open' GROUP BY c.id ORDER BY c.created_at DESC LIMIT 15",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Açık okuma hedefi yok.",ephemeral=True)
        await interaction.response.send_message("Okuma hedefleri\n"+"\n".join(f"#{i} **{t}** · {pages} sayfa hedefi · {n} katılımcı · <@{o}>" for i,t,pages,o,n in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="katil",description="Açık okuma hedefine katıl.")
    async def read_join(interaction:discord.Interaction,hedef_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT status FROM reading_challenges WHERE id=%s AND guild_id=%s",(hedef_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[0]!="open": return await interaction.response.send_message("Açık hedef bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO reading_challenge_progress(challenge_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(hedef_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Okuma hedefine katıldın." if changed else "Zaten katılımcısın.",ephemeral=True)
    @group.command(name="ilerleme",description="Okuduğun sayfa miktarını kaydet.")
    async def read_progress(interaction:discord.Interaction,hedef_id:int,sayfa:app_commands.Range[int,1,10000]):
        with db_cursor() as (_,cur):
            cur.execute("SELECT c.target_pages,c.status FROM reading_challenges c JOIN reading_challenge_progress p ON p.challenge_id=c.id WHERE c.id=%s AND c.guild_id=%s AND p.user_id=%s",(hedef_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
            if not row or row[1]!="open": return await interaction.response.send_message("Açık hedef üyeliğin bulunamadı.",ephemeral=True)
            cur.execute("UPDATE reading_challenge_progress SET pages=pages+%s,updated_at=NOW() WHERE challenge_id=%s AND user_id=%s RETURNING pages",(sayfa,hedef_id,interaction.user.id))
            total=cur.fetchone()[0]
        await interaction.response.send_message(f"İlerlemen kaydedildi: {total}/{row[0]} sayfa (%{min(100,total/row[0]*100):.0f}).",ephemeral=True)
    @group.command(name="siralama",description="Okuma hedefindeki katılımcı sıralamasını göster.")
    async def read_rank(interaction:discord.Interaction,hedef_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT c.title,c.target_pages FROM reading_challenges c WHERE c.id=%s AND c.guild_id=%s",(hedef_id,interaction.guild_id))
            challenge=cur.fetchone()
            if not challenge: return await interaction.response.send_message("Hedef bulunamadı.",ephemeral=True)
            cur.execute("SELECT user_id,pages FROM reading_challenge_progress WHERE challenge_id=%s ORDER BY pages DESC LIMIT 15",(hedef_id,))
            rows=cur.fetchall()
        await interaction.response.send_message(f"**{challenge[0]}** — okuma sıralaması\n"+"\n".join(f"{i}. <@{u}> · {p}/{challenge[1]} sayfa" for i,(u,p) in enumerate(rows,1)) if rows else "Henüz ilerleme yok.",allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="kapat",description="Kendi okuma hedefini kapat.")
    async def read_close(interaction:discord.Interaction,hedef_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE reading_challenges SET status='closed' WHERE id=%s AND guild_id=%s AND owner_id=%s AND status='open'",(hedef_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Okuma hedefi kapatıldı." if changed else "Açık hedefin bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: recommendation_board.py =====
"""Üyelerin oyun, kitap, film ve kaynak önerileri panosu."""
def register_recommendation_board(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_recommendations(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                category VARCHAR(20) NOT NULL,title VARCHAR(140) NOT NULL,reason VARCHAR(700) NOT NULL DEFAULT '',
                url VARCHAR(1000) NOT NULL DEFAULT '',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(category IN ('kitap','film','dizi','oyun','muzik','kaynak','diger'))
            );
            CREATE TABLE IF NOT EXISTS community_recommendation_votes(
                recommendation_id BIGINT NOT NULL REFERENCES community_recommendations(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(recommendation_id,user_id)
            );
            CREATE INDEX IF NOT EXISTS community_recommendation_feed ON community_recommendations(guild_id,category,created_at DESC);
        """)
    group=app_commands.Group(name="onerilerim",description="Toplulukla kitap, film, oyun ve kaynak önerileri paylaş")
    @group.command(name="ekle",description="Yeni bir öneri paylaş.")
    async def recommendation_add(interaction:discord.Interaction,tur:str,baslik:str,neden:str="",url:str=""):
        title=" ".join(baslik.split()).strip()
        if tur not in {"kitap","film","dizi","oyun","muzik","kaynak","diger"} or not title or len(title)>140 or len(neden)>700 or len(url)>1000:
            return await interaction.response.send_message("Tür veya öneri alanları geçersiz.",ephemeral=True)
        if url and not url.startswith(("https://","http://")): return await interaction.response.send_message("Bağlantı http/https ile başlamalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_recommendations WHERE guild_id=%s AND user_id=%s AND created_at>NOW()-INTERVAL '1 day'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=10: return await interaction.response.send_message("Günde en fazla 10 öneri paylaşabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_recommendations(guild_id,user_id,category,title,reason,url) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,tur,title,(neden or "")[:700],url))
            rid=cur.fetchone()[0]
        await interaction.response.send_message(f"Önerin paylaşıldı. No: {rid}")
    @group.command(name="liste",description="Topluluk önerilerini türe göre listele.")
    async def recommendation_list(interaction:discord.Interaction,tur:str=""):
        with db_cursor() as (_,cur):
            if tur.strip(): cur.execute("SELECT r.id,r.title,r.user_id,r.url,COUNT(v.user_id) FROM community_recommendations r LEFT JOIN community_recommendation_votes v ON v.recommendation_id=r.id WHERE r.guild_id=%s AND r.category=%s GROUP BY r.id ORDER BY COUNT(v.user_id) DESC,r.created_at DESC LIMIT 20",(interaction.guild_id,tur.strip()[:20]))
            else: cur.execute("SELECT r.id,r.title,r.user_id,r.url,COUNT(v.user_id) FROM community_recommendations r LEFT JOIN community_recommendation_votes v ON v.recommendation_id=r.id WHERE r.guild_id=%s GROUP BY r.id ORDER BY COUNT(v.user_id) DESC,r.created_at DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Öneri bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Topluluk önerileri\n"+"\n".join(f"#{i} **{t}** · {v} oy · <@{u}>"+(f" · <{url}>" if url else "") for i,t,u,url,v in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="oy",description="Bir öneriye destek oyu ver.")
    async def recommendation_vote(interaction:discord.Interaction,oneri_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id FROM community_recommendations WHERE id=%s AND guild_id=%s",(oneri_id,interaction.guild_id))
            row=cur.fetchone()
            if not row: return await interaction.response.send_message("Öneri bulunamadı.",ephemeral=True)
            if row[0]==interaction.user.id: return await interaction.response.send_message("Kendi önerine oy veremezsin.",ephemeral=True)
            cur.execute("INSERT INTO community_recommendation_votes(recommendation_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(oneri_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Oyun kaydedildi." if changed else "Bu öneriye zaten oy verdin.",ephemeral=True)
    @group.command(name="detay",description="Önerinin açıklamasını ve oy sayısını göster.")
    async def recommendation_detail(interaction:discord.Interaction,oneri_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT r.category,r.title,r.reason,r.url,r.user_id,COUNT(v.user_id) FROM community_recommendations r LEFT JOIN community_recommendation_votes v ON v.recommendation_id=r.id WHERE r.id=%s AND r.guild_id=%s GROUP BY r.id",(oneri_id,interaction.guild_id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Öneri bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[1],description=row[2] or "Açıklama yok.",url=row[3] or None,color=discord.Color.green())
        embed.add_field(name="Tür",value=row[0]); embed.add_field(name="Paylaşan",value=f"<@{row[4]}>"); embed.add_field(name="Destek oyu",value=str(row[5]))
        await interaction.response.send_message(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="sil",description="Kendi önerini kaldır.")
    async def recommendation_delete(interaction:discord.Interaction,oneri_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM community_recommendations WHERE id=%s AND guild_id=%s AND user_id=%s",(oneri_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Öneri silindi." if changed else "Öneri bulunamadı veya sana ait değil.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: community_gallery.py =====
"""Topluluk görsel ve çalışma bağlantıları galerisi."""
def register_community_gallery(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_gallery_items(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,description VARCHAR(500) NOT NULL DEFAULT '',
                media_url VARCHAR(1000) NOT NULL,kind VARCHAR(16) NOT NULL DEFAULT 'image',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(kind IN ('image','video','project'))
            );
            CREATE INDEX IF NOT EXISTS community_gallery_feed ON community_gallery_items(guild_id,kind,created_at DESC);
        """)
    group=app_commands.Group(name="galeri",description="Toplulukla görsel ve proje bağlantıları paylaş")
    @group.command(name="ekle",description="Galeriye bir görsel veya proje bağlantısı ekle.")
    async def gallery_add(interaction:discord.Interaction,baslik:str,url:str,tur:str="image",aciklama:str=""):
        import re
        title=" ".join(baslik.split()).strip(); target=url.strip()
        if not title or len(title)>120 or len(target)>1000 or not re.match(r"^https?://",target,re.I) or len(aciklama)>500: return await interaction.response.send_message("Başlık, bağlantı veya açıklama geçersiz.",ephemeral=True)
        if tur not in {"image","video","project"}: return await interaction.response.send_message("Tür image, video veya project olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_gallery_items WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=40: return await interaction.response.send_message("En fazla 40 galeri öğesi ekleyebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_gallery_items(guild_id,user_id,title,description,media_url,kind) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,(aciklama or "")[:500],target,tur))
            gid=cur.fetchone()[0]
        await interaction.response.send_message(f"Galeri öğesi eklendi. No: {gid}")
    @group.command(name="liste",description="Sunucu galerisini türüne göre göster.")
    async def gallery_list(interaction:discord.Interaction,tur:str=""):
        with db_cursor() as (_,cur):
            if tur.strip(): cur.execute("SELECT id,title,user_id,media_url,kind FROM community_gallery_items WHERE guild_id=%s AND kind=%s ORDER BY created_at DESC LIMIT 20",(interaction.guild_id,tur.strip()[:16]))
            else: cur.execute("SELECT id,title,user_id,media_url,kind FROM community_gallery_items WHERE guild_id=%s ORDER BY created_at DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Galeride öğe yok.",ephemeral=True)
        await interaction.response.send_message("Topluluk galerisi\n"+"\n".join(f"#{i} **{t}** · {k} · <@{u}> · <{url}>" for i,t,u,url,k in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="detay",description="Galeri öğesinin açıklamasını görüntüle.")
    async def gallery_detail(interaction:discord.Interaction,oge_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,description,media_url,kind,user_id FROM community_gallery_items WHERE id=%s AND guild_id=%s",(oge_id,interaction.guild_id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Galeri öğesi bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1] or "Açıklama yok.",url=row[2],color=discord.Color.purple())
        embed.add_field(name="Tür",value=row[3]); embed.add_field(name="Paylaşan",value=f"<@{row[4]}>")
        await interaction.response.send_message(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="sil",description="Kendi galeri öğeni kaldır.")
    async def gallery_delete(interaction:discord.Interaction,oge_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM community_gallery_items WHERE id=%s AND guild_id=%s AND user_id=%s",(oge_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Galeri öğesi kaldırıldı." if changed else "Öğe bulunamadı veya sana ait değil.",ephemeral=True)
    tree.add_command(group)
    return True


register_reading_challenge(tree,db_cursor)
register_recommendation_board(tree,db_cursor)
register_community_gallery(tree,db_cursor)



# ===== INLINE: language_exchange.py =====
"""Gönüllü dil pratiği eşleşme rehberi."""
def register_language_exchange(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS language_exchange_profiles(
                guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                learning VARCHAR(60) NOT NULL,offering VARCHAR(60) NOT NULL,
                availability VARCHAR(120) NOT NULL DEFAULT '',description VARCHAR(300) NOT NULL DEFAULT '',
                visible BOOLEAN NOT NULL DEFAULT TRUE,updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(guild_id,user_id)
            );
            CREATE INDEX IF NOT EXISTS language_exchange_lookup ON language_exchange_profiles(guild_id,visible,learning,offering);
        """)
    group=app_commands.Group(name="dil_eslesme",description="Öğrenmek istediğin ve pratik sunabildiğin dilleri paylaş")
    @group.command(name="profil",description="Dil pratiği profilini oluştur veya güncelle.")
    async def exchange_profile(interaction:discord.Interaction,ogrenmek:str,sunmak:str,uygunluk:str="",aciklama:str=""):
        learn=" ".join(ogrenmek.split()).strip(); offer=" ".join(sunmak.split()).strip()
        if not learn or len(learn)>60 or not offer or len(offer)>60 or len(uygunluk)>120 or len(aciklama)>300: return await interaction.response.send_message("Dil ve açıklama alanları geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO language_exchange_profiles(guild_id,user_id,learning,offering,availability,description) VALUES(%s,%s,%s,%s,%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET learning=EXCLUDED.learning,offering=EXCLUDED.offering,availability=EXCLUDED.availability,description=EXCLUDED.description,visible=TRUE,updated_at=NOW()",(interaction.guild_id,interaction.user.id,learn,offer,(uygunluk or "")[:120],(aciklama or "")[:300]))
        await interaction.response.send_message("Dil pratiği profilin kaydedildi ve rehberde görünür.",ephemeral=True)
    @group.command(name="ara",description="Belirli bir dili öğrenen veya pratik sunan üyeleri bul.")
    async def exchange_search(interaction:discord.Interaction,dil:str):
        term=dil.strip()
        if len(term)<2 or len(term)>60: return await interaction.response.send_message("Dil adı 2-60 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,learning,offering,availability,description FROM language_exchange_profiles WHERE guild_id=%s AND visible=TRUE AND (learning ILIKE %s OR offering ILIKE %s) ORDER BY updated_at DESC LIMIT 20",(interaction.guild_id,f"%{term}%",f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Eşleşen dil pratiği profili bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Dil pratiği rehberi\n"+"\n".join(f"<@{u}> · Öğreniyor: {l} · Pratik sunuyor: {o}"+(f" · Uygunluk: {a}" if a else "")+(f" · {d}" if d else "") for u,l,o,a,d in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="profilim",description="Kendi dil pratiği profilini görüntüle.")
    async def exchange_mine(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT learning,offering,availability,description,visible FROM language_exchange_profiles WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Henüz dil pratiği profilin yok.",ephemeral=True)
        embed=discord.Embed(title="Dil pratiği profilin",description=row[3] or "Açıklama yok.",color=discord.Color.teal())
        embed.add_field(name="Öğrenmek istediğin",value=row[0]); embed.add_field(name="Pratik sunabildiğin",value=row[1])
        embed.add_field(name="Uygunluk",value=row[2] or "Belirtilmedi"); embed.add_field(name="Rehberde görünür",value="Evet" if row[4] else "Hayır")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="gorunurluk",description="Dil pratiği profilini rehberde göster veya gizle.")
    async def exchange_visibility(interaction:discord.Interaction,gorunur:bool):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE language_exchange_profiles SET visible=%s,updated_at=NOW() WHERE guild_id=%s AND user_id=%s",(gorunur,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Profil görünürlüğü güncellendi." if changed else "Önce profil oluşturmalısın.",ephemeral=True)
    @group.command(name="sil",description="Dil pratiği profilini kaldır.")
    async def exchange_delete(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM language_exchange_profiles WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Profil kaldırıldı." if changed else "Profil bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: writing_prompts.py =====
"""Topluluk için kısa yazı ve yaratıcılık istemleri."""
def register_writing_prompts(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS writing_prompts(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,creator_id BIGINT NOT NULL,
                prompt VARCHAR(500) NOT NULL,active BOOLEAN NOT NULL DEFAULT TRUE,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE TABLE IF NOT EXISTS writing_prompt_entries(
                id BIGSERIAL PRIMARY KEY,prompt_id BIGINT NOT NULL REFERENCES writing_prompts(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,entry VARCHAR(1500) NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(prompt_id,user_id)
            );
            CREATE INDEX IF NOT EXISTS writing_prompts_feed ON writing_prompts(guild_id,active,created_at DESC);
        """)
    group=app_commands.Group(name="yazi_oyunu",description="Yazı istemleri ve topluluk yazıları")
    @group.command(name="olustur",description="Yeni bir yazı istemi oluştur.")
    async def writing_create(interaction:discord.Interaction,istem:str):
        prompt=istem.strip()
        if not prompt or len(prompt)>500: return await interaction.response.send_message("İstem 1-500 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO writing_prompts(guild_id,creator_id,prompt) VALUES(%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,prompt))
            pid=cur.fetchone()[0]
        await interaction.response.send_message(f"Yazı istemi oluşturuldu. No: {pid}")
    @group.command(name="liste",description="Aktif yazı istemlerini göster.")
    async def writing_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT p.id,p.prompt,p.creator_id,COUNT(e.id) FROM writing_prompts p LEFT JOIN writing_prompt_entries e ON e.prompt_id=p.id WHERE p.guild_id=%s AND p.active=TRUE GROUP BY p.id ORDER BY p.created_at DESC LIMIT 15",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Aktif yazı istemi yok.",ephemeral=True)
        await interaction.response.send_message("Yazı istemleri\n"+"\n".join(f"#{i} {p[:180]} · {n} yanıt · <@{u}>" for i,p,u,n in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="yaz",description="Bir yazı istemine yanıt gönder.")
    async def writing_submit(interaction:discord.Interaction,istem_id:int,yazi:str):
        body=yazi.strip()
        if not body or len(body)>1500: return await interaction.response.send_message("Yazı 1-1500 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT active FROM writing_prompts WHERE id=%s AND guild_id=%s",(istem_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or not row[0]: return await interaction.response.send_message("Aktif yazı istemi bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO writing_prompt_entries(prompt_id,user_id,entry) VALUES(%s,%s,%s) ON CONFLICT(prompt_id,user_id) DO UPDATE SET entry=EXCLUDED.entry,created_at=NOW()",(istem_id,interaction.user.id,body))
        await interaction.response.send_message("Yazın kaydedildi.",ephemeral=True)
    @group.command(name="yanitlar",description="Bir yazı istemine gelen yanıtları göster.")
    async def writing_entries(interaction:discord.Interaction,istem_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT prompt FROM writing_prompts WHERE id=%s AND guild_id=%s",(istem_id,interaction.guild_id))
            prompt=cur.fetchone()
            if not prompt: return await interaction.response.send_message("İstem bulunamadı.",ephemeral=True)
            cur.execute("SELECT user_id,entry FROM writing_prompt_entries WHERE prompt_id=%s ORDER BY created_at DESC LIMIT 12",(istem_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz yazı gönderilmemiş.",ephemeral=True)
        await interaction.response.send_message(f"**{prompt[0]}**\n"+"\n\n".join(f"<@{u}>\n{e[:500]}" for u,e in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="kapat",description="Kendi yazı istemini kapat.")
    async def writing_close(interaction:discord.Interaction,istem_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE writing_prompts SET active=FALSE WHERE id=%s AND guild_id=%s AND creator_id=%s AND active=TRUE",(istem_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Yazı istemi kapatıldı." if changed else "Aktif istem bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: community_badges.py =====
"""Üyelerin birbirine olumlu topluluk rozetleri önermesi."""
def register_community_badges(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_badge_nominations(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,sender_id BIGINT NOT NULL,
                recipient_id BIGINT NOT NULL,badge VARCHAR(40) NOT NULL,message VARCHAR(250) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(sender_id<>recipient_id)
            );
            CREATE INDEX IF NOT EXISTS community_badges_received ON community_badge_nominations(guild_id,recipient_id,created_at DESC);
        """)
    group=app_commands.Group(name="topluluk_rozeti",description="Üyelere olumlu katkı rozetleri öner")
    @group.command(name="oner",description="Bir üyeye olumlu katkı rozeti öner.")
    async def badge_nominate(interaction:discord.Interaction,uye:discord.Member,rozet:str,mesaj:str=""):
        if uye.bot or uye.id==interaction.user.id: return await interaction.response.send_message("Kendine veya botlara rozet öneremezsin.",ephemeral=True)
        if rozet not in {"yardimsever","yaratici","paylasimci","aktif","nazik","ekip_oyuncusu"} or len(mesaj)>250: return await interaction.response.send_message("Rozet türü veya mesaj geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_badge_nominations WHERE guild_id=%s AND sender_id=%s AND created_at>NOW()-INTERVAL '1 day'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=10: return await interaction.response.send_message("Günde en fazla 10 rozet önerisi gönderebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_badge_nominations(guild_id,sender_id,recipient_id,badge,message) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,uye.id,rozet,(mesaj or "")[:250]))
            bid=cur.fetchone()[0]
        await interaction.response.send_message(f"Rozet önerin kaydedildi. No: {bid}",ephemeral=True)
    @group.command(name="gelen",description="Sana önerilen topluluk rozetlerini gör.")
    async def badge_received(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT sender_id,badge,message,created_at FROM community_badge_nominations WHERE guild_id=%s AND recipient_id=%s ORDER BY created_at DESC LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz rozet önerin yok.",ephemeral=True)
        await interaction.response.send_message("Sana önerilen rozetler\n"+"\n".join(f"<@{u}> · **{b}** · {m or 'Mesaj yok'} · {d:%d.%m.%Y}" for u,b,m,d in rows),ephemeral=True,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="gonderdiklerim",description="Gönderdiğin rozet önerilerini göster.")
    async def badge_sent(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,recipient_id,badge,message FROM community_badge_nominations WHERE guild_id=%s AND sender_id=%s ORDER BY created_at DESC LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Gönderdiğin rozet önerisi yok.",ephemeral=True)
        await interaction.response.send_message("Gönderdiğin öneriler\n"+"\n".join(f"#{i} <@{u}> · {b} · {m}" for i,u,b,m in rows),ephemeral=True,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="sil",description="Kendi gönderdiğin rozet önerisini sil.")
    async def badge_delete(interaction:discord.Interaction,oner_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM community_badge_nominations WHERE id=%s AND guild_id=%s AND sender_id=%s",(oner_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Öneri silindi." if changed else "Öneri bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_language_exchange(tree,db_cursor)
register_writing_prompts(tree,db_cursor)
register_community_badges(tree,db_cursor)



# ===== INLINE: community_debates.py =====
"""Toplulukta saygılı ve yapılandırılmış fikir tartışmaları."""
def register_community_debates(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_debates(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,
                topic VARCHAR(180) NOT NULL,context VARCHAR(700) NOT NULL DEFAULT '',
                status VARCHAR(12) NOT NULL DEFAULT 'open',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(status IN ('open','closed'))
            );
            CREATE TABLE IF NOT EXISTS community_debate_posts(
                id BIGSERIAL PRIMARY KEY,debate_id BIGINT NOT NULL REFERENCES community_debates(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,position VARCHAR(12) NOT NULL,argument VARCHAR(1200) NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CHECK(position IN ('katiliyorum','katilmiyorum','kararsiz'))
            );
            CREATE INDEX IF NOT EXISTS community_debates_feed ON community_debates(guild_id,status,created_at DESC);
        """)
    group=app_commands.Group(name="tartisma",description="Topluluk için konu başlat ve farklı görüşleri dinle")
    @group.command(name="baslat",description="Yeni bir tartışma konusu aç.")
    async def debate_create(interaction:discord.Interaction,konu:str,baglam:str=""):
        topic=konu.strip()
        if not topic or len(topic)>180 or len(baglam)>700: return await interaction.response.send_message("Konu 1-180, bağlam en fazla 700 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_debates WHERE guild_id=%s AND owner_id=%s AND status='open'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=3: return await interaction.response.send_message("En fazla 3 açık tartışma başlatabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_debates(guild_id,owner_id,topic,context) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,topic,(baglam or "")[:700]))
            did=cur.fetchone()[0]
        await interaction.response.send_message(f"Tartışma açıldı. No: {did}")
    @group.command(name="liste",description="Açık tartışma konularını göster.")
    async def debate_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT d.id,d.topic,d.owner_id,COUNT(p.id) FROM community_debates d LEFT JOIN community_debate_posts p ON p.debate_id=d.id WHERE d.guild_id=%s AND d.status='open' GROUP BY d.id ORDER BY d.created_at DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Açık tartışma yok.",ephemeral=True)
        await interaction.response.send_message("Açık tartışmalar\n"+"\n".join(f"#{i} **{t}** · {n} görüş · <@{u}>" for i,t,u,n in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="katil",description="Bir tartışmaya kendi görüşünü ekle.")
    async def debate_post(interaction:discord.Interaction,tartisma_id:int,pozisyon:str,arguman:str):
        body=arguman.strip()
        if pozisyon not in {"katiliyorum","katilmiyorum","kararsiz"} or not body or len(body)>1200: return await interaction.response.send_message("Pozisyon veya görüş metni geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT status FROM community_debates WHERE id=%s AND guild_id=%s",(tartisma_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[0]!="open": return await interaction.response.send_message("Açık tartışma bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO community_debate_posts(debate_id,user_id,position,argument) VALUES(%s,%s,%s,%s)",(tartisma_id,interaction.user.id,pozisyon,body))
        await interaction.response.send_message("Görüşün tartışmaya eklendi.",ephemeral=True)
    @group.command(name="goruntule",description="Tartışmanın bağlamını ve görüşlerini göster.")
    async def debate_view(interaction:discord.Interaction,tartisma_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT topic,context,owner_id,status FROM community_debates WHERE id=%s AND guild_id=%s",(tartisma_id,interaction.guild_id))
            debate=cur.fetchone()
            if not debate: return await interaction.response.send_message("Tartışma bulunamadı.",ephemeral=True)
            cur.execute("SELECT user_id,position,argument FROM community_debate_posts WHERE debate_id=%s ORDER BY created_at DESC LIMIT 12",(tartisma_id,))
            rows=cur.fetchall()
        embed=discord.Embed(title=debate[0],description=debate[1] or "Ek bağlam yok.",color=discord.Color.blurple())
        embed.add_field(name="Durum",value=debate[3]); embed.add_field(name="Başlatan",value=f"<@{debate[2]}>")
        if rows: embed.add_field(name="Görüşler",value="\n\n".join(f"<@{u}> · {p}\n{a[:300]}" for u,p,a in rows)[:1024],inline=False)
        await interaction.response.send_message(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="kapat",description="Kendi tartışmanı kapat.")
    async def debate_close(interaction:discord.Interaction,tartisma_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE community_debates SET status='closed' WHERE id=%s AND guild_id=%s AND owner_id=%s AND status='open'",(tartisma_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Tartışma kapatıldı." if changed else "Açık tartışman bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: server_glossary.py =====
"""Sunucuya özel terimler ve kısaltmalar sözlüğü."""
def register_server_glossary(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS server_glossary(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,creator_id BIGINT NOT NULL,
                term VARCHAR(100) NOT NULL,definition VARCHAR(700) NOT NULL,category VARCHAR(40) NOT NULL DEFAULT 'genel',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(guild_id,term)
            );
            CREATE INDEX IF NOT EXISTS server_glossary_search ON server_glossary(guild_id,category,term);
        """)
    group=app_commands.Group(name="sozluk",description="Sunucuya özel terim ve kısaltma sözlüğü")
    @group.command(name="ekle",description="Sözlüğe terim ekle (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def glossary_add(interaction:discord.Interaction,terim:str,anlam:str,kategori:str="genel"):
        term=" ".join(terim.split()).strip(); definition=anlam.strip()
        if not term or len(term)>100 or not definition or len(definition)>700 or len(kategori)>40: return await interaction.response.send_message("Terim 1-100, anlam 1-700 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO server_glossary(guild_id,creator_id,term,definition,category) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(guild_id,term) DO UPDATE SET definition=EXCLUDED.definition,category=EXCLUDED.category,updated_at=NOW() RETURNING id",(interaction.guild_id,interaction.user.id,term,definition,(kategori or "genel")[:40]))
            tid=cur.fetchone()[0]
        await interaction.response.send_message(f"Sözlük kaydı eklendi. No: {tid}")
    @group.command(name="ara",description="Sözlükte terim veya anlam ara.")
    async def glossary_search(interaction:discord.Interaction,ifade:str):
        term=ifade.strip()
        if len(term)<2 or len(term)>80: return await interaction.response.send_message("Arama 2-80 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,term,definition,category FROM server_glossary WHERE guild_id=%s AND (term ILIKE %s OR definition ILIKE %s) ORDER BY term LIMIT 20",(interaction.guild_id,f"%{term}%",f"%{term}%"))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Sözlükte eşleşme bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Sözlük araması\n"+"\n".join(f"#{i} **{t}** — {d[:250]} · {c}" for i,t,d,c in rows),ephemeral=True)
    @group.command(name="liste",description="Sözlük terimlerini kategoriye göre listele.")
    async def glossary_list(interaction:discord.Interaction,kategori:str=""):
        with db_cursor() as (_,cur):
            if kategori.strip(): cur.execute("SELECT id,term,definition FROM server_glossary WHERE guild_id=%s AND LOWER(category)=LOWER(%s) ORDER BY term LIMIT 30",(interaction.guild_id,kategori.strip()[:40]))
            else: cur.execute("SELECT id,term,definition FROM server_glossary WHERE guild_id=%s ORDER BY term LIMIT 30",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Sözlük boş.",ephemeral=True)
        await interaction.response.send_message("Sunucu sözlüğü\n"+"\n".join(f"#{i} **{t}** — {d[:180]}" for i,t,d in rows),ephemeral=True)
    @group.command(name="sil",description="Sözlük terimini sil (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def glossary_delete(interaction:discord.Interaction,terim_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM server_glossary WHERE id=%s AND guild_id=%s",(terim_id,interaction.guild_id))
            changed=cur.rowcount
        await interaction.response.send_message("Terim silindi." if changed else "Terim bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: community_calendar_notes.py =====
"""Topluluk etkinliklerine ek notlar ve kişisel katılım listesi."""
def register_community_calendar_notes(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_calendar_notes(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,event_at TIMESTAMPTZ NOT NULL,note VARCHAR(500) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS community_calendar_notes_owner ON community_calendar_notes(guild_id,user_id,event_at);
        """)
    group=app_commands.Group(name="etkinlik_notlarim",description="Kişisel etkinlik notlarını ve katılım planlarını sakla")
    @group.command(name="ekle",description="Kişisel takvimine etkinlik notu ekle.")
    async def event_note_add(interaction:discord.Interaction,baslik:str,tarih_saat:str,not_:str=""):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120 or len(not_)>500: return await interaction.response.send_message("Başlık 1-120, not en fazla 500 karakter olmalı.",ephemeral=True)
        try:
            from datetime import datetime,timezone
            moment=datetime.fromisoformat(tarih_saat.replace("Z","+00:00"))
            if moment.tzinfo is None: moment=moment.replace(tzinfo=timezone.utc)
            moment=moment.astimezone(timezone.utc)
        except ValueError: return await interaction.response.send_message("Tarih ISO biçiminde olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_calendar_notes WHERE guild_id=%s AND user_id=%s",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=100: return await interaction.response.send_message("En fazla 100 etkinlik notu saklayabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_calendar_notes(guild_id,user_id,title,event_at,note) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,moment,(not_ or "")[:500]))
            eid=cur.fetchone()[0]
        await interaction.response.send_message(f"Etkinlik notu kaydedildi. No: {eid}",ephemeral=True)
    @group.command(name="liste",description="Yaklaşan kişisel etkinlik notlarını göster.")
    async def event_note_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,event_at,note FROM community_calendar_notes WHERE guild_id=%s AND user_id=%s ORDER BY event_at LIMIT 25",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Etkinlik notun yok.",ephemeral=True)
        await interaction.response.send_message("Kişisel etkinlik notların (UTC)\n"+"\n".join(f"#{i} **{t}** · {d:%d.%m.%Y %H:%M}"+(f" · {n}" if n else "") for i,t,d,n in rows),ephemeral=True)
    @group.command(name="detay",description="Etkinlik notunun ayrıntılarını görüntüle.")
    async def event_note_detail(interaction:discord.Interaction,not_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,event_at,note FROM community_calendar_notes WHERE id=%s AND guild_id=%s AND user_id=%s",(not_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Etkinlik notu bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[2] or "Not yok.",color=discord.Color.green())
        embed.add_field(name="Tarih (UTC)",value=row[1].strftime("%d.%m.%Y %H:%M"))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="sil",description="Kişisel etkinlik notunu sil.")
    async def event_note_delete(interaction:discord.Interaction,not_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM community_calendar_notes WHERE id=%s AND guild_id=%s AND user_id=%s",(not_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Etkinlik notu silindi." if changed else "Not bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_community_debates(tree,db_cursor)
register_server_glossary(tree,db_cursor)
register_community_calendar_notes(tree,db_cursor)



# ===== INLINE: game_nights.py =====
"""Sunucu oyun geceleri için katılım ve sonuç kayıtları."""
def register_game_nights(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_game_nights(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,host_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,game VARCHAR(100) NOT NULL,starts_at TIMESTAMPTZ NOT NULL,
                capacity SMALLINT NOT NULL DEFAULT 10,status VARCHAR(12) NOT NULL DEFAULT 'open',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CHECK(status IN ('open','closed'))
            );
            CREATE TABLE IF NOT EXISTS community_game_night_members(
                event_id BIGINT NOT NULL REFERENCES community_game_nights(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(event_id,user_id)
            );
            CREATE TABLE IF NOT EXISTS community_game_night_results(
                id BIGSERIAL PRIMARY KEY,event_id BIGINT NOT NULL REFERENCES community_game_nights(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,placement SMALLINT NOT NULL CHECK(placement BETWEEN 1 AND 100),
                note VARCHAR(200) NOT NULL DEFAULT '',UNIQUE(event_id,user_id)
            );
            CREATE INDEX IF NOT EXISTS community_game_nights_feed ON community_game_nights(guild_id,status,starts_at);
        """)
    group=app_commands.Group(name="oyun_gecesi",description="Sunucu için oyun gecesi planla ve katılımcı topla")
    @group.command(name="olustur",description="Yeni bir oyun gecesi planla.")
    async def night_create(interaction:discord.Interaction,baslik:str,oyun:str,tarih_saat:str,kapasite:app_commands.Range[int,2,100]=10):
        title=" ".join(baslik.split()).strip(); game=" ".join(oyun.split()).strip()
        if not title or len(title)>120 or not game or len(game)>100: return await interaction.response.send_message("Başlık veya oyun adı geçersiz.",ephemeral=True)
        try:
            from datetime import datetime,timezone
            moment=datetime.fromisoformat(tarih_saat.replace("Z","+00:00"))
            if moment.tzinfo is None: moment=moment.replace(tzinfo=timezone.utc)
            moment=moment.astimezone(timezone.utc)
        except ValueError: return await interaction.response.send_message("Tarih ISO biçiminde olmalı.",ephemeral=True)
        from datetime import datetime,timezone
        if moment<=datetime.now(timezone.utc): return await interaction.response.send_message("Gelecekte bir tarih seç.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_game_nights WHERE guild_id=%s AND host_id=%s AND status='open'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=3: return await interaction.response.send_message("En fazla 3 açık oyun gecesi oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_game_nights(guild_id,host_id,title,game,starts_at,capacity) VALUES(%s,%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,game,moment,kapasite))
            eid=cur.fetchone()[0]
            cur.execute("INSERT INTO community_game_night_members(event_id,user_id) VALUES(%s,%s)",(eid,interaction.user.id))
        await interaction.response.send_message(f"Oyun gecesi oluşturuldu. No: {eid}")
    @group.command(name="liste",description="Yaklaşan açık oyun gecelerini listele.")
    async def night_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT e.id,e.title,e.game,e.starts_at,e.capacity,e.host_id,COUNT(m.user_id) FROM community_game_nights e LEFT JOIN community_game_night_members m ON m.event_id=e.id WHERE e.guild_id=%s AND e.status='open' GROUP BY e.id ORDER BY e.starts_at LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Açık oyun gecesi yok.",ephemeral=True)
        await interaction.response.send_message("Oyun geceleri (UTC)\n"+"\n".join(f"#{i} **{t}** · {g} · {d:%d.%m %H:%M} · {n}/{cap} · <@{h}>" for i,t,g,d,cap,h,n in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="katil",description="Kontenjanı olan bir oyun gecesine katıl.")
    async def night_join(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT capacity,status,starts_at FROM community_game_nights WHERE id=%s AND guild_id=%s FOR UPDATE",(etkinlik_id,interaction.guild_id))
            event=cur.fetchone()
            if not event or event[1]!="open": return await interaction.response.send_message("Açık oyun gecesi bulunamadı.",ephemeral=True)
            from datetime import datetime,timezone
            if event[2]<=datetime.now(timezone.utc): return await interaction.response.send_message("Bu oyun gecesinin zamanı geçmiş.",ephemeral=True)
            cur.execute("SELECT COUNT(*) FROM community_game_night_members WHERE event_id=%s",(etkinlik_id,))
            if cur.fetchone()[0]>=event[0]: return await interaction.response.send_message("Kontenjan dolu.",ephemeral=True)
            cur.execute("INSERT INTO community_game_night_members(event_id,user_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(etkinlik_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Oyun gecesine katıldın." if changed else "Zaten katılımcısın.",ephemeral=True)
    @group.command(name="katilimcilar",description="Oyun gecesinin katılımcılarını göster.")
    async def night_members(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title FROM community_game_nights WHERE id=%s AND guild_id=%s",(etkinlik_id,interaction.guild_id))
            event=cur.fetchone()
            if not event: return await interaction.response.send_message("Etkinlik bulunamadı.",ephemeral=True)
            cur.execute("SELECT user_id FROM community_game_night_members WHERE event_id=%s ORDER BY joined_at",(etkinlik_id,))
            rows=cur.fetchall()
        await interaction.response.send_message(f"**{event[0]}** katılımcıları\n"+"\n".join(f"• <@{r[0]}>" for r in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="sonuc",description="Oyun gecesi için bir katılımcının sıralamasını kaydet.")
    async def night_result(interaction:discord.Interaction,etkinlik_id:int,uye:discord.Member,sira:app_commands.Range[int,1,100],not_:str=""):
        if len(not_)>200: return await interaction.response.send_message("Not en fazla 200 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT host_id FROM community_game_nights WHERE id=%s AND guild_id=%s",(etkinlik_id,interaction.guild_id))
            event=cur.fetchone()
            if not event or event[0]!=interaction.user.id: return await interaction.response.send_message("Yalnızca etkinlik sahibi sonuç kaydedebilir.",ephemeral=True)
            cur.execute("SELECT 1 FROM community_game_night_members WHERE event_id=%s AND user_id=%s",(etkinlik_id,uye.id))
            if not cur.fetchone(): return await interaction.response.send_message("Üye etkinliğe katılmamış.",ephemeral=True)
            cur.execute("INSERT INTO community_game_night_results(event_id,user_id,placement,note) VALUES(%s,%s,%s,%s) ON CONFLICT(event_id,user_id) DO UPDATE SET placement=EXCLUDED.placement,note=EXCLUDED.note",(etkinlik_id,uye.id,sira,(not_ or "")[:200]))
        await interaction.response.send_message("Sonuç kaydedildi.",ephemeral=True)
    @group.command(name="kapat",description="Kendi oyun geceni kapat.")
    async def night_close(interaction:discord.Interaction,etkinlik_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE community_game_nights SET status='closed' WHERE id=%s AND guild_id=%s AND host_id=%s AND status='open'",(etkinlik_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Oyun gecesi kapatıldı." if changed else "Açık etkinliğin bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: community_glossary_suggestions.py =====
"""Üyelerin sözlük için terim önermesi ve yönetici onayı."""
def register_community_glossary_suggestions(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS glossary_suggestions(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                term VARCHAR(100) NOT NULL,definition VARCHAR(700) NOT NULL,
                status VARCHAR(16) NOT NULL DEFAULT 'beklemede',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                CHECK(status IN ('beklemede','onaylandi','reddedildi'))
            );
            CREATE INDEX IF NOT EXISTS glossary_suggestions_queue ON glossary_suggestions(guild_id,status,created_at);
        """)
    group=app_commands.Group(name="sozluk_oneri",description="Sunucu sözlüğüne yeni terimler öner")
    @group.command(name="gonder",description="Sözlüğe eklenmesini istediğin terimi öner.")
    async def glossary_suggest(interaction:discord.Interaction,terim:str,anlam:str):
        term=" ".join(terim.split()).strip(); definition=anlam.strip()
        if not term or len(term)>100 or not definition or len(definition)>700: return await interaction.response.send_message("Terim 1-100, anlam 1-700 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM glossary_suggestions WHERE guild_id=%s AND user_id=%s AND created_at>NOW()-INTERVAL '1 day'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=5: return await interaction.response.send_message("Günde en fazla 5 terim önerebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO glossary_suggestions(guild_id,user_id,term,definition) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,term,definition))
            sid=cur.fetchone()[0]
        await interaction.response.send_message(f"Terim önerin gönderildi. No: {sid}",ephemeral=True)
    @group.command(name="durum",description="Kendi terim önerinin durumunu kontrol et.")
    async def glossary_suggest_status(interaction:discord.Interaction,oner_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT term,definition,status,created_at FROM glossary_suggestions WHERE id=%s AND guild_id=%s AND user_id=%s",(oner_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Öneri bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1],color=discord.Color.blurple())
        embed.add_field(name="Durum",value=row[2]); embed.set_footer(text=row[3].strftime("%d.%m.%Y"))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="bekleyen",description="Bekleyen terim önerilerini göster (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def glossary_suggest_pending(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,term,user_id FROM glossary_suggestions WHERE guild_id=%s AND status='beklemede' ORDER BY created_at LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bekleyen terim önerisi yok.",ephemeral=True)
        await interaction.response.send_message("Bekleyen terim önerileri\n"+"\n".join(f"#{i} **{t}** · <@{u}>" for i,t,u in rows),ephemeral=True,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="karar",description="Terim önerisini onayla veya reddet (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def glossary_suggest_decide(interaction:discord.Interaction,oner_id:int,karar:str):
        if karar not in {"onaylandi","reddedildi"}: return await interaction.response.send_message("Karar onaylandi veya reddedildi olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE glossary_suggestions SET status=%s WHERE id=%s AND guild_id=%s AND status='beklemede' RETURNING term,definition",(karar,oner_id,interaction.guild_id))
            row=cur.fetchone()
            if row and karar=="onaylandi":
                cur.execute("INSERT INTO server_glossary(guild_id,creator_id,term,definition,category) VALUES(%s,%s,%s,%s,'genel') ON CONFLICT(guild_id,term) DO UPDATE SET definition=EXCLUDED.definition,updated_at=NOW()",(interaction.guild_id,interaction.user.id,row[0],row[1]))
        await interaction.response.send_message("Öneri işlendi." if row else "Bekleyen öneri bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_game_nights(tree,db_cursor)
register_community_glossary_suggestions(tree,db_cursor)



# ===== INLINE: community_awards.py =====
"""Dönemlik topluluk ödülleri için aday gösterme ve oylama."""
def register_community_awards(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_award_rounds(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,creator_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,status VARCHAR(12) NOT NULL DEFAULT 'open',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CHECK(status IN ('open','closed'))
            );
            CREATE TABLE IF NOT EXISTS community_award_nominations(
                id BIGSERIAL PRIMARY KEY,round_id BIGINT NOT NULL REFERENCES community_award_rounds(id) ON DELETE CASCADE,
                nominee_id BIGINT NOT NULL,nominator_id BIGINT NOT NULL,category VARCHAR(40) NOT NULL,
                reason VARCHAR(300) NOT NULL DEFAULT '',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                UNIQUE(round_id,nominee_id,category)
            );
            CREATE TABLE IF NOT EXISTS community_award_votes(
                nomination_id BIGINT NOT NULL REFERENCES community_award_nominations(id) ON DELETE CASCADE,
                voter_id BIGINT NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(nomination_id,voter_id)
            );
            CREATE INDEX IF NOT EXISTS community_award_rounds_feed ON community_award_rounds(guild_id,status,created_at DESC);
        """)
    group=app_commands.Group(name="topluluk_odulleri",description="Topluluk ödül dönemi aç, aday göster ve oy kullan")
    @group.command(name="donem_ac",description="Yeni bir ödül dönemi başlat (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def award_round_create(interaction:discord.Interaction,baslik:str):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120: return await interaction.response.send_message("Başlık 1-120 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_award_rounds WHERE guild_id=%s AND status='open'",(interaction.guild_id,))
            if cur.fetchone()[0]>=1: return await interaction.response.send_message("Önce açık ödül dönemini kapatmalısın.",ephemeral=True)
            cur.execute("INSERT INTO community_award_rounds(guild_id,creator_id,title) VALUES(%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title))
            rid=cur.fetchone()[0]
        await interaction.response.send_message(f"Ödül dönemi açıldı. No: {rid}")
    @group.command(name="donemler",description="Ödül dönemlerini listele.")
    async def award_round_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,status,created_at FROM community_award_rounds WHERE guild_id=%s ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Ödül dönemi bulunamadı.",ephemeral=True)
        await interaction.response.send_message("Ödül dönemleri\n"+"\n".join(f"#{i} **{t}** · {s} · {d:%d.%m.%Y}" for i,t,s,d in rows),ephemeral=True)
    @group.command(name="aday_goster",description="Bir üyeyi belirli bir kategori için aday göster.")
    async def award_nominate(interaction:discord.Interaction,donem_id:int,uye:discord.Member,kategori:str,neden:str=""):
        category=" ".join(kategori.split()).strip()
        if uye.bot or uye.id==interaction.user.id: return await interaction.response.send_message("Kendini veya botları aday gösteremezsin.",ephemeral=True)
        if not category or len(category)>40 or len(neden)>300: return await interaction.response.send_message("Kategori 1-40, neden en fazla 300 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT status FROM community_award_rounds WHERE id=%s AND guild_id=%s",(donem_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[0]!="open": return await interaction.response.send_message("Açık ödül dönemi bulunamadı.",ephemeral=True)
            cur.execute("INSERT INTO community_award_nominations(round_id,nominee_id,nominator_id,category,reason) VALUES(%s,%s,%s,%s,%s) ON CONFLICT(round_id,nominee_id,category) DO UPDATE SET reason=EXCLUDED.reason,nominator_id=EXCLUDED.nominator_id",(donem_id,uye.id,interaction.user.id,category,(neden or "")[:300]))
        await interaction.response.send_message("Aday gösterme kaydedildi.",ephemeral=True)
    @group.command(name="adaylar",description="Bir ödül dönemindeki adayları ve oy sayılarını gör.")
    async def award_nominees(interaction:discord.Interaction,donem_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,status FROM community_award_rounds WHERE id=%s AND guild_id=%s",(donem_id,interaction.guild_id))
            round_row=cur.fetchone()
            if not round_row: return await interaction.response.send_message("Ödül dönemi bulunamadı.",ephemeral=True)
            cur.execute("SELECT n.id,n.nominee_id,n.category,n.reason,COUNT(v.voter_id) FROM community_award_nominations n LEFT JOIN community_award_votes v ON v.nomination_id=n.id WHERE n.round_id=%s GROUP BY n.id ORDER BY n.category,COUNT(v.voter_id) DESC",(donem_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz aday yok.",ephemeral=True)
        lines=[f"#{i} <@{u}> · **{c}** · {votes} oy"+(f" · {reason}" if reason else "") for i,u,c,reason,votes in rows]
        await interaction.response.send_message(f"**{round_row[0]}** — adaylar\n"+"\n".join(lines),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="oy",description="Bir adaya oy ver.")
    async def award_vote(interaction:discord.Interaction,aday_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT r.status,n.nominee_id FROM community_award_nominations n JOIN community_award_rounds r ON r.id=n.round_id WHERE n.id=%s AND r.guild_id=%s",(aday_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[0]!="open": return await interaction.response.send_message("Aday veya açık ödül dönemi bulunamadı.",ephemeral=True)
            if row[1]==interaction.user.id: return await interaction.response.send_message("Kendine oy veremezsin.",ephemeral=True)
            cur.execute("INSERT INTO community_award_votes(nomination_id,voter_id) VALUES(%s,%s) ON CONFLICT DO NOTHING",(aday_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Oyun kaydedildi." if changed else "Bu adaya zaten oy verdin.",ephemeral=True)
    @group.command(name="kazananlar",description="Ödül döneminin oy sıralamasını göster.")
    async def award_results(interaction:discord.Interaction,donem_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title FROM community_award_rounds WHERE id=%s AND guild_id=%s",(donem_id,interaction.guild_id))
            row=cur.fetchone()
            if not row: return await interaction.response.send_message("Ödül dönemi bulunamadı.",ephemeral=True)
            cur.execute("SELECT n.category,n.nominee_id,COUNT(v.voter_id) FROM community_award_nominations n LEFT JOIN community_award_votes v ON v.nomination_id=n.id WHERE n.round_id=%s GROUP BY n.id ORDER BY n.category,COUNT(v.voter_id) DESC",(donem_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Aday bulunamadı.",ephemeral=True)
        await interaction.response.send_message(f"**{row[0]}** — oy sıralaması\n"+"\n".join(f"{category}: <@{uid}> — {votes} oy" for category,uid,votes in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="donem_kapat",description="Ödül dönemini kapat (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def award_round_close(interaction:discord.Interaction,donem_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE community_award_rounds SET status='closed' WHERE id=%s AND guild_id=%s AND status='open'",(donem_id,interaction.guild_id))
            changed=cur.rowcount
        await interaction.response.send_message("Ödül dönemi kapatıldı." if changed else "Açık ödül dönemi bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_community_awards(tree,db_cursor)



# ===== INLINE: trivia_league.py =====
"""Topluluk bilgi yarışması turları ve puan tablosu."""
def register_trivia_league(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS trivia_rounds(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,host_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,status VARCHAR(12) NOT NULL DEFAULT 'open',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CHECK(status IN ('open','closed'))
            );
            CREATE TABLE IF NOT EXISTS trivia_questions(
                id BIGSERIAL PRIMARY KEY,round_id BIGINT NOT NULL REFERENCES trivia_rounds(id) ON DELETE CASCADE,
                question VARCHAR(500) NOT NULL,answer VARCHAR(180) NOT NULL,points SMALLINT NOT NULL DEFAULT 1
            );
            CREATE TABLE IF NOT EXISTS trivia_scores(
                round_id BIGINT NOT NULL REFERENCES trivia_rounds(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,score INTEGER NOT NULL DEFAULT 0,answered INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(round_id,user_id)
            );
            CREATE TABLE IF NOT EXISTS trivia_answers(
                question_id BIGINT NOT NULL REFERENCES trivia_questions(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,correct BOOLEAN NOT NULL,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(question_id,user_id)
            );
        """)
    group=app_commands.Group(name="bilgi_yarisi",description="Sunucu içinde sorulu bilgi yarışması düzenle")
    @group.command(name="olustur",description="Yeni bir bilgi yarışması turu oluştur.")
    async def trivia_create(interaction:discord.Interaction,baslik:str):
        title=" ".join(baslik.split()).strip()
        if not title or len(title)>120: return await interaction.response.send_message("Başlık 1-120 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM trivia_rounds WHERE guild_id=%s AND host_id=%s AND status='open'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=2: return await interaction.response.send_message("En fazla 2 açık yarışma oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO trivia_rounds(guild_id,host_id,title) VALUES(%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title))
            rid=cur.fetchone()[0]
        await interaction.response.send_message(f"Yarışma oluşturuldu. No: {rid}")
    @group.command(name="soru_ekle",description="Kendi yarışmana soru ve doğru cevap ekle.")
    async def trivia_question_add(interaction:discord.Interaction,yarisma_id:int,soru:str,cevap:str,puan:app_commands.Range[int,1,10]=1):
        q=soru.strip(); a=cevap.strip()
        if not q or len(q)>500 or not a or len(a)>180: return await interaction.response.send_message("Soru 1-500, cevap 1-180 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT host_id,status FROM trivia_rounds WHERE id=%s AND guild_id=%s",(yarisma_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[0]!=interaction.user.id or row[1]!="open": return await interaction.response.send_message("Açık yarışmanın sahibi değilsin.",ephemeral=True)
            cur.execute("SELECT COUNT(*) FROM trivia_questions WHERE round_id=%s",(yarisma_id,))
            if cur.fetchone()[0]>=30: return await interaction.response.send_message("Bir yarışmada en fazla 30 soru olabilir.",ephemeral=True)
            cur.execute("INSERT INTO trivia_questions(round_id,question,answer,points) VALUES(%s,%s,%s,%s) RETURNING id",(yarisma_id,q,a,puan))
            qid=cur.fetchone()[0]
        await interaction.response.send_message(f"Soru eklendi. No: {qid}",ephemeral=True)
    @group.command(name="sorular",description="Yarışmanın cevapları gizli soru listesini göster.")
    async def trivia_questions(interaction:discord.Interaction,yarisma_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,host_id FROM trivia_rounds WHERE id=%s AND guild_id=%s",(yarisma_id,interaction.guild_id))
            round_row=cur.fetchone()
            if not round_row: return await interaction.response.send_message("Yarışma bulunamadı.",ephemeral=True)
            cur.execute("SELECT id,question,points FROM trivia_questions WHERE round_id=%s ORDER BY id",(yarisma_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Yarışmada soru yok.",ephemeral=True)
        await interaction.response.send_message("**"+round_row[0]+"**\n"+"\n".join(f"#{i} {q} · {p} puan" for i,q,p in rows),ephemeral=True)
    @group.command(name="cevapla",description="Bir yarışma sorusuna cevap gönder; cevap sana özel kontrol edilir.")
    async def trivia_answer(interaction:discord.Interaction,soru_id:int,cevap:str):
        with db_cursor() as (_,cur):
            cur.execute("SELECT q.round_id,q.answer,q.points,r.guild_id,r.status FROM trivia_questions q JOIN trivia_rounds r ON r.id=q.round_id WHERE q.id=%s",(soru_id,))
            row=cur.fetchone()
            if not row or row[3]!=interaction.guild_id or row[4]!="open": return await interaction.response.send_message("Açık yarışma sorusu bulunamadı.",ephemeral=True)
            cur.execute("SELECT 1 FROM trivia_answers WHERE question_id=%s AND user_id=%s",(soru_id,interaction.user.id))
            if cur.fetchone(): return await interaction.response.send_message("Bu soruya zaten cevap verdin.",ephemeral=True)
            correct=" ".join(cevap.casefold().split())==" ".join(row[1].casefold().split())
            cur.execute("INSERT INTO trivia_answers(question_id,user_id,correct) VALUES(%s,%s,%s)",(soru_id,interaction.user.id,correct))
            cur.execute("INSERT INTO trivia_scores(round_id,user_id,score,answered) VALUES(%s,%s,%s,1) ON CONFLICT(round_id,user_id) DO UPDATE SET score=trivia_scores.score+EXCLUDED.score,answered=trivia_scores.answered+1",(row[0],interaction.user.id,row[2] if correct else 0))
        await interaction.response.send_message("Doğru cevap! Puan kazandın." if correct else "Bu cevap doğru değil. Bir daha deneyemezsin.",ephemeral=True)
    @group.command(name="puan_tablosu",description="Yarışmanın puan tablosunu göster.")
    async def trivia_scores(interaction:discord.Interaction,yarisma_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title FROM trivia_rounds WHERE id=%s AND guild_id=%s",(yarisma_id,interaction.guild_id))
            title=cur.fetchone()
            if not title: return await interaction.response.send_message("Yarışma bulunamadı.",ephemeral=True)
            cur.execute("SELECT user_id,score,answered FROM trivia_scores WHERE round_id=%s ORDER BY score DESC,answered LIMIT 15",(yarisma_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz cevap yok.",ephemeral=True)
        await interaction.response.send_message(f"**{title[0]}** — puan tablosu\n"+"\n".join(f"{i}. <@{u}> · {s} puan · {a} cevap" for i,(u,s,a) in enumerate(rows,1)),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="kapat",description="Kendi bilgi yarışmanı kapat.")
    async def trivia_close(interaction:discord.Interaction,yarisma_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE trivia_rounds SET status='closed' WHERE id=%s AND guild_id=%s AND host_id=%s AND status='open'",(yarisma_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Yarışma kapatıldı." if changed else "Açık yarışman bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_trivia_league(tree,db_cursor)



# ===== INLINE: collaboration_board.py =====
"""Üyelerin ortak çalışma ve proje arkadaşı arama panosu."""
def register_collaboration_board(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS collaboration_posts(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,owner_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,description VARCHAR(800) NOT NULL,
                topic VARCHAR(60) NOT NULL DEFAULT 'genel',status VARCHAR(12) NOT NULL DEFAULT 'open',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),CHECK(status IN ('open','closed'))
            );
            CREATE TABLE IF NOT EXISTS collaboration_applications(
                post_id BIGINT NOT NULL REFERENCES collaboration_posts(id) ON DELETE CASCADE,
                user_id BIGINT NOT NULL,message VARCHAR(300) NOT NULL DEFAULT '',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(post_id,user_id)
            );
            CREATE INDEX IF NOT EXISTS collaboration_posts_feed ON collaboration_posts(guild_id,status,topic,created_at DESC);
        """)
    group=app_commands.Group(name="isbirligi",description="Ortak proje veya çalışma arkadaşı bul")
    @group.command(name="ilan",description="Birlikte çalışmak için ilan oluştur.")
    async def collab_create(interaction:discord.Interaction,baslik:str,aciklama:str,konu:str="genel"):
        title=" ".join(baslik.split()).strip(); body=aciklama.strip()
        if not title or len(title)>120 or not body or len(body)>800 or len(konu)>60: return await interaction.response.send_message("Başlık, açıklama veya konu uzunluğu geçersiz.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM collaboration_posts WHERE guild_id=%s AND owner_id=%s AND status='open'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=5: return await interaction.response.send_message("En fazla 5 açık iş birliği ilanı oluşturabilirsin.",ephemeral=True)
            cur.execute("INSERT INTO collaboration_posts(guild_id,owner_id,title,description,topic) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,body,(konu or "genel")[:60]))
            pid=cur.fetchone()[0]
        await interaction.response.send_message(f"İş birliği ilanı oluşturuldu. No: {pid}")
    @group.command(name="liste",description="Açık iş birliği ilanlarını listele.")
    async def collab_list(interaction:discord.Interaction,konu:str=""):
        with db_cursor() as (_,cur):
            if konu.strip(): cur.execute("SELECT p.id,p.title,p.topic,p.owner_id,COUNT(a.user_id) FROM collaboration_posts p LEFT JOIN collaboration_applications a ON a.post_id=p.id WHERE p.guild_id=%s AND p.status='open' AND LOWER(p.topic) LIKE LOWER(%s) GROUP BY p.id ORDER BY p.created_at DESC LIMIT 20",(interaction.guild_id,f"%{konu.strip()[:60]}%"))
            else: cur.execute("SELECT p.id,p.title,p.topic,p.owner_id,COUNT(a.user_id) FROM collaboration_posts p LEFT JOIN collaboration_applications a ON a.post_id=p.id WHERE p.guild_id=%s AND p.status='open' GROUP BY p.id ORDER BY p.created_at DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Açık iş birliği ilanı yok.",ephemeral=True)
        await interaction.response.send_message("İş birliği ilanları\n"+"\n".join(f"#{i} **{t}** · {topic} · {n} başvuru · <@{u}>" for i,t,topic,u,n in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="basvur",description="Bir ilana başvur.")
    async def collab_apply(interaction:discord.Interaction,ilan_id:int,mesaj:str=""):
        if len(mesaj)>300: return await interaction.response.send_message("Mesaj en fazla 300 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT status,owner_id FROM collaboration_posts WHERE id=%s AND guild_id=%s",(ilan_id,interaction.guild_id))
            row=cur.fetchone()
            if not row or row[0]!="open": return await interaction.response.send_message("Açık ilan bulunamadı.",ephemeral=True)
            if row[1]==interaction.user.id: return await interaction.response.send_message("Kendi ilanına başvuramazsın.",ephemeral=True)
            cur.execute("INSERT INTO collaboration_applications(post_id,user_id,message) VALUES(%s,%s,%s) ON CONFLICT(post_id,user_id) DO UPDATE SET message=EXCLUDED.message,created_at=NOW()",(ilan_id,interaction.user.id,(mesaj or "")[:300]))
        await interaction.response.send_message("Başvurun kaydedildi.",ephemeral=True)
    @group.command(name="basvurular",description="Kendi ilanına gelen başvuruları göster.")
    async def collab_applications(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title FROM collaboration_posts WHERE id=%s AND guild_id=%s AND owner_id=%s",(ilan_id,interaction.guild_id,interaction.user.id))
            post=cur.fetchone()
            if not post: return await interaction.response.send_message("Yalnızca kendi ilanının başvurularını görebilirsin.",ephemeral=True)
            cur.execute("SELECT user_id,message,created_at FROM collaboration_applications WHERE post_id=%s ORDER BY created_at DESC LIMIT 20",(ilan_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz başvuru yok.",ephemeral=True)
        await interaction.response.send_message(f"**{post[0]}** başvuruları\n"+"\n".join(f"<@{u}> · {m or 'Mesaj yok'} · {d:%d.%m.%Y}" for u,m,d in rows),ephemeral=True,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="kapat",description="Kendi iş birliği ilanını kapat.")
    async def collab_close(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE collaboration_posts SET status='closed' WHERE id=%s AND guild_id=%s AND owner_id=%s AND status='open'",(ilan_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("İlan kapatıldı." if changed else "Açık ilan bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


# ===== INLINE: server_changelog.py =====
"""Yönetici kontrollü sunucu değişiklik günlüğü."""
def register_server_changelog(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS server_changelog(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,author_id BIGINT NOT NULL,
                title VARCHAR(120) NOT NULL,body VARCHAR(1000) NOT NULL,
                category VARCHAR(32) NOT NULL DEFAULT 'genel',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS server_changelog_feed ON server_changelog(guild_id,created_at DESC);
        """)
    group=app_commands.Group(name="degisiklikler",description="Sunucudaki yenilik ve değişiklik günlüğü")
    @group.command(name="ekle",description="Değişiklik günlüğüne kayıt ekle (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def changelog_add(interaction:discord.Interaction,baslik:str,aciklama:str,kategori:str="genel"):
        title=" ".join(baslik.split()).strip(); body=aciklama.strip()
        if not title or len(title)>120 or not body or len(body)>1000 or len(kategori)>32: return await interaction.response.send_message("Başlık 1-120, açıklama 1-1000 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO server_changelog(guild_id,author_id,title,body,category) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,title,body,(kategori or "genel")[:32]))
            cid=cur.fetchone()[0]
        await interaction.response.send_message(f"Değişiklik günlüğüne eklendi. No: {cid}")
    @group.command(name="liste",description="Son sunucu değişikliklerini göster.")
    async def changelog_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,category,author_id,created_at FROM server_changelog WHERE guild_id=%s ORDER BY created_at DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz değişiklik kaydı yok.",ephemeral=True)
        await interaction.response.send_message("Sunucu değişiklikleri\n"+"\n".join(f"#{i} **{t}** · {c} · <@{u}> · {d:%d.%m.%Y}" for i,t,c,u,d in rows),allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="detay",description="Bir değişiklik kaydının açıklamasını göster.")
    async def changelog_detail(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT title,body,category,author_id,created_at FROM server_changelog WHERE id=%s AND guild_id=%s",(kayit_id,interaction.guild_id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Kayıt bulunamadı.",ephemeral=True)
        embed=discord.Embed(title=row[0],description=row[1],color=discord.Color.blurple())
        embed.add_field(name="Kategori",value=row[2]); embed.add_field(name="Ekleyen",value=f"<@{row[3]}>")
        embed.set_footer(text=row[4].strftime("%d.%m.%Y %H:%M"))
        await interaction.response.send_message(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="sil",description="Değişiklik kaydını sil (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def changelog_delete(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM server_changelog WHERE id=%s AND guild_id=%s",(kayit_id,interaction.guild_id))
            changed=cur.rowcount
        await interaction.response.send_message("Kayıt silindi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_collaboration_board(tree,db_cursor)
register_server_changelog(tree,db_cursor)



# ===== INLINE: community_event_reviews.py =====
"""Topluluk etkinlikleri için geri bildirim ve puan arşivi."""
def register_community_event_reviews(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS community_event_reviews(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
                event_title VARCHAR(120) NOT NULL,rating SMALLINT NOT NULL CHECK(rating BETWEEN 1 AND 5),
                comment VARCHAR(700) NOT NULL DEFAULT '',created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS community_event_reviews_feed ON community_event_reviews(guild_id,event_title,created_at DESC);
        """)
    group=app_commands.Group(name="etkinlik_degerlendir",description="Topluluk etkinliklerine puan ve geri bildirim bırak")
    @group.command(name="yaz",description="Katıldığın bir etkinliği değerlendir.")
    async def event_review_add(interaction:discord.Interaction,etkinlik:str,puan:app_commands.Range[int,1,5],yorum:str=""):
        title=" ".join(etkinlik.split()).strip()
        if not title or len(title)>120 or len(yorum)>700: return await interaction.response.send_message("Etkinlik adı 1-120, yorum en fazla 700 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*) FROM community_event_reviews WHERE guild_id=%s AND user_id=%s AND created_at>NOW()-INTERVAL '1 day'",(interaction.guild_id,interaction.user.id))
            if cur.fetchone()[0]>=10: return await interaction.response.send_message("Günde en fazla 10 etkinlik değerlendirebilirsin.",ephemeral=True)
            cur.execute("INSERT INTO community_event_reviews(guild_id,user_id,event_title,rating,comment) VALUES(%s,%s,%s,%s,%s)",(interaction.guild_id,interaction.user.id,title,puan,(yorum or "")[:700]))
        await interaction.response.send_message("Etkinlik değerlendirmen kaydedildi.",ephemeral=True)
    @group.command(name="liste",description="Değerlendirilmiş etkinliklerin ortalama puanlarını göster.")
    async def event_review_list(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT event_title,ROUND(AVG(rating)::numeric,1),COUNT(*) FROM community_event_reviews WHERE guild_id=%s GROUP BY event_title ORDER BY COUNT(*) DESC LIMIT 20",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz etkinlik değerlendirmesi yok.",ephemeral=True)
        await interaction.response.send_message("Etkinlik değerlendirmeleri\n"+"\n".join(f"**{t}** · {avg}/5 · {n} değerlendirme" for t,avg,n in rows),ephemeral=True)
    @group.command(name="yorumlar",description="Bir etkinliğe bırakılan yorumları göster.")
    async def event_review_comments(interaction:discord.Interaction,etkinlik:str):
        title=" ".join(etkinlik.split()).strip()
        if not title or len(title)>120: return await interaction.response.send_message("Etkinlik adı 1-120 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,rating,comment,created_at FROM community_event_reviews WHERE guild_id=%s AND LOWER(event_title)=LOWER(%s) ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,title))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bu etkinlik için yorum yok.",ephemeral=True)
        await interaction.response.send_message(f"**{title}** yorumları\n"+"\n\n".join(f"<@{u}> · {r}/5 · {d:%d.%m.%Y}\n{c or 'Yorum yok'}" for u,r,c,d in rows),ephemeral=True,allowed_mentions=discord.AllowedMentions.none())
    @group.command(name="sildikim",description="Kendi etkinlik değerlendirmeni sil.")
    async def event_review_delete(interaction:discord.Interaction,kayit_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM community_event_reviews WHERE id=%s AND guild_id=%s AND user_id=%s",(kayit_id,interaction.guild_id,interaction.user.id))
            changed=cur.rowcount
        await interaction.response.send_message("Değerlendirme silindi." if changed else "Kayıt bulunamadı.",ephemeral=True)
    tree.add_command(group)
    return True


register_community_event_reviews(tree,db_cursor)



# ===== INLINE: daily_quote.py =====
"""Yönetici tarafından belirlenen günlük topluluk sözü."""
def register_daily_quote(tree,db_cursor):
    with db_cursor() as (_,cur):
        cur.execute("""
            CREATE TABLE IF NOT EXISTS server_daily_quotes(
                id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,creator_id BIGINT NOT NULL,
                quote VARCHAR(700) NOT NULL,author VARCHAR(100) NOT NULL DEFAULT '',
                active BOOLEAN NOT NULL DEFAULT TRUE,created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS server_daily_quotes_feed ON server_daily_quotes(guild_id,active,created_at DESC);
        """)
    group=app_commands.Group(name="gunun_sozu",description="Sunucu için günlük söz seç ve görüntüle")
    @group.command(name="ekle",description="Yeni bir günlük söz ekle (Sunucuyu Yönet yetkisi).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def quote_set(interaction:discord.Interaction,soz:str,yazar:str=""):
        quote=soz.strip()
        if not quote or len(quote)>700 or len(yazar)>100: return await interaction.response.send_message("Söz 1-700 karakter, yazar en fazla 100 karakter olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE server_daily_quotes SET active=FALSE WHERE guild_id=%s",(interaction.guild_id,))
            cur.execute("INSERT INTO server_daily_quotes(guild_id,creator_id,quote,author) VALUES(%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,quote,(yazar or "")[:100]))
            qid=cur.fetchone()[0]
        await interaction.response.send_message(f"Günün sözü güncellendi. No: {qid}")
    @group.command(name="goster",description="Sunucunun günün sözünü görüntüle.")
    async def quote_show(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT quote,author,created_at FROM server_daily_quotes WHERE guild_id=%s AND active=TRUE ORDER BY created_at DESC LIMIT 1",(interaction.guild_id,))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("Henüz günün sözü belirlenmemiş.",ephemeral=True)
        embed=discord.Embed(description=f"“{row[0]}”",color=discord.Color.gold())
        if row[1]: embed.set_author(name=row[1])
        embed.set_footer(text=f"Paylaşım tarihi: {row[2]:%d.%m.%Y}")
        await interaction.response.send_message(embed=embed)
    @group.command(name="gecmis",description="Önceki günlük sözleri listele.")
    async def quote_history(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,quote,author,created_at FROM server_daily_quotes WHERE guild_id=%s ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Söz arşivi boş.",ephemeral=True)
        await interaction.response.send_message("Günlük söz arşivi\n"+"\n".join(f"#{i} “{q[:180]}”"+(f" — {a}" if a else "")+f" · {d:%d.%m.%Y}" for i,q,a,d in rows),ephemeral=True)
    tree.add_command(group)
    return True


register_daily_quote(tree,db_cursor)



# ===== INLINE: server_quick_tools.py =====
"""Küçük sunucu yardımcı komutları."""
def register_server_quick_tools(tree,db_cursor):
    group=app_commands.Group(name="sunucu_araclari",description="Sunucu için hızlı yardımcı araçlar")
    @group.command(name="kanallar",description="Sunucudaki metin ve ses kanalı sayılarını göster.")
    async def channel_counts(interaction:discord.Interaction):
        text_count=sum(1 for c in interaction.guild.channels if isinstance(c,discord.TextChannel))
        voice_count=sum(1 for c in interaction.guild.channels if isinstance(c,(discord.VoiceChannel,discord.StageChannel)))
        category_count=sum(1 for c in interaction.guild.channels if isinstance(c,discord.CategoryChannel))
        embed=discord.Embed(title=f"{interaction.guild.name} — kanal özeti",color=discord.Color.blurple())
        embed.add_field(name="Metin kanalı",value=str(text_count)); embed.add_field(name="Ses kanalı",value=str(voice_count))
        embed.add_field(name="Kategori",value=str(category_count)); embed.add_field(name="Toplam",value=str(len(interaction.guild.channels)))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="roller",description="Sunucudaki rol sayısını ve en yüksek rolünü göster.")
    async def role_counts(interaction:discord.Interaction):
        roles=[r for r in interaction.guild.roles if not r.is_default()]
        embed=discord.Embed(title="Rol özeti",color=discord.Color.blurple())
        embed.add_field(name="Toplam rol",value=str(len(roles)))
        embed.add_field(name="En yüksek rol",value=interaction.guild.roles[-1].name if roles else "Yok")
        await interaction.response.send_message(embed=embed,ephemeral=True)
    tree.add_command(group)
    return True


register_server_quick_tools(tree,db_cursor)


# ===== INLINE: welcome_system.py =====
"""Configurable welcome and farewell announcements."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ws_config(guild_id BIGINT PRIMARY KEY,welcome_channel_id BIGINT,farewell_channel_id BIGINT,welcome_enabled BOOLEAN NOT NULL DEFAULT FALSE,farewell_enabled BOOLEAN NOT NULL DEFAULT FALSE,welcome_text TEXT NOT NULL DEFAULT 'Hoş geldin {user}!',farewell_text TEXT NOT NULL DEFAULT 'Görüşürüz {user}.');
CREATE TABLE IF NOT EXISTS ws_join_history(guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),PRIMARY KEY(guild_id,user_id));
"""
def register_welcome_system(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    @_client_listen("on_member_join")
    async def _welcome_member(member):
        with db_cursor() as (_,cur):
            cur.execute("SELECT welcome_channel_id,welcome_enabled,welcome_text FROM ws_config WHERE guild_id=%s",(member.guild.id,))
            config=cur.fetchone()
            cur.execute("INSERT INTO ws_join_history(guild_id,user_id) VALUES(%s,%s) ON CONFLICT(guild_id,user_id) DO UPDATE SET joined_at=NOW()",(member.guild.id,member.id))
        if not config or not config[1] or not config[0]: return
        channel=client.get_channel(config[0])
        if channel is None: return
        message=(config[2] or "Hoş geldin {user}!").replace("{user}",member.mention).replace("{server}",member.guild.name[:100]).replace("{count}",str(member.guild.member_count or 0))
        embed=discord.Embed(description=message[:1800],color=discord.Color.green())
        embed.set_thumbnail(url=member.display_avatar.url)
        try: await channel.send(embed=embed,allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
        except (discord.Forbidden,discord.HTTPException): pass
    @_client_listen("on_member_remove")
    async def _farewell_member(member):
        with db_cursor() as (_,cur):
            cur.execute("SELECT farewell_channel_id,farewell_enabled,farewell_text FROM ws_config WHERE guild_id=%s",(member.guild.id,))
            config=cur.fetchone()
        if not config or not config[1] or not config[0]: return
        channel=client.get_channel(config[0])
        if channel is None: return
        message=(config[2] or "Görüşürüz {user}.").replace("{user}",member.display_name[:80]).replace("{server}",member.guild.name[:100]).replace("{count}",str(member.guild.member_count or 0))
        try: await channel.send(message,allowed_mentions=discord.AllowedMentions.none())
        except (discord.Forbidden,discord.HTTPException): pass
    return True
def set_welcome_config(db_cursor,guild_id,channel_id,enabled,message=None):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO ws_config(guild_id,welcome_channel_id,welcome_enabled,welcome_text) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id) DO UPDATE SET welcome_channel_id=EXCLUDED.welcome_channel_id,welcome_enabled=EXCLUDED.welcome_enabled,welcome_text=EXCLUDED.welcome_text",(guild_id,channel_id,bool(enabled),(message or "Hoş geldin {user}!")[:1800]))
def set_farewell_config(db_cursor,guild_id,channel_id,enabled,message=None):
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO ws_config(guild_id,farewell_channel_id,farewell_enabled,farewell_text) VALUES(%s,%s,%s,%s) ON CONFLICT(guild_id) DO UPDATE SET farewell_channel_id=EXCLUDED.farewell_channel_id,farewell_enabled=EXCLUDED.farewell_enabled,farewell_text=EXCLUDED.farewell_text",(guild_id,channel_id,bool(enabled),(message or "Görüşürüz {user}.")[:1800]))
def get_welcome_config(db_cursor,guild_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT welcome_channel_id,farewell_channel_id,welcome_enabled,farewell_enabled,welcome_text,farewell_text FROM ws_config WHERE guild_id=%s",(guild_id,))
        return cur.fetchone()


# ============================================================
# MODULER OZELLIKLERIN TEK DOSYADAN KAYDI
# ============================================================

# Temel komut gruplari once kaydedilir.
register_achievement_commands(tree, client, db_cursor)
register_personal_hub(tree, client, db_cursor)
register_community_events(tree, client, db_cursor)
register_member_tools(tree, client, db_cursor)
register_game_center(tree, client, db_cursor)
register_server_insights(tree, client, db_cursor)
register_member_collection(tree, client, db_cursor)
register_custom_roles(tree, client, db_cursor)
register_server_templates(tree, client, db_cursor)
register_voice_rewards(tree, client, db_cursor)
register_creator_market(tree, client, db_cursor)
register_community_reputation(tree, client, db_cursor)

# Mevcut komut gruplarinin alt ozellikleri.
register_event_rsvp(tree, client, db_cursor)
register_poll_admin(tree, client, db_cursor)
register_market_tools(tree, client, db_cursor)
register_voice_cards(tree, client, db_cursor)
register_daily_quests(tree, client, db_cursor)
register_server_dashboard(tree, client, db_cursor)
register_game_extensions(tree, client, db_cursor)
register_analytics_extensions(tree, client, db_cursor)
register_economy_extensions(tree, client, db_cursor)
register_event_tools_extensions(tree, client, db_cursor)
register_archive_extensions(tree, client, db_cursor)
register_member_preferences(tree, client, db_cursor)
register_role_panels(tree, client, db_cursor)
register_server_faq(tree, client, db_cursor)
register_server_resources(tree, client, db_cursor)
register_member_notifications(tree, client, db_cursor)
register_event_attendance(tree, client, db_cursor)
register_member_badges(tree, client, db_cursor)
register_community_clubs(tree, client, db_cursor)
register_event_waitlist(tree, client, db_cursor)
register_member_gallery(tree, client, db_cursor)
register_member_favorites(tree, client, db_cursor)
register_member_challenges(tree, client, db_cursor)

# Arka plan gorevleri ve servisler.
ensure_server_config_schema = ensure_schema
ensure_server_config_schema(db_cursor)
register_background_automation(client, db_cursor)
register_poll_scheduler(client, db_cursor)
register_birthday_announcer(client, db_cursor)
register_guild_digest(client, db_cursor)
register_welcome_system(client, db_cursor)
register_member_milestones(client, db_cursor)
register_automation_engine(client, db_cursor)
register_community_reactions(client, db_cursor)
register_member_streaks(client, db_cursor)
register_observability(client, db_cursor)
register_maintenance(client, db_cursor)
register_command_audit(client, db_cursor)
register_app_error_handler(tree)
attach_metrics(client)

# Tek dosya kullaniminda da yardimci API'ler global alanda kalir.
translate = translate
create_guild_backup = create_guild_backup
serialize_backup = serialize_backup
parse_backup = parse_backup
restore_guild_backup = restore_guild_backup

keep_alive()

if __name__ == "__main__":
    if not DISCORD_TOKEN:
        print("HATA: Discord Token bulunamadi!")
    else:
        print("Bot baslatiliyor, 8 saniye bekleniyor (rate limit onlemi)...")
        time.sleep(8)
        client.run(DISCORD_TOKEN)
