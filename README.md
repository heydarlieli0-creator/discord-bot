# Swenaxin Discord Bot (2.0)

Eski 31.000+ satırlık tek dosyalık (`bot_app.py`) yapı yerine temiz, modüler ve bakımı kolay **Swenaxin 2.0** mimarisi.

## Proje Yapısı

```text
main.py                    # Render health endpoint (Flask) + dayanıklı Discord başlatıcı (429 backoff)
swenax/
  config.py                # Ortam değişkeni okuma ve doğrulama
  database.py              # PostgreSQL connection pool ve şema migrasyonları
  bot.py                   # Bot yaşam döngüsü, cog yükleme ve hata loglama
  cogs/
    core.py                # /help, /ping, /sunucu, /avatar
    progression.py         # XP / seviye sistemi, /seviye, /siralama
    voice.py               # Ses süresi takibi, /ses, /sesıralama
    economy.py             # Cüzdan ve transferler, /bakiye, /gunluk, /gonder, /parasıralama
    games.py               # /yazitura, /tas_kagit_makas, /sayi_tahmin
    community.py           # /anket
    ai.py                  # Google Gemini asistanı (/ask)
tests/
  test_bot_structure.py    # Yapı, konfigürasyon ve komut kayıt testleri
.github/workflows/
  full-bot-audit.yml       # Her push ve PR için derleme, test, komut ve PostgreSQL kontrolü
```

## Kurulum ve Çalıştırma

```bash
python -m pip install -r requirements.txt
cp .env.example .env  # Değişkenleri doldurun
python main.py
```

### Ortam Değişkenleri

Tüm değişkenler [.env.example](.env.example) dosyasında listelenmiştir.

- `Discord_Token` (veya `DISCORD_TOKEN`) — **Zorunlu**
- `DATABASE_URL` — **Zorunlu** (PostgreSQL / Aiven)
- `GEMINI_API_KEY` — `/ask` komutu için
- `GEMINI_MODEL` — Varsayılan: `gemini-2.5-flash`
- `SEVIYE_KANAL_ID` — Seviye atlama mesajlarının gönderileceği kanal (opsiyonel)
- `SYNC_COMMANDS` — Varsayılan: `true` (sık restartlarda 429 önlemek için `false` yapılabilir)
- `SYNC_GUILD_ID` — Sadece tek sunucuya hızlı sync yapmak için (opsiyonel)
- `PORT` — Render health endpoint portu (varsayılan: `8080`)

## Branch / Geliştirme Akışı

`main` dalına doğrudan geliştirme yapmak yerine yeni değişiklikler ayrı bir branch üzerinde hazırlanır, GitHub Actions (`Swenaxin modular audit`) PR üzerinde otomatik çalışır ve testler geçtikten sonra `main` dalına birleştirilir.

> Not: Eski tek dosyalık `bot_app.py` gerekirse Git geçmişinden (`git show b5c85af^:bot_app.py`) incelenebilir.
