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

    client.add_listener(on_message,"on_message")
    return True
