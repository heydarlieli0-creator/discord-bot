"""Community event tools: polls, suggestions, birthdays and event calendar."""
from __future__ import annotations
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

    polls = app_commands.Group(name="anket", description="Topluluk anketleri")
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
