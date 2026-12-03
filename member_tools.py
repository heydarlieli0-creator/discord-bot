"""Member productivity features: reminders, personal notes, task lists and feedback."""
from __future__ import annotations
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
