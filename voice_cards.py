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
