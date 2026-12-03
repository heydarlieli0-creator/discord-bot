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
