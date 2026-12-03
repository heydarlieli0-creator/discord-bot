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
