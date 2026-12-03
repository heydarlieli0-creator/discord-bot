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
    @client.listen("on_message")
    async def _quest_message(message):
        if message.guild and not message.author.bot:
            add_progress(db_cursor,message.guild.id,message.author.id,"chat_20",1)
            add_progress(db_cursor,message.guild.id,message.author.id,"chat_50",1)
            add_progress(db_cursor,message.guild.id,message.author.id,"weekly_100",1)
    return True
