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
