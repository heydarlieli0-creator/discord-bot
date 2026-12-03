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
