"""Configurable non-moderation event automations."""
import discord
DDL="""
CREATE TABLE IF NOT EXISTS ae_rules(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,event_name TEXT NOT NULL,action TEXT NOT NULL,channel_id BIGINT,role_id BIGINT,message TEXT NOT NULL DEFAULT '',enabled BOOLEAN NOT NULL DEFAULT TRUE,created_by BIGINT NOT NULL,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS ae_rules_event ON ae_rules(guild_id,event_name,enabled);
CREATE TABLE IF NOT EXISTS ae_runs(id BIGSERIAL PRIMARY KEY,rule_id BIGINT NOT NULL REFERENCES ae_rules(id) ON DELETE CASCADE,user_id BIGINT,event_at TIMESTAMPTZ DEFAULT NOW(),status TEXT NOT NULL,detail TEXT NOT NULL DEFAULT '');
"""
ALLOWED_EVENTS={"member_join","member_leave","level_up","birthday"}
ALLOWED_ACTIONS={"send_message","add_role"}
def register_automation_engine(client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    async def dispatch(guild_id,event_name,member,extra=None):
        if event_name not in ALLOWED_EVENTS: return
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,action,channel_id,role_id,message FROM ae_rules WHERE guild_id=%s AND event_name=%s AND enabled=TRUE",(guild_id,event_name))
            rules=cur.fetchall()
        for rule_id,action,channel_id,role_id,message in rules:
            status="skipped"; detail=""
            try:
                if action=="send_message" and channel_id:
                    channel=client.get_channel(channel_id)
                    if channel:
                        text=(message or "").replace("{user}",member.mention).replace("{name}",member.display_name[:80]).replace("{server}",member.guild.name[:100])
                        await channel.send(text[:1800],allowed_mentions=discord.AllowedMentions(users=True,roles=False,everyone=False))
                        status="done"
                    else: detail="channel_missing"
                elif action=="add_role" and role_id:
                    role=member.guild.get_role(role_id)
                    me=member.guild.me
                    if role and me and me.guild_permissions.manage_roles and role<me.top_role:
                        await member.add_roles(role,reason=f"Automation rule {rule_id}")
                        status="done"
                    else: detail="role_unavailable_or_hierarchy"
                else: detail="invalid_action_configuration"
            except (discord.Forbidden,discord.HTTPException) as exc:
                status="failed"; detail=type(exc).__name__
            with db_cursor() as (_,cur):
                cur.execute("INSERT INTO ae_runs(rule_id,user_id,status,detail) VALUES(%s,%s,%s,%s)",(rule_id,member.id,status,detail))
    @client.listen("on_member_join")
    async def _auto_join(member): await dispatch(member.guild.id,"member_join",member)
    @client.listen("on_member_remove")
    async def _auto_leave(member): await dispatch(member.guild.id,"member_leave",member)
    client.dispatch_community_automation=dispatch
    return True
def create_rule(db_cursor,guild_id,event_name,action,created_by,message="",channel_id=None,role_id=None):
    if event_name not in ALLOWED_EVENTS: raise ValueError("Olay türü geçersiz.")
    if action not in ALLOWED_ACTIONS: raise ValueError("Eylem türü geçersiz.")
    if action=="send_message" and not channel_id: raise ValueError("Mesaj eylemi için kanal gerekli.")
    if action=="add_role" and not role_id: raise ValueError("Rol eylemi için rol gerekli.")
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO ae_rules(guild_id,event_name,action,channel_id,role_id,message,created_by) VALUES(%s,%s,%s,%s,%s,%s,%s) RETURNING id",(guild_id,event_name,action,channel_id,role_id,str(message)[:1800],created_by))
        return cur.fetchone()[0]
def list_rules(db_cursor,guild_id):
    with db_cursor() as (_,cur):
        cur.execute("SELECT id,event_name,action,channel_id,role_id,enabled,created_at FROM ae_rules WHERE guild_id=%s ORDER BY id DESC",(guild_id,))
        return cur.fetchall()
def toggle_rule(db_cursor,guild_id,rule_id,enabled):
    with db_cursor() as (_,cur):
        cur.execute("UPDATE ae_rules SET enabled=%s WHERE id=%s AND guild_id=%s RETURNING id",(bool(enabled),rule_id,guild_id))
        return cur.fetchone() is not None
def delete_rule(db_cursor,guild_id,rule_id):
    with db_cursor() as (_,cur):
        cur.execute("DELETE FROM ae_rules WHERE id=%s AND guild_id=%s RETURNING id",(rule_id,guild_id))
        return cur.fetchone() is not None
def get_rule_history(db_cursor,guild_id,limit=30):
    limit=max(1,min(100,int(limit)))
    with db_cursor() as (_,cur):
        cur.execute("SELECT r.id,r.event_name,r.action,r.status,r.detail,r.event_at FROM ae_runs r JOIN ae_rules a ON a.id=r.rule_id WHERE a.guild_id=%s ORDER BY r.id DESC LIMIT %s",(guild_id,limit))
        return cur.fetchall()
