"""Member data export and deletion controls for optional feature modules."""
import json
import discord
from discord import app_commands
EXPORT_QUERIES={
 "wallet":"SELECT coins,total_earned,daily_at FROM hub_wallets WHERE guild_id=%s AND user_id=%s",
 "inventory":"SELECT item_key,quantity,purchased_at FROM hub_inventory WHERE guild_id=%s AND user_id=%s",
 "profile":"SELECT title,about,color,updated_at FROM hub_profiles WHERE guild_id=%s AND user_id=%s",
 "notes":"SELECT title,body,updated_at FROM mt_notes WHERE guild_id=%s AND user_id=%s",
 "tasks":"SELECT body,done,due_at,created_at FROM mt_tasks WHERE guild_id=%s AND user_id=%s",
 "reminders":"SELECT body,due_at,sent FROM mt_reminders WHERE guild_id=%s AND user_id=%s",
 "bookmarks":"SELECT label,url,created_at FROM mc_bookmarks WHERE guild_id=%s AND user_id=%s",
 "snippets":"SELECT shortcut,body,updated_at FROM mc_snippets WHERE guild_id=%s AND user_id=%s",
 "preferences":"SELECT locale,timezone,notifications,private_profile FROM mp_preferences WHERE guild_id=%s AND user_id=%s",
 "reputation":"SELECT points,received,given FROM rep_points WHERE guild_id=%s AND user_id=%s",
 "voice":"SELECT total_seconds,sessions,last_seen FROM vr_totals WHERE guild_id=%s AND user_id=%s",
}
DELETE_STATEMENTS=(
 "DELETE FROM hub_wallets WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM hub_inventory WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM hub_profiles WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mt_notes WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mt_tasks WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mt_reminders WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mc_bookmarks WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mc_snippets WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mp_preferences WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM rep_gifts WHERE guild_id=%s AND (sender_id=%s OR receiver_id=%s)",
 "DELETE FROM rep_points WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM vr_sessions WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM vr_totals WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM vr_optouts WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM si_message_daily WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM si_voice_daily WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM si_optouts WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM ms_streaks WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM ce_birthdays WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM ce_votes WHERE user_id=%s AND poll_id IN (SELECT id FROM ce_polls WHERE guild_id=%s)",
 "DELETE FROM ce_suggestions WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mn_inbox WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM mb_awards WHERE guild_id=%s AND user_id=%s",
 "DELETE FROM gc_scores WHERE guild_id=%s AND user_id=%s",
)
def export_member_data(db_cursor,guild_id,user_id):
    payload={"guild_id":int(guild_id),"user_id":int(user_id),"data":{}}
    with db_cursor() as (_,cur):
        for key,query in EXPORT_QUERIES.items():
            cur.execute(query,(guild_id,user_id))
            rows=cur.fetchall()
            payload["data"][key]=[list(row) for row in rows] if key in {"inventory","notes","tasks","reminders","bookmarks","snippets"} else (list(rows[0]) if rows else None)
    return payload
def delete_member_data(db_cursor,guild_id,user_id):
    deleted={}
    with db_cursor() as (_,cur):
        for index,statement in enumerate(DELETE_STATEMENTS):
            if "rep_gifts" in statement:
                cur.execute(statement,(guild_id,user_id,user_id))
            elif "ce_votes" in statement:
                cur.execute(statement,(user_id,guild_id))
            else:
                cur.execute(statement,(guild_id,user_id))
            deleted[str(index)]=cur.rowcount
    return deleted
def register_data_privacy(tree,client,db_cursor):
    group=tree.get_command("arsivim")
    if group is None: raise RuntimeError("arsivim grubu bulunamadı")
    @group.command(name="verilerim",description="Bu sunucuda özellik modüllerinde saklanan verilerini dışa aktar.")
    async def export_data(interaction:discord.Interaction):
        payload=export_member_data(db_cursor,interaction.guild_id or 0,interaction.user.id)
        text=json.dumps(payload,ensure_ascii=False,default=str,indent=2)
        file=discord.File(fp=__import__("io").BytesIO(text.encode("utf-8")),filename="verilerim.json")
        await interaction.response.send_message("Kişisel verilerinin dışa aktarımı hazır.",file=file,ephemeral=True)
    @group.command(name="verilerimi_sil",description="Özellik modüllerindeki kişisel verilerini sil.")
    async def delete_data(interaction:discord.Interaction,onay:str):
        if onay.casefold()!="sil": return await interaction.response.send_message("Onaylamak için onay alanına sil yaz.",ephemeral=True)
        deleted=delete_member_data(db_cursor,interaction.guild_id or 0,interaction.user.id)
        await interaction.response.send_message("Kişisel verilerin bu sunucudaki desteklenen özellik tablolarından silindi.",ephemeral=True)
    return True
