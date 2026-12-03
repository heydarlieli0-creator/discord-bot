"""Additional analytics commands attached to the existing statistics group."""
import discord
def register_analytics_extensions(tree,client,db_cursor):
    group=tree.get_command("istatistik")
    if group is None: raise RuntimeError("istatistik grubu bulunamadı")
    @group.command(name="haftalik",description="Son yedi günün günlük mesaj grafiğini göster.")
    async def weekly(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT day,message_count FROM si_message_daily WHERE guild_id=%s AND user_id=%s AND day>=CURRENT_DATE-6 ORDER BY day",(interaction.guild_id,target.id))
            rows=cur.fetchall()
        values={day:count for day,count in rows}
        from datetime import date,timedelta
        days=[date.today()-timedelta(days=offset) for offset in range(6,-1,-1)]
        maximum=max([values.get(day,0) for day in days]+[1])
        lines=[]
        for day in days:
            count=values.get(day,0); bar="█"*round(count/maximum*12)
            lines.append(f"{day:%d.%m} {bar or '—'} {count}")
        embed=discord.Embed(title=f"📊 {target.display_name} haftalık aktivite",description="\n".join(lines),color=discord.Color.blurple())
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ekonomi",description="Sunucunun ekonomi dağılımını göster.")
    async def economy(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COALESCE(SUM(coins),0),COALESCE(AVG(coins),0),COALESCE(MAX(coins),0) FROM hub_wallets WHERE guild_id=%s",(interaction.guild_id,))
            users,total,average,maximum=cur.fetchone()
        embed=discord.Embed(title="💰 Ekonomi raporu",color=discord.Color.gold())
        embed.add_field(name="Cüzdan",value=str(users))
        embed.add_field(name="Toplam jeton",value=f"{total:,}".replace(",","."))
        embed.add_field(name="Ortalama",value=f"{average:,.1f}".replace(",","." ))
        embed.add_field(name="En yüksek bakiye",value=f"{maximum:,}".replace(",","."))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="itibar",description="Sunucunun itibar dağılımını göster.")
    async def reputation(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT COUNT(*),COALESCE(SUM(points),0),COALESCE(AVG(points),0) FROM rep_points WHERE guild_id=%s",(interaction.guild_id,))
            users,total,average=cur.fetchone()
        await interaction.response.send_message(f"🌟 İtibar raporu\nÜye: {users}\nToplam puan: {total}\nOrtalama: {average:.1f}",ephemeral=True)
    return True
