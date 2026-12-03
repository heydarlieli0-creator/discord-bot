"""Extra marketplace tools attached to the existing market command group."""
import discord
from discord import app_commands
def register_market_tools(tree,client,db_cursor):
    group=tree.get_command("pazar")
    if group is None: raise RuntimeError("pazar komut grubu bulunamadı")
    @group.command(name="ilan_duzenle",description="Kendi ilanının açıklamasını ve fiyatını değiştir.")
    async def edit_listing(interaction:discord.Interaction,ilan_id:int,aciklama:str,fiyat:app_commands.Range[int,0,1000000]):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE cm_listings SET description=%s,price=%s WHERE id=%s AND guild_id=%s AND seller_id=%s AND active=TRUE RETURNING title",(aciklama[:800],fiyat,ilan_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message(f"{row[0]} ilanı güncellendi." if row else "Aktif ilan bulunamadı.",ephemeral=True)
    @group.command(name="ilanim_sil",description="Kendi ilanını kalıcı olarak sil.")
    async def delete_listing(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("DELETE FROM cm_listings WHERE id=%s AND guild_id=%s AND seller_id=%s RETURNING id",(ilan_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("İlan silindi." if row else "İlan bulunamadı.",ephemeral=True)
    @group.command(name="teklif_iptal",description="Gönderdiğin bekleyen teklifi iptal et.")
    async def cancel_offer(interaction:discord.Interaction,teklif_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE cm_orders SET status='cancelled' WHERE id=%s AND buyer_id=%s AND status='requested' RETURNING id",(teklif_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Teklif iptal edildi." if row else "Bekleyen teklif bulunamadı.",ephemeral=True)
    @group.command(name="ilan_detay",description="Bir ilan hakkında ayrıntı göster.")
    async def listing_detail(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT seller_id,title,description,price,active,created_at FROM cm_listings WHERE id=%s AND guild_id=%s",(ilan_id,interaction.guild_id))
            row=cur.fetchone()
        if not row: return await interaction.response.send_message("İlan bulunamadı.",ephemeral=True)
        seller,title,description,price,active,created=row
        embed=discord.Embed(title=title,description=description,color=discord.Color.green() if active else discord.Color.greyple())
        embed.add_field(name="Fiyat",value=f"{price} jeton")
        embed.add_field(name="Satıcı",value=f"<@{seller}>")
        embed.add_field(name="Durum",value="Aktif" if active else "Kapalı")
        embed.add_field(name="Tarih",value=discord.utils.format_dt(created,style="D"))
        await interaction.response.send_message(embed=embed,ephemeral=True)
    return True
