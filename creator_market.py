"""Community marketplace: member listings, safe trade requests and history."""
import discord
from discord import app_commands
DDL="""
CREATE TABLE IF NOT EXISTS cm_listings(id BIGSERIAL PRIMARY KEY,guild_id BIGINT NOT NULL,seller_id BIGINT NOT NULL,title TEXT NOT NULL,description TEXT NOT NULL,price BIGINT NOT NULL CHECK(price>=0),active BOOLEAN NOT NULL DEFAULT TRUE,created_at TIMESTAMPTZ DEFAULT NOW());
CREATE TABLE IF NOT EXISTS cm_orders(id BIGSERIAL PRIMARY KEY,listing_id BIGINT NOT NULL REFERENCES cm_listings(id),buyer_id BIGINT NOT NULL,seller_id BIGINT NOT NULL,status TEXT NOT NULL DEFAULT 'requested',created_at TIMESTAMPTZ DEFAULT NOW());
CREATE INDEX IF NOT EXISTS cm_active_listings ON cm_listings(guild_id,active,created_at DESC);
CREATE INDEX IF NOT EXISTS cm_orders_buyer ON cm_orders(buyer_id,status);
"""
def register_creator_market(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="pazar",description="Topluluk içi sanal ürün ilan panosu")
    @group.command(name="ilan_ac",description="Sanal ürün veya hizmet ilanı oluştur.")
    async def create(interaction:discord.Interaction,baslik:str,aciklama:str,fiyat:app_commands.Range[int,0,1000000]):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO cm_listings(guild_id,seller_id,title,description,price) VALUES(%s,%s,%s,%s,%s) RETURNING id",(interaction.guild_id,interaction.user.id,baslik[:100],aciklama[:800],fiyat))
            lid=cur.fetchone()[0]
        await interaction.response.send_message(f"İlanın açıldı: #{lid}",ephemeral=True)
    @group.command(name="ilanlar",description="Aktif ilanları göster.")
    async def browse(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,seller_id,title,description,price FROM cm_listings WHERE guild_id=%s AND active=TRUE ORDER BY created_at DESC LIMIT 15",(interaction.guild_id,))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Aktif ilan yok.",ephemeral=True)
        embed=discord.Embed(title="🛒 Topluluk pazarı",color=discord.Color.green())
        for lid,seller,title,desc,price in rows:
            embed.add_field(name=f"#{lid} · {title} · {price} jeton",value=f"{desc}\nSatıcı: <@{seller}>",inline=False)
        await interaction.response.send_message(embed=embed,ephemeral=True)
    @group.command(name="ilanim",description="Kendi ilanlarını listeler.")
    async def mine(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,title,price,active FROM cm_listings WHERE guild_id=%s AND seller_id=%s ORDER BY id DESC LIMIT 20",(interaction.guild_id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("İlanın yok.",ephemeral=True)
        await interaction.response.send_message("\n".join(f"#{i} {t} · {p} jeton · {'aktif' if a else 'kapalı'}" for i,t,p,a in rows),ephemeral=True)
    @group.command(name="ilan_kapat",description="Kendi ilanını kapat.")
    async def close(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("UPDATE cm_listings SET active=FALSE WHERE id=%s AND guild_id=%s AND seller_id=%s AND active=TRUE RETURNING id",(ilan_id,interaction.guild_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("İlan kapatıldı." if row else "Aktif ilan bulunamadı.",ephemeral=True)
    @group.command(name="teklif",description="Bir ilan için satıcıya teklif isteği gönder.")
    async def offer(interaction:discord.Interaction,ilan_id:int):
        with db_cursor() as (_,cur):
            cur.execute("SELECT seller_id,title,active FROM cm_listings WHERE id=%s AND guild_id=%s",(ilan_id,interaction.guild_id))
            listing=cur.fetchone()
            if not listing or not listing[2]: return await interaction.response.send_message("Aktif ilan bulunamadı.",ephemeral=True)
            if listing[0]==interaction.user.id: return await interaction.response.send_message("Kendi ilanına teklif veremezsin.",ephemeral=True)
            cur.execute("INSERT INTO cm_orders(listing_id,buyer_id,seller_id) VALUES(%s,%s,%s) RETURNING id",(ilan_id,interaction.user.id,listing[0]))
            oid=cur.fetchone()[0]
        await interaction.response.send_message(f"Teklif isteğin #{oid} olarak kaydedildi. Satıcıyla sunucu kuralları içinde iletişime geç.",ephemeral=True)
    @group.command(name="tekliflerim",description="Gelen ve gönderilen teklif isteklerini göster.")
    async def offers(interaction:discord.Interaction):
        with db_cursor() as (_,cur):
            cur.execute("SELECT id,listing_id,buyer_id,seller_id,status FROM cm_orders WHERE buyer_id=%s OR seller_id=%s ORDER BY id DESC LIMIT 20",(interaction.user.id,interaction.user.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Teklif isteği yok.",ephemeral=True)
        lines=[f"#{i} ilan:{lid} alıcı:<@{buyer}> satıcı:<@{seller}> durum:{status}" for i,lid,buyer,seller,status in rows]
        await interaction.response.send_message("\n".join(lines),ephemeral=True)
    @group.command(name="teklif_durum",description="Teklif isteğini kabul et veya reddet.")
    async def offer_status(interaction:discord.Interaction,teklif_id:int,durum:str):
        if durum not in {"accepted","rejected"}: return await interaction.response.send_message("Durum accepted veya rejected olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("UPDATE cm_orders SET status=%s WHERE id=%s AND seller_id=%s AND status='requested' RETURNING id",(durum,teklif_id,interaction.user.id))
            row=cur.fetchone()
        await interaction.response.send_message("Teklif durumu güncellendi." if row else "Teklif bulunamadı veya sana ait değil.",ephemeral=True)
    tree.add_command(group)
    return True
