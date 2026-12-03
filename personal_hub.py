"""Kisisel topluluk merkezi: ekonomi, gunluk odul, dukkan ve profil unvanlari.
Bu modul mevcut db_cursor context manager'i ile PostgreSQL kullanir.
"""
from __future__ import annotations

import random
from datetime import datetime, timezone
import discord
from discord import app_commands


SCHEMA = """
CREATE TABLE IF NOT EXISTS hub_wallets (
    guild_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    coins BIGINT NOT NULL DEFAULT 0 CHECK (coins >= 0),
    total_earned BIGINT NOT NULL DEFAULT 0,
    daily_at TIMESTAMPTZ,
    PRIMARY KEY (guild_id, user_id)
);
CREATE TABLE IF NOT EXISTS hub_items (
    guild_id BIGINT NOT NULL,
    item_key TEXT NOT NULL,
    title TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    price BIGINT NOT NULL CHECK (price >= 0),
    role_id BIGINT,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (guild_id, item_key)
);
CREATE TABLE IF NOT EXISTS hub_inventory (
    guild_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    item_key TEXT NOT NULL,
    quantity INTEGER NOT NULL DEFAULT 1 CHECK (quantity > 0),
    purchased_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (guild_id, user_id, item_key)
);
CREATE TABLE IF NOT EXISTS hub_profiles (
    guild_id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    title TEXT NOT NULL DEFAULT '',
    about TEXT NOT NULL DEFAULT '',
    color TEXT NOT NULL DEFAULT 'default',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (guild_id, user_id)
);
CREATE TABLE IF NOT EXISTS hub_transfers (
    id BIGSERIAL PRIMARY KEY,
    guild_id BIGINT NOT NULL,
    sender_id BIGINT NOT NULL,
    receiver_id BIGINT NOT NULL,
    amount BIGINT NOT NULL CHECK (amount > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS idx_hub_wallet_rank ON hub_wallets(guild_id, coins DESC);
CREATE INDEX IF NOT EXISTS idx_hub_inventory_user ON hub_inventory(guild_id, user_id);
"""


def _ensure(db_cursor):
    with db_cursor() as (_, cur):
        cur.execute(SCHEMA)


def _money(value):
    return f"{int(value):,}".replace(",", ".")


def _wallet(db_cursor, guild_id, user_id):
    with db_cursor() as (_, cur):
        cur.execute(
            "INSERT INTO hub_wallets(guild_id,user_id) VALUES(%s,%s) "
            "ON CONFLICT DO NOTHING", (guild_id, user_id)
        )
        cur.execute(
            "SELECT coins,total_earned,daily_at FROM hub_wallets "
            "WHERE guild_id=%s AND user_id=%s", (guild_id, user_id)
        )
        return cur.fetchone()


def register_personal_hub(tree, client, db_cursor):
    _ensure(db_cursor)

    @tree.command(name="cuzdan", description="Sunucu içindeki jeton bakiyeni gösterir.")
    async def cuzdan(interaction: discord.Interaction):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        row = _wallet(db_cursor, interaction.guild_id, interaction.user.id)
        await interaction.response.send_message(
            f"💰 **{interaction.user.display_name}**\nBakiye: **{_money(row[0])}** jeton\n"
            f"Toplam kazanılan: {_money(row[1])} jeton", ephemeral=True
        )

    @tree.command(name="gunluk", description="24 saatte bir günlük jeton ödülünü al.")
    async def gunluk(interaction: discord.Interaction):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        _wallet(db_cursor, interaction.guild_id, interaction.user.id)
        with db_cursor() as (_, cur):
            cur.execute(
                "UPDATE hub_wallets SET coins=coins+100,total_earned=total_earned+100,daily_at=NOW() "
                "WHERE guild_id=%s AND user_id=%s AND (daily_at IS NULL OR daily_at < NOW()-INTERVAL '24 hours') "
                "RETURNING coins", (interaction.guild_id, interaction.user.id)
            )
            result = cur.fetchone()
        if not result:
            return await interaction.response.send_message("Günlük ödülünü zaten aldın. 24 saat dolunca tekrar dene.", ephemeral=True)
        await interaction.response.send_message(
            f"🎁 100 jeton kazandın! Yeni bakiyen: **{_money(result[0])}**", ephemeral=True
        )

    @tree.command(name="dukkan", description="Sunucu jeton dükkanındaki ürünleri gösterir.")
    async def dukkan(interaction: discord.Interaction):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        with db_cursor() as (_, cur):
            cur.execute(
                "SELECT item_key,title,description,price FROM hub_items "
                "WHERE guild_id=%s AND active=TRUE ORDER BY price ASC LIMIT 20",
                (interaction.guild_id,)
            )
            rows = cur.fetchall()
        if not rows:
            return await interaction.response.send_message("Dükkan henüz boş. Yönetici ürün ekleyebilir.", ephemeral=True)
        embed = discord.Embed(title="🛍️ Sunucu Dükkanı", color=discord.Color.blurple())
        for key, title, desc, price in rows:
            embed.add_field(name=f"{title} · {_money(price)} jeton", value=f"{desc or 'Açıklama yok'}\nÜrün kodu: `{key}`", inline=False)
        await interaction.response.send_message(embed=embed, ephemeral=True)

    @tree.command(name="urunekle", description="Dükkana yeni ürün ekler (Yönetici).")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def urunekle(interaction: discord.Interaction, kod: str, ad: str, fiyat: app_commands.Range[int, 1, 100000000], aciklama: str = ""):
        kod = kod.strip().lower()
        if not kod.replace("_", "").replace("-", "").isalnum() or len(kod) > 32:
            return await interaction.response.send_message("Ürün kodu harf, rakam, tire veya alt çizgi içermeli (en fazla 32 karakter).", ephemeral=True)
        with db_cursor() as (_, cur):
            cur.execute(
                "INSERT INTO hub_items(guild_id,item_key,title,description,price) VALUES(%s,%s,%s,%s,%s) "
                "ON CONFLICT(guild_id,item_key) DO UPDATE SET title=EXCLUDED.title,description=EXCLUDED.description,price=EXCLUDED.price,active=TRUE",
                (interaction.guild_id, kod, ad[:80], aciklama[:300], fiyat)
            )
        await interaction.response.send_message(f"✅ **{ad[:80]}** dükkana eklendi.", ephemeral=True)

    @tree.command(name="satinal", description="Dükkandaki bir ürünü jetonla satın alır.")
    async def satinal(interaction: discord.Interaction, urun_kodu: str):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        _wallet(db_cursor, interaction.guild_id, interaction.user.id)
        with db_cursor() as (_, cur):
            cur.execute(
                "SELECT price,title FROM hub_items WHERE guild_id=%s AND item_key=%s AND active=TRUE",
                (interaction.guild_id, urun_kodu.lower())
            )
            item = cur.fetchone()
            if not item:
                return await interaction.response.send_message("Bu ürün bulunamadı.", ephemeral=True)
            price, title = item
            cur.execute(
                "UPDATE hub_wallets SET coins=coins-%s WHERE guild_id=%s AND user_id=%s AND coins >= %s RETURNING coins",
                (price, interaction.guild_id, interaction.user.id, price)
            )
            balance = cur.fetchone()
            if not balance:
                return await interaction.response.send_message("Bu ürünü almak için yeterli jetonun yok.", ephemeral=True)
            cur.execute(
                "INSERT INTO hub_inventory(guild_id,user_id,item_key) VALUES(%s,%s,%s) "
                "ON CONFLICT(guild_id,user_id,item_key) DO UPDATE SET quantity=hub_inventory.quantity+1,purchased_at=NOW()",
                (interaction.guild_id, interaction.user.id, urun_kodu.lower())
            )
        await interaction.response.send_message(f"🛒 **{title}** satın alındı. Kalan bakiye: {_money(balance[0])}", ephemeral=True)

    @tree.command(name="envanter", description="Satın aldığın sunucu ürünlerini listeler.")
    async def envanter(interaction: discord.Interaction, uye: discord.Member = None):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        target = uye or interaction.user
        with db_cursor() as (_, cur):
            cur.execute(
                "SELECT i.item_key,h.title,i.quantity FROM hub_inventory i "
                "LEFT JOIN hub_items h ON h.guild_id=i.guild_id AND h.item_key=i.item_key "
                "WHERE i.guild_id=%s AND i.user_id=%s ORDER BY i.purchased_at DESC LIMIT 25",
                (interaction.guild_id, target.id)
            )
            rows = cur.fetchall()
        if not rows:
            return await interaction.response.send_message(f"{target.display_name} için envanter boş.", ephemeral=True)
        lines = [f"• **{title or key}** × {qty}" for key, title, qty in rows]
        await interaction.response.send_message(f"🎒 **{target.display_name} envanteri**\n" + "\n".join(lines), ephemeral=True)

    @tree.command(name="jetongonder", description="Başka bir üyeye jeton gönderir.")
    async def jetongonder(interaction: discord.Interaction, uye: discord.Member, miktar: app_commands.Range[int, 1, 1000000]):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        if uye.bot or uye.id == interaction.user.id:
            return await interaction.response.send_message("Kendine veya botlara jeton gönderemezsin.", ephemeral=True)
        _wallet(db_cursor, interaction.guild_id, interaction.user.id)
        _wallet(db_cursor, interaction.guild_id, uye.id)
        with db_cursor() as (_, cur):
            cur.execute(
                "UPDATE hub_wallets SET coins=coins-%s WHERE guild_id=%s AND user_id=%s AND coins >= %s RETURNING coins",
                (miktar, interaction.guild_id, interaction.user.id, miktar)
            )
            sender = cur.fetchone()
            if not sender:
                return await interaction.response.send_message("Yeterli jetonun yok.", ephemeral=True)
            cur.execute(
                "UPDATE hub_wallets SET coins=coins+%s,total_earned=total_earned+%s WHERE guild_id=%s AND user_id=%s",
                (miktar, miktar, interaction.guild_id, uye.id)
            )
            cur.execute(
                "INSERT INTO hub_transfers(guild_id,sender_id,receiver_id,amount) VALUES(%s,%s,%s,%s)",
                (interaction.guild_id, interaction.user.id, uye.id, miktar)
            )
        await interaction.response.send_message(f"💸 {uye.mention} kullanıcısına {_money(miktar)} jeton gönderdin.")

    @tree.command(name="jetonsiralama", description="Sunucunun jeton zenginlerini listeler.")
    async def jetonsiralama(interaction: discord.Interaction):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        with db_cursor() as (_, cur):
            cur.execute(
                "SELECT user_id,coins FROM hub_wallets WHERE guild_id=%s ORDER BY coins DESC LIMIT 10",
                (interaction.guild_id,)
            )
            rows = cur.fetchall()
        if not rows:
            return await interaction.response.send_message("Henüz ekonomi verisi yok.", ephemeral=True)
        lines = []
        for pos, (uid, coins) in enumerate(rows, 1):
            member = interaction.guild.get_member(uid)
            name = member.display_name if member else f"Üye {uid}"
            lines.append(f"**{pos}.** {name} — {_money(coins)} jeton")
        embed = discord.Embed(title="🏆 Jeton Sıralaması", description="\n".join(lines), color=discord.Color.gold())
        await interaction.response.send_message(embed=embed)

    @tree.command(name="profilduzenle", description="Profil açıklamanı veya unvanını ayarlar.")
    async def profilduzenle(interaction: discord.Interaction, unvan: str = "", hakkinda: str = ""):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        title = unvan.strip()[:40]
        about = hakkinda.strip()[:180]
        with db_cursor() as (_, cur):
            cur.execute(
                "INSERT INTO hub_profiles(guild_id,user_id,title,about) VALUES(%s,%s,%s,%s) "
                "ON CONFLICT(guild_id,user_id) DO UPDATE SET title=EXCLUDED.title,about=EXCLUDED.about,updated_at=NOW()",
                (interaction.guild_id, interaction.user.id, title, about)
            )
        await interaction.response.send_message("✅ Profilin güncellendi.", ephemeral=True)

    @tree.command(name="profilim", description="Sunucu kişisel profil kartını gösterir.")
    async def profilim(interaction: discord.Interaction, uye: discord.Member = None):
        if not interaction.guild:
            return await interaction.response.send_message("Bu komut sunucuda kullanılabilir.", ephemeral=True)
        target = uye or interaction.user
        wallet = _wallet(db_cursor, interaction.guild_id, target.id)
        with db_cursor() as (_, cur):
            cur.execute(
                "SELECT title,about FROM hub_profiles WHERE guild_id=%s AND user_id=%s",
                (interaction.guild_id, target.id)
            )
            profile = cur.fetchone()
        title, about = profile if profile else ("", "")
        embed = discord.Embed(title=f"👤 {target.display_name}", description=about or "Henüz açıklama eklenmemiş.", color=discord.Color.blurple())
        embed.add_field(name="Unvan", value=title or "Yok", inline=True)
        embed.add_field(name="Jeton", value=_money(wallet[0]), inline=True)
        embed.set_thumbnail(url=target.display_avatar.url)
        embed.set_footer(text=f"Üye ID: {target.id}")
        await interaction.response.send_message(embed=embed)

    @tree.command(name="jetonbonus", description="Sunucu etkinliği için yönetici jeton bonusu verir.")
    @app_commands.checks.has_permissions(manage_guild=True)
    async def jetonbonus(interaction: discord.Interaction, uye: discord.Member, miktar: app_commands.Range[int, 1, 50000], sebep: str = "Etkinlik ödülü"):
        _wallet(db_cursor, interaction.guild_id, uye.id)
        with db_cursor() as (_, cur):
            cur.execute(
                "UPDATE hub_wallets SET coins=coins+%s,total_earned=total_earned+%s WHERE guild_id=%s AND user_id=%s RETURNING coins",
                (miktar, miktar, interaction.guild_id, uye.id)
            )
            balance = cur.fetchone()[0]
        await interaction.response.send_message(f"🎉 {uye.mention} kullanıcısına {_money(miktar)} jeton verildi. Sebep: {sebep[:120]}. Yeni bakiye: {_money(balance)}")

    return True
