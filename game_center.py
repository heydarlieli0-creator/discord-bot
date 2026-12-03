"""Lightweight, safe mini-games with persistent leaderboards."""
from __future__ import annotations
import random
import secrets
from game_question_bank import QUESTIONS as TRIVIA
from game_question_bank_az import QUESTIONS_AZ
from game_question_bank_en import QUESTIONS_EN
import discord
from discord import app_commands

DDL="""
CREATE TABLE IF NOT EXISTS gc_scores(
 guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,game TEXT NOT NULL,
 played INTEGER NOT NULL DEFAULT 0,wins INTEGER NOT NULL DEFAULT 0,points INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(guild_id,user_id,game)
);
CREATE TABLE IF NOT EXISTS gc_sessions(
 token TEXT PRIMARY KEY,guild_id BIGINT NOT NULL,user_id BIGINT NOT NULL,
 game TEXT NOT NULL,payload JSONB NOT NULL,expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS gc_score_rank ON gc_scores(guild_id,game,points DESC);
"""

def register_game_center(tree,client,db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
    group=app_commands.Group(name="oyun",description="Mini oyunlar ve oyun sıralaması")

    def score(guild_id,user_id,game,won,points):
        with db_cursor() as (_,cur):
            cur.execute("INSERT INTO gc_scores(guild_id,user_id,game,played,wins,points) VALUES(%s,%s,%s,1,%s,%s) ON CONFLICT(guild_id,user_id,game) DO UPDATE SET played=gc_scores.played+1,wins=gc_scores.wins+EXCLUDED.wins,points=gc_scores.points+EXCLUDED.points",(guild_id,user_id,game,int(won),points))

    class TriviaView(discord.ui.View):
        def __init__(self,owner_id,question,options,answer):
            super().__init__(timeout=45)
            self.owner_id=owner_id; self.answer=answer; self.done=False
            for i,label in enumerate(options):
                button=discord.ui.Button(label=label,style=discord.ButtonStyle.secondary,row=i//2)
                button.callback=self.callback_for(i)
                self.add_item(button)
        def callback_for(self,index):
            async def callback(interaction):
                if interaction.user.id!=self.owner_id:
                    return await interaction.response.send_message("Bu soruyu başka biri başlattı.",ephemeral=True)
                if self.done: return await interaction.response.send_message("Bu tur tamamlandı.",ephemeral=True)
                self.done=True; won=index==self.answer
                score(interaction.guild_id,interaction.user.id,"trivia",won,10 if won else 0)
                for child in self.children: child.disabled=True
                result="✅ Doğru cevap! 10 puan kazandın." if won else f"❌ Doğru cevap: {self.children[self.answer].label}"
                await interaction.response.edit_message(content=result,view=self)
            return callback
        async def on_timeout(self):
            for child in self.children: child.disabled=True

    @group.command(name="bilgi",description="Genel kültür ve teknoloji sorusu çöz.")
    async def trivia(interaction:discord.Interaction):
        locale=str(interaction.locale).lower().split('-')[0]
        bank=QUESTIONS_AZ if locale=='az' else QUESTIONS_EN if locale=='en' else TRIVIA
        q,opts,answer=random.choice(bank)
        view=TriviaView(interaction.user.id,q,opts,answer)
        await interaction.response.send_message(f"🧠 **Soru:** {q}\n45 saniye içinde cevapla.",view=view,ephemeral=True)

    @group.command(name="sayi",description="1-100 arasındaki sayıyı tahmin et.")
    async def number(interaction:discord.Interaction,tahmin:app_commands.Range[int,1,100]):
        secret=random.randint(1,100)
        won=tahmin==secret
        points=20 if won else 0
        score(interaction.guild_id or 0,interaction.user.id,"number",won,points)
        if won: msg="🎯 Tam isabet! 20 puan kazandın."
        elif tahmin<secret: msg="Daha büyük bir sayı dene. Bu tur için puan verilmedi."
        else: msg="Daha küçük bir sayı dene. Bu tur için puan verilmedi."
        await interaction.response.send_message(msg,ephemeral=True)

    @group.command(name="tas_kagit_makas",description="Botla taş-kağıt-makas oyna.")
    async def rps(interaction:discord.Interaction,secim:str):
        choices={"taş":"taş","tas":"taş","kağıt":"kağıt","kagit":"kağıt","makas":"makas"}
        user=choices.get(secim.casefold())
        if not user: return await interaction.response.send_message("Taş, kağıt veya makas yaz.",ephemeral=True)
        bot=random.choice(["taş","kağıt","makas"])
        won=user!=bot and (user,bot) in {("taş","makas"),("kağıt","taş"),("makas","kağıt")}
        draw=user==bot
        score(interaction.guild_id or 0,interaction.user.id,"rps",won,5 if won else 1 if draw else 0)
        result="Berabere! 1 puan." if draw else "Kazandın! 5 puan." if won else "Bu turu bot kazandı."
        await interaction.response.send_message(f"Sen: **{user}** · Bot: **{bot}**\n{result}",ephemeral=True)

    @group.command(name="siralama",description="Oyun puanı sıralamasını göster.")
    async def leaderboard(interaction:discord.Interaction,oyun_adi:str="trivia"):
        if oyun_adi not in {"trivia","number","rps"}:
            return await interaction.response.send_message("Oyun adı trivia, number veya rps olmalı.",ephemeral=True)
        with db_cursor() as (_,cur):
            cur.execute("SELECT user_id,points,wins,played FROM gc_scores WHERE guild_id=%s AND game=%s ORDER BY points DESC,wins DESC LIMIT 10",(interaction.guild_id or 0,oyun_adi))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Bu oyunda henüz puan yok.",ephemeral=True)
        lines=[]
        for i,(uid,pts,wins,played) in enumerate(rows,1):
            member=interaction.guild.get_member(uid) if interaction.guild else None
            lines.append(f"**{i}.** {member.display_name if member else uid} — {pts} puan · {wins}/{played} galibiyet")
        await interaction.response.send_message("🏆 **"+oyun_adi+" sıralaması**\n"+"\n".join(lines))

    @group.command(name="istatistik",description="Oyun istatistiklerini göster.")
    async def stats(interaction:discord.Interaction,uye:discord.Member=None):
        target=uye or interaction.user
        with db_cursor() as (_,cur):
            cur.execute("SELECT game,played,wins,points FROM gc_scores WHERE guild_id=%s AND user_id=%s ORDER BY points DESC",(interaction.guild_id or 0,target.id))
            rows=cur.fetchall()
        if not rows: return await interaction.response.send_message("Henüz oyun istatistiği yok.",ephemeral=True)
        embed=discord.Embed(title=f"🎮 {target.display_name} oyun istatistikleri",color=discord.Color.blurple())
        for game,played,wins,points in rows:
            embed.add_field(name=game,value=f"{points} puan\n{wins}/{played} galibiyet",inline=True)
        embed.set_thumbnail(url=target.display_avatar.url)
        await interaction.response.send_message(embed=embed)

    tree.add_command(group)
    return True
