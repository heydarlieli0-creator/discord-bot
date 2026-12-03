"""Additional mini-games attached to the existing game command group."""
import random
import discord
from discord import app_commands

WORDS=("discord","python","community","friendship","developer","database","calendar","achievement","profile","festival","keyboard","galaxy","rainbow","library","challenge","creative","network","interface","function","variable","algorithm","message","channel","server","member","activity","leaderboard","economy","inventory","collection","bookmark","reminder","schedule","birthday","reaction","suggestion","poll","event","reward","streak")
RIDDLES=(
("Kanadı var uçamaz, sayfaları var konuşamaz. Nedir?","kitap"),
("Ne kadar çok alırsan o kadar büyür. Nedir?","çukur"),
("Her gün gelir ama asla bugün olmaz. Nedir?","yarın"),
("Dili vardır konuşmaz, yatağı vardır uyumaz. Nedir?","nehir"),
("Kırılmadan kullanılamayan şey nedir?","yumurta"),
("Şehirleri var evleri yok, nehirleri var suyu yok. Nedir?","harita"),
("Ne kadar kurursa o kadar ıslanır. Nedir?","havlu"),
("Bir odada dört köşe var, her köşede bir kedi. Kaç kedi?","dört"),
("Sana ait ama başkaları daha çok kullanır. Nedir?","adın"),
("Yükselir ama hiç aşağı inmez. Nedir?","yaş"),
)
def register_game_extensions(tree,client,db_cursor):
    group=tree.get_command("oyun")
    if group is None: raise RuntimeError("oyun komut grubu bulunamadı")
    @group.command(name="kelime",description="Karışık harflerden kelimeyi bul.")
    async def word_game(interaction:discord.Interaction):
        word=random.choice(WORDS)
        scrambled="".join(random.sample(word,len(word)))
        if scrambled==word: scrambled=scrambled[1:]+scrambled[0]
        view=WordAnswerView(interaction.user.id,word)
        await interaction.response.send_message(f"🔤 Bu harfleri düzelt: **{scrambled.upper()}**",view=view,ephemeral=True)
    @group.command(name="bilmece",description="Bir bilmece çöz.")
    async def riddle(interaction:discord.Interaction):
        question,answer=random.choice(RIDDLES)
        view=RiddleView(interaction.user.id,answer)
        await interaction.response.send_message(f"🧩 **Bilmece:** {question}\nYanıtını butona basarak gönder.",view=view,ephemeral=True)
    @group.command(name="zar",description="Bir veya iki zar at.")
    async def dice(interaction:discord.Interaction,zar_sayisi:app_commands.Range[int,1,2]=1):
        values=[random.randint(1,6) for _ in range(zar_sayisi)]
        total=sum(values)
        await interaction.response.send_message(f"🎲 {' + '.join(map(str,values))} = **{total}**",ephemeral=True)
    @group.command(name="yazi_tura",description="Yazı veya tura at.")
    async def coin(interaction:discord.Interaction):
        result=random.choice(("Yazı","Tura"))
        await interaction.response.send_message(f"🪙 Sonuç: **{result}**",ephemeral=True)
    @group.command(name="rastgele",description="Belirttiğin aralıktan rastgele sayı üret.")
    async def random_number(interaction:discord.Interaction,minimum:int,maximum:int):
        if minimum>=maximum or maximum-minimum>1000000:
            return await interaction.response.send_message("Geçerli ve en fazla 1.000.000 genişliğinde aralık gir.",ephemeral=True)
        await interaction.response.send_message(f"🎯 Sonuç: **{random.randint(minimum,maximum)}**",ephemeral=True)
    return True

class WordAnswerView(discord.ui.View):
    def __init__(self,owner_id,answer):
        super().__init__(timeout=45)
        self.owner_id=owner_id
        self.answer=answer
    @discord.ui.button(label="Cevap ver",style=discord.ButtonStyle.primary)
    async def answer_button(self,interaction,button):
        modal=WordAnswerModal(self.answer)
        await interaction.response.send_modal(modal)
    async def interaction_check(self,interaction):
        if interaction.user.id!=self.owner_id:
            await interaction.response.send_message("Bu oyunu yalnızca başlatan kişi oynayabilir.",ephemeral=True)
            return False
        return True

class WordAnswerModal(discord.ui.Modal,title="Kelime cevabı"):
    answer=discord.ui.TextInput(label="Kelime",max_length=40)
    def __init__(self,correct):
        super().__init__(timeout=60)
        self.correct=correct
    async def on_submit(self,interaction):
        if str(self.answer.value).strip().casefold()==self.correct:
            await interaction.response.send_message("🎉 Doğru bildin!",ephemeral=True)
        else:
            await interaction.response.send_message(f"Bu sefer olmadı. Doğru kelime: **{self.correct}**",ephemeral=True)

class RiddleView(discord.ui.View):
    def __init__(self,owner_id,answer):
        super().__init__(timeout=60)
        self.owner_id=owner_id
        self.answer=answer
    @discord.ui.button(label="Cevapla",style=discord.ButtonStyle.primary)
    async def answer_button(self,interaction,button):
        modal=RiddleAnswerModal(self.answer)
        await interaction.response.send_modal(modal)
    async def interaction_check(self,interaction):
        if interaction.user.id!=self.owner_id:
            await interaction.response.send_message("Bu bilmeceyi yalnızca başlatan kişi cevaplayabilir.",ephemeral=True)
            return False
        return True

class RiddleAnswerModal(discord.ui.Modal,title="Bilmece cevabı"):
    answer=discord.ui.TextInput(label="Cevabın",max_length=80)
    def __init__(self,correct):
        super().__init__(timeout=60)
        self.correct=correct
    async def on_submit(self,interaction):
        if str(self.answer.value).strip().casefold()==self.correct:
            await interaction.response.send_message("✨ Bildin! Tebrikler.",ephemeral=True)
        else:
            await interaction.response.send_message(f"Doğru cevap: **{self.correct}**",ephemeral=True)
