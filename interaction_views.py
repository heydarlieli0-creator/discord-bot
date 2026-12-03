"""Reusable interactive Discord views with owner guards and pagination."""
import discord
class OwnerView(discord.ui.View):
    def __init__(self,owner_id,timeout=120):
        super().__init__(timeout=timeout)
        self.owner_id=int(owner_id)
    async def interaction_check(self,interaction):
        if interaction.user.id!=self.owner_id:
            await interaction.response.send_message("Bu etkileşimi yalnızca başlatan kişi kullanabilir.",ephemeral=True)
            return False
        return True
class ConfirmActionView(OwnerView):
    def __init__(self,owner_id,timeout=45):
        super().__init__(owner_id,timeout)
        self.confirmed=None
    @discord.ui.button(label="Onayla",style=discord.ButtonStyle.success)
    async def confirm(self,interaction,button):
        self.confirmed=True
        for child in self.children: child.disabled=True
        await interaction.response.edit_message(content="İşlem onaylandı.",view=self)
        self.stop()
    @discord.ui.button(label="İptal",style=discord.ButtonStyle.danger)
    async def cancel(self,interaction,button):
        self.confirmed=False
        for child in self.children: child.disabled=True
        await interaction.response.edit_message(content="İşlem iptal edildi.",view=self)
        self.stop()
class PagedEmbedView(OwnerView):
    def __init__(self,owner_id,pages,timeout=120):
        super().__init__(owner_id,timeout)
        self.pages=list(pages) or [discord.Embed(description="Gösterilecek veri yok.")]
        self.index=0
        self._sync()
    def _sync(self):
        self.previous.disabled=self.index<=0
        self.next.disabled=self.index>=len(self.pages)-1
    @discord.ui.button(label="◀",style=discord.ButtonStyle.secondary)
    async def previous(self,interaction,button):
        self.index=max(0,self.index-1)
        self._sync()
        await interaction.response.edit_message(embed=self.pages[self.index],view=self)
    @discord.ui.button(label="▶",style=discord.ButtonStyle.primary)
    async def next(self,interaction,button):
        self.index=min(len(self.pages)-1,self.index+1)
        self._sync()
        await interaction.response.edit_message(embed=self.pages[self.index],view=self)
    async def on_timeout(self):
        for child in self.children: child.disabled=True
class SelectCallbackView(OwnerView):
    def __init__(self,owner_id,options,callback,placeholder="Seçim yap"):
        super().__init__(owner_id)
        self.callback_fn=callback
        select=discord.ui.Select(placeholder=placeholder[:150],options=options[:25],min_values=1,max_values=1)
        select.callback=self._selected
        self.add_item(select)
    async def _selected(self,interaction):
        select=self.children[0]
        await self.callback_fn(interaction,select.values[0])
class TextEntryModal(discord.ui.Modal):
    def __init__(self,title,label,callback,placeholder="",maximum=1000):
        super().__init__(title=title[:45],timeout=180)
        self.callback_fn=callback
        self.value=discord.ui.TextInput(label=label[:45],placeholder=placeholder[:100],max_length=max(1,min(4000,maximum)))
        self.add_item(self.value)
    async def on_submit(self,interaction):
        await self.callback_fn(interaction,str(self.value.value))
class RolePickerView(OwnerView):
    def __init__(self,owner_id,roles):
        super().__init__(owner_id,timeout=180)
        self.roles={str(role.id):role for role in roles[:25]}
        options=[discord.SelectOption(label=role.name[:100],value=str(role.id)) for role in roles[:25]]
        select=discord.ui.Select(placeholder="Rol seç",options=options,min_values=1,max_values=1)
        select.callback=self._select_role
        self.add_item(select)
    async def _select_role(self,interaction):
        role=self.roles.get(self.children[0].values[0])
        if role is None: return await interaction.response.send_message("Rol bulunamadı.",ephemeral=True)
        guild=interaction.guild
        me=guild.me
        if not me or not me.guild_permissions.manage_roles or role>=me.top_role:
            return await interaction.response.send_message("Bot bu rolü atayamıyor.",ephemeral=True)
        if role in interaction.user.roles:
            await interaction.user.remove_roles(role,reason="Role picker")
            await interaction.response.send_message(f"{role.name} rolünü bıraktın.",ephemeral=True)
        else:
            await interaction.user.add_roles(role,reason="Role picker")
            await interaction.response.send_message(f"{role.name} rolünü aldın.",ephemeral=True)
class ToggleView(OwnerView):
    def __init__(self,owner_id,initial=False,callback=None):
        super().__init__(owner_id)
        self.enabled=bool(initial)
        self.callback_fn=callback
        self._sync()
    def _sync(self):
        self.toggle.label="Açık" if self.enabled else "Kapalı"
        self.toggle.style=discord.ButtonStyle.success if self.enabled else discord.ButtonStyle.secondary
    @discord.ui.button(label="Kapalı",style=discord.ButtonStyle.secondary)
    async def toggle(self,interaction,button):
        self.enabled=not self.enabled
        self._sync()
        if self.callback_fn: await self.callback_fn(interaction,self.enabled)
        else: await interaction.response.edit_message(content=f"Durum: {'Açık' if self.enabled else 'Kapalı'}",view=self)
class RatingView(OwnerView):
    def __init__(self,owner_id,callback):
        super().__init__(owner_id,timeout=120)
        self.callback_fn=callback
        for rating in range(1,6):
            button=discord.ui.Button(label=str(rating),style=discord.ButtonStyle.primary,custom_id=f"rating:{rating}")
            button.callback=self._make_callback(rating)
            self.add_item(button)
    def _make_callback(self,rating):
        async def callback(interaction):
            await self.callback_fn(interaction,rating)
            for child in self.children: child.disabled=True
            if not interaction.response.is_done(): await interaction.response.edit_message(view=self)
        return callback
class ActionMenu(discord.ui.View):
    def __init__(self,actions,timeout=120):
        super().__init__(timeout=timeout)
        self.actions=actions
        options=[discord.SelectOption(label=str(label)[:100],value=str(key)[:100]) for key,label in list(actions.items())[:25]]
        select=discord.ui.Select(placeholder="İşlem seç",options=options)
        select.callback=self._dispatch
        self.add_item(select)
    async def _dispatch(self,interaction):
        key=self.children[0].values[0]
        callback=self.actions.get(key)
        if callback is None: return await interaction.response.send_message("İşlem artık mevcut değil.",ephemeral=True)
        await callback(interaction)
class DisableOnTimeoutView(discord.ui.View):
    async def on_timeout(self):
        for item in self.children: item.disabled=True
class LinkButtonView(discord.ui.View):
    def __init__(self,label,url):
        super().__init__(timeout=None)
        self.add_item(discord.ui.Button(label=label[:80],url=url))
class MultiPageTextView(OwnerView):
    def __init__(self,owner_id,pages):
        super().__init__(owner_id)
        self.pages=list(pages) or ["Boş"]
        self.index=0
    @discord.ui.button(label="Önceki",style=discord.ButtonStyle.secondary)
    async def previous(self,interaction,button):
        self.index=max(0,self.index-1)
        self._update()
        await interaction.response.edit_message(content=self.pages[self.index],view=self)
    @discord.ui.button(label="Sonraki",style=discord.ButtonStyle.primary)
    async def next(self,interaction,button):
        self.index=min(len(self.pages)-1,self.index+1)
        self._update()
        await interaction.response.edit_message(content=self.pages[self.index],view=self)
    def _update(self):
        self.previous.disabled=self.index==0
        self.next.disabled=self.index>=len(self.pages)-1
    async def on_timeout(self):
        for child in self.children: child.disabled=True
