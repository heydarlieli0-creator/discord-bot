"""Small localization catalog for bot responses."""
CATALOG={
"tr":{
"generic.error":"Bir hata oluştu.",
"generic.no_permission":"Bu işlemi yapmaya yetkin yok.",
"generic.guild_only":"Bu komut yalnızca sunucuda kullanılabilir.",
"generic.not_found":"Kayıt bulunamadı.",
"generic.saved":"Değişiklikler kaydedildi.",
"generic.deleted":"Kayıt silindi.",
"generic.cancelled":"İşlem iptal edildi.",
"generic.confirm":"Onaylıyor musun?",
"economy.balance":"Bakiye",
"economy.daily_claimed":"Günlük ödülünü aldın.",
"economy.daily_wait":"Günlük ödülünü daha önce aldın.",
"economy.insufficient":"Yeterli bakiyen yok.",
"economy.transfer_done":"Transfer tamamlandı.",
"poll.closed":"Bu anket kapalı.",
"poll.vote_saved":"Oyun kaydedildi.",
"poll.no_vote":"Bu ankette oyun yok.",
"event.created":"Etkinlik takvime eklendi.",
"event.not_found":"Etkinlik bulunamadı.",
"event.rsvp_saved":"Katılım tercihin kaydedildi.",
"profile.updated":"Profilin güncellendi.",
"profile.no_data":"Henüz profil verisi yok.",
"reminder.created":"Hatırlatıcı oluşturuldu.",
"reminder.deleted":"Hatırlatıcı silindi.",
"task.completed":"Görev tamamlandı.",
"task.not_found":"Görev bulunamadı.",
"market.listed":"İlan oluşturuldu.",
"market.closed":"İlan kapatıldı.",
"market.offer_sent":"Teklif gönderildi.",
"game.correct":"Doğru cevap!",
"game.wrong":"Yanlış cevap.",
"privacy.updated":"Gizlilik tercihin güncellendi.",
"birthday.saved":"Doğum günün kaydedildi.",
"feedback.saved":"Geri bildirimin kaydedildi."
},
"az":{
"generic.error":"Xəta baş verdi.",
"generic.no_permission":"Bu əməliyyat üçün icazən yoxdur.",
"generic.guild_only":"Bu əmr yalnız serverdə işləyir.",
"generic.not_found":"Qeyd tapılmadı.",
"generic.saved":"Dəyişikliklər yadda saxlanıldı.",
"generic.deleted":"Qeyd silindi.",
"generic.cancelled":"Əməliyyat ləğv edildi.",
"generic.confirm":"Təsdiq edirsən?",
"economy.balance":"Balans",
"economy.daily_claimed":"Gündəlik mükafatı aldın.",
"economy.daily_wait":"Gündəlik mükafatı artıq almısan.",
"economy.insufficient":"Balansın kifayət etmir.",
"economy.transfer_done":"Köçürmə tamamlandı.",
"poll.closed":"Bu sorğu bağlıdır.",
"poll.vote_saved":"Səsin yadda saxlanıldı.",
"poll.no_vote":"Bu sorğuda səsin yoxdur.",
"event.created":"Tədbir təqvimə əlavə edildi.",
"event.not_found":"Tədbir tapılmadı.",
"event.rsvp_saved":"İştirak seçimin yadda saxlanıldı.",
"profile.updated":"Profilin yeniləndi.",
"profile.no_data":"Hələ profil məlumatı yoxdur.",
"reminder.created":"Xatırlatma yaradıldı.",
"reminder.deleted":"Xatırlatma silindi.",
"task.completed":"Tapşırıq tamamlandı.",
"task.not_found":"Tapşırıq tapılmadı.",
"market.listed":"Elan yaradıldı.",
"market.closed":"Elan bağlandı.",
"market.offer_sent":"Təklif göndərildi.",
"game.correct":"Düz cavab!",
"game.wrong":"Yanlış cavab.",
"privacy.updated":"Məxfilik seçimin yeniləndi.",
"birthday.saved":"Ad günün yadda saxlanıldı.",
"feedback.saved":"Rəyin yadda saxlanıldı."
},
"en":{
"generic.error":"Something went wrong.",
"generic.no_permission":"You do not have permission to do that.",
"generic.guild_only":"This command is only available in a server.",
"generic.not_found":"Record not found.",
"generic.saved":"Changes saved.",
"generic.deleted":"Record deleted.",
"generic.cancelled":"Operation cancelled.",
"generic.confirm":"Do you want to continue?",
"economy.balance":"Balance",
"economy.daily_claimed":"Daily reward claimed.",
"economy.daily_wait":"You have already claimed today's reward.",
"economy.insufficient":"You do not have enough balance.",
"economy.transfer_done":"Transfer completed.",
"poll.closed":"This poll is closed.",
"poll.vote_saved":"Your vote was saved.",
"poll.no_vote":"You have not voted in this poll.",
"event.created":"Event added to the calendar.",
"event.not_found":"Event not found.",
"event.rsvp_saved":"Your RSVP was saved.",
"profile.updated":"Your profile was updated.",
"profile.no_data":"No profile data yet.",
"reminder.created":"Reminder created.",
"reminder.deleted":"Reminder deleted.",
"task.completed":"Task completed.",
"task.not_found":"Task not found.",
"market.listed":"Listing created.",
"market.closed":"Listing closed.",
"market.offer_sent":"Offer sent.",
"game.correct":"Correct answer!",
"game.wrong":"Incorrect answer.",
"privacy.updated":"Privacy preference updated.",
"birthday.saved":"Birthday saved.",
"feedback.saved":"Feedback saved."
}}
def normalize_locale(locale):
    value=str(locale or "tr").lower().replace("_","-")
    return value if value in CATALOG else value.split("-",1)[0] if value.split("-",1)[0] in CATALOG else "tr"
def translate(key,locale="tr",default=None,**values):
    lang=normalize_locale(locale)
    message=CATALOG.get(lang,{}).get(key)
    if message is None: message=CATALOG["tr"].get(key,default or key)
    try: return message.format(**values)
    except (KeyError,ValueError): return message
def get_locale_catalog(locale="tr"):
    return dict(CATALOG.get(normalize_locale(locale),CATALOG["tr"]))
def add_translation(locale,key,value):
    lang=normalize_locale(locale)
    if lang not in CATALOG: CATALOG[lang]={}
    CATALOG[lang][str(key)]=str(value)
def missing_translations(locale):
    lang=normalize_locale(locale)
    base=set(CATALOG["tr"])
    return sorted(base-set(CATALOG.get(lang,{})))
def validate_catalog():
    keys=set(CATALOG["tr"])
    return {locale:{"missing":sorted(keys-set(messages)),"extra":sorted(set(messages)-keys)} for locale,messages in CATALOG.items()}
def supported_locales():
    return sorted(CATALOG)
