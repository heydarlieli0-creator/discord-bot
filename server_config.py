"""Typed per-guild feature settings with defaults and validation."""
import json
import re
from dataclasses import dataclass

DDL="""
CREATE TABLE IF NOT EXISTS bot_guild_settings(
 guild_id BIGINT NOT NULL,setting_key TEXT NOT NULL,setting_value JSONB NOT NULL,
 updated_by BIGINT,updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
 PRIMARY KEY(guild_id,setting_key)
);
CREATE INDEX IF NOT EXISTS bot_guild_settings_updated ON bot_guild_settings(updated_at DESC);
"""
@dataclass(frozen=True)
class SettingSpec:
    key:str
    default:object
    kind:type
    description:str
    minimum:object=None
    maximum:object=None

SPECS={
 "language":SettingSpec("language","tr",str,"Sunucu dili"),
 "timezone":SettingSpec("timezone","UTC",str,"Sunucu saat dilimi"),
 "welcome_enabled":SettingSpec("welcome_enabled",False,bool,"Hoş geldin mesajları"),
 "welcome_channel_id":SettingSpec("welcome_channel_id",None,int,"Hoş geldin kanalı"),
 "welcome_message":SettingSpec("welcome_message","Hoş geldin {user}!",str,"Hoş geldin metni"),
 "birthday_enabled":SettingSpec("birthday_enabled",False,bool,"Doğum günü duyuruları"),
 "birthday_channel_id":SettingSpec("birthday_channel_id",None,int,"Doğum günü kanalı"),
 "event_reminders":SettingSpec("event_reminders",True,bool,"Etkinlik hatırlatmaları"),
 "economy_enabled":SettingSpec("economy_enabled",True,bool,"Jeton ekonomisi"),
 "reputation_enabled":SettingSpec("reputation_enabled",True,bool,"İtibar sistemi"),
 "profile_cards_enabled":SettingSpec("profile_cards_enabled",True,bool,"Profil kartları"),
 "anonymous_suggestions":SettingSpec("anonymous_suggestions",False,bool,"Anonim öneriler"),
 "daily_reward":SettingSpec("daily_reward",100,int,"Günlük jeton ödülü",0,100000),
 "message_reward":SettingSpec("message_reward",1,int,"Mesaj başına jeton",0,1000),
 "voice_reward_per_minute":SettingSpec("voice_reward_per_minute",1,int,"Ses dakikası ödülü",0,1000),
 "suggestion_channel_id":SettingSpec("suggestion_channel_id",None,int,"Öneri kanalı"),
 "announcement_channel_id":SettingSpec("announcement_channel_id",None,int,"Duyuru kanalı"),
 "log_channel_id":SettingSpec("log_channel_id",None,int,"İşlem günlüğü kanalı"),
}
def ensure_schema(db_cursor):
    with db_cursor() as (_,cur): cur.execute(DDL)
def validate_value(spec,value):
    if value is None:
        if spec.default is None: return None
        raise ValueError(f"{spec.key} boş olamaz.")
    if spec.kind is bool:
        if isinstance(value,bool): return value
        if str(value).lower() in {"true","1","yes","on","evet"}: return True
        if str(value).lower() in {"false","0","no","off","hayir"}: return False
        raise ValueError("Boolean değer bekleniyor.")
    if spec.kind is int:
        result=int(value)
        if spec.minimum is not None and result<spec.minimum: raise ValueError("Değer alt sınırın altında.")
        if spec.maximum is not None and result>spec.maximum: raise ValueError("Değer üst sınırı aşıyor.")
        return result
    result=str(value).strip()
    if len(result)>1000: raise ValueError("Ayar değeri çok uzun.")
    if spec.key=="language" and not re.fullmatch(r"[a-z]{2}(-[a-z]{2})?",result): raise ValueError("Dil kodu geçersiz.")
    if spec.key=="timezone" and not re.fullmatch(r"[A-Za-z0-9_+./-]{1,64}",result): raise ValueError("Saat dilimi geçersiz.")
    return result
def get_setting(db_cursor,guild_id,key):
    spec=SPECS.get(key)
    if not spec: raise KeyError(key)
    with db_cursor() as (_,cur):
        cur.execute("SELECT setting_value FROM bot_guild_settings WHERE guild_id=%s AND setting_key=%s",(int(guild_id),key))
        row=cur.fetchone()
    if not row: return spec.default
    raw=row[0]
    if isinstance(raw,str):
        try: raw=json.loads(raw)
        except ValueError: pass
    return validate_value(spec,raw)
def set_setting(db_cursor,guild_id,key,value,actor_id=None):
    spec=SPECS.get(key)
    if not spec: raise KeyError(key)
    clean=validate_value(spec,value)
    with db_cursor() as (_,cur):
        cur.execute("INSERT INTO bot_guild_settings(guild_id,setting_key,setting_value,updated_by) VALUES(%s,%s,%s::jsonb,%s) ON CONFLICT(guild_id,setting_key) DO UPDATE SET setting_value=EXCLUDED.setting_value,updated_by=EXCLUDED.updated_by,updated_at=NOW() RETURNING updated_at",(int(guild_id),key,json.dumps(clean,ensure_ascii=False),actor_id))
        return cur.fetchone()[0]
def reset_setting(db_cursor,guild_id,key):
    if key not in SPECS: raise KeyError(key)
    with db_cursor() as (_,cur):
        cur.execute("DELETE FROM bot_guild_settings WHERE guild_id=%s AND setting_key=%s RETURNING setting_key",(int(guild_id),key))
        return cur.fetchone() is not None
def get_all_settings(db_cursor,guild_id):
    values={key:spec.default for key,spec in SPECS.items()}
    with db_cursor() as (_,cur):
        cur.execute("SELECT setting_key,setting_value FROM bot_guild_settings WHERE guild_id=%s",(int(guild_id),))
        rows=cur.fetchall()
    for key,value in rows:
        if key in SPECS:
            if isinstance(value,str):
                try: value=json.loads(value)
                except ValueError: pass
            try: values[key]=validate_value(SPECS[key],value)
            except (ValueError,TypeError): continue
    return values
def export_settings(db_cursor,guild_id):
    return {"guild_id":int(guild_id),"settings":get_all_settings(db_cursor,guild_id)}
def import_settings(db_cursor,guild_id,payload,actor_id=None):
    if not isinstance(payload,dict) or not isinstance(payload.get("settings"),dict): raise ValueError("Ayar paketi biçimi geçersiz.")
    updated=[]
    for key,value in payload["settings"].items():
        if key not in SPECS: continue
        set_setting(db_cursor,guild_id,key,value,actor_id)
        updated.append(key)
    return updated
def describe_settings():
    return [{"key":spec.key,"default":spec.default,"type":spec.kind.__name__,"description":spec.description} for spec in SPECS.values()]
def settings_summary(db_cursor,guild_id):
    values=get_all_settings(db_cursor,guild_id)
    return {key:{"value":value,"description":SPECS[key].description} for key,value in values.items()}
