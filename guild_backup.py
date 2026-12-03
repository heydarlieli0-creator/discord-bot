"""Portable JSON backup and restore for configurable bot settings."""
import json
from datetime import datetime,timezone
from server_config import export_settings,import_settings
FORMAT_VERSION=1
def create_guild_backup(db_cursor,guild_id):
    payload=export_settings(db_cursor,guild_id)
    payload["format"]="discord-bot-guild-settings"
    payload["version"]=FORMAT_VERSION
    payload["created_at"]=datetime.now(timezone.utc).isoformat()
    return payload
def serialize_backup(payload):
    return json.dumps(payload,ensure_ascii=False,indent=2,sort_keys=True)
def parse_backup(text):
    try: payload=json.loads(text)
    except (ValueError,TypeError) as exc: raise ValueError("Yedek JSON biçiminde değil.") from exc
    if not isinstance(payload,dict): raise ValueError("Yedek bir JSON nesnesi olmalı.")
    if payload.get("format")!="discord-bot-guild-settings": raise ValueError("Yedek biçimi tanınmıyor.")
    if payload.get("version")!=FORMAT_VERSION: raise ValueError("Yedek sürümü desteklenmiyor.")
    if not isinstance(payload.get("settings"),dict): raise ValueError("Yedek ayarları eksik.")
    return payload
def preview_backup(payload):
    settings=payload.get("settings",{})
    return {"version":payload.get("version"),"created_at":payload.get("created_at"),"setting_count":len(settings),"keys":sorted(settings)}
def restore_guild_backup(db_cursor,guild_id,payload,actor_id=None,dry_run=True):
    clean=parse_backup(serialize_backup(payload) if isinstance(payload,dict) else payload)
    if dry_run: return {"restored":False,"keys":preview_backup(clean)["keys"]}
    updated=import_settings(db_cursor,guild_id,clean,actor_id)
    return {"restored":True,"keys":updated}
def backup_filename(guild_id,created_at=None):
    stamp=(created_at or datetime.now(timezone.utc)).strftime("%Y%m%d_%H%M%S")
    return f"guild_{int(guild_id)}_{stamp}.json"
def compare_backups(left,right):
    a=left.get("settings",{}); b=right.get("settings",{})
    keys=set(a)|set(b)
    return {key:{"before":a.get(key),"after":b.get(key),"changed":a.get(key)!=b.get(key)} for key in sorted(keys) if a.get(key)!=b.get(key)}
def validate_backup_size(text,maximum=500000):
    if len(text)>maximum: raise ValueError("Yedek dosyası boyut sınırını aşıyor.")
    return text
