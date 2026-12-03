"""Low-overhead in-memory metrics for feature usage."""
from collections import Counter,deque
from datetime import datetime,timezone
import threading
import time
class FeatureMetrics:
    def __init__(self,max_samples=10000):
        self.max_samples=max(100,int(max_samples))
        self._lock=threading.RLock()
        self._counts=Counter()
        self._durations={}
        self._events=deque(maxlen=self.max_samples)
    def increment(self,feature,amount=1,guild_id=None):
        key=str(feature)[:80]
        with self._lock:
            self._counts[key]+=int(amount)
            self._events.append((time.time(),key,guild_id))
            return self._counts[key]
    def observe(self,feature,duration):
        key=str(feature)[:80]
        value=max(0.0,float(duration))
        with self._lock:
            values=self._durations.setdefault(key,deque(maxlen=1000))
            values.append(value)
    def count(self,feature):
        with self._lock: return self._counts.get(str(feature),0)
    def snapshot(self):
        with self._lock:
            return {"counts":dict(self._counts),"durations":{key:{"samples":len(values),"average":sum(values)/len(values) if values else 0,"max":max(values) if values else 0} for key,values in self._durations.items()},"events":len(self._events),"created_at":datetime.now(timezone.utc).isoformat()}
    def reset(self):
        with self._lock:
            self._counts.clear(); self._durations.clear(); self._events.clear()
    def recent_events(self,limit=100):
        limit=max(1,min(1000,int(limit)))
        with self._lock: return list(self._events)[-limit:]
    def top_features(self,limit=10):
        limit=max(1,min(50,int(limit)))
        with self._lock: return self._counts.most_common(limit)
    def guild_usage(self,guild_id):
        with self._lock:
            return sum(1 for _,_,gid in self._events if gid==guild_id)
def attach_metrics(client):
    metrics=FeatureMetrics()
    client.feature_metrics=metrics
    @client.listen("on_app_command_completion")
    async def _count_command(interaction,command):
        metrics.increment("command:"+command.qualified_name,guild_id=interaction.guild_id)
    @client.listen("on_message")
    async def _count_message(message):
        if message.guild and not message.author.bot: metrics.increment("message",guild_id=message.guild.id)
    @client.listen("on_voice_state_update")
    async def _count_voice(member,before,after):
        if before.channel!=after.channel: metrics.increment("voice_change",guild_id=member.guild.id)
    return metrics
def metrics_text(metrics):
    snapshot=metrics.snapshot()
    lines=[]
    for name,count in sorted(snapshot["counts"].items(),key=lambda item:item[1],reverse=True):
        lines.append(f"{name}: {count}")
    return "\n".join(lines) or "Henüz metrik yok."
