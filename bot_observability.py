"""Structured diagnostics, bounded metrics and periodic health reporting."""
import asyncio
import logging
import time
from collections import Counter,deque
from datetime import datetime,timezone
import discord

class Metrics:
    def __init__(self,window=300):
        self.window=max(30,int(window))
        self.counters=Counter()
        self.samples={}
        self.started_at=time.monotonic()
    def increment(self,name,amount=1):
        self.counters[str(name)]+=int(amount)
        return self.counters[str(name)]
    def observe(self,name,value):
        queue=self.samples.setdefault(str(name),deque(maxlen=1000))
        queue.append((time.monotonic(),float(value)))
        self._prune(queue)
    def _prune(self,queue):
        cutoff=time.monotonic()-self.window
        while queue and queue[0][0]<cutoff: queue.popleft()
    def snapshot(self):
        result={"uptime_seconds":int(time.monotonic()-self.started_at),"counters":dict(self.counters),"gauges":{}}
        for name,queue in self.samples.items():
            self._prune(queue)
            values=[value for _,value in queue]
            if values:
                result["gauges"][name]={"count":len(values),"average":sum(values)/len(values),"maximum":max(values)}
        return result
    def reset(self):
        self.counters.clear()
        self.samples.clear()
        self.started_at=time.monotonic()

class RateLimitedLogger:
    def __init__(self,logger=None,interval=10):
        self.logger=logger or logging.getLogger("discord_bot")
        self.interval=max(1,float(interval))
        self.last={}
        self.suppressed=Counter()
    def log(self,level,key,message,*args):
        now=time.monotonic()
        last=self.last.get(key,0)
        if now-last<self.interval:
            self.suppressed[key]+=1
            return False
        extra=self.suppressed.pop(key,0)
        self.last[key]=now
        suffix=f" ({extra} benzer kayıt bastırıldı)" if extra else ""
        self.logger.log(level,str(message)+suffix,*args)
        return True
    def info(self,key,message,*args): return self.log(logging.INFO,key,message,*args)
    def warning(self,key,message,*args): return self.log(logging.WARNING,key,message,*args)
    def error(self,key,message,*args): return self.log(logging.ERROR,key,message,*args)

def configure_logging(level="INFO"):
    numeric=getattr(logging,str(level).upper(),logging.INFO)
    logging.basicConfig(level=numeric,format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    return logging.getLogger("discord_bot")

def register_observability(client,db_cursor,interval=120):
    logger=configure_logging()
    metrics=Metrics()
    limited=RateLimitedLogger(logger)
    @client.listen("on_ready")
    async def _observe_ready():
        limited.info("ready","Bot hazır: %s sunucu",len(client.guilds))
    @client.listen("on_message")
    async def _observe_message(message):
        if message.author.bot: return
        metrics.increment("messages")
    @client.listen("on_command_completion")
    async def _observe_prefix_command(ctx):
        metrics.increment("prefix_commands")
    @client.listen("on_app_command_completion")
    async def _observe_app_command(interaction,command):
        metrics.increment("application_commands")
        metrics.increment("command:"+command.qualified_name)
    @client.listen("on_socket_response")
    async def _observe_socket(payload):
        metrics.increment("gateway_events")
    async def report_loop():
        await client.wait_until_ready()
        while not client.is_closed():
            try:
                snapshot=metrics.snapshot()
                logger.debug("Bot metrics: %s",snapshot)
                await asyncio.sleep(max(30,int(interval)))
            except asyncio.CancelledError: raise
            except Exception:
                logger.exception("Metrics döngüsü hata verdi")
                await asyncio.sleep(30)
    @client.listen("on_ready")
    async def _start_reporter():
        if not getattr(client,"_metrics_task_started",False):
            client._metrics_task_started=True
            client.loop.create_task(report_loop())
    client.metrics=metrics
    client.rate_limited_logger=limited
    return metrics

def database_ping(db_cursor):
    started=time.perf_counter()
    try:
        with db_cursor() as (_,cur): cur.execute("SELECT 1")
        return True,(time.perf_counter()-started)*1000,None
    except Exception as exc:
        return False,(time.perf_counter()-started)*1000,type(exc).__name__

def make_health_payload(client,db_cursor):
    ok,latency,error=database_ping(db_cursor)
    return {"ready":client.is_ready(),"guilds":len(client.guilds),"latency_ms":round(client.latency*1000,2),"database_ok":ok,"database_latency_ms":round(latency,2),"database_error":error,"checked_at":datetime.now(timezone.utc).isoformat()}

def format_health_payload(payload):
    rows=[]
    for key,value in payload.items():
        rows.append(f"{key}: {value}")
    return "\n".join(rows)

async def send_health_report(client,db_cursor,channel_id):
    channel=client.get_channel(int(channel_id))
    if channel is None: return False
    payload=make_health_payload(client,db_cursor)
    color=discord.Color.green() if payload["database_ok"] else discord.Color.red()
    embed=discord.Embed(title="Bot sağlık raporu",description=format_health_payload(payload),color=color)
    await channel.send(embed=embed,allowed_mentions=discord.AllowedMentions.none())
    return True
