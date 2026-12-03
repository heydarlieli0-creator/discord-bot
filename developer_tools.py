"""Runtime extension registry and safe startup diagnostics."""
import importlib
import logging
import time
from dataclasses import dataclass

logger=logging.getLogger("discord_bot.extensions")
@dataclass
class ExtensionResult:
    name:str
    loaded:bool
    elapsed_ms:float
    error:str=""
class ExtensionRegistry:
    def __init__(self):
        self.results={}
        self.started_at=time.monotonic()
    def record(self,result):
        self.results[result.name]=result
    def summary(self):
        loaded=sum(1 for result in self.results.values() if result.loaded)
        failed=len(self.results)-loaded
        return {"loaded":loaded,"failed":failed,"total":len(self.results),"uptime":time.monotonic()-self.started_at}
    def failures(self):
        return [result for result in self.results.values() if not result.loaded]
def load_extension_module(name,register_function,*args,**kwargs):
    started=time.perf_counter()
    try:
        module=importlib.import_module(name)
        register=getattr(module,register_function)
        value=register(*args,**kwargs)
        result=ExtensionResult(name,True,(time.perf_counter()-started)*1000)
        logger.info("Extension loaded: %s",name)
        return result,value
    except Exception as exc:
        result=ExtensionResult(name,False,(time.perf_counter()-started)*1000,type(exc).__name__)
        logger.exception("Extension failed: %s",name)
        return result,None
def load_extensions(registry,specifications):
    values={}
    for spec in specifications:
        result,value=load_extension_module(spec["module"],spec["register"],*spec.get("args",()),**spec.get("kwargs",{}))
        registry.record(result)
        values[spec["module"]]=value
    return values
def format_extension_report(registry):
    lines=[]
    for name,result in sorted(registry.results.items()):
        state="OK" if result.loaded else "FAILED"
        lines.append(f"{state} {name} {result.elapsed_ms:.1f}ms {result.error}")
    summary=registry.summary()
    lines.append(f"Loaded {summary['loaded']}/{summary['total']}; failed {summary['failed']}")
    return "\n".join(lines)
def validate_extension_spec(spec):
    if not isinstance(spec,dict): raise TypeError("Extension spec must be a dict.")
    module=str(spec.get("module",""))
    register=str(spec.get("register",""))
    if not module.isidentifier() or not register.isidentifier(): raise ValueError("Invalid extension identifier.")
    return {"module":module,"register":register,"args":tuple(spec.get("args",())),"kwargs":dict(spec.get("kwargs",{}))}
def build_extension_plan(specifications):
    plan=[]
    seen=set()
    for raw in specifications:
        spec=validate_extension_spec(raw)
        if spec["module"] in seen: raise ValueError(f"Duplicate extension: {spec['module']}")
        seen.add(spec["module"])
        plan.append(spec)
    return plan
def extension_health(registry):
    failures=registry.failures()
    return {"healthy":not failures,"failed_names":[item.name for item in failures],"summary":registry.summary()}
def assert_extensions_healthy(registry):
    failures=registry.failures()
    if failures:
        raise RuntimeError("Failed extensions: "+", ".join(item.name for item in failures))
def get_extension_result(registry,name):
    return registry.results.get(name)
def list_extension_results(registry):
    return [registry.results[key] for key in sorted(registry.results)]
def make_extension_registry():
    return ExtensionRegistry()
