"""Static regression tests for the modular Discord bot.
Run with: python -m unittest discover -s tests -v
These tests intentionally use only the Python standard library.
"""
import ast
import pathlib
import re
import unittest

ROOT=pathlib.Path(__file__).resolve().parents[1]
PY_FILES=[path for path in ROOT.glob("*.py") if path.name!="main.py"]

class RepositoryStructureTests(unittest.TestCase):
    def test_every_module_parses(self):
        failures=[]
        for path in PY_FILES:
            try: ast.parse(path.read_text(encoding="utf-8"),filename=str(path))
            except SyntaxError as exc: failures.append(f"{path.name}:{exc.lineno}:{exc.msg}")
        self.assertEqual(failures,[], "\n".join(failures))
    def test_module_names_are_unique(self):
        names=[path.stem for path in PY_FILES]
        self.assertEqual(len(names),len(set(names)))
    def test_each_feature_module_has_docstring(self):
        missing=[]
        for path in PY_FILES:
            if not ast.get_docstring(ast.parse(path.read_text(encoding="utf-8"))):
                missing.append(path.name)
        self.assertEqual(missing,[])
    def test_registration_functions_are_discoverable(self):
        missing=[]
        for path in PY_FILES:
            if path.name.startswith(("test_","__")): continue
            tree=ast.parse(path.read_text(encoding="utf-8"))
            functions=[node.name for node in tree.body if isinstance(node,(ast.FunctionDef,ast.AsyncFunctionDef))]
            if path.name not in {"localization.py","server_config.py","db_maintenance.py","bot_observability.py","member_streaks.py","guild_backup.py","developer_tools.py","interaction_views.py","member_statistics.py","feature_metrics.py","game_question_bank.py","game_question_bank_az.py","game_question_bank_en.py"}:
                if not any(name.startswith("register_") for name in functions):
                    missing.append(path.name)
        self.assertEqual(missing,[])
    def test_no_empty_python_modules(self):
        empty=[path.name for path in PY_FILES if not path.read_text(encoding="utf-8").strip()]
        self.assertEqual(empty,[])

class DatabaseSchemaTests(unittest.TestCase):
    def _sql_sources(self):
        for path in PY_FILES:
            source=path.read_text(encoding="utf-8")
            for match in re.finditer(r'(?is)(?:DDL|SCHEMA|MAINTENANCE_DDL)\s*=\s*"""(.*?)"""',source):
                yield path.name,match.group(1)
    def test_declared_tables_have_primary_keys(self):
        missing=[]
        for filename,sql in self._sql_sources():
            for match in re.finditer(r"(?is)CREATE TABLE IF NOT EXISTS\s+([a-z0-9_]+)\s*\((.*?)\);",sql):
                table,body=match.groups()
                if "PRIMARY KEY" not in body.upper() and "UNIQUE" not in body.upper():
                    missing.append(f"{filename}:{table}")
        self.assertEqual(missing,[])
    def test_indexes_reference_named_tables(self):
        errors=[]
        known=set()
        sources=list(self._sql_sources())
        for _,sql in sources:
            known.update(re.findall(r"(?i)CREATE TABLE IF NOT EXISTS\s+([a-z0-9_]+)",sql))
        for filename,sql in sources:
            for table in re.findall(r"(?i)CREATE INDEX IF NOT EXISTS\s+[a-z0-9_]+\s+ON\s+([a-z0-9_]+)",sql):
                if table not in known: errors.append(f"{filename}:{table}")
        self.assertEqual(errors,[])
    def test_schema_statements_are_idempotent(self):
        invalid=[]
        for filename,sql in self._sql_sources():
            for statement in re.findall(r"(?i)CREATE TABLE\s+(?!IF NOT EXISTS)",sql):
                invalid.append(filename)
        self.assertEqual(invalid,[])
    def test_no_string_concatenated_user_input_in_sql(self):
        suspicious=[]
        for path in PY_FILES:
            source=path.read_text(encoding="utf-8")
            for line_no,line in enumerate(source.splitlines(),1):
                if "execute(" in line and ("+ interaction." in line or "+ user_input" in line):
                    suspicious.append(f"{path.name}:{line_no}")
        self.assertEqual(suspicious,[])

class DiscordCommandTests(unittest.TestCase):
    def test_command_names_are_lowercase_safe(self):
        invalid=[]
        pattern=re.compile(r'@(?:group|polls|suggestions|birthdays|events)\.command\(name="([^"]+)"')
        for path in PY_FILES:
            for name in pattern.findall(path.read_text(encoding="utf-8")):
                if not re.fullmatch(r"[a-z0-9_-]{1,32}",name): invalid.append(f"{path.name}:{name}")
        self.assertEqual(invalid,[])
    def test_command_descriptions_are_not_empty(self):
        invalid=[]
        pattern=re.compile(r'@(?:group|polls|suggestions|birthdays|events)\.command\(name="[^"]+",description="([^"]*)"')
        for path in PY_FILES:
            for description in pattern.findall(path.read_text(encoding="utf-8")):
                if not description.strip(): invalid.append(path.name)
        self.assertEqual(invalid,[])
    def test_persistent_tables_are_namespaced(self):
        invalid=[]
        for filename,sql in self._sql_sources():
            for table in re.findall(r"(?i)CREATE TABLE IF NOT EXISTS\s+([a-z0-9_]+)",sql):
                if not re.match(r"[a-z]{2,4}_",table) and not table.startswith("bot_"):
                    invalid.append(f"{filename}:{table}")
        self.assertEqual(invalid,[])
    def test_handlers_do_not_expose_all_mentions_by_default(self):
        suspicious=[]
        for path in PY_FILES:
            source=path.read_text(encoding="utf-8")
            if "allowed_mentions=discord.AllowedMentions.all()" in source:
                suspicious.append(path.name)
        self.assertEqual(suspicious,[])

class ConfigurationTests(unittest.TestCase):
    def test_setting_specs_are_declared(self):
        path=ROOT/"server_config.py"
        self.assertTrue(path.exists())
        tree=ast.parse(path.read_text(encoding="utf-8"))
        names={node.name for node in tree.body if isinstance(node,(ast.FunctionDef,ast.ClassDef))}
        self.assertTrue({"SettingSpec","validate_value","get_setting","set_setting","reset_setting"}.issubset(names))
    def test_localization_catalog_has_supported_languages(self):
        path=ROOT/"localization.py"
        tree=ast.parse(path.read_text(encoding="utf-8"))
        catalog=next(node for node in tree.body if isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="CATALOG" for t in node.targets))
        languages={key.value for key in catalog.value.keys if isinstance(key,ast.Constant)}
        self.assertTrue({"tr","az","en"}.issubset(languages))
    def test_default_language_is_turkish(self):
        source=(ROOT/"localization.py").read_text(encoding="utf-8")
        self.assertIn('locale="tr"',source)

class FeatureCoverageTests(unittest.TestCase):
    EXPECTED={
      "community_events.py":["ce_polls","ce_votes","ce_suggestions","ce_birthdays","ce_events"],
      "member_tools.py":["mt_reminders","mt_notes","mt_tasks","mt_feedback"],
      "game_center.py":["gc_scores","gc_sessions"],
      "personal_hub.py":["hub_wallets","hub_items","hub_inventory","hub_profiles"],
      "creator_market.py":["cm_listings","cm_orders"],
      "voice_rewards.py":["vr_sessions","vr_totals","vr_optouts"],
      "server_insights.py":["si_message_daily","si_voice_daily","si_optouts"],
      "community_reputation.py":["rep_points","rep_gifts","rep_daily"],
      "daily_quests.py":["dq_progress","dq_rewards"],
    }
    def test_expected_feature_tables_exist(self):
        errors=[]
        for filename,tables in self.EXPECTED.items():
            path=ROOT/filename
            if not path.exists():
                errors.append(f"{filename} missing")
                continue
            source=path.read_text(encoding="utf-8")
            for table in tables:
                if table not in source: errors.append(f"{filename}:{table}")
        self.assertEqual(errors,[])
    def test_expected_registration_points_exist(self):
        for filename in self.EXPECTED:
            source=(ROOT/filename).read_text(encoding="utf-8")
            self.assertIn("register_",source,filename)
    def test_no_placeholder_todo_in_feature_modules(self):
        markers=[]
        for path in PY_FILES:
            source=path.read_text(encoding="utf-8").lower()
            if "pass # todo" in source or "raise notimplementederror" in source:
                markers.append(path.name)
        self.assertEqual(markers,[])

if __name__=="__main__":
    unittest.main()
