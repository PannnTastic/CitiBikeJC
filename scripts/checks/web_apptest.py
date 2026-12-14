"""Headless dashboard check (streamlit.testing AppTest), piped into the web container:
   docker exec -i <web> python - < scripts/checks/web_apptest.py
Prints one JSON line: exceptions, errors, warnings, infos, live-status text, KPI values, table count."""
import json

from streamlit.testing.v1 import AppTest

at = AppTest.from_file("/opt/project/src/citibike/web/app.py", default_timeout=120)
at.run()
status = [m.value for m in at.markdown if any(label in m.value for label in ("● LIVE", "● DATA LAMA", "● OFFLINE"))]
observations = [caption.value for caption in at.caption if caption.value.startswith("Observasi PostgreSQL terbaru:")]
print("APPTEST " + json.dumps({
    "exceptions": [str(e.value)[:300] for e in at.exception],
    "errors": [e.value[:200] for e in at.error],
    "warnings": [w.value[:120] for w in at.warning],
    "infos": [i.value[:160] for i in at.info],
    "status": status,
    "observations": observations,
    "metrics": {m.label: m.value for m in at.metric},
    "n_tables": len(at.dataframe), "n_tabs": len(at.tabs),
}, ensure_ascii=False))
if at.exception or at.error or not observations or len(at.tabs) < 3:
    raise SystemExit(1)
