# NiFi flow for 2026-27 sensors (exported from the working VM flow, 2026-12-07)

`sensors_flow_definition.json` = process group `razantsau`: 12 processors, 15 connections, verified working
(ListHDFS Files Only, QueryRecord CAST AS DOUBLE).

Import at the exam (NiFi 1.28):
1. Drag **Process Group** icon onto canvas → click the **upload icon** next to the name field → pick the JSON → Add.
2. The parameter context `sensors` is created/linked from the file; check its values (☰ → Parameter Contexts).
3. Right-click group → **Enable all controller services**, then ▶ Start.
4. Adapt paths/names to the real sheet if they differ.
