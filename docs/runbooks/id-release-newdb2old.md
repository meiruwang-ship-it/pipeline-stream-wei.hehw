# ID Release newdb2old Automation

## Purpose

ID release data cannot be published directly from `map_poi.app_pipeline_to_search_daily`.
Before release, update and submit the Data Studio `newdb2old` conversion task so the Prod
snapshot/version points at the intended `grass_date`, then trigger the submitted task through
Scheduler / task trigger. This runbook is about **Save + Submit to Prod + Trigger**, not
clicking the editor `Run` button.

Use this runbook whenever the user says:

```text
ID数据发版grass_date=<YYYY-MM-DD>
```

or an equivalent phrase such as:

```text
ID 数据发版 grass_date=<YYYY-MM-DD>
```

This phrase is explicit authorization to edit the target task, save and submit the script to
Prod, save and submit the task to Prod, trigger the submitted task, monitor it, and validate
the result for that `grass_date`.

It is not authorization to click the editor `Run` button.

## Target Task

Only operate this task:

```text
//Manual Tasks/pipeline/offline_process/newdb2old
```

Do not directly publish `map_poi.app_pipeline_to_search_daily` for ID release.
Do not operate unrelated Data Studio / Scheduler tasks.

## Browser Path

Operate Data Studio / Scheduler only through the Chrome Codex extension backed browser
client in Node REPL, using the user's already logged-in Chrome session.

Do not use Chrome DevTools MCP, the Codex built-in browser, or generic browser automation
for Data Studio / Scheduler operations.

Do not switch to Playwright, Chrome DevTools, Release Center exploration, or the Codex
built-in browser when the Data Studio page is already available through the Chrome Codex
extension. The production submit entry is on the Data Studio task editor toolbar itself.

Bootstrap pattern:

```js
const { setupAtlasRuntime } = await import('/Users/wei.hehw/.codex/plugins/cache/openai-bundled/chrome/0.1.7/scripts/browser-client.mjs');
await setupAtlasRuntime({ globals: globalThis });
globalThis.browser = await agent.browsers.get('extension');
const tabs = await browser.user.openTabs();
```

If the extension path is unavailable, stop and report the blocker.

## Inputs

Required:

- `grass_date`: release partition date, format `YYYY-MM-DD`

Derived / fixed:

- `region`: `ID`
- task path: `//Manual Tasks/pipeline/offline_process/newdb2old`

## Execution Flow

1. Parse `grass_date` from the user request and validate it matches `YYYY-MM-DD`.
2. Open Data Studio project `map_poi`.
3. Locate `//Manual Tasks/pipeline/offline_process/newdb2old`.
4. Open the task resource/script.
5. Identify the existing release-date parameter or SQL predicate that controls the ID release
   `grass_date`.
6. Change only that `grass_date` value to the requested date.
7. Save the script/resource.
8. Submit the script/resource to Prod.
9. Save the task configuration.
10. Submit the task configuration to Prod.
11. Confirm the Version History shows the new Prod snapshot/version.
12. Open the Scheduler / task trigger entry for `newdb2old`.
13. Trigger the submitted task.
14. Monitor the triggered instance until it reaches a terminal state.
15. If the instance is `Successful`, inspect the task logs or visible output information to
    identify the concrete output table/path when available.
16. Run read-only validation for the requested `grass_date` and `region='ID'` when the output
    target is identifiable.
17. Report the final result.

## Save And Submit Rules

The `newdb2old` task must be updated and submitted in Prod before trigger:

1. After editing the script/resource date, click `Save` for the script/resource.
2. Submit the script/resource to `Prod`.
3. Save the task configuration.
4. Submit the task configuration to `Prod`.
5. Confirm Version History contains the new Prod snapshot/version.
6. Trigger the task from Scheduler / task trigger, not from the editor `Run` button.

Do not stop after Save-only preparation for this workflow.
Do not click the editor `Run`; `Run` creates an editor execution attempt but does not replace
the required Submit/version step and is not the required release trigger.
This workflow is explicitly authorized to submit the `newdb2old` script/resource and task to
Prod for the requested `grass_date`.

### Exact Data Studio Submit UI

Use the task editor's top toolbar upload-arrow icon as the fixed `Submit` entry. Do not
search the whole page for visible text `Submit`, because the toolbar icon may only expose a
tooltip after hover and can be missed by text-based probes.

For task submission:

1. Stay on the `newdb2old` task editor page.
2. Locate the top toolbar row around the `Run` button.
3. In that toolbar, identify the upload-arrow icon, visually the arrow pointing upward from
   a tray. It is usually to the right of the save/duplicate-style icons and to the left of
   the target/crosshair icon and `Scheduler` button.
4. Hovering this icon may show tooltip `Submit`, but the tooltip is not required.
5. Click this upload-arrow icon.
6. Treat the click as successful only if the `Submit Task` modal opens.
7. In the `Submit Task` modal, choose `Environment = Prod`.
8. Keep `Deploy to Scheduler` checked.
9. Click the modal's bottom-right `Submit` button.
10. Confirm Version History shows a new `prod` snapshot/version.

If automation is used, prefer toolbar geometry / icon semantics over text matching:

- anchor on the visible `Run` button
- scan the same toolbar row to the right for icon buttons
- choose the upload-arrow button, not `Run`, stop, save, duplicate, target/crosshair,
  `Scheduler`, grid, ellipsis, export, or Release Center
- verify by waiting for modal title `Submit Task`

Do not use:

- the editor `Run` button
- the left-side `Release Center`
- a blank package list in Release Center
- top-bar ellipsis/export menus
- Playwright fallback

For resource/script submission, use the corresponding resource submit control if Data Studio
shows it. If the task-level `Submit Task` modal includes the changed main resource and deploys
it with the task, record that in the report instead of searching Release Center.

## Date Edit Rules

The allowed edit is limited to the release date. Typical forms include:

```python
grass_date = "2026-05-23"
```

```sql
WHERE grass_date = '2026-05-23'
```

```python
params = {"grass_date": "2026-05-23"}
```

If multiple date-like values exist:

- Prefer the variable or parameter named `grass_date`.
- If there is no named variable, choose the SQL predicate that reads
  `map_poi.app_pipeline_to_search_daily` or the conversion input for `region='ID'`.
- Do not change unrelated dates such as job creation date, log date, or output version unless
  the script clearly derives them from the release `grass_date`.
- If ambiguity remains after inspecting the script, stop and report the exact candidate lines.

## Trigger And Validation

Validation includes both UI/version validation and the Scheduler-triggered task result.

Minimum checks:

1. The script/resource content contains the requested `grass_date`.
2. Script/resource Save succeeded.
3. Script/resource Prod Submit succeeded and creates / updates a Prod snapshot.
4. Task configuration Save succeeded.
5. Task configuration Prod Submit succeeded and creates / updates a Prod snapshot.
6. Version History shows the new Prod snapshot/version after submission.
7. Scheduler / task trigger creates a visible instance or execution record.
8. The triggered instance reaches `Successful`.
9. Logs or task output reference the requested `grass_date`.
10. If the output table/path is identifiable, a read-only existence check passes for
    `grass_date='<GRASS_DATE>'` and `region='ID'`.

Do not claim editor `Run` success. Report Scheduler / task-trigger success instead.

## Stop Conditions

Stop and report a blocker when:

- Chrome Codex extension cannot connect.
- Data Studio requires login, MFA, password, OTP, or CAPTCHA.
- The task cannot be found at `//Manual Tasks/pipeline/offline_process/newdb2old`.
- The date parameter is ambiguous after script inspection.
- Script/resource save or Prod submit fails.
- Task save or Prod submit fails.
- Version History does not show the expected Prod snapshot/version after submit.
- The top toolbar `Submit` icon or `Submit Task` modal cannot be found on the task editor page.
- Scheduler / task trigger fails or creates no visible execution record.
- The triggered instance fails, times out, or remains non-terminal beyond a reasonable wait.
- Read-only validation cannot identify or prove the output when the output target is required.

## Final Report

Report in Chinese with:

- requested `grass_date`
- target task path
- exact date field / SQL predicate changed
- whether script/resource Save + Prod Submit succeeded
- whether task Save + Prod Submit succeeded
- Version History Prod snapshot/version observed
- trigger entry used
- Scheduler / triggered instance id if visible
- final triggered instance status
- output table/path validated, if identifiable
- explicit note that the editor `Run` button was not used
- blocker or caveat, if any
