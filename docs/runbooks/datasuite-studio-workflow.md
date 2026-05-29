---
name: datasuite-studio-workflow
description: "Use when Codex needs to operate Shopee Data Suite / Data Studio for map_poi-style Python or PySpark manual tasks: open a Data Studio task URL, inspect or edit the Main Resource .py file, download/upload code, save and submit resource or task changes, update Program Arguments such as --es_recall_num, open Scheduler in dev, run a manual instance, and inspect List View execution logs or running logs."
---

# Data Suite Studio Workflow

## Overview

Use this skill for Shopee Data Suite / Data Studio work where the user gives a Studio link, task name, Python resource file, parameter change, or asks to run and inspect a manual task. Prefer the Browser plugin or an authenticated browser session. If login/MFA/SSO is required, let the user complete it; do not handle passwords, OTPs, or CAPTCHA.

Treat save, submit, upload, run, rerun, backfill, delete, and production environment actions as live platform changes. Confirm immediately before those actions unless the user has explicitly requested that exact action in the current turn.

## Entry Points

- Studio task URL pattern: `https://datasuite.shopee.io/studio?project_code=<project>&asset_id=<asset_id>`
- Scheduler dev URL pattern after opening Scheduler: `https://datasuite.shopee.io/scheduler/dev/task/manual/<task_code>/...`
- In this workflow, prefer `dev` whenever an environment choice appears unless the user explicitly asks for another environment.
- The top project selector should show the expected project, for example `Shopee-MAP (map)` / `map_poi (map_poi)`.

## Studio Task Workflow

1. Open the user-provided Data Studio URL.
2. Confirm the loaded task tab and task configuration. For PySpark tasks, expect a `PySpark Configuration` page with:
   - `Main Resource`
   - `Program Arguments`
   - `Spark Properties`
   - top toolbar buttons including `Run`, disabled/enabled save or submit buttons, `Scheduler`, `sync`, and resource navigation icons.
3. Read the current `Program Arguments` before editing. Preserve spacing and unrelated arguments where possible.
4. For parameter-only tasks, edit only the requested argument. Example: change `--es_recall_num 20` to `--es_recall_num 30`.
5. Save and submit the task configuration after confirming the intended change.
6. If the user asks to run the task, use `Run` or `Scheduler` according to their requested workflow and choose `dev` when prompted.

## Python Resource Workflow

1. From the task configuration page, find `Main Resource`.
2. Click the small arrow/open icon at the right side of `Main Resource` to open the `.py` file in a resource editor tab.
3. In the resource editor toolbar:
   - Save icon: saves resource edits.
   - File/search or location icon: shows resource metadata or location depending on the icon.
   - `Download`: downloads the current resource for local editing.
   - `Upload`: uploads a local file and overwrites the resource.
   - Aim/location icon: locates the file in the left asset tree; it may switch the left pane from `Studio` tasks to `Resources`.
   - Submit-style icon: submits the resource version after saving.
4. For code edits, prefer downloading or copying the full file, editing locally, then uploading or replacing the editor content. Keep a local copy/diff when possible.
5. After uploading or editing code, save first, then submit. Confirm before the save/submit/upload actions if the user did not explicitly request them.
6. Return to the task configuration tab after resource submission and check the main task configuration still points at the intended resource.

## Scheduler And Logs

1. On the Studio task configuration page, click the green `Scheduler` button.
2. If an environment menu appears, choose `Dev`.
3. Scheduler opens a separate browser tab/window. Select it if the browser remains on Studio.
4. Verify the Scheduler header:
   - product area shows `Scheduler`
   - environment badge shows `Dev`
   - task name matches the Studio task
   - `Task Code` matches the task from the Studio URL.
5. Click `List View`.
6. If instances are not visible, check or adjust:
   - `Business Time` date range
   - `Instance Code`
   - refresh button
   - pagination.
7. Click the blue `Task Instance Code` link for the relevant submitted or running instance.
8. Inspect status, create/start/end time, duration, execution logs, and running logs. When summarizing logs, include concrete error lines, failed stage/task hints, parameter values, and whether the run used `dev`.

## Safety Checks

- Do not choose `Prod` unless the user explicitly asks for production.
- Do not delete Scheduler items or instances.
- Do not run, rerun, backfill, submit, or upload if the target task/resource is ambiguous.
- Before committing a change, restate the exact task name, file/resource, environment, and parameter/code delta.
- If an OAuth, MFA, CAPTCHA, or password step appears, stop and ask the user to take over.

## Practical Notes

- Data Studio tabs may already be open; click the tab text or use visible page navigation instead of reloading and losing state.
- Some Data Studio elements are easier to click by visible text than by icon labels. If an element appears non-interactive in the accessibility tree, re-snapshot after waiting or use visible text/coordinates carefully.
- The Scheduler link may open in a new tab while the Studio tab remains selected; list or select browser tabs after clicking `Scheduler`.
- The left pane can switch between `Studio` and `Resources`; use the left-side navigation icons or the task tab to re-orient.
