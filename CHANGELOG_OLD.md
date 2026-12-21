# Older changes
## 0.4.1 (2026-06-10)
- (skvarel) Typed adapter and instance root namespaces as meta folders for a cleaner object tree

## 0.4.0 (2026-06-07)
- (skvarel) Added read-only wallbox state automaticChargeStatus (automatic charge on plug-in, from /deviceMessages)
- (skvarel) Fixed connectorStatus normalization for OCPP values (e.g. SuspendedEV instead of Suspendedev)
- (skvarel) Documented wallbox connector status values in README
- (skvarel) Added conditional wallbox help tab with data point and status documentation

## 0.3.0 (2026-06-07)
- (skvarel) Added optional wallbox control via Enpal Box web interface (Blazor SignalR)
- (skvarel) New config option: wallbox_enabled (checkbox); Enpal Box URL is derived automatically from InfluxDB URL
- (skvarel) New states under wallbox_control: start, stop, mode, currentMode, connectorStatus

## 0.2.2 (2026-06-05)
- (skvarel) Migrated project rules from GitHub Copilot to Cursor rules
- (skvarel) Updated @alcalzone/release-script to 5.2.1 to fix repository checker error E0036
- (skvarel) Updated @tsconfig/node22 to 22.0.5
- (skvarel) Fixed mixed indentation in admin/jsonConfig.json

## 0.2.1 (2026-05-25)
- (skvarel) Added link to CHANGELOG_OLD.md at readme 
- (skvarel) Updated @alcalzone/release-script and related plugins

## 0.2.0 (2026-04-06)
- (skvarel) Updated minimum Node.js version requirement to >=22
- (skvarel) Normalize unit display: "Percent" is now shown as "%"

## 0.1.10 (2026-04-04)
- (skvarel) Fix prettier formatting in main.js

## 0.1.9 (2026-04-04)
- (skvarel) Update node version to 24.x for check-and-lint workflow

## 0.1.8 (2026-04-04)
- (skvarel) Fixed display of unit "None" in data points - now hidden for cleaner UI

## 0.1.7 (2026-04-04)
- (skvarel) Title and description edited

## 0.1.6 (2026-04-01)
- (skvarel) Added configurable option to show/hide InfluxDB sync info messages

## 0.1.5 (2026-04-01)
- (skvarel) Changed interval configuration from milliseconds to seconds for better usability

## 0.1.4 (2026-04-01)
- (skvarel) Add 7-day cooldown for npm dependencies in Dependabot config (security improvement)

## 0.1.3 (2026-04-01)
- (skvarel) Use node: prefix for built-in Node.js modules (http, https, url, path)

## 0.1.2 (2026-04-01)
- (skvarel) Fixed: [E1040] width and height of logo

## 0.1.1 (2026-03-31)
- (skvarel) Fixed: Logoname

## 0.1.0 (2026-03-31)
- (skvarel) initial release