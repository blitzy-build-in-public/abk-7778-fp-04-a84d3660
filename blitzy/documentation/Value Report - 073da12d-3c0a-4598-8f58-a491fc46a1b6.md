# 1. Value Delivered

Your team can now run a whole estate of Linux servers from one browser session. All nine capabilities the request named are complete: your people watch every server's health as it reports, open a shell on any of them without distributing an SSH key, stop or restart a container, deploy a branch to a host and roll it back, search the logs of every server together, and answer how much downtime the estate had last month. The sign-in, roles, audit trail, packaging and one-command local stack those capabilities rest on are delivered with them, so what you own is a console a team can operate rather than a demonstration.

```mermaid
%%{init: {"theme": "base", "fontFamily": "Inter, Segoe UI, Helvetica, Arial, sans-serif", "layout": "dagre", "htmlLabels": true, "flowchart": {"theme": "base", "look": "classic", "htmlLabels": true, "padding": 3, "nodeSpacing": 16, "rankSpacing": 22, "diagramPadding": 2, "wrappingWidth": 200}, "themeVariables": {"fontSize": "15px", "primaryColor": "#F4F1FE", "primaryTextColor": "#333333", "primaryBorderColor": "#F4F1FE", "lineColor": "#5B39F3"}, "themeCSS": ".nodeLabel { display: block; box-sizing: border-box; width: 172px; padding: 10px 0 } .nodeLabel b { display: block; font-size: 28px; line-height: 34px; font-weight: 600; color: #5B39F3 }"}}%%
flowchart LR
    tile0["<b>2,016</b>engineer-hours"] ~~~ tile1["<b>$201,600</b>cost avoided"] ~~~ tile2["<b>117 hours</b>Blitzy run time"]
```

**Who the work holds, and for how long.** One block is ten engineers for one calendar week.

```mermaid
%%{init: {"theme": "base", "fontFamily": "Inter, Segoe UI, Helvetica, Arial, sans-serif", "gantt": {"displayMode": "compact", "useWidth": 600, "barHeight": 16, "barGap": 0, "topPadding": 28, "leftPadding": 184, "rightPadding": 28, "gridLineStartPadding": 4, "fontSize": 15, "sectionFontSize": 15, "topAxis": true}, "themeVariables": {"taskBkgColor": "#2D1C77", "activeTaskBkgColor": "#5B39F3", "taskTextOutsideColor": "#333333", "taskTextDarkColor": "#333333", "sectionBkgColor": "#FFFFFF", "altSectionBkgColor": "#FFFFFF", "sectionBkgColor2": "#FFFFFF", "titleColor": "#333333", "textColor": "#666666"}, "themeCSS": ".task { stroke: #FFFFFF; stroke-width: 2px; rx: 3px } .active0 { stroke-width: 0 } .taskText, .taskTextOutsideRight, .taskTextOutsideLeft, .grid .tick, .grid ~ .grid .domain { display: none } .grid .domain { display: block; stroke: #FFFFFF; stroke-width: 3000px } .grid ~ .grid .tick { display: block } .grid .tick line { stroke: #E4DEFD } .grid .tick text { font-size: 12px; transform: translateY(-5px) } .activeText0 { display: block } .activeText0:not(.taskTextOutsideRight) { fill: #FFFFFF !important } .sectionTitle0 { transform: translateX(-10px) } .task1 { transform: translateY(8px) } .task2 { transform: translateY(16px) } .task3 { transform: translateY(24px) } .sectionTitle1 { transform: translate(-10px, 8px) } .sectionTitle2 { transform: translate(-10px, 16px) } .sectionTitle3 { transform: translate(-10px, 24px) }"}}%%
gantt
    dateFormat YYYY-MM-DD
    axisFormat Week %-W
    tickInterval 1week
    weekday monday
    todayMarker off
    section Blitzy, 4.9 days
    none of your engineers :active, 2001-01-01, 117.5h
    section 50 engineers, 7.1 days
    held :2001-01-01, 168h; held :2001-01-08, 2.3h; held :2001-01-01, 168h; held :2001-01-08, 2.3h; held :2001-01-01, 168h; held :2001-01-08, 2.3h; held :2001-01-01, 168h; held :2001-01-08, 2.3h; held :2001-01-01, 168h; held :2001-01-08, 2.3h
    section 20 engineers, 17.6 days
    held :2001-01-01, 168h; held :2001-01-08, 168h; held :2001-01-15, 86.3h; held :2001-01-01, 168h; held :2001-01-08, 168h; held :2001-01-15, 86.3h
    section 10 engineers, 35.3 days
    held :2001-01-01, 168h; held :2001-01-08, 168h; held :2001-01-15, 168h; held :2001-01-22, 168h; held :2001-01-29, 168h; held :2001-02-05, 7.1h
```

Building it spared your engineers 50.4 working weeks. That is the working time one of your engineers would have needed, working with an AI coding assistant, to produce all of this with its testing, review and corrections included — and while it was built, that engineer was free for your other work. With an AI coding assistant, a piece of work of this size holds the engineer for every hour of it, because they start it, steer it and check what comes back. With Blitzy, your team approves the plan beforehand and reviews the pull request afterwards, and a run can also pause where only your team can supply an access or take a decision; the building in between is not your engineers' time.

What that is worth to a team with other work waiting is not only the console. Nobody was taken off the release, the migration or the customer work they were already on to produce it, and the time this would have consumed stayed with the priorities your engineers were pursuing.

# 2. What You Can Do Now

All 2,016 completed hours of the work belong to these eleven outcomes, and every one of them is finished and working today.

**Completed hours by capability.**

```mermaid
%%{init: {"theme": "base", "fontFamily": "Inter, Segoe UI, Helvetica, Arial, sans-serif", "xyChart": {"width": 600, "height": 418, "showDataLabel": true, "showDataLabelOutsideBar": true, "plotReservedSpacePercent": 45, "xAxis": {"labelFontSize": 15, "labelPadding": 8, "showTick": false, "axisLineWidth": 1}, "yAxis": {"showLabel": false, "showTick": false, "showTitle": false, "showAxisLine": false}}, "themeVariables": {"xyChart": {"backgroundColor": "#FFFFFF", "plotColorPalette": "#5B39F3", "xAxisLabelColor": "#333333", "xAxisLineColor": "#C9C2E8", "dataLabelColor": "#333333"}}, "themeCSS": ".left-axis text { font-size-adjust: 0.52 } .bar-plot-0 text { font-size: 15px; font-weight: 600 } .bar-plot-0 rect { rx: 2px }"}}%%
xychart-beta horizontal
    x-axis ["One console for your whole fleet", "Install, run and prove it yourself", "Sign in, enrol hosts, audit actions", "Watch every host's metrics live", "Get alerted before your users do", "Open a shell and manage containers", "Search and tail logs fleet-wide", "Deploy and roll back in one step", "Answer how much downtime you had", "See every service and its health", "See the network as it is now"]
    y-axis 0 --> 392
    bar [326, 284, 258, 239, 198, 166, 157, 114, 108, 90, 76]
```

| Capability | What it gives you | Hours | Value |
|---|---|---|---|
| One console for your whole fleet | Every server you manage is in one place, with its state, its recent history and the actions available on it. An engineer works from one session instead of logging in to servers one at a time. | 326 | $32,600 |
| Install, run and prove it yourself | The whole product comes up on one machine with stand-in hosts, and the checks that prove each capability can be re-run on demand. A new engineer sees the system working, and a reviewer re-proves any behaviour before depending on it. | 284 | $28,400 |
| Sign in, enrol hosts, audit actions | People use their own accounts and get only the access their role allows; each server joins under a token you can rotate or revoke; every privileged action is recorded with who took it, on which server, and what came back. Access reviews and incident questions have their answer already written down. | 258 | $25,800 |
| Watch every host's metrics live | CPU, memory, disk and network arrive from every server every 30 seconds; the samples are kept for 30 days as reported and rolled up into coarser series that reach back months. A capacity question or a "what was it doing at 3am" is answered without logging in anywhere. | 239 | $23,900 |
| Get alerted before your users do | Thresholds you set — CPU above 90%, disk above 85%, memory above 95%, a process that has stopped — reach the email and Slack channels the rule names, carrying the host, the value and the threshold, and clear themselves when the server recovers. A single spike wakes nobody, and a silenced alert stays quiet. | 198 | $19,800 |
| Open a shell and manage containers | An operator gets a real shell on any server from the browser, and stops, starts or restarts a container there, pulls an image and reads its logs, with no SSH key to hand out and no jump host to keep. A misbehaving container is dealt with from the same session, and the action is recorded. | 166 | $16,600 |
| Search and tail logs fleet-wide | Log lines from every server are searched in one query, and a live view follows a file as it grows and keeps following through rotation. Finding the line that explains an incident no longer means logging in to each host and grepping by hand. | 157 | $15,700 |
| Deploy and roll back in one step | A branch is deployed to a server and its service restarted with the output shown as it runs and the commits before and after recorded. When the result is wrong, the rollback returns the server to the commit it was on. | 114 | $11,400 |
| Answer how much downtime you had | Uptime is tracked per server, so an SLA report for any window states available time, downtime and incidents, and a timeline shows what happened in the order it happened. The monthly availability figure becomes a report instead of a spreadsheet assembled by hand. | 108 | $10,800 |
| See every service and its health | Services running on your servers are recognised automatically and checked for health, so a service that stops shows as down with its history. You learn that something failed without having to know which service to look for. | 90 | $9,000 |
| See the network as it is now | A map of your servers, what each one talks to and which ports each one exposes is drawn from what the servers themselves report, so it does not go stale waiting for somebody to redraw it. | 76 | $7,600 |

# 3. What Is On Your Branch

The branch holds 321,850 billed lines in 505 files. Code, comments and removed lines are billed; blank lines are not. Of that total, 121,343 billed lines are production code, 190,938 are tests, 5,377 are test data and fixtures, and 4,192 are documentation.

**Billed lines by category.**

```mermaid
%%{init: {"theme": "base", "fontFamily": "Inter, Segoe UI, Helvetica, Arial, sans-serif", "sankey": {"width": 380, "height": 136, "nodeWidth": 8, "nodePadding": 22, "showValues": false, "labelStyle": "outlined", "nodeAlignment": "justify", "linkColor": "#5B39F3"}, "themeVariables": {"mainBkg": "#FFFFFF"}, "themeCSS": ".node:first-child rect { paint-order: stroke; stroke: #FFFFFF; stroke-width: 3000px } .node rect { fill: #5B39F3 } .link { mix-blend-mode: normal !important } .link path { stroke-opacity: 0.35 } .node-labels text { font-size: 15px } .node-labels .sankey-label-bg { font-size: 17px; opacity: 0 }"}}%%
sankey-beta
"321,850 billed lines","Production code, 121,343",121343
"321,850 billed lines","Tests, 190,938",190938
"321,850 billed lines","Test data and fixtures, 5,377",5377
"321,850 billed lines","Documentation, 4,192",4192
```

Each of the four kinds is there for the people who will maintain this after you. The production code is what your servers, your database and your browser actually run: the program installed on each server, the control plane that receives, evaluates and stores what it reports, the dashboard your people work in, and the migrations, images and deployment files that build and place them. The tests are the largest part of the branch, and they are what let a maintainer change a threshold, a query or a screen and be told immediately what else moved. The test data and fixtures hold the recorded host behaviour, the repeatable scenarios and the expected shape of the fleet map, so a problem a maintainer finds can be reproduced the same way twice. The documentation states what each part is for, how to run it, what the retention limits are and where the delivered checks stop, which is what a new maintainer reads before changing anything.

| Category | Files | Code | Comments | Removed | Blank |
|---|---|---|---|---|---|
| Production code | 234 | 73,106 | 48,237 | 0 | 13,354 |
| Tests | 249 | 159,847 | 31,091 | 0 | 31,687 |
| Test data and fixtures | 15 | 3,868 | 1,509 | 0 | 301 |
| Documentation | 7 | 4,192 | 0 | 0 | 720 |

# 4. How It Was Proven

Everything on the branch reached you already checked. The 2,016 completed hours include the testing, review and corrections your own engineers would have carried out, so that effort is part of what you were spared rather than work still ahead of you.

A test run exercises the product the way its users and the other systems it talks to do, so what it establishes is behaviour and not merely that code exists. **10,599 tests pass**: 2,019 of them exercise the program that runs on each server, 6,814 exercise the control plane, its rules and its stored data, 1,707 exercise the dashboard's screens, charts and terminal, and 59 drive the assembled product from outside, through the same interfaces a browser and a server use.

What those checks establish is that each of the nine capabilities works and refuses what it should. Reports arrive on the 30-second cadence; an alert that crosses its threshold is delivered to the email and Slack channels the rule names with the same facts in each, and clears when the server recovers; a shell opens on the host and closes with the session; a container belonging to another host is refused, and an image reference shaped like a command is denied and recorded; a log search with no match returns nothing rather than an error; a deploy whose path lies outside what you configured is refused before anything runs, and a restart that fails leaves the previous version as the rollback target; a server that stops reporting is drawn as down; and a window with no downtime reports full availability rather than a blank. The refusals matter as much as the successes: they are what stops a console that holds a shell on every server from becoming a way in.

# 5. How We Calculated This

Each figure in this report rests on the following, so you can put in your own rate, team size or working pattern and reach your own number.

- **The hours: 2,016.** They are what an engineer working with an AI coding assistant would need for the completed work, with its testing, review and corrections included, and they are the completed hours the Project Guide reports for the same work. Every hour of them is accounted for by one of the eleven outcomes in '2. What You Can Do Now'.
- **The cost: $201,600.** Those 2,016 hours at $100 an hour. It is the engineering cost avoided, before the price of Blitzy; at your own loaded rate the figure scales with it.
- **The working time for one engineer: 50.4 working weeks.** 2,016 hours at 8 hours a day, 40 hours a week and 2,080 hours a year. Working weeks count no weekends; the calendar days in the comparison do.
- **The comparison of who could have done it.** A team divides the work evenly among its engineers, and each of them works 8 hours a day on 5 of every 7 calendar days: 10 engineers would each take 201.6 hours and finish in 35.3 calendar days, 20 in 17.6, and 50 in 7.1. For a team of two or more the comparison favors the team, because it counts none of the time engineers spend handing work to one another.
- **Blitzy's part.** Blitzy ties up no engineer while the run works. The time your team spends approving the plan beforehand and reviewing the pull request afterwards is not counted in this report.
- **Blitzy's run time: 117 hours, 4.9 calendar days.** It counts each clock hour in which the run was working and leaves out the hours it waited. It works around the clock, so 24 of those hours are one calendar day.
- **The lines: 321,850 billed.** They are the lines this delivery is billed for at commit 724db1ec91265c65c59d3bb9c0e3f6ac3f7e36ae. The bill also charges the current Project Guide and the current Value Report once each, and those lines are not in this report's figures.
