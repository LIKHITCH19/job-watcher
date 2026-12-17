# job-watcher

Reads public company career boards (Greenhouse, Lever, Ashby, SmartRecruiters and Workday job boards) a few times a
day and keeps new postings whose titles match a short list of early-career analyst roles in the United States:
business analyst, business operations, financial analyst, FP&A and supply chain analyst, plus common alternate
titles.

- `watcher/watch.py`: the reader and the title and US-location filters.
- `rules/title_rules.json`: which titles are kept and which are excluded.
- `watchlist.json` (core list) and `watchlist_big.json` (wide list): the public boards it reads.
- `data/queue/<date>*.jsonl`: postings found that day.

Only public job board pages and their public JSON endpoints are read, at a polite rate, with no sign-in. It never
applies to jobs or contacts anyone. Nothing personal is stored here.

## Credits
Part of the wide board list (greenhouse, lever, ashby, smartrecruiters and workday board addresses added 2026-12-17)
comes from the career-ops employer registry by Santiago Fernández de Valderrama and its contributors,
https://github.com/santifer/career-ops (folder `employers/`), licensed CC BY 4.0, including the third-party lists
credited in that folder's THIRD_PARTY_NOTICES.md. Only board addresses and employer names were taken. Other entries:
feashliaa/job-board-aggregator (MIT).
