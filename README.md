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
