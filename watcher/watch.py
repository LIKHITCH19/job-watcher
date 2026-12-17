#!/usr/bin/env python3
"""Job feed watcher for job-agent-v2.

Reads watchlist.json, pulls every company's public job feed (Greenhouse, Lever,
Ashby, SmartRecruiters, Workday), keeps titles that look like the owner's six target
roles at entry or mid level in the United States, and appends postings not seen
before to data/queue/<date>.jsonl with the full description text.

No AI is used. Standard library only, so it runs on a plain GitHub Actions runner.

Usage:
  python3 watcher/watch.py                 # normal run
  python3 watcher/watch.py --days 14       # look back further (first run)
  python3 watcher/watch.py --limit 20      # only the first N companies (testing)
"""
import argparse, concurrent.futures as cf, datetime as dt, html, json, os, re, sys, time
import urllib.request, urllib.error

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130 Safari/537.36"

# Title rules (kept in rules/title_rules.json so the weekly learner can tune them)
RULES_PATH = os.path.join(ROOT, "rules", "title_rules.json")
DEFAULT_RULES = {
    "role": r"(analyst|associate|intern|co-?op)",
    "keyword": r"(business|financ|fp\s?&?\s?a|\bfpa\b|planning|operations|supply|demand|logistic|procure|inventory|strateg|revenue|commercial|pricing|reporting|data analyst|budget)",
    "exclude": r"(senior|\bsr\.?\b|\blead\b|principal|\bstaff\b|manager|director|\bvp\b|vice president|head of|controller|chief|\biii\b|\biv\b|engineer|scientist|counsel|attorney|nurse|sales|account executive|recruit|clerk|teller|\bhr\b|human resources|talent|people partner|legal|payroll|tax\b|audit)",
    "non_us": r"(canada|london|india|united kingdom|\buk\b|germany|mexico|philippines|ireland|poland|australia|singapore|toronto|bangalore|bengaluru|hyderabad|paris|brazil|japan|netherlands|spain|costa rica|israel|vancouver|montreal|dublin|berlin|amsterdam|sydney|tokyo|manila)",
}


BIG = False
ON_GITHUB = bool(os.environ.get("GITHUB_ACTIONS"))


def load_rules():
    r = dict(DEFAULT_RULES)
    if os.path.exists(RULES_PATH):
        r.update(json.load(open(RULES_PATH)))
    return {k: re.compile(v, re.I) for k, v in r.items()}


R = load_rules()
US_HINT = re.compile(
    r"(united states|\busa?\b|remote|, ?(AL|AK|AZ|AR|CA|CO|CT|DE|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|DC)\b|"
    r"alabama|alaska|arizona|arkansas|california|colorado|connecticut|delaware|florida|georgia|hawaii|idaho|illinois|indiana|iowa|kansas|kentucky|louisiana|maine|maryland|massachusetts|michigan|minnesota|mississippi|missouri|montana|nebraska|nevada|new hampshire|new jersey|new mexico|new york|north carolina|north dakota|ohio|oklahoma|oregon|pennsylvania|rhode island|south carolina|south dakota|tennessee|texas|utah|vermont|virginia|washington|wisconsin|wyoming)",
    re.I)


def title_ok(t):
    if not t or ("non_us_tags" in R and R["non_us_tags"].search(t)):
        return False
    base = bool(R["role"].search(t)) and bool(R["keyword"].search(t))
    # 12/14: companies name the same job differently (Demand Planner, FP&A Specialist, Strategy & Operations,
    # finance rotational programs), so whole-phrase title families count too. The posting text is judged later.
    fam = "family" in R and bool(R["family"].search(t)) and (
        "rotational" not in t.lower() and "development program" not in t.lower() and "leadership program" not in t.lower()
        or bool(re.search(r"(financ|business|operations|supply|fp)", t, re.I)))
    if fam and not base and "family_exclude" in R and R["family_exclude"].search(t):
        fam = False   # a family-only title (no analyst/associate word) in a shop-floor, clinic, dispatch or event setting
    tx = R["exclude_allow"].sub(" ", t) if "exclude_allow" in R else t
    return (base or fam) and not R["exclude"].search(tx)


US_STRONG = re.compile(r"(united states|\busa\b|\bu\.s\.|, ?(AL|AK|AZ|AR|CA|CO|CT|DE|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|DC)\b|\bUS[-_ ]|puerto rico)")


_NONUS_PATH = os.path.join(ROOT, "rules", "non_us_places.txt")
NON_US_PLACES = set(open(_NONUS_PATH).read().split("\n")) if os.path.exists(_NONUS_PATH) else set()


def _ngrams(loc):
    import unicodedata
    t = re.sub(r"[^a-z ]+", " ", unicodedata.normalize("NFKD", loc).encode("ascii", "ignore").decode().lower()).split()
    return {" ".join(t[i:i + k]) for k in (1, 2, 3) for i in range(len(t) - k + 1)}


def _load_set(name):
    p = os.path.join(ROOT, "rules", name)
    return set(open(p).read().split("\n")) if os.path.exists(p) else set()


US_PLACES = _load_set("us_places.txt")          # US cities (20k+ people) whose name is not also a big foreign city
AMBIGUOUS = _load_set("ambiguous_places.txt")   # Birmingham, Cambridge, Athens ...: decided by the posting text
US_STATES = re.compile(r"\b(alabama|alaska|arizona|arkansas|california|colorado|connecticut|delaware|florida|georgia|hawaii|"
                       r"idaho|illinois|indiana|iowa|kansas|kentucky|louisiana|maine|maryland|massachusetts|michigan|minnesota|"
                       r"mississippi|missouri|montana|nebraska|nevada|new hampshire|new jersey|new mexico|new york|"
                       r"north carolina|north dakota|ohio|oklahoma|oregon|pennsylvania|rhode island|south carolina|"
                       r"south dakota|tennessee|texas|utah|vermont|virginia|washington|west virginia|wisconsin|wyoming|"
                       r"district of columbia|puerto rico)\b", re.I)
US_ABBR = re.compile(r"(?:^|[\s,(/-])(AL|AK|AZ|AR|CA|CO|CT|DE|FL|GA|HI|ID|IL|IN|IA|KS|KY|LA|ME|MD|MA|MI|MN|MS|MO|MT|NE|NV|NH|NJ|"
                     r"NM|NY|NC|ND|OH|OK|OR|PA|RI|SC|SD|TN|TX|UT|VT|VA|WA|WV|WI|WY|DC|PR)(?:$|[\s,)/-])")


def us_location(loc):
    """'us' when the location itself proves a US place, 'foreign' when it names another country or a foreign
    place, otherwise 'unknown' (Remote, 3 Locations, Main Campus, an ambiguous city name)."""
    if not loc or not loc.strip():
        return "unknown"
    if US_STRONG.search(loc) or re.search(r"\bU\.?S\.?A?\b|united states", loc, re.I):
        return "us"
    if re.search(r"\b[A-Z]{1,2}\d[A-Z\d]? ?\d[A-Z]{2}\b", loc) or re.search(r"shire\b", loc, re.I):
        return "foreign"  # UK postcode or English county
    m = re.match(r"^([A-Z]{3})_", loc)  # Workday country codes such as "FRA_Tour Vista"
    if m:
        return "us" if m.group(1) == "USA" else "foreign"
    if US_STATES.search(loc) and not re.search(r"tbilisi|batumi", loc, re.I):
        return "us"  # a full US state name wins over foreign look-alikes ("New Orleans" vs Orleans, France)
    grams = _ngrams(loc)
    if R["non_us"].search(loc) or (NON_US_PLACES and grams & NON_US_PLACES):
        return "foreign"
    if US_STATES.search(loc) or US_ABBR.search(loc) or (grams & US_PLACES):
        return "us"
    return "unknown"


def us_ok(loc):
    """Listing-stage filter: drop jobs whose location is foreign. Unknown locations are kept until the full
    posting is read (us_final)."""
    return us_location(loc) != "foreign"


def us_final(job):
    """Keep a job only when it is proven to be in the United States (US jobs only, any work type).
    Returns (keep, reason)."""
    where = us_location(job.get("location") or "")
    others = [us_location(x or "") for x in job.get("other_locations") or []]
    if where == "us" or "us" in others:
        return True, "location"
    if where == "foreign":
        return False, "foreign location"
    d = job.get("description") or ""
    if len(d) < 300:
        # Workday detail blocked on cloud servers: the daily run must confirm the country in the browser
        return True, "needs_us_check"
    head = d[:6000]
    us = (US_STATES.search(head) or re.search(r"united states|\bU\.S\.(?:A\.)?(?=\W)|\bUSA\b|\bUS-based\b|"
                                               r"remote[^.\n]{0,30}\b(?:US|U\.S\.)\b|\$\s?\d{2,3},\d{3}|401\s?\(?k\)?|e-verify|"
                                               r"equal (?:employment )?opportunity employer|protected veteran|"
                                               r"pay transparency|w-2\b|eeo\b", d, re.I)
          or US_ABBR.search(head))
    foreign = R["non_us"].search(head)
    if us and not (foreign and not US_STATES.search(head)):
        return True, "posting text"
    return False, "no proof of a US location"


YEARS_RE = re.compile(r"(\d{1,2})\s*(?:\+|plus)?\s*(?:-|to|–)?\s*(?:\d{1,2})?\s*\+?\s*years?(?:'s)?\s+(?:of\s+)?(?:\w+\s+){0,4}?(?:experience|exp\b)", re.I)


WORDNUM = {"one": "1", "two": "2", "three": "3", "four": "4", "five": "5", "six": "6", "seven": "7", "eight": "8", "nine": "9", "ten": "10"}


def min_years(desc):
    """Smallest 'N years ... experience' in the posting (digits or words), or None."""
    d = re.sub(r"\b(" + "|".join(WORDNUM) + r")\b", lambda m: WORDNUM[m.group(1).lower()], desc or "", flags=re.I)
    v = [int(x) for x in YEARS_RE.findall(d) if 0 < int(x) < 16]
    return min(v) if v else None


def text_of(h):
    if not h:
        return ""
    h = html.unescape(html.unescape(h))  # Greenhouse content is escaped twice
    h = re.sub(r"<(br|/p|/li|/h\d|/div)[^>]*>", "\n", h, flags=re.I)
    h = re.sub(r"<li[^>]*>", "- ", h, flags=re.I)
    h = re.sub(r"<[^>]+>", "", h)
    h = html.unescape(h).replace("\xa0", " ").replace("\u200b", "")
    h = re.sub(r"[ \t\r]+", " ", h)
    return re.sub(r"\n\s*\n+", "\n\n", h).strip()


def get(url, data=None, tries=3):
    if BIG:
        tries = min(tries, 2)
    for i in range(tries):
        try:
            req = urllib.request.Request(url, data=json.dumps(data).encode() if data is not None else None,
                                         headers={"User-Agent": UA, "Accept": "application/json",
                                                  **({"Content-Type": "application/json"} if data is not None else {})})
            with urllib.request.urlopen(req, timeout=12 if BIG else 30) as r:
                return json.loads(r.read().decode("utf-8", "replace"))
        except urllib.error.HTTPError as e:
            if e.code in (404, 410, 400):
                raise
            time.sleep(2 * (i + 1))
        except Exception:
            time.sleep(2 * (i + 1))
    raise RuntimeError("failed after retries")


def norm(s):
    return re.sub(r"[^a-z0-9]+", " ", (s or "").lower()).strip()


LINK_KEEP = {"reqid", "req", "jobid", "jid", "pid", "id", "job", "showjob", "vacancyno"}
LINK_DROP = {"jr_id", "trk", "ref", "refid", "src", "source", "sid", "sessionid", "gclid", "fbclid",
             "lang", "locale", "siteid", "page", "action", "focus", "postingseq"}
LINK_ID = re.compile(r"id$|req|job|vacanc|posting|opening|folder|opportunity")


def link_key(url):
    """Same normalisation as tracker.py on the Mac, so a job already in any Excel tracker is recognised."""
    url = (url or "").strip()
    m = re.search(r"greenhouse\.io/([^/]+)/jobs/(\d+)", url) or re.search(r"gh_jid=(\d+)", url)
    if m:
        return f"greenhouse:{m.group(m.lastindex)}"
    base, _, query = url.split("#")[0].partition("?")
    keep = []
    for part in query.split("&"):
        k, _, v = part.partition("=")
        kl = k.lower()
        if v and kl not in LINK_DROP and not kl.startswith("utm_") and (kl in LINK_KEEP or LINK_ID.search(kl)):
            keep.append(f"{kl}={v.lower()}")
    return base.rstrip("/").lower() + ("?" + "&".join(sorted(keep)) if keep else "")


def iso(ts):
    return ts.strftime("%Y-%m-%d")


PAY_RE = re.compile(r"\$\s?\d{2,3}(?:,\d{3}|\.\d+)?\s?[kK]?(?:\s?(?:-|–|to)\s?\$?\s?\d{2,3}(?:,\d{3}|\.\d+)?\s?[kK]?)?(?:\s?(?:per|/|an?)\s?(?:hour|hr|year|yr|annually))?")


def pay_of(desc):
    m = [x.group(0).strip() for x in PAY_RE.finditer(desc or "")]
    m = [x for x in m if re.search(r"\d{2,3},\d{3}|\d+\s?[kK]|hour|hr", x)]
    return m[0] if m else ""


def work_type_of(loc, desc):
    t = f"{loc or ''} {(desc or '')[:4000]}".lower()
    remote_words = re.search(r"fully remote|100% remote|remote position|work from home|work at home", t)
    office_words = re.search(r"on-?site|in-?office|in office", t)
    if re.search(r"\bhybrid\b", t) or (remote_words and office_words):
        return "Hybrid"
    if re.search(r"\bremote\b", (loc or "").lower()) or re.search(r"fully remote|100% remote|remote position|work from home|work at home", t):
        return "Remote"
    if re.search(r"on-?site|in-?office|in office", t):
        return "On-site"
    return ""


def job(ats, c, title, loc, posted, url, jid, desc, extra=None):
    name = c.get("company") or c["id"]
    d = {"ats": ats, "board": c["id"], "company": name, "title": html.unescape(title).strip(), "location": (loc or "").strip(),
         "posted": posted, "url": url, "job_id": f"{ats}:{c['id']}:{jid}", "description": desc}
    if extra:
        d.update({k: v for k, v in extra.items() if v})
    if not d.get("pay"):
        d["pay"] = pay_of(desc)
    if not d.get("work_type"):
        d["work_type"] = work_type_of(loc, desc)
    if c.get("source", "").startswith("feashliaa"):
        # wide-sweep boards only know the board code (for example "rb" is the Federal Reserve Bank of Dallas)
        d["company_is_board_code"] = True
    return d


def greenhouse(c, cutoff):
    if BIG:  # wide sweep: list titles only, then fetch the description of each match
        j = get(f"https://boards-api.greenhouse.io/v1/boards/{c['id']}/jobs")
        for x in j.get("jobs", []):
            if title_ok(x.get("title")) and us_ok((x.get("location") or {}).get("name")):
                try:
                    x["content"] = get(f"https://boards-api.greenhouse.io/v1/boards/{c['id']}/jobs/{x['id']}").get("content")
                except Exception:
                    x["content"] = ""
    else:
        j = get(f"https://boards-api.greenhouse.io/v1/boards/{c['id']}/jobs?content=true")
    out = []
    for x in j.get("jobs", []):
        t, loc = x.get("title"), (x.get("location") or {}).get("name")
        pub = x.get("first_published") or x.get("updated_at") or ""
        if not (title_ok(t) and us_ok(loc)) or (pub and pub[:10] < cutoff):
            continue
        cc = dict(c, company=x.get("company_name") or c["company"]) if x.get("company_name") else c
        if x.get("company_name"):
            cc["source"] = ""
        out.append(job("greenhouse", cc, t, loc, pub[:10], x.get("absolute_url"), x.get("id"), text_of(x.get("content"))))
    return out


def lever(c, cutoff):
    j = get(f"https://api.lever.co/v0/postings/{c['id']}?mode=json")
    out = []
    for x in j if isinstance(j, list) else []:
        t, loc = x.get("text"), (x.get("categories") or {}).get("location")
        pub = dt.datetime.utcfromtimestamp((x.get("createdAt") or 0) / 1000).strftime("%Y-%m-%d")
        if not (title_ok(t) and us_ok(loc)) or pub < cutoff:
            continue
        desc = (x.get("descriptionPlain") or "") + "\n\n" + "\n\n".join(
            f"{l.get('text','')}\n{text_of(l.get('content',''))}" for l in x.get("lists", []))
        out.append(job("lever", c, t, loc, pub, x.get("hostedUrl"), x.get("id"), desc.strip(),
                       {"work_type": x.get("workplaceType"), "commitment": (x.get("categories") or {}).get("commitment")}))
    return out


def ashby(c, cutoff):
    j = get(f"https://api.ashbyhq.com/posting-api/job-board/{c['id']}?includeCompensation=true")
    out = []
    for x in j.get("jobs", []):
        t = x.get("title")
        loc = " ".join(filter(None, [x.get("location"), "Remote" if x.get("isRemote") else ""]))
        pub = (x.get("publishedAt") or "")[:10]
        if not (title_ok(t) and us_ok(loc)) or (pub and pub < cutoff) or x.get("isListed") is False:
            continue
        comp = (x.get("compensation") or {}).get("compensationTierSummary")
        out.append(job("ashby", c, t, loc, pub, x.get("jobUrl"), x.get("id"), x.get("descriptionPlain") or text_of(x.get("descriptionHtml")),
                       {"pay": comp, "work_type": x.get("workplaceType"), "commitment": x.get("employmentType")}))
    return out


def smartrecruiters(c, cutoff):
    j = get(f"https://api.smartrecruiters.com/v1/companies/{c['id']}/postings?limit=100")
    out = []
    for x in j.get("content", []):
        t = x.get("name")
        L = x.get("location") or {}
        if (L.get("country") or "us").lower() != "us":
            continue
        loc = ", ".join(filter(None, [L.get("city"), L.get("region"), "Remote" if L.get("remote") else ""]))
        pub = (x.get("releasedDate") or "")[:10]
        if not title_ok(t) or (pub and pub < cutoff):
            continue
        try:
            d = get(f"https://api.smartrecruiters.com/v1/companies/{c['id']}/postings/{x['id']}")
            secs = (d.get("jobAd") or {}).get("sections") or {}
            desc = "\n\n".join(text_of((secs.get(k) or {}).get("text")) for k in ("companyDescription", "jobDescription", "qualifications", "additionalInformation"))
        except Exception:
            desc = ""
        out.append(job("smartrecruiters", c, t, loc, pub, f"https://jobs.smartrecruiters.com/{c['id']}/{x['id']}", x.get("id"), desc))
    return out


def workday(c, cutoff_days):
    tenant, wd, site = c["id"].split("|")
    base = f"https://{tenant}.{wd}.myworkdayjobs.com"
    seen, out = set(), []
    for q in (("analyst",) if BIG else ("analyst", "associate", "intern", "planner")):
        try:
            j = get(f"{base}/wday/cxs/{tenant}/{site}/jobs", {"appliedFacets": {}, "limit": 20, "offset": 0, "searchText": q})
        except Exception:
            continue
        for x in j.get("jobPostings", []):
            t, p, path = x.get("title"), x.get("postedOn") or "", x.get("externalPath")
            if not path or path in seen:
                continue
            seen.add(path)
            m = re.search(r"(\d+)\+? Days", p)
            age = 0 if re.search(r"Today", p) else 1 if re.search(r"Yesterday", p) else (int(m.group(1)) if m else 99)
            loc = x.get("locationsText")
            if age > cutoff_days or not (title_ok(t) and us_ok(loc)):
                continue
            desc, extra = "", {}
            try:
                if BIG or ON_GITHUB:
                    raise RuntimeError("skip detail: Workday answers 429 to cloud servers; the daily run reads the page")
                d = get(f"{base}/wday/cxs/{tenant}/{site}{path}", tries=1).get("jobPostingInfo", {})
                desc = text_of(d.get("jobDescription"))
                loc = d.get("location") or loc
                extra = {"commitment": d.get("timeType"), "req": d.get("jobReqId")}
                if d.get("startDate"):
                    p = d["startDate"]
            except Exception:
                pass
            posted = p if re.match(r"\d{4}-\d\d-\d\d", p) else iso(dt.datetime.utcnow() - dt.timedelta(days=age))
            out.append(job("workday", c, t, loc, posted[:10], f"{base}/{site}{path}", path.rsplit("_", 1)[-1], desc,
                           {**extra, "detail_api": f"{base}/wday/cxs/{tenant}/{site}{path}"}))
    return out


# ---- More employer systems (12/17/2026). Request shapes follow the open-source career-ops providers (MIT,
# github.com/santifer/career-ops): public, no sign-in endpoints of each employer's own career site, one board at a time.
BROWSER_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"


def fetch(url, data=None, headers=None, tries=2, want="json"):
    """GET or POST. want: json | text | (text, final_url) when want == 'page'. 404/410/400 are raised at once."""
    h = {"User-Agent": BROWSER_UA, "Accept": "application/json" if want == "json" else "text/html,*/*", "Accept-Language": "en-US"}
    if data is not None:
        h["Content-Type"] = "application/json"
    h.update(headers or {})
    for i in range(tries):
        try:
            req = urllib.request.Request(url, data=json.dumps(data).encode() if data is not None else None, headers=h)
            with urllib.request.urlopen(req, timeout=15) as r:
                body = r.read(6_000_000).decode("utf-8", "replace")
                if want == "json":
                    return json.loads(body)
                return (body, r.geturl()) if want == "page" else body
        except urllib.error.HTTPError as e:
            if e.code in (404, 410, 400):
                raise
            time.sleep(2 * (i + 1))
        except Exception:
            time.sleep(2 * (i + 1))
    raise RuntimeError("failed after retries")


def _gone(url):
    raise urllib.error.HTTPError(url, 404, "board not found", None, None)


def _ld(page):
    """(datePosted YYYY-MM-DD or '', description text) from a job page's JSON-LD or meta tags."""
    posted, desc = "", ""
    m = re.search(r'"datePosted"\s*:\s*"(\d{4}-\d{2}-\d{2})', page) or re.search(r'itemprop="datePosted"[^>]*content="(\d{4}-\d{2}-\d{2})', page) \
        or re.search(r'content="(\d{4}-\d{2}-\d{2})[^"]*"[^>]*itemprop="datePosted"', page)
    if m:
        posted = m.group(1)
    for blob in re.findall(r'<script[^>]*application/ld\+json[^>]*>([\s\S]*?)</script>', page):
        try:
            j = json.loads(blob)
        except Exception:
            continue
        for x in (j if isinstance(j, list) else [j]):
            if isinstance(x, dict) and x.get("description"):
                desc = text_of(html.unescape(str(x["description"])))
                posted = posted or str(x.get("datePosted") or "")[:10]
    if not desc:
        m = re.search(r'itemprop="description"[^>]*>([\s\S]{200,40000}?)</(?:span|div|section)>\s*</', page)
        desc = text_of(m.group(1)) if m else ""
    return posted, desc[:20000]


def workable(c, cutoff):
    j = fetch(f"https://apply.workable.com/api/v1/widget/accounts/{c['id']}?details=true")
    out, done = [], set()
    for x in j.get("jobs") or []:
        t, pub = x.get("title"), str(x.get("published_on") or "")[:10]
        country = str(x.get("country") or "")
        loc = ", ".join(filter(None, [x.get("city"), x.get("state"), country, "Remote" if x.get("telecommuting") else ""]))
        code = x.get("shortcode") or x.get("shortlink") or x.get("url")
        if code in done or not title_ok(t) or (pub and pub < cutoff):
            continue
        if country and country.lower() not in ("united states", "usa", "us", "united states of america"):
            continue
        if not country and not us_ok(loc):
            continue
        done.add(code)
        out.append(job("workable", c, t, loc, pub, x.get("url") or x.get("shortlink"), x.get("shortcode"), text_of(x.get("description") or "")))
    return out


_ORA_FACETS = "LOCATIONS%3BWORK_LOCATIONS%3BWORKPLACE_TYPES%3BTITLES%3BCATEGORIES%3BORGANIZATIONS%3BPOSTING_DATES%3BFLEX_FIELDS"


def oraclecloud(c, cutoff):
    host, site = c["id"].split("/", 1)
    base = f"https://{host}/hcmRestApi/resources/latest"
    out = []
    for offset in (0, 200):
        url = (f"{base}/recruitingCEJobRequisitions?onlyData=true&expand=requisitionList.workLocation,requisitionList.secondaryLocations"
               f"&finder=findReqs;siteNumber={site},facetsList={_ORA_FACETS},limit=200,sortBy=POSTING_DATES_DESC,offset={offset}&limit=200&offset={offset}")
        items = (fetch(url).get("items") or [{}])
        rows = (items[0] or {}).get("requisitionList") or []
        old = False
        for x in rows:
            t, pub, loc = x.get("Title"), str(x.get("PostedDate") or "")[:10], str(x.get("PrimaryLocation") or "")
            if pub and pub < cutoff:
                old = True
                continue
            if not title_ok(t) or not us_ok(loc):
                continue
            rid = str(x.get("Id"))
            desc = text_of(html.unescape(str(x.get("ShortDescriptionStr") or "")))
            try:
                d = fetch(f'{base}/recruitingCEJobRequisitionDetails?expand=all&onlyData=true&finder=ById;Id=%22{rid}%22,siteNumber={site}')
                it = (d.get("items") or [{}])[0]
                full = "\n\n".join(text_of(html.unescape(str(it.get(k) or ""))) for k in
                                   ("ExternalDescriptionStr", "ExternalResponsibilitiesStr", "ExternalQualificationsStr", "CorporateDescriptionStr"))
                desc = full.strip() or desc
            except Exception:
                pass
            out.append(job("oraclecloud", c, t, loc, pub, f"https://{host}/hcmUI/CandidateExperience/en/sites/{site}/job/{rid}", rid, desc))
        if old or len(rows) < 200:
            break
    return out


def paylocity(c, cutoff):
    url = f"https://recruiting.paylocity.com/Recruiting/Jobs/All/{c['id']}"
    page, final = fetch(url, want="page")
    if "JobNotFound" in final:
        _gone(url)
    m = re.search(r"window\.pageData\s*=\s*(\{[\s\S]*?\});\s*</script>", page)
    if not m:
        raise RuntimeError("no pageData")
    out = []
    for x in json.loads(m.group(1)).get("Jobs") or []:
        if not isinstance(x, dict) or x.get("IsInternal") is True:
            continue
        t, pub = x.get("JobTitle"), str(x.get("PublishedDate") or "")[:10]
        L = x.get("JobLocation") or {}
        loc = str(x.get("LocationName") or "") or ", ".join(filter(None, [L.get("City"), L.get("State")]))
        if L.get("State") and str(L.get("State")) not in loc:
            loc = f"{loc}, {L.get('State')}"
        if not title_ok(t) or (pub and pub < cutoff) or not pub or not us_ok(loc):
            continue
        ju = f"https://recruiting.paylocity.com/Recruiting/Jobs/Details/{x.get('JobId')}"
        try:
            _, desc = _ld(fetch(ju, want="text"))
        except Exception:
            desc = ""
        out.append(job("paylocity", c, t, loc, pub, ju, x.get("JobId"), desc))
    return out


def jazzhr(c, cutoff):
    base = f"https://{c['id']}.applytojob.com"
    page = fetch(base + "/apply", want="text")
    out, done = [], set()
    for m in re.finditer(r'<a[^>]+href="(https?://[^"]*applytojob\.com/apply/([A-Za-z0-9]+)/[^"]*)"[^>]*>([\s\S]*?)</a>([\s\S]{0,400})', page):
        ju, jid, t, tail = m.group(1), m.group(2), text_of(m.group(3)).strip(), m.group(4)
        if jid in done or not title_ok(t):
            continue
        done.add(jid)
        lm = re.search(r'fa-map-marker[^>]*></i>\s*([^<]{2,80})<', tail)
        loc = html.unescape(lm.group(1)).strip() if lm else ""
        if loc and not us_ok(loc):
            continue
        try:
            pub, desc = _ld(fetch(ju, want="text"))
        except Exception:
            continue
        if not pub or pub < cutoff:   # no date on the page = cannot prove it is fresh, so it is not queued
            continue
        out.append(job("jazzhr", c, t, loc, pub, ju, jid, desc))
        if len(out) >= 15:
            break
    return out


def adp_myjobs(c, cutoff):
    api = "https://myjobs.adp.com/public/staffing/v1"
    org = str(fetch(f"{api}/career-site/{c['id']}").get("orgoid") or "").strip()
    if not org:
        raise RuntimeError("no orgoid")
    h = {"orgoid": org}
    j = fetch(f"{api}/job-requisitions?rb=CareerSite&$top=200&$skip=0", headers=h)
    out = []
    for x in j.get("jobRequisitions") or []:
        t = x.get("jobTitle") or x.get("publishedJobTitle") or x.get("requisitionTitle")
        rid = str(x.get("reqId") or "")
        places = []
        for w in x.get("workLocations") or x.get("requisitionLocations") or []:
            a = (w or {}).get("address") or w or {}
            sub = a.get("countrySubdivisionLevel1") or {}
            places.append(", ".join(filter(None, [str(a.get("cityName") or ""), str(sub.get("codeValue") or sub.get("shortName") or "") if isinstance(sub, dict) else str(sub)])))
        loc = " | ".join(p for p in places if p)
        if not rid or not title_ok(t) or (loc and not us_ok(places[0])):
            continue
        try:
            d = (fetch(f"{api}/job-requisitions/{rid}?rb=CareerSite&lang=en_US", headers=h).get("jobRequisitions") or [{}])[0]
        except Exception:
            continue
        pub = str(d.get("postingDate") or x.get("postingDate") or "")[:10]
        if not pub or pub < cutoff:
            continue
        out.append(job("adp-myjobs", c, t, loc, pub, f"https://myjobs.adp.com/{c['id']}/cx/job-details?reqId={rid}", rid, text_of(str(d.get("jobDescription") or ""))))
        if len(out) >= 15:
            break
    return out


def successfactors(c, cutoff):
    origin = f"https://{c['id']}"
    out, done = [], set()
    try:   # newer sites: JSON search, newest first, carries the start date
        for kw in ("analyst", "planner"):
            j = fetch(f"{origin}/services/recruiting/v1/jobs", data={"keywords": kw, "locale": "en_US", "location": "", "pageNumber": 0, "sortBy": "recent"})
            for r in j.get("jobSearchResult") or []:
                x = (r or {}).get("response") or {}
                t, jid = x.get("unifiedStandardTitle") or x.get("title"), str(x.get("id") or "")
                m = re.match(r"(\d{1,2})/(\d{1,2})/(\d{2,4})", str(x.get("unifiedStandardStart") or ""))
                pub = f"{int(m.group(3)) % 100 + 2000:04d}-{int(m.group(1)):02d}-{int(m.group(2)):02d}" if m else ""
                locs = x.get("jobLocationShort") or []
                loc = " | ".join(html.unescape(str(v)) for v in locs) if isinstance(locs, list) else str(locs)
                if not jid or jid in done or not title_ok(t) or not pub or pub < cutoff or not us_ok(loc.split(" | ")[0]):
                    continue
                done.add(jid)
                slug = re.sub(r"[^A-Za-z0-9-]+", "-", str(x.get("unifiedUrlTitle") or x.get("urlTitle") or "job")).strip("-") or "job"
                ju = f"{origin}/job/{slug}/{jid}-en_US"
                try:
                    _, desc = _ld(fetch(ju, want="text"))
                except Exception:
                    desc = ""
                out.append(job("successfactors", c, t, loc, pub, ju, jid, desc))
        if out:
            return out
    except urllib.error.HTTPError as e:
        if e.code not in (404, 400):
            raise
    except Exception:
        pass
    # older sites: an HTML list with no dates; a posting is queued only if its own page states a posting date
    page = fetch(f"{origin}/tile-search-results/?q=analyst&sortColumn=referencedate&sortDirection=desc&startrow=0", want="text")
    for block in re.findall(r'<li class="job-tile job-id-\d+\b[\s\S]*?</li>', page)[:40]:
        um, tm = re.search(r'data-url="([^"]+)"', block), re.search(r'class="jobTitle-link[^"]*"[^>]*>([\s\S]*?)</a>', block)
        if not um or not tm:
            continue
        t, ju = text_of(tm.group(1)).strip(), origin + html.unescape(um.group(1))
        if ju in done or not title_ok(t):
            continue
        done.add(ju)
        try:
            dp = fetch(ju, want="text")
        except Exception:
            continue
        pub, desc = _ld(dp)
        lm = re.search(r'itemprop="(?:jobLocation|addressLocality)"[^>]*content="([^"]+)"', dp) or re.search(r'class="jobGeoLocation"[^>]*>([^<]+)<', dp)
        loc = html.unescape(lm.group(1)).strip() if lm else ""
        if not pub or pub < cutoff or not us_ok(loc):
            continue
        out.append(job("successfactors", c, t, loc, pub, ju, ju.rstrip("/").split("/")[-1], desc))
        if len(out) >= 10:
            break
    return out


def refill():
    """Fill in missing Workday descriptions in every queue file (slowly, one at a time)."""
    if ON_GITHUB:
        print(json.dumps({"refilled": 0, "note": "skipped on GitHub (Workday answers 429 to cloud servers)"}))
        return
    qdir = os.path.join(ROOT, "data", "queue")
    fixed = 0
    for fn in sorted(os.listdir(qdir)):
        p = os.path.join(qdir, fn)
        jobs = [json.loads(l) for l in open(p) if l.strip()]
        for j in jobs:
            if j["ats"] != "workday" or len(j.get("description") or "") >= 300:
                continue
            api = j.get("detail_api")
            if not api:
                m = re.match(r"https://([^.]+)\.(wd\d+)\.myworkdayjobs\.com/([^/]+)(/job/.+)$", j["url"])
                if not m:
                    continue
                api = f"https://{m.group(1)}.{m.group(2)}.myworkdayjobs.com/wday/cxs/{m.group(1)}/{m.group(3)}{m.group(4)}"
            for wait in (1, 4, 10):
                time.sleep(wait)
                try:
                    d = get(api, tries=1).get("jobPostingInfo", {})
                    j["description"] = text_of(d.get("jobDescription"))
                    j["commitment"] = d.get("timeType") or j.get("commitment")
                    j["req"] = d.get("jobReqId") or j.get("req")
                    fixed += 1
                    break
                except Exception as e:
                    j["detail_error"] = str(e)[:120]
        with open(p, "w") as fh:
            for j in jobs:
                fh.write(json.dumps(j, ensure_ascii=False) + "\n")
    print(json.dumps({"refilled": fixed}))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--refill", action="store_true")
    ap.add_argument("--days", type=int, default=3)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--big", action="store_true", help="wide sweep over watchlist_big.json (once a day)")
    ap.add_argument("--list", default="big", help="which wide list: big (watchlist_big.json) or more (watchlist_more.json)")
    ap.add_argument("--shard", type=int, default=0)
    ap.add_argument("--shards", type=int, default=1)
    a = ap.parse_args()
    global BIG
    BIG = a.big
    if a.refill:
        return refill()
    now = dt.datetime.utcnow()
    cutoff = iso(now - dt.timedelta(days=a.days))
    wl = json.load(open(os.path.join(ROOT, f"watchlist_{a.list}.json" if a.big else "watchlist.json")))["companies"]
    if a.shards > 1:
        wl = wl[a.shard::a.shards]
    if a.limit:
        wl = wl[: a.limit]
    tag = f"_{a.list}_s{a.shard}" if a.big else ""
    dead = {}
    if a.big:  # boards that answered "not found" before are gone; skip them and carry the record forward
        import glob
        for f in glob.glob(os.path.join(ROOT, "data", f"source_health_{a.list}_s*.json")):
            for k, v in json.load(open(f)).items():
                if v.get("status", "").startswith(("http 404", "http 410")):
                    dead[k] = v
        wl = [c for c in wl if f"{c['ats']}:{c['id']}" not in dead]
    seen_path = os.path.join(ROOT, "data", f"seen{tag}.json")
    seen = json.load(open(seen_path)) if os.path.exists(seen_path) else {}
    if a.big:  # also skip anything the core watcher already queued (read only)
        core_seen = os.path.join(ROOT, "data", "seen.json")
        seen_core = json.load(open(core_seen)) if os.path.exists(core_seen) else {}
    else:
        seen_core = {}
    staffing = [s.strip().lower() for s in open(os.path.join(ROOT, "data", "staffing-agencies.txt")) if s.strip() and not s.startswith("#")]

    health = {}
    found = []

    def run(c):
        f = {"greenhouse": greenhouse, "lever": lever, "ashby": ashby, "smartrecruiters": smartrecruiters,
             "workable": workable, "oraclecloud": oraclecloud, "paylocity": paylocity, "jazzhr": jazzhr,
             "adp-myjobs": adp_myjobs, "successfactors": successfactors}.get(c["ats"])
        try:
            res = workday(c, a.days) if c["ats"] == "workday" else f(c, cutoff)
            return c, res, "ok"
        except urllib.error.HTTPError as e:
            return c, [], f"http {e.code}"
        except Exception as e:
            return c, [], f"error {type(e).__name__}"

    read_ok = 0   # boards that answered, with or without matches (12/14: feeds_ok only counted boards with matches)
    with cf.ThreadPoolExecutor(max_workers=48 if a.big else 12) as ex:
        for c, res, status in ex.map(run, wl):
            if status == "ok":
                read_ok += 1
            if a.big and status == "ok" and not res:
                continue  # wide sweep: keep health small, record only failures and boards with matches
            health[f"{c['ats']}:{c['id']}"] = {"status": status, "matches": len(res), "checked": now.isoformat(timespec="minutes") + "Z"}
            found.extend(res)

    if a.big:
        # Boards that errored under parallel load (often rate limiting): retry one at a time, slowly, within 8 minutes
        t_end = time.time() + 480
        retry = [c for c in wl if health.get(f"{c['ats']}:{c['id']}", {}).get("status", "").startswith("error")]
        for c in retry:
            if time.time() > t_end:
                break
            time.sleep(1.5)
            c2, res, status = run(c)
            if status == "ok":
                read_ok += 1
            k = f"{c['ats']}:{c['id']}"
            if status == "ok" and not res:
                health.pop(k, None)
            else:
                health[k] = {"status": status, "matches": len(res), "checked": now.isoformat(timespec="minutes") + "Z"}
            found.extend(res)
        health_carry = {k: v for k, v in dead.items()}
    else:
        health_carry = {}

    # Second, slower pass for Workday details that failed under parallel load (not on GitHub: always 429 there)
    for j in ([] if ON_GITHUB else found):
        if j["ats"] == "workday" and len(j.get("description") or "") < 300 and j.get("detail_api"):
            for wait in (2, 5, 10):
                time.sleep(wait)
                try:
                    d = get(j["detail_api"], tries=1).get("jobPostingInfo", {})
                    j["description"] = text_of(d.get("jobDescription"))
                    j["commitment"] = d.get("timeType") or j.get("commitment")
                    j["req"] = d.get("jobReqId") or j.get("req")
                    break
                except Exception:
                    continue
    # Drop postings that ask for 5+ years, and collapse one posting listed in several cities
    kept, by_ct = [], {}
    for j in found:
        y = min_years(j.get("description"))
        if y is not None and y >= 5:
            continue
        if j["ats"] == "workday" and len(j.get("description") or "") < 300:
            j["needs_browser_description"] = True
        k = (norm(j["company"]), norm(j["title"]))
        if k in by_ct:
            first = by_ct[k]
            first.setdefault("other_locations", []).append(j.get("location"))
            seen[j["job_id"]] = {"first_seen": "same posting, other city", "title": j["title"], "company": j["company"]}
            continue
        by_ct[k] = j
        kept.append(j)
    found = kept

    us_kept = []
    for j in found:
        keep, why = us_final(j)
        if not keep:
            continue
        if why == "needs_us_check":
            j["needs_us_check"] = True
        us_kept.append(j)
    found = us_kept

    tp = os.path.join(ROOT, "data", "tracker_seen.json")
    ts = json.load(open(tp)) if os.path.exists(tp) else {"links": [], "keys": [], "reqs": []}
    t_links, t_keys = set(ts["links"]), set(ts["keys"])
    new = []
    for j in found:
        if j["job_id"] in seen or j["job_id"] in seen_core:
            continue
        loc_first = (j.get("location") or "").split(";")[0]
        if link_key(j["url"]) in t_links or "|".join(norm(x) for x in (j["company"], j["title"], loc_first)) in t_keys:
            seen[j["job_id"]] = {"first_seen": "in an earlier Excel tracker", "title": j["title"], "company": j["company"]}
            continue
        if any(s and s in j["company"].lower() for s in staffing):
            continue
        seen[j["job_id"]] = {"first_seen": now.isoformat(timespec="minutes") + "Z", "title": j["title"], "company": j["company"]}
        j["found_at"] = now.isoformat(timespec="minutes") + "Z"
        new.append(j)

    qdir = os.path.join(ROOT, "data", "queue")
    os.makedirs(qdir, exist_ok=True)
    from zoneinfo import ZoneInfo
    central = dt.datetime.now(ZoneInfo("America/Chicago"))
    with open(os.path.join(qdir, central.strftime("%Y-%m-%d") + tag + ".jsonl"), "a") as fh:
        for j in new:
            fh.write(json.dumps(j, ensure_ascii=False) + "\n")
    json.dump(seen, open(seen_path, "w"), indent=0)

    # Source health with a canary: a board that fails twice in a row is flagged
    hp = os.path.join(ROOT, "data", f"source_health{tag}.json")
    old = json.load(open(hp)) if os.path.exists(hp) else {}
    for k, v in health.items():
        prev = old.get(k, {})
        v["fails_in_row"] = (prev.get("fails_in_row", 0) + 1) if v["status"] != "ok" else 0
    if a.big:  # keep dead-board records only in the shard file they came from
        old_keys = set(old)
        for k, v in health_carry.items():
            if k in old_keys and k not in health:
                health[k] = v
    json.dump(health, open(hp, "w"), indent=0)

    ok = sum(1 for v in health.values() if v["status"] == "ok")
    flagged = [k for k, v in health.items() if v["fails_in_row"] >= 2]
    summary = {"run_at": now.isoformat(timespec="minutes") + "Z", "sweep": f"big {a.shard + 1} of {a.shards}" if a.big else "core", "companies": len(wl), "boards_read": read_ok, "feeds_ok": ok,
               "matches": len(found), "new": len(new), "flagged_sources": flagged[:50]}
    with open(os.path.join(ROOT, "data", f"runs{tag}.jsonl"), "a") as fh:
        fh.write(json.dumps(summary) + "\n")
    print(json.dumps(summary, indent=1))


if __name__ == "__main__":
    main()
