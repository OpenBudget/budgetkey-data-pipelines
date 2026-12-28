"""The year and quarter that a report covers, from its title and the name of its file.

A report that covers several quarters (or years) gets the last one, as its amounts are cumulative. A report with a year
and no quarter covers the whole year, and has no period.
"""
import datetime
import re
import urllib.parse

INVISIBLE = re.compile('[\u200b-\u200f\u202a-\u202e\u2066-\u2069\ufeff]')
YEAR = re.compile(r'(?<![0-9])20[12][0-9](?![0-9])')

ORDINALS = [
    (re.compile('ראשון|ראשונה'), '1'),
    (re.compile('שני(?=[^א-ת]|$)|שנייה'), '2'),
    (re.compile('שלישי|שלישית'), '3'),
    (re.compile('רביעי|רביעית'), '4'),
]

QUARTER = r"(?:מס['.]?\s*|מספר\s*|ה-?)?([1-4])(?![0-9.])"
ANOTHER_QUARTER = r'(?:\s*(?:-|,|/|\+|ו-?|עד)\s*(?:רבעון\s*)?ו?-?([1-4])(?![0-9.]))?'
# "רבעון 3", "לרבעון מס' 4", "רבעונים 2-3", "רבעון 1+2", "רבעון2", "רבעון: 2,3,4", "רבעון 1 ו-2"
QUARTERS = re.compile(r'(?:רבעון|רבעונים|רבעוני)\s*:?-?\s*' + QUARTER + ANOTHER_QUARTER * 3)
QUARTER_BEFORE = re.compile(r'(?<![0-9])([1-4])\s*רבעון')
# "02/24", "03-20", "3_2026", "4 2021"
QUARTER_AND_YEAR = re.compile(r'(?<![0-9./א-ת])0?([1-4])[ /-](?:20)?([12][0-9])(?![0-9./])')
# "1.7.20-31.3.21"
DATE = re.compile(r'(?<![0-9])[0-3]?[0-9][./]([01]?[0-9])[./](?:20)?([12][0-9])(?![0-9])')

# How long after the end of its quarter a report is usually published
PUBLISHED_AFTER = datetime.timedelta(days=45)


def clean(text):
    text = INVISIBLE.sub('', text or '').replace('–', '-').replace('־', '-').replace('_', ' ')
    text = re.sub('[לב]?שנת', ' ', text)
    for ordinal, number in ORDINALS:
        text = ordinal.sub(number, text)
    return ' '.join(text.split())


def find_period(text):
    """Returns (years, quarters), sorted, as far as they are written in the text"""
    text = clean(text)
    quarters = set(int(q) for match in QUARTERS.findall(text) for q in match if q)
    quarters = quarters or set(map(int, QUARTER_BEFORE.findall(text)))
    dates = [(2000 + int(year), (int(month) + 2) // 3) for month, year in DATE.findall(text)]
    if quarters and dates and max(dates)[1] not in quarters:
        # It's when the report was made: "רבעון 4 להפצה 7.2.2021"
        dates = []
        text = DATE.sub(' ', text)
    years = set(int(year) for year in YEAR.findall(text))
    combined = [(2000 + int(year), int(quarter)) for quarter, year in QUARTER_AND_YEAR.findall(text)]
    for found in ([max(dates)] if dates else [], combined):
        if not years:
            years = set(year for year, _ in found)
        if not quarters:
            quarters = set(quarter for year, quarter in found if year == max(years, default=None))
    return sorted(years), sorted(quarters)


def report_period(title, url, published=None):
    """Returns (year, quarter), each None if unknown"""
    filename = urllib.parse.unquote(url.split('/')[-1]).rsplit('.', 1)[0]
    years, quarters = find_period(title)
    file_years, file_quarters = find_period(filename)

    # A page that covers several years or quarters may have a file for each
    if len(years) != 1 and len(file_years) == 1:
        years = file_years
    # When only the years differ, the title is a copy of last year's
    if len(years) == len(file_years) == 1 and quarters and quarters == file_quarters:
        years = file_years
    if len(quarters) != 1 and len(file_quarters) == 1 and (not file_years or file_years == years[-1:]):
        if not quarters or quarters[0] <= file_quarters[0] <= quarters[-1]:
            quarters = file_quarters
    if not years and published:
        years = [(published - PUBLISHED_AFTER).year]
    if not years:
        return None, None
    return years[-1], quarters[-1] if quarters else None
