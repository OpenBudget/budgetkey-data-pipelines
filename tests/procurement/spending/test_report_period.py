import datetime

import pytest

from datapackage_pipelines_budgetkey.pipelines.procurement.spending.report_period import report_period


@pytest.mark.parametrize('title,filename,expected', [
    ('דוח התקשרויות רבעון 2 שנת 2025 - משרד החוץ', 'x.xlsx', (2025, 2)),
    ('דו"ח התקשרויות לרבעון שלישי 2024 משרד התרבות והספורט', 'x.xlsx', (2024, 3)),
    ('דוח התקשרויות רבעון שני 2026', 'x.xlsx', (2026, 2)),
    ("התקשרויות רבעון מס' 4 לשנת 2021", 'x.xlsx', (2021, 4)),
    ('משרד הכלכלה והתעשייה - דוח התקשרויות רבעון 3 לשנת 2022', 'חוברת1 (003).xlsx', (2022, 3)),
    ('דוח התקשרויות לרבעון 02/24', 'hit0224.xlsx', (2024, 2)),
    ('דו"ח התקשרויות נציבות שירות המדינה 03-20', 'qrdersreportcsc-2020-q3.xlsx', (2020, 3)),
    ('דו"ח תקשורת - הרבנות הראשית לישראל', '3-2020.xlsx', (2020, 3)),
    ('דו"ח התקשרויות רבעון רביעי המשרד לשוויון חברתי', 'שוויון רבעון 4-23.xlsx', (2023, 4)),
    # The whole year
    ('דוח התקשרויות שנת 2025 - שירות בתי הסוהר', 'ips_2025.xlsx', (2025, None)),
    # Several quarters: the one of the file, or else the last one
    ('דוח התקשרויות רבעונים 2-3 שנת 2026 - המרכז הרפואי זיו', 'ziv_2_2026.xlsx', (2026, 2)),
    ('דוחות התקשרויות שנת 2024 - הרשות להתחדשות עירונית', 'urban_renewal_3_2024.xlsx', (2024, 3)),
    ('דוח התקשרויות רבעונים 3-4 שנת 2025 - מרכז רפואי דורות', 'dorot_3-4_2025.XLSX', (2025, 4)),
    ('דוח התקשרויות רבעון 1-3 שנת 2025 - המרכז הירושלמי', 'jer_1-3_2025.XLSX', (2025, 3)),
    ('דוח התקשרויות רבעון 1+2 2023 - משרד ירושלים ומסורת ישראל', 'jerusalem_200.xlsx', (2023, 2)),
    ('דוחות התקשרויות לרבעון: 2,3,4 בשנת 2021 -משרד ראש הממשלה', 'prime_200.xlsx', (2021, 4)),
    ('התקשרויות רבעון 3 ורבעון 4 לשנת 2023- משרד החינוך', 'education.xlsx', (2023, 4)),
    # Several years
    ('דוחות התקשרות לשנים 2019-2020 - משרד ראש הממשלה', 'pmo- 2019-2020.xlsx', (2020, None)),
    ('דו"חות התקשרויות לפ"מ, 2018-2022', '2019 report.xlsx', (2019, None)),
    ('דוח התקשרויות לשנת 2023 ורבעון 1 לשנת 2024', 'rep1.xlsx', (2024, 1)),
    ('דוח התקשרויות 01/07/2020 עד 31/03/2021', 'x.xlsx', (2021, 1)),
    # A title that was copied from last year's
    ('התקשרויות רבעון 2 לשנת 2019- משרד החקלאות', 'דוח התקשרויות רבעון 2 לשנת 2020.xlsx', (2020, 2)),
    # "Book1_22" isn't a period
    ('דוח התקשרויות רבעון 4 2019- משרד הכלכלה והתעשייה', 'חוברת1_22.xlsx', (2019, 4)),
    # The date in the name of the file is when it was made
    ('התקשרויות רבעון 4 2020- משרד התיירות', 'דוח חופש המידע רבעון 4 להפצה 7.2.2021 .XLSX', (2020, 4)),
    ('ייעוץ וחקיקה', 'yearly-recycling-center (1).xlsx', (None, None)),
])
def test_report_period(title, filename, expected):
    assert report_period(title, 'https://www.gov.il/BlobFolder/x/item/he/' + filename) == expected


def test_year_from_the_publication_date():
    published = datetime.date(2017, 1, 20)
    assert report_period('דו"ח התקשרויות', 'https://x/he/a.xlsx', published) == (2016, None)
