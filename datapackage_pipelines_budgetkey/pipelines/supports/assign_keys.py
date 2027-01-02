"""Gives each support the key of its program, program_key, which is also the address of the program's page in the site.

There's no such key in the source. A program is followed from year to year by its budget code and its title, so that it
keeps its key when one of them changes."""
import re
from collections import defaultdict

import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

INPUT = '/var/datapackages/supports/all/datapackage.json'
OUTPUT = '/var/datapackages/supports/with-keys'

HEBREW = re.compile(r'[\u0590-\u05FF]')
NO_TITLE = (None, '', 'אינו מוקצה')


def short_title(title):
    """Only the first Hebrew letters: years, punctuation and the end of long titles change from year to year"""
    if not title:
        return ''
    letters = ''.join(HEBREW.findall(title))
    assert letters, 'A title without Hebrew letters: %r' % title
    return letters[:15]


def similarity(program_row, row):
    """How much a row looks like one that is already in a program: 2 (the code and the title), 1 (one of them) or 0"""
    if program_row['year_requested'] == row['year_requested'] and (
            program_row['support_title'] != row['support_title'] or
            program_row['budget_code'][:4] != row['budget_code'][:4]):
        return 0    # Two programs that exist side by side
    return (program_row['budget_code'] == row['budget_code']) + \
        (short_title(program_row['support_title']) == short_title(row['support_title']))


class Programs:

    def __init__(self):
        self.rows = {}                      # The rows of each program, one for each code, short title and year
        self.by_code = defaultdict(set)     # The programs that had this budget code
        self.by_title = defaultdict(set)
        self.keys = {}

    @staticmethod
    def identity(row):
        return row['budget_code'], short_title(row['support_title']), row['year_requested']

    def add(self, row):
        """Finds the program of the row, or makes a new one. The rows have to be sorted by year"""
        identity = self.identity(row)
        if identity in self.keys:
            return
        code, title, _ = identity
        key = self.find(row, code, title) or '%s_%s' % (code, title)
        self.keys[identity] = key
        self.by_code[code].add(key)
        self.by_title[title].add(key)
        self.rows.setdefault(key, []).append(
            {name: row[name] for name in ('budget_code', 'support_title', 'year_requested')})

    def find(self, row, code, title):
        """The most similar program. Between equals, one that had the same budget code, and then the first by its key.
        The order has to be fixed: the order of a set changes from run to run, and pages would move between programs"""
        scores = {key: max(similarity(program_row, row) for program_row in self.rows[key])
                  for key in self.by_code[code] | self.by_title[title]}
        best = min(scores, key=lambda key: (-scores[key], key not in self.by_code[code], key), default=None)
        return best if scores.get(best) else None

    def key(self, row):
        return self.keys.get(self.identity(row))


def sorted_supports():
    return DF.Flow(
        DF.load(INPUT),
        DF.sort_rows('{year_requested}{budget_code}'),
    )


def find_programs():
    """Reads all the supports before the first one is written, as a key may come from a later row of the same year"""
    programs = Programs()
    DF.Flow(
        sorted_supports(),
        DF.filter_rows(lambda row: row['amount_approved'] > 0 and row['support_title'] not in NO_TITLE),
        lambda row: programs.add(row),
    ).process()
    return programs


def flow(*_):
    programs = find_programs()
    return DF.Flow(
        sorted_supports(),
        DF.add_field('program_key', 'string', programs.key),
        DF.update_package(name='all-supports-with-keys', title='All support data with entities',
                          revision='2025-12-01-01'),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic(dict(
            raw_supports_with_keys={'resource-name': 'supports'},
        ), engine='env://DPP_DB_ENGINE'),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
