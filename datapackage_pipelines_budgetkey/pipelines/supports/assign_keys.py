import re
import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

INPUT = '/var/datapackages/supports/all/datapackage.json'
OUTPUT = '/var/datapackages/supports/with-keys'

class Clusterer():

    HEB = re.compile(r'[\u0590-\u05FF]+')

    def __init__(self):
        self.clusters = dict()
        self.by_code = dict()
        self.by_title = dict()
        self.dedup = dict()
        self.top_year = 0

    @staticmethod
    def just_hebrew(s):
        """Return only the Hebrew characters in a string."""
        if not s:
            return ''
        return ''.join(c for c in s if Clusterer.HEB.match(c)) or None


    def extract_from_row(self, row):
        budget_code = row.get('budget_code')
        year = row.get('year_requested')
        support_title = row.get('support_title')
        support_title_ = self.just_hebrew(support_title)[:15]
        return budget_code, year, support_title, support_title_

    def process_row(self, row):
        """Generate a key for the row based on budget code and support title."""
        budget_code, year, support_title, support_title_ = self.extract_from_row(row)
        obj = dict(
            code=budget_code,
            title=support_title,
            title_short=support_title_,
            year=year,
        )
        if year > self.top_year:
            self.top_year = year
            print(f'YEAR: {self.top_year}')
        dedup_key = (budget_code, support_title_, year)
        if dedup_key in self.dedup:
            return
    
        # print('SSS', dedup_key)
        top_score = 0
        top_key = None

        candidate_keys = self.by_code.get(budget_code, set()).union(
            self.by_title.get(support_title_, set())
        )

        score = 0
        top_candidate = None
        for k in candidate_keys:
            v = self.clusters.get(k, [])
            for o in v:
                if o['year'] == year and (o['title'] != support_title or o['code'][:4] != budget_code[:4]):
                    continue
                score = 0
                if o['code'] == budget_code:
                    score += 1
                if o['title_short'] == support_title_:
                    score += 1
                if score > top_score:
                    top_score = score
                    top_key = k
                    top_candidate = o
        if top_key is None:
            top_key = f'{budget_code}_{support_title_}'
            assert top_key not in self.clusters, f'Key {top_key} already exists in clusters, {dedup_key} -> {self.dedup}'
            self.clusters[top_key] = list()
            if len(self.clusters) % 100 == 0:
                print(f'Processed {len(self.clusters)} clusters')
        if top_key == '0030021910_השתתפותבהעסקתרו':
            print('ADDED to DEBUG KEY', dedup_key, support_title, score, top_candidate)
        self.dedup[dedup_key] = top_key
        self.by_code.setdefault(budget_code, set()).add(top_key)
        self.by_title.setdefault(support_title_, set()).add(top_key)
        self.clusters[top_key].append(obj)

    def key(self, row):
        """Generate a key for the row and process it."""
        budget_code, year, _, support_title_ = self.extract_from_row(row)
        dedup_key = (budget_code, support_title_, year)
        return self.dedup.get(dedup_key)

    def sorted_keys(self):
        """Return sorted keys of clusters."""
        return sorted(self.clusters.keys(), key=lambda k: self.clusters[k][0]['title_short'])

    def titles_for_key(self, key):
        """Return all titles associated with a given key."""
        return sorted(set(o['title'] for o in self.clusters[key]))

def sorted_supports():
    return DF.Flow(
        DF.load(INPUT),
        DF.sort_rows('{year_requested}{budget_code}'),
    )


def flow(*_):
    clusterer = Clusterer()
    DF.Flow(        # The keys have to be known before the first row is written
        sorted_supports(),
        DF.filter_rows(lambda row: row.get('amount_approved') > 0),
        DF.filter_rows(lambda row: row.get('support_title') not in (None, '', 'אינו מוקצה')),
        lambda row: clusterer.process_row(row),
    ).process()
    return DF.Flow(
        sorted_supports(),
        DF.add_field('program_key', 'string', default=lambda row: clusterer.key(row)),
        DF.update_package(name='all-supports-with-keys', title='All support data with entities',
                          revision='2025-12-01-01'),
        DF.dump_to_path(OUTPUT),
        dump_to_sql_atomic(dict(
            raw_supports_with_keys={'resource-name': 'supports'},
        ), engine='env://DPP_DB_ENGINE'),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
