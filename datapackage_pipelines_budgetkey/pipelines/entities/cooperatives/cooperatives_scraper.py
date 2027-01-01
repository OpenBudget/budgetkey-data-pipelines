import requests, logging, datetime, os
import json

import dataflows as DF

from datapackage_pipelines_budgetkey.common.dump_to_sql_atomic import dump_to_sql_atomic

OUTPUT = '/var/datapackages/entities/cooperatives'


class CooperativesScraper(object):

    BASE_URL = "https://govapps.economy.gov.il/CooperativeSocieties/api/Agudot/SearchData" \
               "?N_AGUDA=&C_STATUS_MISHPATI=&C_YESHUV=&C_SUG=&SHEM_AGUDA=" \
               "&FromRowNum={FromRowNum}&quantity={quantity}"


    def parse_date(self, date):
        return datetime.datetime.strptime(date, "%d/%m/%Y %H:%M:%S")


    def parse_integer(self, n):
        return n if n else None


    def parse_cooperatives(self, cooperatives):
        added = set()
        for cooperative in cooperatives:
            ret = {"id": self.parse_integer(cooperative.pop("Identity", None)),
                   "name": cooperative.pop("Name", None),
                   "cooperative_registration_date": cooperative.pop("RegistrationDate", None),
                   "primary_type_id": self.parse_integer(cooperative.pop("PrimaryTypeId", None)),
                   "primary_type": cooperative.pop("PrimaryTypeDesc", None),
                   "address": cooperative.pop("Address", None),
                   "legal_status": cooperative.pop("StatusDesc", None),
                   "inspector": cooperative.pop("InspectorName", None),
                   "phone": cooperative.pop("Phone", None),
                   "municipality_id": self.parse_integer(cooperative.pop("TownId", None)),
                #    "status": cooperative.pop("StatusId", None),
                   "mailing_address": cooperative.pop("MailingAddress", None),
                #    "secondary_type_id": self.parse_integer(cooperative["C_SUG_MISHNI"]),
                #    "secondary_type": cooperative["TEUR_SUG_MISHNEI"],
                #    "legal_status_id": self.parse_integer(cooperative["C_STATUS_MISHPATI"]),
                #    "last_status_date": cooperative["DateStatusLast"],
                #    "type": cooperative["TEUR_SUG_TNUA"],
                #    "municipality": cooperative["shem_yeshuv"],
                   }
            cooperative.pop('Id', None)
            cooperative.pop('StatusId', None)
            assert(len(list(cooperative.keys())) == 0), str(list(cooperative.keys()))
            ret = dict((k, v.strip() if isinstance(v, str) else v) for k, v in ret.items())
            if ret["id"] not in added and isinstance(ret["id"], str) and len(ret["id"]) == 9:
                added.add(ret["id"])
                yield ret

    def requests_get(self, url):
        res = requests.get(url, headers={'Content-type': 'application/json'})
        res.raise_for_status()
        return json.loads(res.json())

    def get_cooperatives(self):
        results_per_page = 15
        max_pages = 99999
        override_max_results = os.environ.get("OVERRIDE_COOPERATIVES_MAX_RESULTS")
        for i in range(1, max_pages, results_per_page):
            url = self.BASE_URL.format(FromRowNum=i, quantity=results_per_page)
            cooperatives = self.requests_get(url)
            if override_max_results and i > int(override_max_results):
                break
            yield from self.parse_cooperatives(cooperatives)
            if len(cooperatives) < results_per_page:
                logging.info("last page: {}".format(i))
                break


    def get_resource_descriptor(self, resource_name):
        return {"name": resource_name,
                "path": resource_name+".csv",
                "schema": {"fields": [{'name': 'id', 'type': 'string'},
                                      {'name': 'name', 'type': 'string'},
                                      {'name': 'cooperative_registration_date', 'type': 'datetime', 'format': '%d/%m/%Y',
                                       'outputFormat': '%Y-%m-%d %H:%M:%S'},
                                      {'name': 'phone', 'type': 'string'},
                                      {'name': 'primary_type_id', 'type': 'integer'},
                                      {'name': 'primary_type', 'type': 'string'},
                                    #   {'name': 'secondary_type_id', 'type': 'integer'},
                                    #   {'name': 'secondary_type', 'type': 'string'},
                                    #   {'name': 'legal_status_id', 'type': 'integer'},
                                      {'name': 'legal_status', 'type': 'string'},
                                    #   {'name': 'last_status_date', 'type': 'datetime', 'format': '%d/%m/%Y %H:%M:%S'},
                                    #   {'name': 'type', 'type': 'string'},
                                      {'name': 'municipality_id', 'type': 'integer'},
                                    #   {'name': 'municipality', 'type': 'string'},
                                      {'name': 'inspector', 'type': 'string'},
                                      {'name': 'address', 'type': 'string'},
                                    #   {'name': 'status', 'type': 'integer'},
                                      {'name': 'mailing_address', 'type': 'string'}
                                    ],
                           "primaryKey": ["id"]}}


def cooperatives(scraper):
    package = dict(resources=[scraper.get_resource_descriptor('cooperatives')])
    return DF.Flow(
        DF.load((package, [scraper.get_cooperatives()])),
        DF.validate(),
    )


def flow(*_):
    return DF.Flow(
        cooperatives(CooperativesScraper()),
        DF.update_package(
            name='entities-cooperatives',
            title='רשימת אגודות שיתופיות',
            sources=[dict(title='אתר משרד הכלכלה', path='https://apps.moital.gov.il/CooperativeSocieties/')],
        ),
        # Without the format it writes 2020-01-31T00:00:00
        DF.dump_to_path(OUTPUT, temporal_format_property='outputFormat'),
        dump_to_sql_atomic({'cooperatives': {'resource-name': 'cooperatives'}}),
        DF.update_resource(-1, **{'dpp:streaming': True}),
    )
