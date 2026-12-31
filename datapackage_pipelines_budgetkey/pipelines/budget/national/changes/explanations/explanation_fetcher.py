import itertools
import logging
import os
import tarfile
import zipfile
import tempfile
import shutil
import requests
import base64

from datapackage_pipelines.utilities.resources import PROP_STREAMING
from textract.parsers.doc_parser import Parser
from datapackage_pipelines.wrapper import ingest, spew
from datapackage_pipelines_budgetkey.common.google_chrome import google_chrome_driver
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.current_year_urls \
    import get_current_year_urls
from datapackage_pipelines_budgetkey.pipelines.budget.national.changes.past_years import FILES, with_past_years

parameters, dp, res_iter = ingest()

# logging.getLogger().setLevel(logging.INFO)

headers = {
    'User-Agent': 'kz-data-reader'
}
class DocParser(Parser):
    def decode(self, text):
        return text.decode('utf-8', errors='ignore')

    def encode(self, text, encoding):
        return text


def download(url):
    logging.info('Connecting to %r', url)
    try:
        resp = requests.get(url, timeout=300, headers=headers)
        assert resp.status_code < 400
        resp = resp.content
        assert '<html' not in resp.decode('utf-8', errors='ignore').lower()
        outfile = tempfile.NamedTemporaryFile(delete=False, suffix=os.path.basename(url))
        outfile.write(resp)
        outfile.close()
        archive = outfile.name
    except Exception:
        logging.warning('Failed to download %r using requests, trying with google chrome', url)
        gcl = google_chrome_driver()
        try:
            archive = gcl.download(url)
        except:
            archive = gcl.download(url, use_curl=True)
        gcl.teardown()
    return archive


def get_explanations(url):
    yield from get_files(url, download(url))


def get_current_explanations(file_key):
    url = get_current_year_urls()[file_key]
    archive = download(url)
    if file_key not in FILES:
        yield from get_files(url, archive)
        return
    with open(archive, 'rb') as f:
        contents = with_past_years(file_key, f.read())
    os.unlink(archive)
    for _, content in contents:
        with tempfile.NamedTemporaryFile(delete=False, suffix='.zip') as f:
            f.write(content)
        yield from get_files(url, f.name)


def get_files(url, archive):
    try:
        if '.tar.gz' in url:
            t_archive = tarfile.open(name=archive, mode='r|gz')
            files = ((os.path.basename(member.name), t_archive.extractfile(member))
                        for member in t_archive
                        if member is not None and member.isfile())
        elif '.zip' in url:
            z_archive = zipfile.ZipFile(archive)
            files = ((os.path.basename(member.filename), z_archive.open(member))
                        for member in z_archive.filelist)
        else:
            assert False
    except Exception as e:
        logging.error('Failed to open archive %r: %s', archive, e)
        os.unlink(archive)
        raise

    for name, item in files:
        contents = base64.b64encode(item.read()).decode('ascii')
        yield {'contents': contents, 'orig_name': name}

    os.unlink(archive)

resource = parameters['resource']
resource[PROP_STREAMING] = True
schema = {
    'fields': [
        {'name': 'contents', 'type': 'string'},
        {'name': 'orig_name', 'type': 'string'},
    ]
}
resource['schema'] = schema
dp['resources'].append(resource)

if 'url' in parameters:
    explanations = get_explanations(parameters['url'])
else:
    explanations = get_current_explanations(parameters['file_key'])

spew(dp, itertools.chain(res_iter, [explanations]))
