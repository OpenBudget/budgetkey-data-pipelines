import os
import logging
import requests
import tempfile
import shutil
import tabulator

def download(url):
    headers = {
        'User-Agent': 'kz-data-reader'
    }
    out = tempfile.NamedTemporaryFile(delete=False, suffix=os.path.basename(url))
    resp = requests.get(url, stream=True, headers=headers)
    shutil.copyfileobj(resp.raw, out)
    out.close()
    content = open(out.name, 'rb').read()
    os.unlink(out.name)

    if content.startswith(b'\x1f\x8b'):
        import gzip
        content = gzip.decompress(content)

    logging.info('downloaded from %s %d bytes: %r', url, len(content), content[:1000])
    assert resp.status_code == 200
    return content


def iter_resource_without_excel_formulas(url, parameters={}):
    return iter_content_without_excel_formulas(download(url), parameters)


def iter_content_without_excel_formulas(content, parameters={}):
    with tempfile.NamedTemporaryFile(suffix='.csv') as out:
        content = content.replace(b'\n="', b'\n"')
        content = content.replace(b',="', b',"')

        out.write(content)
        out.flush()

        stream = \
            tabulator.Stream('file://'+out.name, force_strings=True, **parameters.get('tabulator', {}))\
            .open()
        
        return stream.headers, stream.iter(keyed=True)
