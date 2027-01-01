"""Hides passwords and keys in everything that our processes write to stderr.

The pipelines server publishes what each step writes to stderr. Errors of other libraries may contain the address they
failed to load from, or a request with its key, so it's not enough to be careful in our own code.

Python imports this module by itself when it starts, in every process that has this folder in its path. In the image
it's in /, which is in the PYTHONPATH, so it works for the steps of dpp and dataflows too, and not only for ours.
"""
import io
import os
import re
import sys
from urllib.parse import quote

HIDDEN = '***'
# scheme://user:password@host
URL_PASSWORD = re.compile(r'(://[^/\s:@]*:)[^/\s@]+(?=@)')
SECRET_NAME = re.compile(r'PASSWORD|SECRET|TOKEN|API_?KEY|ACCESS_KEY|PRIVATE_KEY')
MIN_LENGTH = 8      # Shorter values (a flag, a number) would hide parts of the regular text


def secrets(environ):
    """The texts to hide: values of variables with a secret, and passwords in addresses, as they are and encoded"""
    found = set()
    for name, value in environ.items():
        if SECRET_NAME.search(name.upper()) and len(value) >= MIN_LENGTH:
            found |= {value, quote(value, safe='')}
        address = re.match(r'[\w+.-]+://[^/\s:@]*:(\S+)@', value)
        if address and len(address.group(1)) >= MIN_LENGTH:
            found.add(address.group(1))
    return sorted(found, key=len, reverse=True)


def hide(text, hidden):
    for secret in hidden:
        if secret in text:
            text = text.replace(secret, HIDDEN)
    if '://' in text and '@' in text:
        text = URL_PASSWORD.sub(r'\1' + HIDDEN, text)
    return text


class SafeStderr(io.TextIOWrapper):

    def __init__(self, original, hidden):
        super().__init__(original.buffer, encoding=original.encoding, errors=original.errors,
                         line_buffering=True, write_through=True)
        self.hidden = hidden

    def write(self, text):
        super().write(hide(text, self.hidden))
        return len(text)


if isinstance(sys.stderr, io.TextIOWrapper) and not isinstance(sys.stderr, SafeStderr):
    sys.stderr = SafeStderr(sys.stderr, secrets(os.environ))
