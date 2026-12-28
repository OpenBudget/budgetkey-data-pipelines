"""Reads one contract report: finds the header row of each sheet, maps its columns and cleans the rows."""
import collections
import datetime
import hashlib
import io
import re
import warnings
from decimal import Decimal, InvalidOperation

import openpyxl
import xlrd
from openpyxl.utils.datetime import to_excel

from datapackage_pipelines_budgetkey.pipelines.procurement.spending.report_columns import (
    FIELDS, INDEX, map_headers, normalize)

DATES = ['order_date', 'start_date', 'end_date']
AMOUNTS = ['volume', 'executed']
ROW_FIELDS = [field for field in FIELDS if field != 'supplier_id']

# Titles and notes may come before the header row
MAX_HEADER_ROW = 40

XLSX_MAGIC = b'PK\x03\x04'
XLS_MAGIC = b'\xd0\xcf\x11\xe0'

# Excel counts days from here (it believes that 1900 was a leap year)
EXCEL_EPOCH = datetime.date(1899, 12, 30)

TOTAL_ROW = re.compile('סה"כ|סך הכל')
SENSITIVE_ROW = 'הזמנת רכש רגישה'
YES = ('כן', 'Y')

DIGITS = re.compile('[0-9]+')
COMPANY_NUMBER = re.compile('5[0-9]{8}')

# `rows` are the cleaned rows. `error` is why nothing could be loaded, or None. `dropped` counts the rows we couldn't
# use, by reason. `unknown` are the headers that report_columns.py doesn't know, and `missing` the expected fields that
# no sheet has.
Report = collections.namedtuple('Report', ['rows', 'error', 'sheets', 'unknown', 'missing', 'dropped'])


class BadValue(ValueError):
    pass


def is_workbook(content):
    return content[:4] in (XLSX_MAGIC, XLS_MAGIC)


def read_sheets(content):
    """Yields (title, iterator of rows) for each sheet"""
    if content[:4] == XLSX_MAGIC:
        with warnings.catch_warnings():
            warnings.simplefilter('ignore')     # Unsupported styles and extensions, which we don't need
            workbook = openpyxl.load_workbook(io.BytesIO(content), read_only=True, data_only=True)
            for sheet in workbook.worksheets:
                sheet.reset_dimensions()        # Some files declare a wrong size, which hides rows
                yield sheet.title, sheet.iter_rows(values_only=True)
    elif content[:4] == XLS_MAGIC:
        workbook = xlrd.open_workbook(file_contents=content, on_demand=True)
        for sheet in workbook.sheets():
            yield sheet.name, (xls_row(workbook, sheet, i) for i in range(sheet.nrows))
    else:
        raise ValueError('Not a workbook')


def xls_row(workbook, sheet, index):
    return [
        xlrd.xldate_as_datetime(cell.value, workbook.datemode)
        if cell.ctype == xlrd.XL_CELL_DATE and cell.value >= 1 else
        None if cell.ctype == xlrd.XL_CELL_ERROR else cell.value
        for cell in sheet.row(index)
    ]


def text(value):
    """The text of a cell. Codes are often stored as numbers, so whole numbers lose their decimal point."""
    if value is None:
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    return ' '.join(str(value).split()) or None


def amount(value):
    if isinstance(value, (datetime.date, datetime.time, datetime.timedelta)):
        value = round(to_excel(value), 2)       # A number, in a cell that is formatted as a date
    value = text(value)
    if value is None or value == '-':
        return None
    try:
        ret = Decimal(value.replace(',', '').replace('₪', '').strip())
    except InvalidOperation:
        raise BadValue('amount')
    if not ret.is_finite():
        raise BadValue('amount')
    return ret


def date(value):
    """A bad date is worth less than the rest of the row, so it's left out"""
    if isinstance(value, datetime.datetime):
        return value.date()
    if isinstance(value, datetime.date):
        return value
    value = text(value)
    if value is None:
        return None
    try:
        if re.fullmatch(r'[0-9]{5}(\.[0-9]+)?', value):
            return EXCEL_EPOCH + datetime.timedelta(days=int(float(value)))
        parts = [int(x) for x in DIGITS.findall(value)[:3]]
        year, month, day = parts if parts[0] > 999 else reversed(parts)
        return datetime.date(year + 2000 if year < 100 else year, month, day)
    except (ValueError, IndexError, OverflowError):
        return None


def budget_code(value):
    """A budget item, 8 digits ("20670142", "20-67-01-42") - or 7, when a number lost its leading zero"""
    value = text(value)
    if value is None:
        raise BadValue('no budget code')
    digits = value.replace('-', '').replace('=', '')
    if not DIGITS.fullmatch(digits) or len(digits) not in (7, 8):
        raise BadValue('budget code')
    return digits.zfill(10)


def order_id(value, url, row_number):
    """Orders whose number was replaced by some text are all different orders: tell them apart, the same way every run"""
    value = text(value)
    if value is None:
        raise BadValue('no order id')
    if DIGITS.fullmatch(value):
        return value
    return '%s-%s-%d' % (value, hashlib.md5(url.encode('utf8')).hexdigest()[:6], row_number)


def clean_row(values, url, row_number):
    row = {}
    for field in ROW_FIELDS:
        value = values.get(field)
        if field in DATES:
            row[field] = date(value)
        elif field in AMOUNTS:
            row[field] = amount(value)
        elif field == 'budget_code':
            row[field] = budget_code(value)
        elif field == 'order_id':
            row[field] = order_id(value, url, row_number)
        elif field == 'sensitive_order':
            row[field] = text(value) in YES
        elif field == 'currency':
            row[field] = (text(value) or 'ILS').upper()
        else:
            row[field] = text(value)
    row['volume'] = row['volume'] or Decimal(0)
    if not (row['company_id'] or '').strip('0'):
        supplier_id = (text(values.get('supplier_id')) or '').replace('-', '')
        row['company_id'] = supplier_id if COMPANY_NUMBER.fullmatch(supplier_id) else None
    return row


def find_headers(rows):
    """Consumes `rows` up to the header row, and returns (row number, header row, its mapping). When no row will do,
    returns the one that came closest to it."""
    best = None
    for number, row in enumerate(rows, 1):
        mapping = map_headers(row)
        if best is None or len(mapping.columns) > len(best[2].columns):
            best = number, row, mapping
        if mapping.problem is None or number >= MAX_HEADER_ROW:
            break
    return best


def add_amounts(order, part):
    for field in AMOUNTS:
        if part[field] is not None:
            order[field] = (order[field] or 0) + part[field]


def describe(dropped):
    return ', '.join('%s (%d)' % item for item in sorted(dropped.items(), key=lambda item: -item[1]))


def read_report(content, url):
    """Reads all the sheets of a report, one row for each order and budget code it's paid from.

    When a sheet repeats an order, these are parts of it that add up: item lines, or the parts that were invoiced in
    each currency and the one that wasn't invoiced yet. When several sheets have the same order they are usually a
    sheet for each quarter, in any order. Their amounts are cumulative, so the largest one is the latest.
    """
    orders = {}
    errors, unknown = [], []
    found = set()
    dropped = collections.Counter()
    sheets = 0
    for sheet_index, (title, rows) in enumerate(read_sheets(content)):
        rows = iter(rows)
        best = find_headers(rows)
        if best is None:
            continue                                            # An empty sheet
        header_row_number, header_row, mapping = best
        if len(mapping.columns) <= 3:
            errors.append('%s: No header row' % title)
            continue
        unknown.extend(header for header in mapping.unknown if header not in unknown)
        if mapping.problem is not None:
            errors.append('%s: %s' % (title, mapping.problem))
            continue
        sheets += 1
        found.update(mapping.columns)
        sheet_orders = {}
        seen = set()

        for row_number, cells in enumerate(rows, header_row_number + 1):
            if tuple(cells) in seen or not any(text(cell) for cell in cells):
                continue
            seen.add(tuple(cells))
            values = {}
            for field, columns in mapping.columns.items():
                values[field] = next((cells[c] for c in columns if c < len(cells) and text(cells[c])), None)
            order = normalize(values['order_id'])
            if TOTAL_ROW.search(order) or order in INDEX or not (order or values['budget_code']):
                continue                                        # Totals, repeated headers and remarks
            if SENSITIVE_ROW in order:
                dropped['sensitive order'] += 1
                continue
            try:
                row = clean_row(values, url, sheet_index * 1000000 + row_number)
            except BadValue as e:
                # The details of a sensitive order are often removed, and its number or budget code with them
                sensitive = str(e).startswith('no ') and text(values.get('sensitive_order')) in YES
                dropped['sensitive order' if sensitive else str(e)] += 1
                continue
            key = row['order_id'], row['budget_code']
            if key in sheet_orders:
                add_amounts(sheet_orders[key], row)
            else:
                sheet_orders[key] = row

        for key, row in sheet_orders.items():
            if key not in orders or (row['executed'] or 0) >= (orders[key]['executed'] or 0):
                orders[key] = row

    error = None
    if not sheets:
        error = '\n'.join(errors) or 'No data'
    elif not orders:
        error = 'No usable rows: %s' % (describe(dropped) or 'empty')
    missing = [field for field in map_headers([]).missing if sheets and field not in found]
    return Report(list(orders.values()), error, sheets, unknown, missing, dict(dropped))
