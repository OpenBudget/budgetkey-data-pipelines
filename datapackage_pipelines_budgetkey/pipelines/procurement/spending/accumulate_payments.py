"""Calculates how much was paid for each order since it started, out of what all its reports said.

The paid amount in a report covers only the lines of the order that are still open. Once a line is paid in full it's
closed, and the next reports have neither its value nor its payments. The last report alone may therefore have a small
part of what was paid, so the payments of the lines that were closed are kept and added to the ones that came later.
"""
import collections
import decimal
import itertools

from datapackage_pipelines.wrapper import ingest

MARGIN = 1                      # In shekels. Smaller changes are only rounding
SAME = 0.01                     # How far apart two amounts can be and still be considered the same

Closed = collections.namedtuple('Closed', ['kept', 'executed', 'volume'])     # volume is the least they were worth


def same(a, b):
    return abs(a - b) <= max(MARGIN, SAME * abs(b))


def one_payment_per_period(payments):
    """A report may have several copies, and some of them are partial"""
    ret = []
    for _, copies in itertools.groupby(payments, key=lambda payment: payment['timestamp']):
        copies = list(copies)
        payment = max(reversed(copies), key=lambda p: (p['executed'] or 0, p['volume'] or 0))
        for field in ('executed', 'volume'):
            payment[field] = max((p[field] for p in copies if p[field] is not None), default=None)
        ret.append(payment)
    return ret


class Contract:
    """The part of an order that is paid from one budget code"""

    def __init__(self, row):
        self.row = row
        self.payments = {payment['timestamp']: payment for payment in one_payment_per_period(row['payments'])}
        row['payments'] = list(self.payments.values())
        self.history = [(0, 0)]     # What each report said: (executed, volume)
        self.closed = []

    def report(self, timestamp):
        """Reads the next report. Returns how much the paid amount changed since the previous one"""
        payment = self.payments[timestamp]
        previous = self.history[-1]
        executed, volume = (last if payment[field] is None else payment[field]
                            for field, last in zip(('executed', 'volume'), previous))
        self.history.append((executed, volume))
        return executed - previous[0]

    def lines_were_closed(self):
        """The paid amount fell, and the value of the order changed with it: it usually falls, and it may also rise when
        new lines were added at the same time. When only the paid amount falls it's often a correction."""
        (executed, volume), (new_executed, new_volume) = self.history[-2:]
        if new_executed >= executed - MARGIN or abs(new_volume - volume) <= MARGIN:
            return False
        reports = self.history[1:]
        if len(reports) == 1:
            return False            # Nothing was reported before. The amounts are negative
        # A wrong amount that appeared in a single report, and was corrected in the next one
        return not (len(reports) > 2 and same(new_executed, reports[-3][0]) and same(new_volume, reports[-3][1]))

    def lines_came_back(self):
        """The last lines that were closed are in the report again"""
        if not self.closed:
            return False
        (executed, volume), (new_executed, new_volume) = self.history[-2:]
        last = self.closed[-1]
        return (new_executed - executed >= last.executed * (1 - SAME) and
                new_volume - volume >= last.volume * (1 - SAME))

    def close(self, part):
        (executed, volume), (new_executed, new_volume) = self.history[-2:]
        paid = executed - new_executed
        self.closed.append(Closed(paid * part, paid, max(paid, volume - new_volume)))

    def update(self, timestamp):
        executed, volume = self.history[-1]
        payment = self.payments[timestamp]
        kept = sum(closed.kept for closed in self.closed)
        payment['executed'] = round(executed + kept, 2)
        # The value of the closed lines is added too, so that what's left to pay is what the report says
        payment['volume'] = round(volume + kept, 2)

    def finish(self):
        last = self.row['payments'][-1]
        self.row['executed'] = decimal.Decimal(str(last['executed']))
        if self.row['volume'] is not None:
            self.row['volume'] = decimal.Decimal(str(last['volume']))
        return self.row


def accumulate_order(rows):
    """Gets the rows of one order, one for each budget code"""
    contracts = [Contract(row) for row in rows]
    for timestamp in sorted({timestamp for contract in contracts for timestamp in contract.payments}):
        reported = [contract for contract in contracts if timestamp in contract.payments]
        change = sum(contract.report(timestamp) for contract in reported)
        closed = [contract for contract in reported if contract.lines_were_closed()]
        # What one budget code lost and another one gained was moved between them, and is already counted there
        fall = sum(contract.history[-2][0] - contract.history[-1][0] for contract in closed)
        part = min(1, max(0, -change) / fall) if closed else 0
        for contract in reported:
            if contract in closed:
                contract.close(part)
            elif contract.lines_came_back():
                contract.closed.pop()
            contract.update(timestamp)
    return [contract.finish() for contract in contracts]


def accumulate_payments(rows):
    """The rows arrive sorted by the order number, as the join before this step sorts them by its key"""
    for _, order in itertools.groupby(rows, key=lambda row: row['order_id']):
        publishers = {}         # Two offices may use the same number for different orders
        for row in order:
            publishers.setdefault(row['publisher_key'], []).append(row)
        for rows_of_publisher in publishers.values():
            yield from accumulate_order(rows_of_publisher)


if __name__ == '__main__':
    with ingest() as ctx:
        name = ctx.parameters['resource']
        ctx.resource_iterator = (
            accumulate_payments(resource) if resource.spec['name'] == name else resource
            for resource in ctx.resource_iterator
        )
