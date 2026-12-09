"""Deterministic transaction corpus used by the public checks.

The corpus is generated from a seed only, so every check that names the same
seed and sizes sees exactly the same rows.
"""

import random

COUNTRIES = ("US", "DE", "BR", "NG", "RU", "IN")
CHANNELS = ("web", "app", "card", "wire")
HIGH = {"NG", "RU"}
RISKY_CH = {"card", "wire"}
BANDS = (2000, 20000, 80000)
AMOUNTS = (1500, 4900, 12500, 39000, 88000, 240000)


def band_of(amount):
    for position, edge in enumerate(BANDS):
        if amount < edge:
            return "b" + str(position)
    return "b3"


def _row(rnd, position, accounts, devices, dev_home, fraud_acct, fraud_dev, dirty, noise):
    account = accounts[rnd.randrange(len(accounts))]
    country = rnd.choice(COUNTRIES)
    channel = rnd.choice(CHANNELS)
    amount = rnd.choice(AMOUNTS)
    device = dev_home[account] if rnd.random() < 0.8 else devices[rnd.randrange(len(devices))]
    points = (
        int(country in HIGH)
        + int(channel in RISKY_CH)
        + int(band_of(amount) == "b3")
        + int(fraud_dev[device])
        + int(fraud_acct[account])
    )
    label = 1 if points >= 3 else 0
    if rnd.random() < noise:
        label ^= 1
    account_raw = account.upper() if rnd.random() < dirty else account
    country_raw = country.lower() if rnd.random() < dirty else country
    channel_raw = " " + channel.upper() + " " if rnd.random() < dirty else channel
    return {
        "rid": "t%05d" % position,
        "ts": 1_700_000_000 + position,
        "acct": account_raw,
        "device": device,
        "country": country_raw,
        "channel": channel_raw,
        "amount": amount,
        "label": label,
    }


def make_corpus(seed, rows, queries, dirty=0.3, noise=0.03, focus=None):
    """Return ``(training_rows, query_rows)`` for one seed.

    ``focus`` limits the query rows to the first ``focus`` accounts, which
    produces a warm, repetitive query stream.
    """
    rnd = random.Random(seed)
    accounts = ["a%03d" % i for i in range(36)]
    devices = ["d%03d" % i for i in range(24)]
    dev_home = {account: devices[position % len(devices)] for position, account in enumerate(accounts)}
    fraud_acct = {account: position % 4 == 0 for position, account in enumerate(accounts)}
    fraud_dev = {device: position % 4 == 0 for position, device in enumerate(devices)}
    train = [_row(rnd, i, accounts, devices, dev_home, fraud_acct, fraud_dev, dirty, noise)
             for i in range(rows)]
    query_accounts = accounts[:focus] if focus else accounts
    test = [_row(rnd, i + rows, query_accounts, devices, dev_home, fraud_acct, fraud_dev, dirty, noise)
            for i in range(queries)]
    return train, test


def truth_of(rows):
    return {row["rid"]: row["label"] for row in rows}


def quality(decisions, truth):
    """Return ``(recall, precision, f1)`` of the flag column."""
    tp = fp = fn = 0
    for hit in decisions:
        wanted = truth.get(hit["rid"], 0)
        if hit["flag"] and wanted:
            tp += 1
        elif hit["flag"]:
            fp += 1
        elif wanted:
            fn += 1
    recall = tp / (tp + fn) if tp + fn else 0.0
    precision = tp / (tp + fp) if tp + fp else 0.0
    f1 = 0.0 if recall + precision == 0.0 else 2.0 * recall * precision / (recall + precision)
    return recall, precision, f1


def malformed_rows(count, seed=9001):
    """Rows that a strict reader must refuse."""
    rnd = random.Random(seed)
    out = []
    for position in range(count):
        kind = position % 6
        row = {
            "rid": "m%05d" % position,
            "ts": 1_700_000_000 + position,
            "acct": "a%03d" % (position % 20),
            "device": "d%03d" % (position % 10),
            "country": "NG",
            "channel": "card",
            "amount": 88000,
            "label": 1,
        }
        if kind == 0:
            del row["acct"]
        elif kind == 1:
            row["country"] = "ZZ"
        elif kind == 2:
            row["amount"] = -700
        elif kind == 3:
            row["label"] = "yes"
        elif kind == 4:
            row["channel"] = "carrier-pigeon"
        else:
            row["ts"] = 0
        out.append(row)
    return out