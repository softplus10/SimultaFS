"""Read only sanitized opt-in operation/timing records from client logs."""
import collections
import re

_RECORD = re.compile(r'request_trace kind=(fuse|root) operation=(\w+) site=(\w+) start_us=(\d+) elapsed_us=(\d+)')


def read(paths):
    events = []
    for path in paths:
        if not path.exists():
            continue
        with path.open(errors='replace') as stream:
            for line in stream:
                match = _RECORD.search(line)
                if match:
                    kind, operation, site, start, elapsed = match.groups()
                    events.append(dict(kind=kind, operation=operation, site=site,
                                       start=int(start)/1_000_000, seconds=int(elapsed)/1_000_000))
    return events


def summarize(events, begin, end):
    selected = [e for e in events if begin <= e['start'] < end]
    counts = collections.Counter()
    duration = collections.Counter()
    callbacks = collections.Counter()
    for event in selected:
        if event['kind'] == 'root':
            key = event['operation'] + '/' + event['site']
            counts[key] += 1
            duration[key] += event['seconds']
        else:
            callbacks[event['operation']] += 1
    return dict(logical_root_reads=sum(counts.values()), root_reads_by_cause=dict(sorted(counts.items())),
                root_seconds_by_cause={k: round(v, 6) for k, v in sorted(duration.items())},
                fuse_callbacks=dict(sorted(callbacks.items())))
