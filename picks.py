"""Which release to download. Standard library only, so other programs can import it too."""
import time
from datetime import datetime

MOVIE_GB, SEASON_GB, MIN_SEEDERS = 15, 30, 5   # size caps per movie and per season


def usable(r, max_gb, min_gb):
    """1080p, not a remux, within the size limits, seeded, and not refused by the app's own rules (that covers dubs)."""
    q = r['quality']['quality']['name']
    return (not r.get('rejections') and not r.get('rejected') and '1080p' in q and 'remux' not in (q + r['title']).lower()
            and min_gb * 1e9 < r['size'] <= max_gb * 1e9 and (r.get('seeders') or 0) >= MIN_SEEDERS)


def movie(rel):
    """Best release of a movie, or None."""
    return max((r for r in rel if usable(r, MOVIE_GB, .7)), key=lambda r: (r.get('customFormatScore', 0), r['seeders'] >= 15, r['size'] >= 3e9, r['seeders']), default=None)


def aired(e, now=None):
    t = e.get('airDateUtc')
    return bool(t) and datetime.fromisoformat(t.replace('Z', '+00:00')).timestamp() <= (now or time.time())


def season(rel, number, wanted, have_some):
    """Releases that together cover the wanted episodes, or None: a season pack, or else one release per episode."""
    good = [r for r in rel if usable(r, SEASON_GB, .1) and r.get('mappedSeasonNumber') == number]
    eps = lambda r: set(r.get('mappedEpisodeNumbers') or [])
    best = lambda rs: max(rs, key=lambda r: (r.get('customFormatScore', 0), r['seeders'] >= 15, r['size'] / len(eps(r)) >= .4e9, r['seeders']), default=None)
    pack = best([r for r in good if r.get('fullSeason') and wanted <= eps(r)])
    singles, left = [], set(wanted)
    while left:
        r = best([r for r in good if not r.get('fullSeason') and min(left) in eps(r) and eps(r) <= wanted])
        if not r:
            singles = None
            break
        singles.append(r)
        left -= eps(r)
    if singles and sum(r['size'] for r in singles) > SEASON_GB * 1e9:
        singles = None
    return (singles or (pack and [pack])) if have_some else ((pack and [pack]) or singles)
